package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/pack"
)

// SQLite management is offline and refuses a directory owned by serve.
func initializeSQLite(ctx context.Context, c *config.Config, dir, id string) error {
	contract, blob := sqliteConfiguration(c)
	s, err := catalog.CreateSQLite(ctx, dir, id, contract, blob)
	if err != nil {
		return err
	}
	defer s.Close()
	return printCatalogStatus(ctx, s)
}

func sqliteConfiguration(c *config.Config) (catalog.Contract, catalog.BlobLocator) {
	return c.ArchiveContract(), catalog.BlobLocator{
		Type: c.Store.Type, Path: c.Store.Path, Endpoint: c.Store.Endpoint,
		Region: c.Store.Region, Bucket: c.Store.Bucket, Prefix: c.Store.Prefix,
	}
}

func printCatalogStatus(ctx context.Context, s catalog.Repository) error {
	status, err := s.Status(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(status)
}

func runCatalogMaintenance(args []string) error {
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	backend := fs.String("backend", "sqlite", "catalog maintenance backend: sqlite or postgres")
	path := fs.String("path", "", "SQLite catalog directory; a fresh destination for import/restore")
	id := fs.String("id", "", "expected catalog ID, or a new ID for import/restore")
	var f maintenanceFlags
	if err := f.define(fs, args[0]); err != nil {
		return err
	}
	if err := parseFlags(fs, args[1:]); err != nil {
		return err
	}
	if *backend == "postgres" {
		if fs.NArg() != 0 || *path != "" || f.configuration == "" {
			return errors.New("PostgreSQL maintenance requires -backend postgres -config FILE, with no path")
		}
		return runPostgresCatalogCommand(args[0], f.configuration, *id, f.plan)
	}
	if *backend != "sqlite" {
		return errors.New("catalog maintenance backend must be sqlite or postgres")
	}
	if fs.NArg() != 0 || *path == "" || *id == "" {
		return errors.New("catalog maintenance requires -path and -id, with no positional arguments")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runSQLiteMaintenance(ctx, args[0], *path, *id, f)
}

func runSQLiteMaintenance(ctx context.Context, operation, path, id string, f maintenanceFlags) error {
	switch operation {
	case "catalog-upgrade":
		return upgradeSQLite(ctx, path, id)
	case "catalog-import":
		if f.from == "" || f.configuration == "" {
			return errors.New("catalog-import requires -from and -config")
		}
		c, err := config.Read(f.configuration)
		if err != nil {
			return err
		}
		return importSQLite(ctx, c, f.from, c.Catalog.ID, path, id)
	case "catalog-restore":
		if f.backup == "" {
			return errors.New("catalog-restore requires -backup and a new -id")
		}
		return restoreSQLite(ctx, f.backup, path, id)
	case "catalog-backup":
		if f.out == "" {
			return errors.New("catalog-backup requires -out")
		}
		return backupSQLite(ctx, path, id, f.out)
	}
	// define accepts no other operation.
	return inspectSQLite(ctx, path, id, f.plan)
}

// planQuery holds optional query-plan selection flags for catalog-inspect.
type planQuery struct {
	tenant               string
	start, end           int64
	maxWindows, maxPacks int
}

func (q planQuery) validate() error {
	if q.tenant == "" && (q.start != 0 || q.end != 0 || q.maxWindows != 0 || q.maxPacks != 0) {
		return errors.New("query-plan flags require -tenant, -start and -end")
	}
	if q.tenant != "" && (q.start <= 0 || q.end <= q.start) {
		return errors.New("query plans require a positive -start and an exclusive -end greater than -start")
	}
	return nil
}

// inspectRepository prints the catalog status, or with a tenant, the bounded
// query plan for [start,end).
func inspectRepository(ctx context.Context, db catalog.Repository, q planQuery) error {
	if q.tenant == "" {
		return printCatalogStatus(ctx, db)
	}
	parsed, err := pack.ParseTenant(q.tenant)
	if err != nil {
		return err
	}
	plan, err := db.Select(ctx, catalog.Selection{
		Tenant: parsed.String(), Start: q.start, End: q.end, MaxWindows: q.maxWindows, MaxPacks: q.maxPacks,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(plan)
}

// maintenanceFlags holds the catalog maintenance flags other than -backend,
// -path and -id.
type maintenanceFlags struct {
	configuration, from, out, backup string
	plan                             planQuery
}

// define registers -config and the flags of one maintenance operation.
func (f *maintenanceFlags) define(fs *flag.FlagSet, operation string) error {
	fs.StringVar(&f.configuration, "config", "", "policy/blob configuration (required for PostgreSQL and v2 import)")
	switch operation {
	case "catalog-import":
		fs.StringVar(&f.from, "from", "", "stopped JSON v2 catalog directory")
	case "catalog-backup":
		fs.StringVar(&f.out, "out", "", "fresh backup directory")
	case "catalog-restore":
		fs.StringVar(&f.backup, "backup", "", "backup directory")
	case "catalog-upgrade":
		// No flags of its own.
	case "catalog-inspect":
		fs.StringVar(&f.plan.tenant, "tenant", "", "optional tenant for a bounded query plan")
		fs.Int64Var(&f.plan.start, "start", 0, "inclusive epoch milliseconds (requires -tenant and -end)")
		fs.Int64Var(&f.plan.end, "end", 0, "exclusive epoch milliseconds (requires -tenant and -start)")
		fs.IntVar(&f.plan.maxWindows, "max-windows", 0, "query-plan window cap (zero uses the repository default)")
		fs.IntVar(&f.plan.maxPacks, "max-packs", 0, "query-plan pack cap (zero uses the repository default)")
	default:
		return errors.New("unsupported catalog maintenance operation")
	}
	return nil
}

// upgradeSQLite upgrades a stopped catalog in place and prints the status it
// read under the same directory lock.
func upgradeSQLite(ctx context.Context, dir, id string) error {
	status, err := catalog.UpgradeSQLite(ctx, dir, id)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(status)
}

func restoreSQLite(ctx context.Context, backup, dest, id string) error {
	s, err := catalog.RestoreSQLite(ctx, backup, dest, id)
	if err != nil {
		return err
	}
	defer s.Close()
	return printCatalogStatus(ctx, s)
}

func backupSQLite(ctx context.Context, dir, id, out string) error {
	s, err := catalog.OpenSQLite(ctx, dir, id)
	if err != nil {
		return err
	}
	defer s.Close()
	return s.Backup(ctx, out)
}

// inspectSQLite prints the catalog status, or with -tenant, the query plan of
// [-start,-end).
func inspectSQLite(ctx context.Context, dir, id string, q planQuery) error {
	if err := q.validate(); err != nil {
		return err
	}
	s, err := catalog.OpenSQLite(ctx, dir, id)
	if err != nil {
		return err
	}
	defer s.Close()
	return inspectRepository(ctx, s, q)
}

// importSQLite imports the stopped JSON v2 catalog directory from, whose ID
// must be sourceID, into a new SQLite catalog id at dest.
func importSQLite(ctx context.Context, c *config.Config, from, sourceID, dest, id string) error {
	// The supplied ID pins the stopped source; no HTTP source is contacted.
	legacy, err := catalog.NewLocal(from, sourceID, false)
	if err != nil {
		return err
	}
	m, _, err := catalog.Load(ctx, legacy)
	closeErr := legacy.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	contract, blob := sqliteConfiguration(c)
	if !catalog.EqualContract(m.Contract, contract) {
		return errors.New("source catalog contract differs from configured policy; refusing import")
	}
	if id == m.ID {
		return errors.New("catalog import requires a new catalog ID")
	}
	blobs, err := c.OpenBlobs()
	if err != nil {
		return err
	}
	if closer, ok := blobs.(interface{ Close() error }); ok {
		defer closer.Close()
	}
	s, err := catalog.ImportV2(ctx, dest, id, m, blob, blobs)
	if err != nil {
		return fmt.Errorf("import v2 catalog: %w", err)
	}
	defer s.Close()
	return printCatalogStatus(ctx, s)
}
