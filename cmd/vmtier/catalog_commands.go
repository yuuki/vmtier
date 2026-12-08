package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"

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

// planQuery holds the query-plan selection flags of plan.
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
