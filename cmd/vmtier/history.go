package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"path"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/pack"
)

type historyPlan struct {
	CatalogID   string              `json:"catalog_id"`
	VMVersion   string              `json:"vm_version"`
	Generations []historyGeneration `json:"generations"`
}

type historyGeneration struct {
	ID        string                  `json:"id"`
	Inventory string                  `json:"inventory"`
	Verified  bool                    `json:"completeness_verified"`
	Start     int64                   `json:"start_ms"`
	End       int64                   `json:"end_ms"`
	Retention string                  `json:"restore_retention"`
	Sources   []config.Source         `json:"sources"`
	Empty     []archive.HistoryWindow `json:"empty_windows,omitempty"`
}

type historyJob struct {
	digest         string
	restored       archive.Config
	empty          map[archive.HistoryWindow]bool
	handoff        int64
	earliestExpiry int64
}

func runHistory(args []string) error {
	fs := flag.NewFlagSet("import-history", flag.ContinueOnError)
	file := fs.String("config", "", "final SQLite or PostgreSQL service configuration")
	plan := fs.String("plan", "", "immutable history plan JSON")
	gen := fs.String("generation", "", "restored generation ID")
	check := fs.Bool("check", false, "validate plan only, without opening catalog or source")
	if err := parseFlags(fs, args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 || *file == "" || *plan == "" || *gen == "" {
		return errors.New("import-history requires -config FILE -plan FILE -generation ID")
	}
	c, err := config.Read(*file)
	if err != nil {
		return err
	}
	job, err := readHistory(c, *plan, *gen)
	if err != nil {
		return err
	}
	if *check {
		if err = job.checkExpiry(); err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]any{"plan_sha256": job.digest, "handoff_ms": job.handoff})
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return job.execute(ctx, c)
}

func readHistory(c *config.Config, path, id string) (historyJob, error) {
	var job historyJob
	p, digest, err := loadHistoryPlan(c, path)
	if err != nil {
		return job, err
	}
	job.digest = digest
	err = p.validate(c, id, &job, true)
	return job, err
}

func loadHistoryPlan(c *config.Config, path string) (historyPlan, string, error) {
	var p historyPlan
	if (c.Catalog.Type != "sqlite" && c.Catalog.Type != "postgres") || c.ColdRetentionPeriod() != 0 {
		return p, "", errors.New("import-history requires SQLite or PostgreSQL with cold_retention unset")
	}
	f, err := os.Open(path) // #nosec G304 -- operator-supplied local plan
	if err != nil {
		return p, "", err
	}
	defer f.Close()
	const limit = 16 << 20
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return p, "", err
	}
	if len(b) > limit {
		return p, "", errors.New("history plan exceeds 16 MiB")
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err = d.Decode(&p); err != nil {
		return p, "", err
	}
	if d.Decode(new(any)) != io.EOF {
		return p, "", errors.New("trailing history plan data")
	}
	return p, pack.Sum(b), nil
}

func (p historyPlan) validate(c *config.Config, id string, j *historyJob, requireVerified bool) error {
	if p.CatalogID != c.Catalog.ID || p.VMVersion != pack.VMVersion {
		return errors.New("history catalog ID or VM version mismatch")
	}
	seen := map[string]bool{}
	next := c.CoverageStart
	now := time.Now()
	for _, g := range p.Generations {
		if g.ID == "" || seen[g.ID] || (requireVerified && !g.Verified) || g.Inventory == "" || g.Start != next {
			return fmt.Errorf("generation %q requires unique ID, verified inventory and contiguous range starting at %d", g.ID, next)
		}
		seen[g.ID] = true
		restored, empty, err := g.validate(c, now)
		if err != nil {
			return fmt.Errorf("generation %q: %w", g.ID, err)
		}
		deadline := g.Start + restored.Retention.Milliseconds() - restored.SafetyMargin.Milliseconds()
		if j.earliestExpiry == 0 || deadline < j.earliestExpiry {
			j.earliestExpiry = deadline
		}
		if g.ID == id {
			j.restored, j.empty = restored, empty
		}
		next = g.End
	}
	if !seen[id] {
		return errors.New("unknown history generation")
	}
	j.handoff = next
	return j.checkHot(c)
}

func (j historyJob) checkExpiry() error {
	if time.Now().UnixMilli() >= j.earliestExpiry {
		return errors.New("history start outside safe restore retention")
	}
	return nil
}

func (j historyJob) checkHot(c *config.Config) error {
	if j.handoff <= time.Now().Add(-c.Retention()+j.restored.SafetyMargin).UnixMilli() {
		return errors.New("handoff outside safe live Hot retention: require a bridging backup")
	}
	return nil
}

// Compare effective base URLs without trusting DNS to identify a cluster.
func historyEndpoint(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.Unmap().String()
	}
	port := u.Port()
	if port == "" {
		if u.Scheme == "https" {
			port = "443"
		} else {
			port = "80"
		}
	}
	if n, err := strconv.ParseUint(port, 10, 16); err == nil {
		port = strconv.FormatUint(n, 10)
	}
	return net.JoinHostPort(host, port) + path.Clean("/"+u.Path)
}

func (g historyGeneration) validate(c *config.Config, now time.Time) (archive.Config, map[archive.HistoryWindow]bool, error) {
	cfg := c.Archive(g.Start, g.End)
	if len(cfg.ShardedSources) > 0 {
		return cfg, nil, errors.New("history import does not support a source with shards")
	}
	var err error
	cfg.Retention, err = time.ParseDuration(g.Retention)
	if err != nil || len(g.Sources) != len(c.Sources) {
		return cfg, nil, errors.New("require restore_retention and all source endpoints")
	}
	live := map[string]bool{}
	for _, s := range c.Sources {
		live[historyEndpoint(s.URL)] = true
	}
	urls := map[string]string{}
	seen := map[string]bool{}
	for _, source := range g.Sources {
		key := historyEndpoint(source.URL)
		if live[key] {
			return cfg, nil, errors.New("restore endpoint matches a live Hot source")
		}
		if seen[key] {
			return cfg, nil, errors.New("duplicate restore endpoint")
		}
		seen[key] = true
		urls[source.ID] = source.URL
	}
	for i, s := range cfg.Sources {
		cfg.Sources[i].URL = urls[s.ID]
	}
	if err = cfg.ValidateHistoryRange(now); err != nil {
		return cfg, nil, err
	}
	empty := map[archive.HistoryWindow]bool{}
	for _, k := range g.Empty {
		if !slices.Contains(c.Tenants, k.Tenant) || urls[k.Source] == "" || k.Start < g.Start || k.Start >= g.End || k.Start%cfg.Window.Milliseconds() != 0 || empty[k] {
			return cfg, nil, errors.New("invalid or duplicate empty window")
		}
		empty[k] = true
	}
	return cfg, empty, nil
}

func (j historyJob) execute(ctx context.Context, c *config.Config) error {
	if c.Catalog.Type == "postgres" {
		dsn, err := c.PostgresDSN()
		if err != nil {
			return err
		}
		pg, err := catalog.OpenPostgresHistory(ctx, dsn, c.Catalog.ID)
		if err != nil {
			return err
		}
		defer pg.Close()
		if err = j.checkCatalog(ctx, c, pg); err != nil {
			return err
		}
		lease, runCtx, release, err := acquireCommandLease(ctx, pg, "history", c.ArchiveLeaseTTL())
		if err != nil {
			return err
		}
		defer release()
		return j.publish(runCtx, c, pg.Fenced(lease), func() error { return pg.BindHistory(runCtx, lease, j.digest, c.ArchiveContract()) }, func() error { return pg.FinishHistory(runCtx, lease, j.handoff) })
	}
	db, err := catalog.OpenHistory(ctx, c.Catalog.Path, c.Catalog.ID)
	if err != nil {
		return err
	}
	defer db.Close()
	if err = j.checkCatalog(ctx, c, db); err != nil {
		return err
	}
	return j.publish(ctx, c, db, func() error { return db.BindHistory(ctx, j.digest) }, func() error { return db.FinishHistory(ctx, j.handoff) })
}

func (j historyJob) checkCatalog(ctx context.Context, c *config.Config, db catalog.Repository) error {
	state, err := db.Status(ctx)
	if err != nil {
		return err
	}
	if err = validateConfiguredStatus(c, state); err != nil {
		return err
	}
	if !catalog.EqualContract(state.Contract, c.ArchiveContract()) {
		return errors.New("history requires the exact catalog contract")
	}
	if state.Generation == 0 {
		if err = j.checkExpiry(); err != nil {
			return err
		}
	}
	for _, st := range state.Coverage {
		if st.End < j.restored.StartMS || st.End > j.restored.EndMS {
			return errors.New("generation out of order")
		}
	}
	return nil
}
func (j historyJob) publish(ctx context.Context, c *config.Config, db catalog.Repository, bind, finish func() error) error {
	store, err := c.OpenBlobs()
	if err != nil {
		return err
	}
	if closer, ok := store.(io.Closer); ok {
		defer closer.Close()
	}
	if err = bind(); err != nil {
		return err
	}
	a := archive.Archiver{Catalog: db, Store: store, Config: c.Archive(0, 0), WindowTimeout: c.ArchiveTimeout()}
	if err = a.ImportGeneration(ctx, j.restored, j.empty); err != nil {
		return err
	}
	if j.restored.EndMS == j.handoff {
		if err = j.checkHot(c); err != nil {
			return err
		}
		if err = finish(); err != nil {
			return err
		}
	}
	return printCatalogStatus(ctx, db)
}
