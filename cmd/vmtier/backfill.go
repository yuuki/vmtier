package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
)

type backfillOptions struct {
	file, tenant, source string
	start, end           int64
	dryRun               bool
}

func runBackfillCommand(args []string) error {
	fs := flag.NewFlagSet("backfill", flag.ContinueOnError)
	var opt backfillOptions
	fs.StringVar(&opt.file, "config", "", "SQLite or PostgreSQL service configuration")
	fs.Int64Var(&opt.start, "start", 0, "inclusive epoch milliseconds of the first published window")
	fs.Int64Var(&opt.end, "end", 0, "exclusive epoch milliseconds of the last published window")
	fs.StringVar(&opt.tenant, "tenant", "", "configured tenant (required when more than one)")
	fs.StringVar(&opt.source, "source", "", "configured source ID (required when more than one)")
	fs.BoolVar(&opt.dryRun, "dry-run", false, "export, verify and compare, but upload and commit nothing")
	if err := parseFlags(fs, args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 || opt.file == "" || opt.start == 0 || opt.end == 0 {
		return errors.New("backfill requires -config FILE -start MS -end MS and no positional arguments")
	}
	c, err := config.Read(opt.file)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runBackfill(ctx, c, opt, os.Stdout)
}

// runBackfill adds the samples that the source gained after publication to
// the published windows of one stream (ADR 0023). Like compact, it runs
// offline on SQLite, under the directory lock, and online on PostgreSQL,
// under the archiver lease. It prints the result even when a window failed,
// because the windows before it stay replaced.
func runBackfill(ctx context.Context, c *config.Config, opt backfillOptions, out io.Writer) error {
	if opt.tenant == "" && len(c.Tenants) == 1 {
		opt.tenant = c.Tenants[0]
	}
	if sources := c.ArchiveSources(); opt.source == "" && len(sources) == 1 {
		opt.source = sources[0].ID
	}
	if opt.tenant == "" || opt.source == "" {
		return errors.New("select one configured -tenant and -source for backfill")
	}
	db, err := openConfiguredRepository(ctx, c)
	if err != nil {
		return err
	}
	defer db.Close()
	blobs, err := c.OpenBlobs()
	if err != nil {
		return err
	}
	if closer, ok := blobs.(interface{ Close() error }); ok {
		defer closer.Close()
	}
	repo := db
	runCtx := ctx
	if pg, ok := db.(*catalog.Postgres); ok {
		lease, leaseCtx, release, err := acquireCommandLease(ctx, pg, "backfill", c.ArchiveLeaseTTL())
		if err != nil {
			return err
		}
		defer release()
		repo = pg.Fenced(lease)
		runCtx = leaseCtx
	}
	b := &archive.Backfiller{
		Store:         blobs,
		Catalog:       repo,
		Config:        c.Archive(0, 0),
		Tenant:        opt.tenant,
		SourceID:      opt.source,
		Start:         opt.start,
		End:           opt.end,
		DryRun:        opt.dryRun,
		WindowTimeout: c.ArchiveTimeout(),
	}
	res, runErr := b.Run(runCtx)
	if err := json.NewEncoder(out).Encode(res); err != nil {
		return err
	}
	return runErr
}
