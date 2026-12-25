package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"os"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/config"
)

type auditOptions struct {
	file, tenant, source string
	start, end           int64
}

func runAuditCommand(args []string) error {
	fs := flag.NewFlagSet("audit", flag.ContinueOnError)
	var opt auditOptions
	fs.StringVar(&opt.file, "config", "", "SQLite or PostgreSQL service configuration")
	fs.Int64Var(&opt.start, "start", 0, "inclusive epoch milliseconds of the first published window")
	fs.Int64Var(&opt.end, "end", 0, "exclusive epoch milliseconds of the last published window")
	fs.StringVar(&opt.tenant, "tenant", "", "configured tenant (required when more than one)")
	fs.StringVar(&opt.source, "source", "", "configured source ID (required when more than one)")
	if err := parseFlags(fs, args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 || opt.file == "" || opt.start <= 0 || opt.end <= opt.start {
		return errors.New("audit requires -config FILE -start MS -end MS and no positional arguments")
	}
	c, err := config.Read(opt.file)
	if err != nil {
		return err
	}
	ctx, stop := signalContext()
	defer stop()
	return runAudit(ctx, c, opt, os.Stdout)
}

// runAudit compares the series of the published windows of one stream with the
// source (ADR 0039). It only reads: like verify it runs offline on SQLite,
// under the directory lock, and online on PostgreSQL. It prints the report also
// when it fails.
func runAudit(ctx context.Context, c *config.Config, opt auditOptions, out io.Writer) error {
	if opt.tenant == "" && len(c.Tenants) == 1 {
		opt.tenant = c.Tenants[0]
	}
	if sources := c.ArchiveSources(); opt.source == "" && len(sources) == 1 {
		opt.source = sources[0].ID
	}
	if opt.tenant == "" || opt.source == "" {
		return errors.New("select one configured -tenant and -source for audit")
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
	a := &archive.Auditor{
		Store: blobs, Catalog: db, Config: c.Archive(opt.start, opt.end),
		Tenant: opt.tenant, SourceID: opt.source, Start: opt.start, End: opt.end,
	}
	result, runErr := a.Run(ctx)
	if err := json.NewEncoder(out).Encode(result); err != nil {
		return err
	}
	return runErr
}
