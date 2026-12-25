package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/config"
)

func runPreflightCommand(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return preflightCommand(ctx, args, os.Stdout, time.Now())
}

type preflightOptions struct {
	file, tenant, source string
	start, end           int64
}

func parsePreflightOptions(args []string) (preflightOptions, error) {
	fs := flag.NewFlagSet("preflight", flag.ContinueOnError)
	var opt preflightOptions
	fs.StringVar(&opt.file, "config", "", "candidate SQLite or PostgreSQL service configuration (catalog need not exist)")
	fs.Int64Var(&opt.start, "start", 0, "inclusive epoch milliseconds of one representative complete window")
	fs.Int64Var(&opt.end, "end", 0, "exclusive epoch milliseconds")
	fs.StringVar(&opt.tenant, "tenant", "", "configured tenant (required when more than one)")
	fs.StringVar(&opt.source, "source", "", "configured source ID (required when more than one)")
	if err := parseFlags(fs, args[1:]); err != nil {
		return opt, err
	}
	if fs.NArg() != 0 || opt.file == "" || opt.start == 0 || opt.end == 0 {
		return opt, errors.New("preflight requires -config FILE -start MS -end MS and no positional arguments")
	}
	return opt, nil
}

func preflightStreamConfig(c *config.Config, opt preflightOptions) (archive.Config, error) {
	cfg := c.Archive(opt.start, opt.end)
	if opt.tenant == "" && len(c.Tenants) == 1 {
		opt.tenant = c.Tenants[0]
	}
	var err error
	if opt.source, err = c.SelectSource(opt.source); err != nil {
		return archive.Config{}, err
	}
	cfg.Tenants, cfg.Sources, cfg.ShardedSources = nil, nil, nil
	for _, candidate := range c.Tenants {
		if candidate == opt.tenant {
			cfg.Tenants = []string{candidate}
		}
	}
	for _, candidate := range c.ArchiveSources() {
		if candidate.ID == opt.source {
			cfg.Sources = []archive.Source{candidate}
		}
	}
	if len(cfg.Tenants) != 1 || len(cfg.Sources) != 1 {
		return archive.Config{}, errors.New("select exactly one configured -tenant and -source for preflight")
	}
	return cfg, nil
}

func preflightCommand(ctx context.Context, args []string, output io.Writer, now time.Time) error {
	opt, err := parsePreflightOptions(args)
	if err != nil {
		return err
	}
	c, err := config.Read(opt.file)
	if err != nil {
		return err
	}
	if c.Catalog.Type != "sqlite" && c.Catalog.Type != "postgres" {
		return errors.New("preflight sizes the rotating-pack pipeline; use a candidate SQLite or PostgreSQL configuration")
	}
	if err := c.ValidateArchiveRange(opt.start, opt.end); err != nil {
		return err
	}
	cfg, err := preflightStreamConfig(c, opt)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.ArchiveTimeout())
	defer cancel()
	result, runErr := archive.Preflight(ctx, cfg, now)
	// Partial observations are useful diagnostics, but never a successful estimate.
	if err := json.NewEncoder(output).Encode(result); err != nil {
		return err
	}
	if runErr != nil && (strings.Contains(runErr.Error(), "limit") || strings.Contains(runErr.Error(), "bounds")) {
		return fmt.Errorf("preflight failed: %w; choose a smaller window only before catalog initialization; an existing catalog window is immutable and requires migration to a new catalog", runErr)
	}
	return runErr
}
