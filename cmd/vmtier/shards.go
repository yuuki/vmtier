package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"time"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/config"
)

type shardsOptions struct {
	file, source, date string
	maxSeries          int64
	replicas           int64
}

func runShardsCommand(args []string) error {
	fs := flag.NewFlagSet("shards", flag.ContinueOnError)
	var opt shardsOptions
	fs.StringVar(&opt.file, "config", "", "candidate SQLite or PostgreSQL service configuration (catalog need not exist)")
	fs.StringVar(&opt.source, "source", "", "configured source ID, not that of a shard (required when more than one)")
	fs.StringVar(&opt.date, "date", "", "UTC day to measure, as YYYY-MM-DD (default yesterday)")
	fs.Int64Var(&opt.maxSeries, "max-series", archive.DefaultShardSeries, "most series of one tenant in a shard")
	fs.Int64Var(&opt.replicas, "replication-factor", 1, "number of storage nodes that hold each series (-replicationFactor of vminsert)")
	if err := parseFlags(fs, args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 || opt.file == "" {
		return errors.New("shards requires -config FILE and no positional arguments")
	}
	c, err := config.Read(opt.file)
	if err != nil {
		return err
	}
	ctx, stop := signalContext()
	defer stop()
	return runShards(ctx, c, opt, time.Now(), os.Stdout)
}

// runShards proposes a tree of shards for a source, or measures the configured
// one (ADR 0039). It reads only the source. It prints the report also when it
// fails.
func runShards(ctx context.Context, c *config.Config, opt shardsOptions, now time.Time, out io.Writer) error {
	id := c.SelectWholeSource(opt.source)
	i := slices.IndexFunc(c.Sources, func(s config.Source) bool { return s.ID == id })
	if i < 0 {
		return errors.New("select one configured -source for shards; the ID of a shard is not one")
	}
	day := now.UTC().Truncate(24*time.Hour).AddDate(0, 0, -1)
	if opt.date != "" {
		var err error
		if day, err = time.Parse(time.DateOnly, opt.date); err != nil {
			return fmt.Errorf("-date: %w", err)
		}
	}
	survey := &archive.ShardSurvey{
		Config: c.Archive(0, 0), SourceID: id, URL: c.Sources[i].URL, Tree: c.Sources[i].Shards,
		Day: day, MaxSeries: opt.maxSeries, Replicas: opt.replicas,
	}
	report, runErr := survey.Run(ctx, now)
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		return err
	}
	return runErr
}
