package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/pack"
)

// compactionStats counts window compaction passes of this process.
type compactionStats struct {
	enabled                                                   atomic.Bool
	passes, failures, spans, replacedWindows, oldPacks, newPk atomic.Uint64
	lastSuccess                                               atomic.Int64
	targetWindow                                              atomic.Int64
}

func (s *compactionStats) write(w io.Writer) {
	enabled := 0
	if s.enabled.Load() {
		enabled = 1
	}
	fmt.Fprintf(w, "vmtier_compaction_enabled %d\nvmtier_compaction_passes_total %d\nvmtier_compaction_failed_passes_total %d\nvmtier_compaction_spans_total %d\nvmtier_compaction_replaced_windows_total %d\nvmtier_compaction_old_packs_total %d\nvmtier_compaction_new_packs_total %d\nvmtier_compaction_last_success_timestamp_seconds %d\nvmtier_compaction_window_seconds %.3f\n",
		enabled, s.passes.Load(), s.failures.Load(), s.spans.Load(), s.replacedWindows.Load(), s.oldPacks.Load(), s.newPk.Load(), s.lastSuccess.Load(), time.Duration(s.targetWindow.Load()).Seconds())
}

type compactionPassRunner interface {
	RunPass(context.Context) (archive.CompactResult, error)
}

// compactingWorker runs bounded window compaction between archive passes, at
// most once per interval (or immediately after the next pass while a backlog
// remains). It runs in the archive worker's goroutine, so with PostgreSQL only
// the archiver lease holder compacts.
type compactingWorker struct {
	nextWorker archivePassRunner
	compactor  compactionPassRunner
	interval   time.Duration
	next       time.Time
	stats      *compactionStats
}

func (w *compactingWorker) RunPass(ctx context.Context, now time.Time) (*archive.Result, error) {
	result, err := w.nextWorker.RunPass(ctx, now)
	if ctx.Err() != nil || errors.Is(err, catalog.ErrLeaseLost) || time.Now().Before(w.next) {
		return result, err
	}
	compacted, compErr := w.compactor.RunPass(ctx)
	w.next = time.Now().Add(w.interval)
	if compacted.More && compErr == nil {
		w.next = time.Now()
	}
	w.stats.passes.Add(1)
	w.stats.spans.Add(uint64(compacted.Spans))
	w.stats.replacedWindows.Add(uint64(compacted.ReplacedWindows))
	w.stats.oldPacks.Add(uint64(compacted.OldPacks))
	w.stats.newPk.Add(uint64(compacted.NewPacks))
	if compErr != nil {
		if ctx.Err() == nil {
			w.stats.failures.Add(1)
			slog.Error("window compaction failed", "spans", compacted.Spans, "replaced_windows", compacted.ReplacedWindows, "error", compErr)
		}
		if errors.Is(compErr, catalog.ErrLeaseLost) && err == nil {
			return result, compErr
		}
	} else {
		w.stats.lastSuccess.Store(time.Now().Unix())
		if compacted.Spans > 0 {
			slog.Info("window compaction committed spans", "spans", compacted.Spans, "replaced_windows", compacted.ReplacedWindows, "old_packs", compacted.OldPacks, "new_packs", compacted.NewPacks)
		}
	}
	return result, err
}

func runCompactCommand(args []string) error {
	fs := flag.NewFlagSet("compact", flag.ContinueOnError)
	file := fs.String("config", "", "SQLite or PostgreSQL service configuration")
	targetStr := fs.String("window", "", "target compacted window width (defaults to service.compaction_window)")
	minAgeStr := fs.String("min-age", "", "minimum age past window end (defaults to service.compaction_min_age)")
	maxSpans := fs.Int("max-spans", 4, "maximum compacted spans per pass (1..1024)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 || *file == "" {
		return errors.New("compact requires -config FILE and no positional arguments")
	}
	if *maxSpans < 1 || *maxSpans > 1024 {
		return errors.New("max-spans must be in [1,1024]")
	}
	c, err := config.Read(*file)
	if err != nil {
		return err
	}
	_, cfgTarget, cfgMinAge := c.Compaction()
	target := cfgTarget
	if *targetStr != "" {
		if target, err = time.ParseDuration(*targetStr); err != nil {
			return fmt.Errorf("invalid -window: %w", err)
		}
	}
	if target <= 0 {
		return errors.New("compact requires -window or service.compaction_window")
	}
	minAge := cfgMinAge
	if *minAgeStr != "" {
		if minAge, err = time.ParseDuration(*minAgeStr); err != nil {
			return fmt.Errorf("invalid -min-age: %w", err)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runCompact(ctx, c, target, minAge, *maxSpans, os.Stdout)
}

func runCompact(ctx context.Context, c *config.Config, target, minAge time.Duration, maxSpans int, out io.Writer) error {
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
	if pg, ok := db.(*catalog.Postgres); ok {
		lease, cancelRenew, release, err := acquireCommandLease(ctx, pg, c.ArchiveLeaseTTL())
		if err != nil {
			return err
		}
		defer release()
		defer cancelRenew()
		repo = pg.Fenced(lease)
	}
	comp := &archive.Compactor{
		Store:        blobs,
		Catalog:      repo,
		TargetWindow: target,
		MinAge:       minAge,
		MaxSpans:     maxSpans,
		PackLimits:   pack.Limits{MaxBlocks: c.MaxPackBlocks},
		SpanTimeout:  c.ArchiveTimeout(),
	}
	res, err := comp.RunPass(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(res)
}

func acquireCommandLease(ctx context.Context, pg *catalog.Postgres, ttl time.Duration) (catalog.Lease, context.CancelFunc, func(), error) {
	owner := "vmtier-compact-" + rand.Text()
	lease, err := pg.AcquireLease(ctx, owner, ttl)
	if err != nil {
		return catalog.Lease{}, nil, nil, err
	}
	renewCtx, cancelRenew := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(ttl / 3)
		defer ticker.Stop()
		cur := lease
		for {
			select {
			case <-renewCtx.Done():
				return
			case <-ticker.C:
				next, err := pg.RenewLease(renewCtx, cur, ttl)
				if err != nil {
					return
				}
				cur = next
			}
		}
	}()
	release := func() {
		cancelRenew()
		<-done
		relCtx, stop := context.WithTimeout(context.Background(), min(ttl/3, 5*time.Second))
		defer stop()
		_ = pg.ReleaseLease(relCtx, lease)
	}
	return lease, cancelRenew, release, nil
}
