package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/pack"
)

type stubCompactionRunner struct {
	results []archive.CompactResult
	errs    []error
	calls   int
}

func (s *stubCompactionRunner) RunPass(context.Context) (archive.CompactResult, error) {
	i := s.calls
	s.calls++
	var res archive.CompactResult
	var err error
	if i < len(s.results) {
		res = s.results[i]
	}
	if i < len(s.errs) {
		err = s.errs[i]
	}
	return res, err
}

type stubArchiveRunner struct {
	calls     int
	committed int
	err       error
}

func (s *stubArchiveRunner) RunPass(context.Context, time.Time) (*archive.Result, error) {
	s.calls++
	return &archive.Result{CommittedWindows: s.committed}, s.err
}

func TestCompactingWorkerIntervalBacklogAndMetrics(t *testing.T) {
	ctx := context.Background()
	var stats compactionStats
	stats.enabled.Store(true)
	stats.targetWindow.Store(int64(24 * time.Hour))

	arch := &stubArchiveRunner{}
	comp := &stubCompactionRunner{
		results: []archive.CompactResult{
			{Spans: 2, ReplacedWindows: 48, OldPacks: 48, NewPacks: 2, More: true},
			{Spans: 1, ReplacedWindows: 24, OldPacks: 24, NewPacks: 1, More: false},
		},
	}
	w := &compactingWorker{nextWorker: arch, compactor: comp, interval: time.Hour, stats: &stats}

	// Pass 1 returns More=true, so pass 2 runs immediately without waiting an hour.
	if _, err := w.RunPass(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := w.RunPass(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	// Pass 2 returned More=false, so pass 3 skips compaction until interval elapses.
	if _, err := w.RunPass(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	if comp.calls != 2 || arch.calls != 3 {
		t.Fatalf("calls: comp=%d arch=%d, want 2 and 3", comp.calls, arch.calls)
	}

	var buf bytes.Buffer
	stats.write(&buf)
	out := buf.String()
	for _, want := range []string{
		"vmtier_compaction_enabled 1",
		"vmtier_compaction_passes_total 2",
		"vmtier_compaction_failed_passes_total 0",
		"vmtier_compaction_spans_total 3",
		"vmtier_compaction_replaced_windows_total 72",
		"vmtier_compaction_old_packs_total 72",
		"vmtier_compaction_new_packs_total 3",
		"vmtier_compaction_window_seconds 86400.000",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics missing %q:\n%s", want, out)
		}
	}

	// Lease loss in compaction propagates back even when archiving returned a
	// non-lease error, so leadership drains immediately.
	wLost := &compactingWorker{
		nextWorker: &stubArchiveRunner{err: errors.New("transient source 503")},
		compactor:  &stubCompactionRunner{errs: []error{catalog.ErrLeaseLost}},
		interval:   time.Hour,
		stats:      &stats,
	}
	if _, err := wLost.RunPass(ctx, time.Now()); !errors.Is(err, catalog.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost propagation over archive error, got %v", err)
	}

	// Compaction is deferred while archiving is actively catching up.
	compCatchup := &stubCompactionRunner{}
	wCatchup := &compactingWorker{
		nextWorker: &stubArchiveRunner{committed: 1},
		compactor:  compCatchup,
		interval:   time.Hour,
		stats:      &stats,
	}
	if _, err := wCatchup.RunPass(ctx, time.Now()); err != nil {
		t.Fatal(err)
	}
	if compCatchup.calls != 0 {
		t.Fatalf("compaction ran during archive catch-up: calls=%d", compCatchup.calls)
	}
}

// A pass that failed waits for the interval even while a backlog remains, so
// that a span that fails every time cannot make compaction run without a
// pause. The error counts although other spans of the pass were compacted.
func TestCompactingWorkerWaitsAfterFailureWithBacklog(t *testing.T) {
	ctx := context.Background()
	var stats compactionStats
	failed := errors.Join(errors.New("broken span"), errors.New("another"))
	comp := &stubCompactionRunner{
		results: []archive.CompactResult{{Spans: 1, More: true}, {More: true}, {More: true}},
		errs:    []error{failed, failed, failed},
	}
	w := &compactingWorker{nextWorker: &stubArchiveRunner{}, compactor: comp, interval: time.Hour, stats: &stats}
	for i := range 3 {
		before := time.Now()
		if _, err := w.RunPass(ctx, before); err != nil {
			t.Fatal(err)
		}
		if w.next.Before(before.Add(time.Hour)) {
			t.Fatalf("pass %d: the next one is due at %s, less than an interval later", i, w.next)
		}
		// Without the interval, a second pass does nothing.
		if _, err := w.RunPass(ctx, time.Now()); err != nil {
			t.Fatal(err)
		}
		if comp.calls != i+1 || stats.failures.Load() != uint64(i+1) || stats.lastSuccess.Load() != 0 {
			t.Fatalf("pass %d: calls=%d failures=%d last success=%d", i, comp.calls, stats.failures.Load(), stats.lastSuccess.Load())
		}
		w.next = time.Time{} // The interval elapses.
	}
	if stats.spans.Load() != 1 {
		t.Fatalf("spans=%d, want the one of the failed pass", stats.spans.Load())
	}

	// A lease loss that is joined with other errors still ends the leadership.
	comp = &stubCompactionRunner{errs: []error{errors.Join(errors.New("broken span"), catalog.ErrLeaseLost)}}
	w = &compactingWorker{nextWorker: &stubArchiveRunner{}, compactor: comp, interval: time.Hour, stats: &stats}
	if _, err := w.RunPass(ctx, time.Now()); !errors.Is(err, catalog.ErrLeaseLost) {
		t.Fatalf("err=%v, want the lost lease", err)
	}
}

// The service and the command build compactors that write packs as the archiver does.
func TestCompactorsUseTheConfiguredPacks(t *testing.T) {
	c := &config.Config{MaxPackBlocks: 7, MaxBlockRows: 1024, ArchiveIndexEncoding: "json"}
	got := newCompactor(c, nil, nil)
	if want := (pack.Limits{MaxBlocks: 7, MaxBlockRows: 1024}); got.PackLimits != want || got.IndexEncoding != pack.IndexEncodingJSON {
		t.Fatalf("%+v, index encoding %v", got.PackLimits, got.IndexEncoding)
	}
}

func TestRunCompactCLIOnSQLiteEmptyWindows(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	hourMS := int64(time.Hour / time.Millisecond)
	origin := (1700000000000 / hourMS) * hourMS
	cfg := &config.Config{
		Store: config.Store{Type: "local", Path: filepath.Join(root, "blobs")},
		Catalog: config.Catalog{
			Type: "sqlite",
			Path: filepath.Join(root, "catalog"),
			ID:   "cli-compact",
		},
		Service: config.Service{
			OrphanGCInterval:   "10m",
			OrphanGCMinAge:     "1h",
			CompactionInterval: "1h",
			CompactionWindow:   "4h",
		},
		Tenants:          []string{"1:0"},
		Sources:          []config.Source{{ID: "hot", URL: "http://127.0.0.1:8481"}},
		ArchiveAge:       "2h",
		HotRetention:     "24h",
		Lateness:         "1h",
		SafetyMargin:     "2h",
		Window:           "1h",
		LatenessEnforced: true,
		CoverageStart:    origin,
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	blobLoc, err := cfg.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreateSQLite(ctx, cfg.Catalog.Path, cfg.Catalog.ID, cfg.ArchiveContract(), blobLoc)
	if err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < 4; i++ {
		if _, err := db.PublishWindow(ctx, uint64(i), catalog.Publication{
			Tenant: "1:0", SourceID: "hot", Start: origin + i*hourMS, End: origin + (i+1)*hourMS,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	var buf bytes.Buffer
	if err := runCompact(ctx, cfg, 4*time.Hour, 0, 4, &buf); err != nil {
		t.Fatal(err)
	}
	var res archive.CompactResult
	if err := json.Unmarshal(buf.Bytes(), &res); err != nil {
		t.Fatal(err)
	}
	if res.Spans != 1 || res.ReplacedWindows != 4 {
		t.Fatalf("unexpected CLI compact result: %+v", res)
	}
}
