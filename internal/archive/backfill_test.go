package archive

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/cold"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

// mutableSource is a Hot source whose samples a test changes between passes.
// It answers the native export and the archiver's verification queries from
// one set of samples, with whole-number values.
type mutableSource struct {
	mu     sync.Mutex
	series map[string]map[int64]int64
}

func (m *mutableSource) set(job string, ts, value int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.series[job] == nil {
		m.series[job] = map[int64]int64{}
	}
	m.series[job][ts] = value
}

// value returns the value of a sample of the source.
func (m *mutableSource) value(job string, ts int64) (int64, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.series[job][ts]
	return v, ok
}

func (m *mutableSource) remove(job string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.series, job)
}

// rows returns the samples of [start, end) by job, in time order.
func (m *mutableSource) rows(start, end int64) map[string][]sample {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := map[string][]sample{}
	for job, samples := range m.series {
		for ts, v := range samples {
			if ts >= start && ts < end {
				out[job] = append(out[job], sample{ts, float64(v)})
			}
		}
		sort.Slice(out[job], func(i, j int) bool { return out[job][i].timestamp < out[job][j].timestamp })
	}
	return out
}

func newMutableSource(t *testing.T) (*httptest.Server, *mutableSource) {
	t.Helper()
	m := &mutableSource{series: map[string]map[int64]int64{}}
	s := httptest.NewServer(m.handler())
	t.Cleanup(s.Close)
	return s, m
}

// handler serves the native export and the verification queries.
func (m *mutableSource) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if strings.HasSuffix(r.URL.Path, "/export/native") {
			start, _ := rawTimestamp([]byte(q.Get("start")))
			end, _ := rawTimestamp([]byte(q.Get("end")))
			end++
			w.Header().Set("Content-Type", "VictoriaMetrics/native")
			body := encoding.MarshalInt64(nil, start)
			body = encoding.MarshalInt64(body, end-1)
			rows := m.rows(start, end)
			for _, job := range sortedJobs(rows) {
				mn := pack.MetricName(pack.Tenant{}, map[string]string{"__name__": "x", "job": job})
				name := mn.MarshalNoAccountIDProjectID(nil)
				ts, vs := make([]int64, len(rows[job])), make([]int64, len(rows[job]))
				for i, row := range rows[job] {
					ts[i], vs[i] = row.timestamp, int64(row.value)
				}
				var block storage.Block
				block.Init(&storage.TSID{}, ts, vs, 0, 64)
				p := block.MarshalPortable(nil)
				body = encoding.MarshalUint32(body, uint32(len(name)))
				body = append(body, name...)
				body = encoding.MarshalUint32(body, uint32(len(p)))
				body = append(body, p...)
			}
			w.Write(body)
			return
		}
		end, _ := rawTimestamp([]byte(q.Get("time")))
		end++
		rows := m.rows(end-time.Hour.Milliseconds(), end)
		var result []any
		for _, job := range sortedJobs(rows) {
			metric := map[string]string{"__name__": "x", "job": job}
			switch {
			case strings.HasPrefix(q.Get("query"), "{"):
				var values []any
				for _, row := range rows[job] {
					values = append(values, []any{float64(row.timestamp) / 1000, fmt.Sprint(int64(row.value))})
				}
				result = append(result, map[string]any{"metric": metric, "values": values})
			case strings.HasPrefix(q.Get("query"), "stale_"):
				result = append(result, map[string]any{"metric": metric, "value": []any{float64(end-1) / 1000, "0"}})
			default:
				result = append(result, map[string]any{"metric": metric, "value": []any{float64(end-1) / 1000, fmt.Sprint(len(rows[job]))}})
			}
		}
		resultType := "vector"
		if strings.HasPrefix(q.Get("query"), "{") {
			resultType = "matrix"
		}
		json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": resultType, "result": result}})
	})
}

func sortedJobs(rows map[string][]sample) []string {
	jobs := make([]string, 0, len(rows))
	for job := range rows {
		jobs = append(jobs, job)
	}
	sort.Strings(jobs)
	return jobs
}

// coldRows returns the samples that the catalog's windows of [start, end)
// hold, by job, and the number of those windows.
func coldRows(t *testing.T, a *Archiver, start, end int64) (map[string][]sample, []catalog.Window) {
	t.Helper()
	ctx := context.Background()
	plan, err := a.Catalog.Select(ctx, catalog.Selection{Tenant: "7:3", SourceID: "hot-a", Start: start, End: end})
	if err != nil {
		t.Fatal(err)
	}
	tenant, _ := pack.ParseTenant("7:3")
	byKey := map[string]*compactSeriesAcc{}
	rows := 0
	for _, w := range plan.Windows {
		if err := (&Compactor{Store: a.Store}).loadSourceWindow(ctx, tenant, w, 1<<20, &rows, byKey); err != nil {
			t.Fatal(err)
		}
	}
	series, _, err := finalizeCompactedSpan(byKey)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]sample{}
	for _, s := range series {
		for _, ds := range s.Samples {
			out[s.Labels["job"]] = append(out[s.Labels["job"]], sample{ds.Timestamp, ds.Float64()})
		}
	}
	return out, plan.Windows
}

type backfillFixture struct {
	t          *testing.T
	source     *mutableSource
	archiver   *Archiver
	cfg        Config
	start, end int64
	// catalogPath is the directory of the SQLite catalog.
	catalogPath string
}

// newBackfillFixture archives two hourly windows of a source with one series.
func newBackfillFixture(t *testing.T) *backfillFixture {
	t.Helper()
	server, source := newMutableSource(t)
	cfg := baseConfig(server.URL)
	f := &backfillFixture{t: t, source: source, cfg: cfg, start: cfg.CoverageStart, end: cfg.CoverageStart + 2*time.Hour.Milliseconds()}
	for i := int64(0); i < 4; i++ {
		source.set("a", f.start+i*1800_000, i+1)
	}
	f.archiver, f.catalogPath = newSQLiteArchiver(t, cfg)
	for pass := 0; pass < 2; pass++ {
		if result, err := f.archiver.RunPass(context.Background(), testNow); err != nil || result.CommittedWindows != 1 {
			t.Fatalf("archive pass %d: %+v %v", pass, result, err)
		}
	}
	return f
}

func (f *backfillFixture) backfiller() *Backfiller {
	return &Backfiller{Store: f.archiver.Store, Catalog: f.archiver.Catalog, Config: f.cfg, Tenant: "7:3", SourceID: "hot-a", Start: f.start, End: f.end, now: func() time.Time { return testNow }}
}

func (f *backfillFixture) status() (catalog.Status, catalog.UnpublishedObjectCounts) {
	f.t.Helper()
	status, err := f.archiver.Catalog.Status(context.Background())
	if err != nil {
		f.t.Fatal(err)
	}
	counts, err := f.archiver.Catalog.(*catalog.SQLite).UnpublishedObjects(context.Background())
	if err != nil {
		f.t.Fatal(err)
	}
	return status, counts
}

func (f *backfillFixture) requireColdEqualsSource() {
	f.t.Helper()
	got, _ := coldRows(f.t, f.archiver, f.start, f.end)
	if want := f.source.rows(f.start, f.end); !reflect.DeepEqual(got, want) {
		f.t.Fatalf("Cold differs from the source:\ngot  %v\nwant %v", got, want)
	}
}

func TestBackfillAddsSamplesAndKeepsEverythingElse(t *testing.T) {
	f := newBackfillFixture(t)
	ctx := context.Background()
	f.requireColdEqualsSource()
	before, _ := f.status()

	// Nothing was written to the source: nothing is staged or committed.
	result, err := f.backfiller().Run(ctx)
	if err != nil || result.Windows != 2 || result.ReplacedWindows != 0 || result.AddedSamples != 0 {
		t.Fatalf("backfill without new samples: %+v %v", result, err)
	}
	if status, counts := f.status(); status.Generation != before.Generation || counts.Pending != 0 || counts.Retired != 0 {
		t.Fatalf("backfill without new samples changed the catalog: %+v %+v", status, counts)
	}

	// An administrator adds two samples of the stored series and a new
	// series, all in the first window.
	f.source.set("a", f.start+5, 10)
	f.source.set("a", f.start+900_000, 11)
	f.source.set("b", f.start+7, 20)

	dry := f.backfiller()
	dry.DryRun = true
	result, err = dry.Run(ctx)
	if err != nil || !result.DryRun || result.ReplacedWindows != 1 || result.AddedSamples != 3 || result.AddedSeries != 1 || result.NewPacks != 0 {
		t.Fatalf("dry run: %+v %v", result, err)
	}
	if status, counts := f.status(); status.Generation != before.Generation || counts.Pending != 0 {
		t.Fatalf("dry run changed the catalog: %+v %+v", status, counts)
	}

	result, err = f.backfiller().Run(ctx)
	if err != nil || result.Windows != 2 || result.ReplacedWindows != 1 || result.AddedSamples != 3 || result.AddedSeries != 1 || result.OldPacks != 1 || result.NewPacks != 1 || result.NewBytes == 0 {
		t.Fatalf("backfill: %+v %v", result, err)
	}
	f.requireColdEqualsSource()
	status, counts := f.status()
	if status.Generation != before.Generation+1 || !reflect.DeepEqual(status.Coverage, before.Coverage) {
		t.Fatalf("backfill changed more than one window: %+v", status)
	}
	// The superseded pack and index wait in the ledger for garbage collection.
	if counts.Pending != 0 || counts.Retired != 2 {
		t.Fatalf("ledger after backfill: %+v", counts)
	}
	if _, windows := coldRows(t, f.archiver, f.start, f.end); len(windows) != 2 || windows[0].End != f.start+time.Hour.Milliseconds() {
		t.Fatalf("backfill changed the window bounds: %+v", windows)
	} else if got := windows[0].Packs[0]; !got.Names.Recorded || !got.Names.Agree(publishedIndex(t, f.archiver.Store, got).Series) {
		t.Fatalf("names of the new pack: %+v", got.Names)
	}

	// A second run finds nothing to add.
	result, err = f.backfiller().Run(ctx)
	if err != nil || result.ReplacedWindows != 0 {
		t.Fatalf("repeated backfill: %+v %v", result, err)
	}
	if again, _ := f.status(); again.Generation != status.Generation {
		t.Fatal("repeated backfill committed")
	}
}

// The limit of rows reaches the packs that the archiver and the backfiller publish.
func TestArchiverAndBackfillerKeepTheRowLimit(t *testing.T) {
	server, source := newMutableSource(t)
	cfg := baseConfig(server.URL)
	cfg.PackLimits.MaxBlockRows = 128
	start, end := cfg.CoverageStart, cfg.CoverageStart+time.Hour.Milliseconds()
	for i := range int64(300) {
		source.set("a", start+i*1000, i)
	}
	a, _ := newSQLiteArchiver(t, cfg)
	requireBlocks := func(want ...int) {
		t.Helper()
		got, windows := coldRows(t, a, start, end)
		if !reflect.DeepEqual(got, source.rows(start, end)) || len(windows) != 1 || len(windows[0].Packs) != 1 {
			t.Fatalf("Cold differs from the source: %+v", windows)
		}
		var rows []int
		for _, block := range publishedIndex(t, a.Store, windows[0].Packs[0]).Series[0].Blocks {
			rows = append(rows, block.Rows)
		}
		if !reflect.DeepEqual(rows, want) {
			t.Fatalf("blocks of %v rows, want %v", rows, want)
		}
	}
	if result, err := a.RunPass(t.Context(), testNow); err != nil || result.NormalizedWindows != 1 {
		t.Fatalf("%+v: %v", result, err)
	}
	requireBlocks(128, 128, 44)
	source.set("a", start+500, 7)
	b := &Backfiller{Store: a.Store, Catalog: a.Catalog, Config: cfg, Tenant: "7:3", SourceID: "hot-a", Start: start, End: end, now: func() time.Time { return testNow }}
	if result, err := b.Run(t.Context()); err != nil || result.ReplacedWindows != 1 {
		t.Fatalf("%+v: %v", result, err)
	}
	requireBlocks(128, 128, 45)
}

func TestBackfillNeverRemovesOrChangesStoredSamples(t *testing.T) {
	f := newBackfillFixture(t)
	ctx := context.Background()
	stored, _ := coldRows(t, f.archiver, f.start, f.end)
	before, _ := f.status()

	// The source holds another value for a stored sample.
	f.source.set("a", f.start, 99)
	f.source.set("a", f.start+5, 10)
	result, err := f.backfiller().Run(ctx)
	if !errors.Is(err, ErrBackfillConflict) || result.ReplacedWindows != 0 {
		t.Fatalf("conflicting value: %+v %v", result, err)
	}
	if status, counts := f.status(); status.Generation != before.Generation || counts.Pending != 0 {
		t.Fatalf("refused backfill changed the catalog: %+v %+v", status, counts)
	}

	// The source lost the stored series and gained another one: Cold keeps
	// the stored samples and adds the new ones.
	f.source.remove("a")
	f.source.set("b", f.start+7, 20)
	result, err = f.backfiller().Run(ctx)
	if err != nil || result.ReplacedWindows != 1 || result.AddedSamples != 1 || result.AddedSeries != 1 {
		t.Fatalf("backfill after a removal in the source: %+v %v", result, err)
	}
	got, _ := coldRows(t, f.archiver, f.start, f.end)
	want := map[string][]sample{"a": stored["a"], "b": {{f.start + 7, 20}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Cold after backfill:\ngot  %v\nwant %v", got, want)
	}
}

func TestBackfillFailureBeforeCommitLeavesTheWindow(t *testing.T) {
	f := newBackfillFixture(t)
	ctx := context.Background()
	before, _ := f.status()
	stored, _ := coldRows(t, f.archiver, f.start, f.end)
	f.source.set("a", f.start+5, 10)

	for _, stage := range []string{"uploaded", "verified"} {
		b := f.backfiller()
		b.Config.Hook = func(s string) error {
			if s == stage {
				return errors.New("injected failure")
			}
			return nil
		}
		if _, err := b.Run(ctx); err == nil {
			t.Fatalf("%s: expected the injected failure", stage)
		}
		status, counts := f.status()
		if status.Generation != before.Generation || counts.Pending == 0 || counts.Retired != 0 {
			t.Fatalf("%s: failed backfill changed the catalog: %+v %+v", stage, status, counts)
		}
		if got, _ := coldRows(t, f.archiver, f.start, f.end); !reflect.DeepEqual(got, stored) {
			t.Fatalf("%s: failed backfill changed Cold", stage)
		}
	}
	// A retry uses fresh keys; the failed attempts' objects stay recorded as
	// pending orphans.
	_, orphans := f.status()
	if result, err := f.backfiller().Run(ctx); err != nil || result.ReplacedWindows != 1 {
		t.Fatalf("retry: %+v %v", result, err)
	}
	f.requireColdEqualsSource()
	if _, counts := f.status(); counts.Pending != orphans.Pending || counts.Retired != 2 {
		t.Fatalf("ledger after retry: %+v", counts)
	}
}

func TestBackfillRangeAndRetentionChecks(t *testing.T) {
	f := newBackfillFixture(t)
	ctx := context.Background()
	hour := time.Hour.Milliseconds()
	f.source.set("a", f.start+5, 10)
	tests := map[string]struct {
		mutate func(*Backfiller)
		reason string
	}{
		"unaligned":        {func(b *Backfiller) { b.Start++ }, "whole windows"},
		"empty":            {func(b *Backfiller) { b.End = b.Start }, "whole windows"},
		"before coverage":  {func(b *Backfiller) { b.Start -= hour }, "outside the published range"},
		"after coverage":   {func(b *Backfiller) { b.End += hour }, "outside the published range"},
		"unknown tenant":   {func(b *Backfiller) { b.Tenant = "9:9" }, "configured tenant and source"},
		"unknown source":   {func(b *Backfiller) { b.SourceID = "hot-z" }, "configured tenant and source"},
		"expired from Hot": {func(b *Backfiller) { b.now = func() time.Time { return testNow.Add(30 * time.Hour) } }, "retention"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			b := f.backfiller()
			tc.mutate(b)
			result, err := b.Run(ctx)
			if err == nil || result.ReplacedWindows != 0 || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("expected a refusal with %q: %+v %v", tc.reason, result, err)
			}
		})
	}
	if got, _ := coldRows(t, f.archiver, f.start, f.end); len(got["a"]) != 4 {
		t.Fatalf("refused backfills changed Cold: %v", got)
	}
}

func TestBackfillReplacesAWholeCompactedSpan(t *testing.T) {
	f := newBackfillFixture(t)
	ctx := context.Background()
	hour := time.Hour.Milliseconds()
	comp := &Compactor{Store: f.archiver.Store, Catalog: f.archiver.Catalog, TargetWindow: 2 * time.Hour}
	if res, err := comp.RunPass(ctx); err != nil || res.Spans != 1 {
		t.Fatalf("compaction: %+v %v", res, err)
	}
	f.source.set("a", f.start+5, 10)
	f.source.set("b", f.start+hour+7, 20)

	// A range that cuts the span is refused with the span's bounds.
	half := f.backfiller()
	half.End = f.start + hour
	if _, err := half.Run(ctx); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("[%d,%d)", f.start, f.end)) {
		t.Fatalf("partial span: %v", err)
	}

	// The whole span is exported one base window at a time and stays one span.
	result, err := f.backfiller().Run(ctx)
	if err != nil || result.Windows != 1 || result.ReplacedWindows != 1 || result.AddedSamples != 2 || result.AddedSeries != 1 {
		t.Fatalf("span backfill: %+v %v", result, err)
	}
	f.requireColdEqualsSource()
	if _, windows := coldRows(t, f.archiver, f.start, f.end); len(windows) != 1 || windows[0].Start != f.start || windows[0].End != f.end {
		t.Fatalf("span bounds changed: %+v", windows)
	}
}

func TestBackfillSampleLimit(t *testing.T) {
	f := newBackfillFixture(t)
	f.source.set("a", f.start+5, 10)
	b := f.backfiller()
	b.MaxSamples = 3
	if _, err := b.Run(context.Background()); err == nil || !strings.Contains(err.Error(), "sample limit") {
		t.Fatalf("sample limit: %v", err)
	}
}

// A second row of a stored timestamp that the deduplicator of the catalog
// contract drops (a smaller value) is not served by the source after
// deduplication. It is not a conflict, and it never changes the stored value.
func TestBackfillIgnoresARowThatTheDeduplicatorDrops(t *testing.T) {
	upstream, source := newMutableSource(t)
	var lower atomic.Bool
	var lowerTS atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		resp, err := http.Get(upstream.URL + r.URL.Path + "?" + r.URL.RawQuery)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if strings.HasSuffix(r.URL.Path, "/export/native") && lower.Load() {
			q := r.URL.Query()
			start, _ := rawTimestamp([]byte(q.Get("start")))
			end, _ := rawTimestamp([]byte(q.Get("end")))
			if ts := lowerTS.Load(); ts >= start && ts <= end {
				mn := pack.MetricName(pack.Tenant{}, map[string]string{"__name__": "x", "job": "a"})
				name := mn.MarshalNoAccountIDProjectID(nil)
				var block storage.Block
				block.Init(&storage.TSID{}, []int64{ts}, []int64{0}, 0, 64)
				payload := block.MarshalPortable(nil)
				body = encoding.MarshalUint32(body, uint32(len(name)))
				body = append(body, name...)
				body = encoding.MarshalUint32(body, uint32(len(payload)))
				body = append(body, payload...)
			}
		}
		w.Header().Set("Content-Type", resp.Header.Get("Content-Type"))
		_, _ = w.Write(body)
	}))
	t.Cleanup(proxy.Close)
	cfg := baseConfig(proxy.URL)
	f := &backfillFixture{t: t, source: source, cfg: cfg, start: cfg.CoverageStart, end: cfg.CoverageStart + 2*time.Hour.Milliseconds()}
	for i := int64(0); i < 4; i++ {
		source.set("a", f.start+i*1800_000, i+1)
	}
	f.archiver, _ = newSQLiteArchiver(t, cfg)
	for pass := 0; pass < 2; pass++ {
		if result, err := f.archiver.RunPass(context.Background(), testNow); err != nil || result.CommittedWindows != 1 {
			t.Fatalf("archive pass %d: %+v %v", pass, result, err)
		}
	}
	// The source now holds the rows (start, 1) and (start, 0).
	lowerTS.Store(f.start)
	lower.Store(true)
	if result, err := f.backfiller().Run(context.Background()); err != nil || result.ReplacedWindows != 0 || result.AddedSamples != 0 {
		t.Fatalf("a dropped row alone: %+v %v", result, err)
	}
	// With a new sample in the same window the window is replaced, and the
	// stored value of the shared timestamp stays.
	source.set("a", f.start+5, 9)
	if result, err := f.backfiller().Run(context.Background()); err != nil || result.ReplacedWindows != 1 || result.AddedSamples != 1 {
		t.Fatalf("a dropped row next to a new sample: %+v %v", result, err)
	}
	f.requireColdEqualsSource()
}

func TestCheckStoredKept(t *testing.T) {
	stored := map[string]*compactSeriesAcc{"k": {samples: []pack.DecimalSample{{Timestamp: 10, Value: 1}, {Timestamp: 20, Value: 2}}}}
	kept := map[string][]sample{"k": {{timestamp: 5, value: 7}, {timestamp: 10, value: 1}, {timestamp: 20, value: 2}}}
	if err := checkStoredKept(stored, kept); err != nil {
		t.Fatal(err)
	}
	for name, readBack := range map[string]map[string][]sample{
		"lost sample":   {"k": {{timestamp: 10, value: 1}}},
		"changed value": {"k": {{timestamp: 10, value: 1}, {timestamp: 20, value: 3}}},
		"lost series":   {},
	} {
		if err := checkStoredKept(stored, readBack); err == nil {
			t.Fatalf("%s: expected an error", name)
		}
	}
}

// A backfill supersedes objects through the same ledger as a compaction, so a
// backup taken before it also becomes unusable for the replaced window once
// garbage collection deletes them. The window that the backfill left alone
// stays readable (docs/adr/0038-backups-and-superseded-objects.md).
func TestBackfillInvalidatesOlderBackupAfterCollection(t *testing.T) {
	ctx := context.Background()
	f := newBackfillFixture(t)
	db := f.archiver.Catalog.(*catalog.SQLite)
	root := t.TempDir()
	middle := f.start + time.Hour.Milliseconds()

	// read returns the samples that the reader finds in [start, end).
	read := func(repo *catalog.SQLite, start, end int64) (map[string][]sample, error) {
		status, err := repo.Status(ctx)
		if err != nil {
			return nil, err
		}
		reader := &cold.Reader{
			Store: f.archiver.Store, Repository: repo, BlobLocator: status.Blob,
			Tenants: map[string]bool{"7:3": true}, Sources: []string{"hot-a"},
			SourceFingerprints: map[string]string{"hot-a": status.Contract.Sources[0].Fingerprint},
			CoverageStart:      f.start, DedupMS: status.Contract.DedupMS, LatenessMS: status.Contract.LatenessMS,
			Age: f.cfg.Age, Window: f.cfg.Window,
		}
		blocks, err := reader.Search(ctx, &storage.SearchQuery{AccountID: 7, ProjectID: 3, MinTimestamp: start, MaxTimestamp: end - 1})
		if err != nil {
			return nil, err
		}
		out := map[string][]sample{}
		for i := range blocks {
			var name storage.MetricName
			if err := name.Unmarshal(blocks[i].MetricName); err != nil {
				return nil, err
			}
			if err := blocks[i].Block.UnmarshalData(); err != nil {
				return nil, err
			}
			job := string(name.GetTagValue("job"))
			ts, vs := blocks[i].Block.AppendRowsWithTimeRangeFilter(nil, nil, storage.TimeRange{MinTimestamp: start, MaxTimestamp: end - 1})
			for j := range ts {
				out[job] = append(out[job], sample{ts[j], vs[j]})
			}
		}
		return out, nil
	}
	requireRows := func(step string, repo *catalog.SQLite, start int64, want map[string][]sample) {
		t.Helper()
		if got, err := read(repo, start, f.end); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %v, want %v, error %v", step, got, want, err)
		}
	}
	restore := func(dir, id string) *catalog.SQLite {
		t.Helper()
		restored, err := catalog.RestoreSQLite(ctx, dir, filepath.Join(root, id), id)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { restored.Close() })
		return restored
	}

	before, after := filepath.Join(root, "backup-before"), filepath.Join(root, "backup-after")
	if err := db.Backup(ctx, before); err != nil {
		t.Fatal(err)
	}
	original := f.source.rows(f.start, f.end)
	requireRows("restore before the backfill", restore(before, "restored-before-backfill"), f.start, original)

	f.source.set("a", f.start+5, 10)
	if result, err := f.backfiller().Run(ctx); err != nil || result.ReplacedWindows != 1 {
		t.Fatalf("backfill: %+v %v", result, err)
	}
	if err := db.Backup(ctx, after); err != nil {
		t.Fatal(err)
	}

	ledger, err := sql.Open("sqlite3", "file:"+filepath.Join(f.catalogPath, catalog.SQLiteFile))
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.Close()
	if _, err := ledger.ExecContext(ctx, `UPDATE pending_objects SET created_ms=created_ms-?`, (25 * time.Hour).Milliseconds()); err != nil {
		t.Fatal(err)
	}
	collector := &Collector{Store: f.archiver.Store.(objectstore.Deleter), Catalog: db, MinAge: 24 * time.Hour}
	if result, err := collector.RunPass(ctx); err != nil || result.Deleted != 2 {
		t.Fatalf("collection: %+v %v", result, err)
	}

	backfilled := f.source.rows(f.start, f.end)
	requireRows("live catalog after the collection", db, f.start, backfilled)
	requireRows("newer backup after the collection", restore(after, "restored-newer"), f.start, backfilled)
	stale := restore(before, "restored-stale")
	requireRows("window without a backfill", stale, middle, f.source.rows(middle, f.end))
	if got, err := read(stale, f.start, f.end); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("older backup after the collection: got %v, error %v, want %v", got, err, objectstore.ErrNotFound)
	}
}
