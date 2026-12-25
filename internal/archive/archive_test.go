package archive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

var testNow = time.UnixMilli(1000800000)

func baseConfig(endpoint string) Config {
	return Config{Tenants: []string{"7:3"}, Sources: []Source{{ID: "hot-a", URL: endpoint}}, CoverageStart: testNow.Add(-3 * time.Hour).UnixMilli(), StartMS: testNow.Add(-3 * time.Hour).UnixMilli(), EndMS: testNow.Add(-2 * time.Hour).UnixMilli(), Age: time.Hour, Retention: 24 * time.Hour, Lateness: time.Minute, SafetyMargin: time.Hour, Window: time.Hour, LatenessEnforced: true}
}
func nativeFixture(start, end int64, samples bool) []byte {
	b := encoding.MarshalInt64(nil, start)
	b = encoding.MarshalInt64(b, end-1)
	if !samples {
		return b
	}
	return appendFixtureRecord(b, start, end, "test")
}

// appendFixtureRecord appends the fixture block of series x{job=job}: five
// physical rows, of which one repeats a timestamp and one lies at the
// exclusive window end, so that three samples remain.
func appendFixtureRecord(b []byte, start, end int64, job string) []byte {
	mn := pack.MetricName(pack.Tenant{}, map[string]string{"__name__": "x", "job": job})
	name := mn.MarshalNoAccountIDProjectID(nil)
	var block storage.Block
	block.Init(&storage.TSID{}, []int64{start, start + 10, start + 10, end - 1, end}, []int64{1, 2, 3, 4, 5}, 0, 64)
	p := block.MarshalPortable(nil)
	b = encoding.MarshalUint32(b, uint32(len(name)))
	b = append(b, name...)
	b = encoding.MarshalUint32(b, uint32(len(p)))
	return append(b, p...)
}

// packForm is a stored form of a window together with a source mode whose
// fixture window fills three packs in that form when a pack holds one block.
type packForm struct {
	name          string
	normalization Normalization
	// sourceMode is "multiseries", three series of one block each, for the
	// normalized form, which merges the blocks of one series; and
	// "multipack", one series exported three times, for the physical form.
	sourceMode string
	samples    uint64
}

var packForms = []packForm{
	{"normalized", NormalizeLossless, "multiseries", 9},
	{"physical", NormalizeOff, "multipack", 3},
}

// threePackConfig returns the configuration of a fixture window that fills
// three packs in the given form.
func (f packForm) threePackConfig(endpoint string) Config {
	cfg := baseConfig(endpoint)
	cfg.PackLimits.MaxBlocks = 1
	cfg.Normalization = f.normalization
	return cfg
}
func sourceServer(t *testing.T, cfg Config, mode string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	calls := new(atomic.Int32)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if !strings.HasPrefix(r.URL.Path, "/select/7:3/prometheus/api/v1/") {
			t.Errorf("wrong tenant path %q", r.URL.Path)
		}
		if r.URL.Query().Get("deny_partial_response") != "1" {
			t.Error("partial response guard missing")
		}
		if strings.HasSuffix(r.URL.Path, "/export/native") {
			w.Header().Set("Content-Type", "VictoriaMetrics/native")
			b := nativeFixture(cfg.StartMS, cfg.EndMS, mode != "empty")
			if mode == "truncated" {
				b = b[:len(b)-1]
			}
			if mode == "record-boundary" {
				b = b[:16]
			}
			w.Write(b)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/query") {
			if r.URL.Query().Get("time") != seconds(cfg.EndMS-1) {
				t.Errorf("incorrect verification time")
			}
			if r.URL.Query().Get("nocache") != "1" {
				t.Error("verification cache guard missing")
			}
			if strings.HasPrefix(r.URL.Query().Get("query"), "{") {
				values := []any{[]any{float64(cfg.StartMS) / 1000, "1"}, []any{float64(cfg.StartMS+10) / 1000, "3"}, []any{float64(cfg.EndMS-1) / 1000, "4"}}
				result := []any{map[string]any{"metric": map[string]string{"__name__": "x", "job": "test"}, "values": values}}
				if mode == "empty" {
					result = nil
				}
				json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": result}})
				return
			}
			value := "3"
			if strings.HasPrefix(r.URL.Query().Get("query"), "stale_") {
				value = "0"
			}
			result := []any{map[string]any{"metric": map[string]string{"__name__": "x", "job": "test"}, "value": []any{float64(cfg.EndMS-1) / 1000, value}}}
			if mode == "empty" {
				result = nil
			}
			if mode == "bad-count" {
				result[0].(map[string]any)["value"] = []any{1, "2"}
			}
			out := map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": result}}
			if mode == "partial" {
				out["isPartial"] = true
			}
			json.NewEncoder(w).Encode(out)
			return
		}
		http.Error(w, "unexpected", http.StatusNotFound)
	}))
	return s, calls
}
func TestAgeAndSafetyValidation(t *testing.T) {
	cfg := baseConfig("http://localhost:8481")
	if e := cfg.Validate(testNow); e != nil {
		t.Fatal(e)
	}
	tests := map[string]func(*Config){"lateness contract": func(c *Config) { c.LatenessEnforced = false }, "H below L": func(c *Config) { c.Lateness = c.Age }, "retention": func(c *Config) { c.Retention = c.Age + c.SafetyMargin }, "young": func(c *Config) { c.EndMS = testNow.UnixMilli() }, "expired": func(c *Config) { c.StartMS = testNow.Add(-24 * time.Hour).UnixMilli() }, "duplicate tenant": func(c *Config) { c.Tenants = []string{"7", "7:0"} }, "missing source": func(c *Config) { c.Sources = nil }, "source credentials": func(c *Config) { c.Sources[0].URL = "http://user:pass@localhost" }}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			c := cfg
			c.Sources = append([]Source{}, cfg.Sources...)
			mutate(&c)
			if e := c.Validate(testNow); e == nil {
				t.Fatal("accepted invalid contract")
			}
		})
	}
}

// oneWindowNow is a pass time at which exactly one window of baseConfig is old
// enough to archive: [cfg.StartMS, cfg.EndMS), the window sourceServer serves.
var oneWindowNow = testNow.Add(-time.Hour)

// restartedArchiver shares the stores of a but none of its retry deadlines,
// as a restarted process does.
func restartedArchiver(a *Archiver, cfg Config) *Archiver {
	return &Archiver{Store: a.Store, Catalog: a.Catalog, Config: cfg}
}

// requireCoverage fails unless the catalog holds the given number of
// publications and every stream's coverage ends at end.
func requireCoverage(t *testing.T, repo catalog.Repository, generation uint64, end int64) {
	t.Helper()
	state, err := repo.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if state.Generation != generation {
		t.Fatalf("generation %d, want %d", state.Generation, generation)
	}
	for _, stream := range state.Coverage {
		if stream.End != end {
			t.Fatalf("coverage of %s/%s ends at %d, want %d", stream.Tenant, stream.SourceID, stream.End, end)
		}
	}
}

// pendingObjects counts the ledger's recorded keys that no window references.
func pendingObjects(t *testing.T, repo catalog.Repository) int64 {
	t.Helper()
	counts, err := repo.UnpublishedObjects(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if counts.Retired != 0 || counts.Deleting != 0 || counts.Foreign != 0 {
		t.Fatalf("unexpected ledger states: %+v", counts)
	}
	return counts.Pending
}

// requireFreshKeys fails if a published key of the tenant belongs to an
// earlier attempt, or if nothing is published.
func requireFreshKeys(t *testing.T, repo catalog.Repository, cfg Config, earlier map[string]int) {
	t.Helper()
	published := publishedObjects(t, repo, cfg, cfg.Tenants[0])
	if len(published) == 0 {
		t.Fatal("nothing was published")
	}
	for _, key := range published {
		if _, reused := earlier[key]; reused {
			t.Fatalf("publication reused the key %s of an earlier attempt", key)
		}
	}
}

func TestRunPassCommitAndIdempotentRestart(t *testing.T) {
	cfg := baseConfig("")
	server, calls := sourceServer(t, cfg, "")
	defer server.Close()
	cfg.Sources[0].URL = server.URL
	a, path := newSQLiteArchiver(t, cfg)
	ctx := context.Background()
	r, e := a.RunPass(ctx, oneWindowNow)
	if e != nil {
		t.Fatal(e)
	}
	if r.CommittedWindows != 1 || r.Samples != 3 || r.Entries != 1 {
		t.Fatalf("unexpected result %+v", r)
	}
	requireCoverage(t, a.Catalog, 1, cfg.EndMS)
	plan, e := a.Catalog.Select(ctx, catalog.Selection{Tenant: "7:3", Start: cfg.StartMS, End: cfg.EndMS})
	if e != nil {
		t.Fatal(e)
	}
	if plan.Generation != 1 || len(plan.Windows) != 1 || len(plan.Windows[0].Packs) != 1 {
		t.Fatalf("unexpected publication %+v", plan)
	}
	w0 := plan.Windows[0]
	b, e := a.Store.Get(ctx, w0.Packs[0].IndexKey)
	if e != nil {
		t.Fatal(e)
	}
	if pack.Sum(b) != w0.Packs[0].IndexSHA256 {
		t.Fatal("index checksum not bound")
	}
	if w0.Start != cfg.StartMS || w0.End != cfg.EndMS || w0.Tenant != "7:3" || w0.SourceID != "hot-a" {
		t.Fatal("coverage differs")
	}
	if pendingObjects(t, a.Catalog) != 0 {
		t.Fatal("publication left ledger records")
	}
	before := calls.Load()
	if e = a.Catalog.Close(); e != nil {
		t.Fatal(e)
	}
	db, e := catalog.OpenSQLite(ctx, path, "archive-test")
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	puts := a.Store.(*objectstore.Local).Stats().Puts
	r, e = (&Archiver{Store: a.Store, Catalog: db, Config: cfg}).RunPass(ctx, oneWindowNow)
	if e != nil {
		t.Fatal(e)
	}
	if r.CommittedWindows != 0 || calls.Load() != before || a.Store.(*objectstore.Local).Stats().Puts != puts {
		t.Fatal("restart reexported committed window")
	}
	requireCoverage(t, db, 1, cfg.EndMS)
}
func TestFailureNeverAdvancesCoverage(t *testing.T) {
	for _, mode := range []string{"truncated", "record-boundary", "partial", "bad-count"} {
		t.Run(mode, func(t *testing.T) {
			cfg := baseConfig("")
			s, _ := sourceServer(t, cfg, mode)
			defer s.Close()
			cfg.Sources[0].URL = s.URL
			a, _ := newSQLiteArchiver(t, cfg)
			r, e := a.RunPass(context.Background(), oneWindowNow)
			if e == nil || r.CommittedWindows != 0 {
				t.Fatalf("failure accepted: %+v %v", r, e)
			}
			requireCoverage(t, a.Catalog, 0, cfg.CoverageStart)
			if published := publishedObjects(t, a.Catalog, cfg, "7:3"); len(published) != 0 {
				t.Fatalf("coverage advanced: %v", published)
			}
			// Whatever the attempt uploaded stays a recorded, unpublished orphan.
			if puts := a.Store.(*objectstore.Local).Stats().Puts; pendingObjects(t, a.Catalog) < int64(puts) {
				t.Fatalf("%d uploads are not all recorded in the ledger", puts)
			}
		})
	}
}
func TestEmptyWindowCommitsVerifiedCoverage(t *testing.T) {
	cfg := baseConfig("")
	s, calls := sourceServer(t, cfg, "empty")
	defer s.Close()
	cfg.Sources[0].URL = s.URL
	a, _ := newSQLiteArchiver(t, cfg)
	r, e := a.RunPass(context.Background(), oneWindowNow)
	if e != nil {
		t.Fatal(e)
	}
	// The export and all three independent checks ran for the empty window.
	if r.Samples != 0 || r.CommittedWindows != 1 || calls.Load() != 4 {
		t.Fatalf("empty coverage not fully verified %+v calls=%d", r, calls.Load())
	}
	requireCoverage(t, a.Catalog, 1, cfg.EndMS)
}
func TestCrashRecovery(t *testing.T) {
	for _, stage := range []string{"uploaded", "exported", "verified", "committed"} {
		t.Run(stage, func(t *testing.T) {
			cfg := baseConfig("")
			s, calls := sourceServer(t, cfg, "")
			defer s.Close()
			cfg.Sources[0].URL = s.URL
			reached := false
			cfg.Hook = func(got string) error {
				if got == stage {
					reached = true
					return errors.New("simulated stop")
				}
				return nil
			}
			a, path := newSQLiteArchiver(t, cfg)
			blobs := &observedBlobs{BlobStore: a.Store, puts: map[string]int{}}
			a.Store = blobs
			ctx := context.Background()
			r, e := a.RunPass(ctx, oneWindowNow)
			if e == nil || !reached {
				t.Fatal("hook failure not returned")
			}
			committed := stage == "committed"
			var generation uint64
			end, orphans := cfg.CoverageStart, int64(2)
			if committed {
				generation, end, orphans = 1, cfg.EndMS, 0
			}
			if r.CommittedWindows != int(generation) {
				t.Fatalf("incorrect result before recovery: %+v", r)
			}
			requireCoverage(t, a.Catalog, generation, end)
			if got := len(publishedObjects(t, a.Catalog, cfg, "7:3")); got != int(generation)*2 {
				t.Fatal("incorrect publication before recovery")
			}
			// The crashed attempt uploaded its pack; every key is in the ledger.
			crashed := blobs.snapshot()
			if len(crashed) != 2 || pendingObjects(t, a.Catalog) != orphans {
				t.Fatalf("crashed attempt: uploads %v, ledger %d, want %d", crashed, pendingObjects(t, a.Catalog), orphans)
			}
			before := calls.Load()
			if e = a.Catalog.Close(); e != nil {
				t.Fatal(e)
			}
			db, e := catalog.OpenSQLite(ctx, path, "archive-test")
			if e != nil {
				t.Fatal(e)
			}
			defer db.Close()
			cfg.Hook = nil
			r, e = (&Archiver{Store: blobs, Catalog: db, Config: cfg}).RunPass(ctx, oneWindowNow)
			if e != nil {
				t.Fatal(e)
			}
			if committed {
				if r.CommittedWindows != 0 || calls.Load() != before || len(blobs.snapshot()) != 2 {
					t.Fatal("committed recovery did not use checkpoint")
				}
			} else {
				if r.CommittedWindows != 1 || r.Samples != 3 {
					t.Fatalf("recovery did not publish the window: %+v", r)
				}
				// The retry used fresh keys; the crashed attempt stays an orphan.
				requireFreshKeys(t, db, cfg, crashed)
				for key, n := range blobs.snapshot() {
					if n != 1 {
						t.Fatalf("key %s was written %d times", key, n)
					}
				}
			}
			requireCoverage(t, db, 1, cfg.EndMS)
			if pendingObjects(t, db) != orphans {
				t.Fatalf("ledger holds %d unpublished keys, want %d", pendingObjects(t, db), orphans)
			}
		})
	}
}

type faultBlobs struct {
	objectstore.BlobStore
	stage string
}

func (s faultBlobs) Put(c context.Context, k string, b []byte) error {
	if s.stage == "put" {
		return errors.New("injected PUT failure")
	}
	e := s.BlobStore.Put(c, k, b)
	if e == nil && s.stage == "ambiguous-put" {
		return errors.New("response lost after successful PUT")
	}
	return e
}
func (s faultBlobs) Get(c context.Context, k string) ([]byte, error) {
	b, e := s.BlobStore.Get(c, k)
	if e == nil {
		switch s.stage {
		case "get":
			return nil, errors.New("injected GET failure")
		case "corrupt":
			return append(b, 0), nil
		}
	}
	return b, e
}

// faultCatalog injects one fault into every publication transaction.
type faultCatalog struct {
	catalog.Repository
	stage string
}

func (c faultCatalog) PublishWindow(ctx context.Context, expected uint64, p catalog.Publication) (uint64, error) {
	if c.stage == "conflict" {
		return expected, catalog.ErrConflict
	}
	next, e := c.Repository.PublishWindow(ctx, expected, p)
	if e == nil && c.stage == "ambiguous" {
		return expected, errors.New("response lost after publication")
	}
	return next, e
}
func TestObjectFailuresAndAmbiguousCommit(t *testing.T) {
	for _, stage := range []string{"put", "ambiguous-put", "get", "corrupt", "conflict", "ambiguous"} {
		t.Run(stage, func(t *testing.T) {
			cfg := baseConfig("")
			s, calls := sourceServer(t, cfg, "")
			defer s.Close()
			cfg.Sources[0].URL = s.URL
			a, _ := newSQLiteArchiver(t, cfg)
			store, repo := a.Store, a.Catalog
			// The outer observer also sees the keys of PUTs that fail.
			attempted := &observedBlobs{BlobStore: faultBlobs{store, stage}, puts: map[string]int{}}
			a.Store, a.Catalog = attempted, faultCatalog{repo, stage}
			ctx := context.Background()
			r, e := a.RunPass(ctx, oneWindowNow)
			if e == nil || r.CommittedWindows != 0 {
				t.Fatalf("expected failure: %+v %v", r, e)
			}
			if stage == "conflict" && !errors.Is(e, catalog.ErrConflict) {
				t.Fatalf("conflict was not reported: %v", e)
			}
			var generation uint64
			end, orphans := cfg.CoverageStart, int64(2)
			if stage == "ambiguous" {
				generation, end, orphans = 1, cfg.EndMS, 0
			}
			requireCoverage(t, repo, generation, end)
			if got := len(publishedObjects(t, repo, cfg, "7:3")); got != int(generation)*2 {
				t.Fatal("unexpected publication")
			}
			// Both keys were recorded before the first PUT, whatever failed later.
			if pendingObjects(t, repo) != orphans {
				t.Fatalf("ledger holds %d unpublished keys, want %d", pendingObjects(t, repo), orphans)
			}
			before := calls.Load()
			retried := &observedBlobs{BlobStore: store, puts: map[string]int{}}
			r, e = (&Archiver{Store: retried, Catalog: repo, Config: cfg}).RunPass(ctx, oneWindowNow)
			if e != nil {
				t.Fatal(e)
			}
			if stage == "ambiguous" {
				// The retry reloads coverage first and finds the window committed.
				if r.CommittedWindows != 0 || calls.Load() != before || len(retried.snapshot()) != 0 {
					t.Fatal("ambiguous commit failed recovery")
				}
			} else {
				if r.CommittedWindows != 1 || len(retried.snapshot()) != 2 {
					t.Fatalf("retry did not publish: %+v", r)
				}
				requireFreshKeys(t, repo, cfg, attempted.snapshot())
			}
			requireCoverage(t, repo, 1, cfg.EndMS)
			if pendingObjects(t, repo) != orphans {
				t.Fatalf("retry changed the failed attempt's ledger records: %d, want %d", pendingObjects(t, repo), orphans)
			}
		})
	}
}

// Streams advance independently, but a tenant is covered only as far as its
// least advanced source: a source that cannot be archived holds the tenant's
// coverage back, and a changed source endpoint is refused before any export.
func TestIncompleteSourceSetAndSourceEndpointChange(t *testing.T) {
	cfg := baseConfig("")
	s, calls := sourceServer(t, cfg, "")
	defer s.Close()
	cfg.Sources[0].URL = s.URL
	cfg.Sources = append(cfg.Sources, Source{ID: "missing", URL: "http://127.0.0.1:1"})
	a, _ := newSQLiteArchiver(t, cfg)
	ctx := context.Background()
	r, e := a.RunPass(ctx, oneWindowNow)
	if e == nil || r.CommittedWindows != 1 {
		t.Fatalf("missing source accepted: %+v %v", r, e)
	}
	state, e := a.Catalog.Status(ctx)
	if e != nil || state.Generation != 1 {
		t.Fatalf("unexpected publications: %+v %v", state, e)
	}
	for _, stream := range state.Coverage {
		want := cfg.CoverageStart
		if stream.SourceID == "hot-a" {
			want = cfg.EndMS
		}
		if stream.End != want {
			t.Fatalf("wrong stream advanced: %+v", stream)
		}
	}
	plan, e := a.Catalog.Select(ctx, catalog.Selection{Tenant: "7:3", Start: cfg.StartMS, End: cfg.EndMS})
	if e != nil || plan.CoverageEnd != cfg.CoverageStart {
		t.Fatalf("partial source set published as tenant coverage: %+v %v", plan, e)
	}
	before := calls.Load()
	changed := cfg
	changed.Sources = append([]Source{}, cfg.Sources...)
	changed.Sources[0].URL += "/changed"
	if _, e = restartedArchiver(a, changed).RunPass(ctx, testNow); e == nil || !strings.Contains(e.Error(), "catalog contract differs") {
		t.Fatalf("source endpoint change accepted: %v", e)
	}
	if calls.Load() != before {
		t.Fatal("changed source endpoint was exported")
	}
}
func TestCountVerifierDedupAndStale(t *testing.T) {
	// The pinned VM prefers the maximum non-stale value for timestamp conflicts
	// (VictoriaMetrics issue #10196), while all-stale conflicts remain stale.
	for _, tc := range []struct {
		name       string
		duplicates []float64
		winner     float64
		counts     count
	}{
		{"staleLast", []float64{1, decimal.StaleNaN}, 1, count{normal: 2}},
		{"staleFirst", []float64{decimal.StaleNaN, 1}, 1, count{normal: 2}},
		{"maximumNonStale", []float64{1, decimal.StaleNaN, 2}, 2, count{normal: 2}},
		{"allStale", []float64{decimal.StaleNaN, decimal.StaleNaN}, decimal.StaleNaN, count{normal: 1, stale: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := baseConfig("")
			var block storage.Block
			values := append(append([]float64(nil), tc.duplicates...), 3, 4)
			times := make([]int64, len(tc.duplicates))
			for i := range times {
				times[i] = cfg.StartMS
			}
			times = append(times, cfg.StartMS+1, cfg.EndMS)
			vals, scale := decimal.AppendFloatToDecimal(nil, values)
			block.Init(&storage.TSID{}, times, vals, scale, 64)
			payload := block.MarshalPortable(nil)
			name := pack.MetricName(pack.Tenant{}, map[string]string{"__name__": "x"}).MarshalNoAccountIDProjectID(nil)
			b := encoding.MarshalInt64(nil, cfg.StartMS)
			b = encoding.MarshalInt64(b, cfg.EndMS-1)
			b = encoding.MarshalUint32(b, uint32(len(name)))
			b = append(b, name...)
			b = encoding.MarshalUint32(b, uint32(len(payload)))
			b = append(b, payload...)
			// Collect the samples as the archive pipeline does for a window.
			verifier := newWindowVerifier(nil, nil, cfg.StartMS, cfg.EndMS)
			build := func(maxSamples int) error {
				_, err := pack.BuildPacksMeasured(bytes.NewReader(b), pack.Tenant{}, cfg.StartMS, cfg.EndMS, pack.Limits{}, catalog.MaxPacksPerWindow, maxSamples, verifier.addPack)
				return err
			}
			if err := build(100); err != nil {
				t.Fatal(err)
			}
			verifier.deduplicate()
			rows := verifier.samples
			if len(rows) != 1 {
				t.Fatalf("unexpected series count: %d", len(rows))
			}
			for _, samples := range rows {
				if len(samples) != 2 || samples[0].timestamp != cfg.StartMS || samples[1] != (sample{cfg.StartMS + 1, 3}) {
					t.Fatalf("unexpected deduplicated samples: %+v", samples)
				}
				if math.Float64bits(samples[0].value) != math.Float64bits(tc.winner) {
					t.Fatalf("wrong duplicate winner: got %v, want %v", samples[0].value, tc.winner)
				}
			}
			for _, got := range countsOf(rows) {
				if got != tc.counts {
					t.Fatalf("dedup stale mismatch: got %+v, want %+v", got, tc.counts)
				}
			}
			if err := build(1); err == nil {
				t.Fatal("verification expansion bound ignored")
			}
		})
	}
}

// A catalog's contract fixes the tenant set, the coverage origin and the
// window; a configuration that the stored contract does not cover is refused
// before any export.
func TestTenantSetAndWindowAlignmentChangesRejected(t *testing.T) {
	cfg := baseConfig("")
	s, calls := sourceServer(t, cfg, "")
	defer s.Close()
	cfg.Sources[0].URL = s.URL
	a, _ := newSQLiteArchiver(t, cfg)
	ctx := context.Background()
	if _, e := a.RunPass(ctx, oneWindowNow); e != nil {
		t.Fatal(e)
	}
	before := calls.Load()
	puts := a.Store.(*objectstore.Local).Stats().Puts
	for name, tc := range map[string]struct {
		mutate func(*Config)
		reason string
	}{
		"added tenant":      {func(c *Config) { c.Tenants = append([]string{}, "7:3", "9:0") }, "catalog contract differs"},
		"misaligned origin": {func(c *Config) { c.CoverageStart++ }, "window aligned"},
		"shifted origin":    {func(c *Config) { c.CoverageStart += c.Window.Milliseconds() }, "catalog contract differs"},
		"changed window":    {func(c *Config) { c.Window /= 2 }, "catalog contract differs"},
	} {
		t.Run(name, func(t *testing.T) {
			changed := cfg
			tc.mutate(&changed)
			// A later pass time makes the next window eligible, so only the
			// contract check prevents an export.
			if _, e := restartedArchiver(a, changed).RunPass(ctx, testNow); e == nil || !strings.Contains(e.Error(), tc.reason) {
				t.Fatalf("changed configuration accepted: %v", e)
			}
			if calls.Load() != before || a.Store.(*objectstore.Local).Stats().Puts != puts {
				t.Fatal("refused configuration exported or uploaded")
			}
			requireCoverage(t, a.Catalog, 1, cfg.EndMS)
		})
	}
}

// A source that answers with a redirect fails the request: the default client
// never follows it to another host, and it ignores the environment proxy.
func TestSourceClientFollowsNoRedirectAndNoProxy(t *testing.T) {
	var followed atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed.Store(true) }))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer source.Close()
	client := sourceClient()
	defer client.CloseIdleConnections()
	if sourceClient() != client {
		t.Fatal("each pass would open new connections: the default client is not shared")
	}
	resp, err := request(context.Background(), Config{HTTPClient: client}, source.URL)
	if err == nil {
		resp.Body.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "source HTTP status 302") {
		t.Fatalf("redirect answer: %v", err)
	}
	if followed.Load() {
		t.Fatal("source client followed a redirect")
	}
	transport, ok := client.Transport.(*http.Transport)
	if !ok || transport.Proxy != nil {
		t.Fatal("source client can use an environment proxy")
	}
}

// A series without a metric name is exported and verified like any other: the
// selector names it, and the oracle's labels, which omit the name, match.
func TestSeriesWithoutMetricNameIsArchived(t *testing.T) {
	cfg := baseConfig("")
	labels := map[string]string{"job": "test"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if selector := q.Get("match[]") + q.Get("query"); !strings.Contains(selector, `__name__=""`) {
			t.Errorf("selector %q leaves out series without a metric name", selector)
		}
		if strings.HasSuffix(r.URL.Path, "/export/native") {
			w.Header().Set("Content-Type", "VictoriaMetrics/native")
			name := pack.MetricName(pack.Tenant{}, labels).MarshalNoAccountIDProjectID(nil)
			var block storage.Block
			block.Init(&storage.TSID{}, []int64{cfg.StartMS, cfg.StartMS + 10, cfg.EndMS - 1}, []int64{1, 3, 4}, 0, 64)
			p := block.MarshalPortable(nil)
			b := encoding.MarshalInt64(encoding.MarshalInt64(nil, cfg.StartMS), cfg.EndMS-1)
			b = append(encoding.MarshalUint32(b, uint32(len(name))), name...)
			w.Write(append(encoding.MarshalUint32(b, uint32(len(p))), p...))
			return
		}
		if strings.HasPrefix(q.Get("query"), "{") {
			values := []any{[]any{float64(cfg.StartMS) / 1000, "1"}, []any{float64(cfg.StartMS+10) / 1000, "3"}, []any{float64(cfg.EndMS-1) / 1000, "4"}}
			result := []any{map[string]any{"metric": labels, "values": values}}
			json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": result}})
			return
		}
		value := "3"
		if strings.HasPrefix(q.Get("query"), "stale_") {
			value = "0"
		}
		result := []any{map[string]any{"metric": labels, "value": []any{float64(cfg.EndMS-1) / 1000, value}}}
		json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": result}})
	}))
	defer server.Close()
	cfg.Sources[0].URL = server.URL
	a, _ := newSQLiteArchiver(t, cfg)
	r, err := a.RunPass(context.Background(), oneWindowNow)
	if err != nil {
		t.Fatal(err)
	}
	if r.CommittedWindows != 1 || r.Samples != 3 || r.Entries != 1 {
		t.Fatalf("unexpected result %+v", r)
	}
}
