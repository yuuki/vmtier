package archive

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/cold"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

// scaleSplitSource serves one series in two exported blocks whose timestamps
// alternate and whose decimal scales differ by forty digits. No block can
// hold two neighbouring samples without loss, so the normalized form would
// need one block for each sample, where the exported form has two blocks.
type scaleSplitSource struct {
	rows    int
	exports atomic.Int64
}

func (s *scaleSplitSource) serve(t *testing.T, start, end int64) *httptest.Server {
	t.Helper()
	metric := map[string]string{"__name__": "wide_range", "job": "test"}
	name := pack.MetricName(pack.Tenant{}, metric).MarshalNoAccountIDProjectID(nil)
	body := encoding.MarshalInt64(nil, start)
	body = encoding.MarshalInt64(body, end-1)
	values := make([]any, 2*s.rows)
	for part, scale := range []int16{0, 40} {
		ts, vs := make([]int64, s.rows), make([]int64, s.rows)
		for i := range ts {
			ts[i], vs[i] = start+int64(2*i+part), int64(3+4*part)
			values[2*i+part] = []any{float64(ts[i]) / 1000, strconv.FormatFloat(float64(vs[i])*math.Pow10(int(scale)), 'g', -1, 64)}
		}
		var block storage.Block
		block.Init(&storage.TSID{}, ts, vs, scale, 64)
		payload := block.MarshalPortable(nil)
		body = encoding.MarshalUint32(body, uint32(len(name)))
		body = append(body, name...)
		body = encoding.MarshalUint32(body, uint32(len(payload)))
		body = append(body, payload...)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/export/native") {
			s.exports.Add(1)
			w.Header().Set("Content-Type", "VictoriaMetrics/native")
			w.Write(body)
			return
		}
		expr := r.URL.Query().Get("query")
		if strings.HasPrefix(expr, "{") {
			json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": metric, "values": values}}}})
			return
		}
		count := strconv.Itoa(2 * s.rows)
		if strings.HasPrefix(expr, "stale_") {
			count = "0"
		}
		json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": []any{map[string]any{"metric": metric, "value": []any{float64(end-1) / 1000, count}}}}})
	}))
	t.Cleanup(server.Close)
	return server
}

// A window whose normalized form would be worse than its exported form must
// not stop the coverage of its stream: the archiver exports it again and
// publishes its exported blocks unchanged. The builder refuses the normalized
// form before it emits a pack, so the first attempt uploads nothing and
// leaves no orphan.
func TestSQLiteWindowThatIsNotNormalizedIsArchivedUnchanged(t *testing.T) {
	const rows = 600
	for name, maxBlocks := range map[string]int{"default limits": 0, "one block in each pack": 1} {
		t.Run(name, func(t *testing.T) {
			cfg := baseConfig("")
			source := &scaleSplitSource{rows: rows}
			cfg.Sources[0].URL = source.serve(t, cfg.StartMS, cfg.EndMS).URL
			cfg.PackLimits.MaxBlocks = maxBlocks
			a, _ := newSQLiteArchiver(t, cfg)
			ctx := context.Background()
			result, err := a.RunPass(ctx, testNow)
			if err != nil {
				t.Fatal(err)
			}
			if result.CommittedWindows != 1 || result.NormalizationFallbacks != 1 || result.NormalizedWindows != 0 {
				t.Fatalf("window was not archived through the fallback: %+v", result)
			}
			if result.Samples != 2*rows || result.SourceSamples != 2*rows || result.StoredSamples != 2*rows {
				t.Fatalf("sample counts: %+v", result)
			}
			if got := source.exports.Load(); got != 2 {
				t.Fatalf("%d exports: the fallback must export the window once more", got)
			}
			// The published packs hold the two exported blocks, not blocks of
			// single samples, and every published block can be read.
			plan, err := a.Catalog.Select(ctx, catalog.Selection{Tenant: "7:3", Start: cfg.StartMS, End: cfg.EndMS})
			if err != nil || len(plan.Windows) != 1 {
				t.Fatalf("published window: %+v %v", plan, err)
			}
			packs := plan.Windows[0].Packs
			blocks := 0
			for _, ref := range packs {
				encoded, err := a.Store.Get(ctx, ref.IndexKey)
				if err != nil {
					t.Fatal(err)
				}
				idx, err := pack.ParseIndex(encoded, cfg.PackLimits)
				if err != nil {
					t.Fatal(err)
				}
				for _, series := range idx.Series {
					for _, block := range series.Blocks {
						if block.Rows != rows {
							t.Fatalf("published block of %d rows, want an exported block of %d", block.Rows, rows)
						}
						blocks++
					}
				}
			}
			if blocks != 2 {
				t.Fatalf("%d published blocks", blocks)
			}
			if got := requireReadablePublication(t, a, cfg, "7:3"); got != 2*rows {
				t.Fatalf("%d readable rows", got)
			}
			// Only the published attempt stored objects.
			counts, err := a.Catalog.UnpublishedObjects(ctx)
			if err != nil || counts.Pending != 0 {
				t.Fatalf("unpublished objects after the fallback: %+v %v", counts, err)
			}
			if puts := a.Store.(*objectstore.Local).Stats().Puts; puts != uint64(2*len(packs)) {
				t.Fatalf("%d PUTs for %d published packs", puts, len(packs))
			}

			// With normalization off the same window is archived in one
			// attempt, with the same objects.
			off := baseConfig(cfg.Sources[0].URL)
			off.PackLimits.MaxBlocks = maxBlocks
			off.Normalization = NormalizeOff
			b, _ := newSQLiteArchiver(t, off)
			result, err = b.RunPass(ctx, testNow)
			if err != nil || result.CommittedWindows != 1 || result.NormalizationFallbacks != 0 || result.StoredSamples != 2*rows {
				t.Fatalf("physical form: %+v %v", result, err)
			}
			if puts := b.Store.(*objectstore.Local).Stats().Puts; puts != uint64(2*len(packs)) {
				t.Fatalf("%d PUTs", puts)
			}
		})
	}
}

func TestNormalizedWindowMustHoldExactlyTheConfirmedSamples(t *testing.T) {
	if err := checkNormalizedRows(5, 5); err != nil {
		t.Fatal(err)
	}
	if err := checkNormalizedRows(0, 0); err != nil {
		t.Fatal(err)
	}
	for _, stored := range []int{4, 6, -1} {
		if err := checkNormalizedRows(stored, 5); err == nil || !strings.Contains(err.Error(), "the source confirmed 5 samples") {
			t.Fatalf("%d stored rows against 5 samples: %v", stored, err)
		}
	}
}

// sampleView reads the windows of the test tenant through the Cold reader and
// returns the rows that it serves and the samples that stock vmselect computes
// from them: rows merged in timestamp order and deduplicated at 1 ms.
func sampleView(t *testing.T, a *Archiver, cfg Config, catalogPath string, start, end int64) (int, string) {
	t.Helper()
	contract := archiveContract(cfg)
	locator := catalog.BlobLocator{Type: "local", Path: filepath.Join(filepath.Dir(catalogPath), "blobs")}
	reader := &cold.Reader{Store: a.Store, Repository: a.Catalog, BlobLocator: locator, Tenants: map[string]bool{"7:3": true}, Sources: []string{"hot-a"},
		SourceFingerprints: map[string]string{"hot-a": contract.Sources[0].Fingerprint}, CoverageStart: cfg.CoverageStart, DedupMS: 1,
		LatenessMS: cfg.Lateness.Milliseconds(), Age: cfg.Age, Window: cfg.Window, CacheBytes: 1 << 20}
	blocks, err := reader.Search(context.Background(), &storage.SearchQuery{AccountID: 7, ProjectID: 3, MinTimestamp: start, MaxTimestamp: end - 1})
	if err != nil {
		t.Fatal(err)
	}
	var ts []int64
	var vs []float64
	for i := range blocks {
		if err := blocks[i].Block.UnmarshalData(); err != nil {
			t.Fatal(err)
		}
		ts, vs = blocks[i].Block.AppendRowsWithTimeRangeFilter(ts, vs, storage.TimeRange{MinTimestamp: start, MaxTimestamp: end - 1})
	}
	rows := len(ts)
	order := make([]int, len(ts))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool { return ts[order[i]] < ts[order[j]] })
	sortedTS, sortedVS := make([]int64, len(ts)), make([]float64, len(ts))
	for i, j := range order {
		sortedTS[i], sortedVS[i] = ts[j], vs[j]
	}
	sortedTS, sortedVS = storage.DeduplicateSamples(sortedTS, sortedVS, 1)
	var view strings.Builder
	for i := range sortedTS {
		view.WriteString(strconv.FormatInt(sortedTS[i], 10) + "=" + strconv.FormatUint(math.Float64bits(sortedVS[i]), 16) + " ")
	}
	return rows, view.String()
}

// The stored form is a property of each window, not of the catalog: after
// the setting changes, one catalog holds windows of both forms. A query over
// them returns the samples of a catalog that holds only exported blocks, and
// compaction replaces windows of either form without changing those samples.
func TestOneCatalogServesAndCompactsWindowsOfBothForms(t *testing.T) {
	ctx := context.Background()
	server, _ := newSQLiteSource(t, "multipack")
	now := testNow.Add(3 * time.Hour)
	forms := []Normalization{NormalizeOff, NormalizeLossless, NormalizeOff, NormalizeLossless}
	archive := func(form func(int) Normalization) (*Archiver, Config, string) {
		cfg := baseConfig(server.URL)
		a, catalogPath := newSQLiteArchiver(t, cfg)
		for i := range forms {
			a.Config.Normalization = form(i)
			// The fixture exports a block of five rows three times; three
			// samples remain.
			normalized, stored := 0, uint64(15)
			if form(i) == NormalizeLossless {
				normalized, stored = 1, 3
			}
			result, err := a.RunPass(ctx, now)
			if err != nil || result.CommittedWindows != 1 || result.NormalizedWindows != normalized || result.StoredSamples != stored || result.Samples != 3 {
				t.Fatalf("window %d: %+v %v", i, result, err)
			}
		}
		return a, cfg, catalogPath
	}
	mixed, cfg, mixedPath := archive(func(i int) Normalization { return forms[i] })
	exported, _, exportedPath := archive(func(int) Normalization { return NormalizeOff })
	start, end := cfg.CoverageStart, cfg.CoverageStart+int64(len(forms))*cfg.Window.Milliseconds()
	wantRows, want := sampleView(t, exported, cfg, exportedPath, start, end)
	rows, got := sampleView(t, mixed, cfg, mixedPath, start, end)
	if got != want || strings.Count(got, "=") != 3*len(forms) {
		t.Fatalf("samples of the mixed catalog:\n%s\nsamples of exported blocks only:\n%s", got, want)
	}
	// The reader serves twelve rows of an exported window and three of a
	// normalized one.
	if wantRows != 12*len(forms) || rows != 2*12+2*3 {
		t.Fatalf("served rows: mixed %d, exported %d", rows, wantRows)
	}
	// Each two-hour span holds one window of each form.
	compactor := &Compactor{Store: mixed.Store, Catalog: mixed.Catalog, TargetWindow: 2 * time.Hour}
	result, err := compactor.RunPass(ctx)
	if err != nil || result.Spans != 2 || result.ReplacedWindows != len(forms) {
		t.Fatalf("compaction: %+v %v", result, err)
	}
	rows, got = sampleView(t, mixed, cfg, mixedPath, start, end)
	if got != want || rows != 3*len(forms) {
		t.Fatalf("after compaction: %d rows\n%s\nwant\n%s", rows, got, want)
	}
	// Archiving continues in either form after the compaction.
	for _, form := range []Normalization{NormalizeOff, NormalizeLossless} {
		mixed.Config.Normalization = form
		if result, err := mixed.RunPass(ctx, now.Add(2*time.Hour)); err != nil || result.CommittedWindows != 1 {
			t.Fatalf("archive after compaction: %+v %v", result, err)
		}
	}
}

// overlapSource serves one series as a Hot cluster with two replicas exports
// it: one block twice, with rows before the window start and at the exclusive
// window end, and a third block whose rows conflict with the others.
func overlapSource(t *testing.T, start, end int64) (*httptest.Server, map[int64]float64) {
	t.Helper()
	metric := map[string]string{"__name__": "overlap", "job": "test"}
	name := pack.MetricName(pack.Tenant{}, metric).MarshalNoAccountIDProjectID(nil)
	body := encoding.MarshalInt64(nil, start)
	body = encoding.MarshalInt64(body, end-1)
	replica := struct {
		ts []int64
		vs []float64
	}{[]int64{start - 10, start, start + 10, start + 20, end - 1, end}, []float64{9, 1, 2, decimal.StaleNaN, 4, 9}}
	conflict := replica
	conflict.ts, conflict.vs = []int64{start + 10, start + 20, start + 30}, []float64{3, 5, decimal.StaleNaN}
	for _, record := range []struct {
		ts []int64
		vs []float64
	}{replica, replica, conflict} {
		values, scale := decimal.AppendFloatToDecimal(nil, record.vs)
		var block storage.Block
		block.Init(&storage.TSID{}, record.ts, values, scale, 64)
		payload := block.MarshalPortable(nil)
		body = encoding.MarshalUint32(body, uint32(len(name)))
		body = append(body, name...)
		body = encoding.MarshalUint32(body, uint32(len(payload)))
		body = append(body, payload...)
	}
	// The samples that the deduplication of the source returns: the greater
	// number at start+10, the number before the stale marker at start+20.
	want := map[int64]float64{start: 1, start + 10: 3, start + 20: 5, start + 30: decimal.StaleNaN, end - 1: 4}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/export/native") {
			w.Header().Set("Content-Type", "VictoriaMetrics/native")
			w.Write(body)
			return
		}
		expr := r.URL.Query().Get("query")
		if strings.HasPrefix(expr, "{") {
			values := []any{[]any{float64(start) / 1000, "1"}, []any{float64(start+10) / 1000, "3"}, []any{float64(start+20) / 1000, "5"}, []any{float64(start+30) / 1000, "NaN"}, []any{float64(end-1) / 1000, "4"}}
			json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{map[string]any{"metric": metric, "values": values}}}})
			return
		}
		count := "4"
		if strings.HasPrefix(expr, "stale_") {
			count = "1"
		}
		json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": []any{map[string]any{"metric": metric, "value": []any{float64(end-1) / 1000, count}}}}})
	}))
	t.Cleanup(server.Close)
	return server, want
}

// The Cold reader must return the same samples from both stored forms once
// its blocks are merged and deduplicated as stock vmselect does. The
// normalized form holds one row for each sample, so a query is charged for
// the samples, not for the replica copies and the rows of other windows.
func TestBothFormsServeTheSameSamplesAndTheNormalizedFormChargesLessWork(t *testing.T) {
	ctx := context.Background()
	rows := map[Normalization]int{}
	decoded := map[Normalization]uint64{}
	for _, form := range packForms {
		cfg := baseConfig("")
		server, want := overlapSource(t, cfg.StartMS, cfg.EndMS)
		cfg.Sources[0].URL = server.URL
		cfg.Normalization = form.normalization
		a, catalogPath := newSQLiteArchiver(t, cfg)
		result, err := a.RunPass(ctx, testNow)
		if err != nil || result.CommittedWindows != 1 || result.Samples != 5 || result.SourceSamples != 15 {
			t.Fatalf("%s: %+v %v", form.name, result, err)
		}
		contract := archiveContract(cfg)
		locator := catalog.BlobLocator{Type: "local", Path: filepath.Join(filepath.Dir(catalogPath), "blobs")}
		reader := &cold.Reader{Store: a.Store, Repository: a.Catalog, BlobLocator: locator, Tenants: map[string]bool{"7:3": true}, Sources: []string{"hot-a"},
			SourceFingerprints: map[string]string{"hot-a": contract.Sources[0].Fingerprint}, CoverageStart: cfg.CoverageStart, DedupMS: 1,
			LatenessMS: cfg.Lateness.Milliseconds(), Age: cfg.Age, Window: cfg.Window, CacheBytes: 1 << 20}
		blocks, err := reader.Search(ctx, &storage.SearchQuery{AccountID: 7, ProjectID: 3, MinTimestamp: cfg.StartMS, MaxTimestamp: cfg.EndMS - 1})
		if err != nil {
			t.Fatalf("%s: %v", form.name, err)
		}
		var ts []int64
		var vs []float64
		for i := range blocks {
			if err := blocks[i].Block.UnmarshalData(); err != nil {
				t.Fatal(err)
			}
			rows[form.normalization] += blocks[i].Block.RowsCount()
			ts, vs = blocks[i].Block.AppendRowsWithTimeRangeFilter(ts, vs, storage.TimeRange{MinTimestamp: cfg.StartMS, MaxTimestamp: cfg.EndMS - 1})
		}
		// Stock vmselect sorts the merged rows by timestamp before it
		// deduplicates them (mergeSortBlocks at the pinned revision).
		order := make([]int, len(ts))
		for i := range order {
			order[i] = i
		}
		sort.SliceStable(order, func(i, j int) bool { return ts[order[i]] < ts[order[j]] })
		sortedTS, sortedVS := make([]int64, len(ts)), make([]float64, len(ts))
		for i, j := range order {
			sortedTS[i], sortedVS[i] = ts[j], vs[j]
		}
		sortedTS, sortedVS = storage.DeduplicateSamples(sortedTS, sortedVS, 1)
		if len(sortedTS) != len(want) {
			t.Fatalf("%s: %d samples, want %d: %v %v", form.name, len(sortedTS), len(want), sortedTS, sortedVS)
		}
		for i, timestamp := range sortedTS {
			expected, ok := want[timestamp]
			if !ok || math.Float64bits(expected) != math.Float64bits(sortedVS[i]) && !(decimal.IsStaleNaN(expected) && decimal.IsStaleNaN(sortedVS[i])) {
				t.Fatalf("%s: sample %d=%v, want %v", form.name, timestamp, sortedVS[i], expected)
			}
		}
		decoded[form.normalization] = reader.WorkStats().DecodedBytes
	}
	// The reader clips each returned block to the window, so the physical
	// form returns its eleven rows inside the window and the normalized form
	// its five samples.
	if rows[NormalizeLossless] != 5 || rows[NormalizeOff] != 11 {
		t.Fatalf("returned rows: %v", rows)
	}
	if decoded[NormalizeLossless] == 0 || decoded[NormalizeLossless] >= decoded[NormalizeOff] {
		t.Fatalf("decoded work: normalized %d, physical %d", decoded[NormalizeLossless], decoded[NormalizeOff])
	}
	// The reader charges 32 bytes for each row of a selected block before it
	// clips the block: fifteen exported rows against five samples.
	if saved := decoded[NormalizeOff] - decoded[NormalizeLossless]; saved < (15-5)*32 {
		t.Fatalf("normalization saved %d bytes of decoded work, want at least %d", saved, (15-5)*32)
	}
}
