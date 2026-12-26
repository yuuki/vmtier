package archive_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/cold"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

type countingStore struct {
	*objectstore.Local
	gets      atomic.Uint64
	rangeGets atomic.Uint64
	puts      atomic.Uint64
	deletes   atomic.Uint64
	readBytes atomic.Int64
}

// The reader bounds an index read by its catalog size; count it as a GET too.
func (s *countingStore) GetBounded(ctx context.Context, key string, maxBytes int64) ([]byte, error) {
	s.gets.Add(1)
	b, err := s.Local.GetBounded(ctx, key, maxBytes)
	if err == nil {
		s.readBytes.Add(int64(len(b)))
	}
	return b, err
}

func (s *countingStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.gets.Add(1)
	b, err := s.Local.Get(ctx, key)
	if err == nil {
		s.readBytes.Add(int64(len(b)))
	}
	return b, err
}

func (s *countingStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	s.rangeGets.Add(1)
	b, err := s.Local.GetRange(ctx, key, offset, length)
	if err == nil {
		s.readBytes.Add(int64(len(b)))
	}
	return b, err
}

func (s *countingStore) Put(ctx context.Context, key string, data []byte) error {
	s.puts.Add(1)
	return s.Local.Put(ctx, key, data)
}

func (s *countingStore) Delete(ctx context.Context, key string) error {
	s.deletes.Add(1)
	return s.Local.Delete(ctx, key)
}

func (s *countingStore) resetReads() {
	s.gets.Store(0)
	s.rangeGets.Store(0)
	s.readBytes.Store(0)
}

func publishSyntheticWindow(t *testing.T, ctx context.Context, db *catalog.SQLite, blobs objectstore.BlobStore, tenant pack.Tenant, sourceID string, gen uint64, start, end int64, series []pack.CompactedSeries) uint64 {
	t.Helper()
	var refs []catalog.PackRef
	_, err := pack.BuildCompactedPacks(tenant, start, end, series, pack.DefaultLimits(), 16, func(idx *pack.Index, data []byte) error {
		indexBytes, err := pack.MarshalIndex(idx, pack.DefaultLimits())
		if err != nil {
			return err
		}
		prefix := fmt.Sprintf("tenants/%s/attempts/synth-%d-%d-%d", tenant.String(), start, len(refs), gen)
		ref := catalog.PackRef{
			DataKey:     prefix + ".pack",
			IndexKey:    prefix + ".json",
			DataSHA256:  pack.Sum(data),
			IndexSHA256: pack.Sum(indexBytes),
			DataBytes:   int64(len(data)),
			IndexBytes:  int64(len(indexBytes)),
		}
		if err := db.RecordPendingObjects(ctx, tenant.String(), []catalog.PendingObject{
			{Key: ref.DataKey, Bytes: ref.DataBytes},
			{Key: ref.IndexKey, Bytes: ref.IndexBytes},
		}); err != nil {
			return err
		}
		if err := blobs.Put(ctx, ref.DataKey, data); err != nil {
			return err
		}
		if err := blobs.Put(ctx, ref.IndexKey, indexBytes); err != nil {
			return err
		}
		refs = append(refs, ref)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	next, err := db.PublishWindow(ctx, gen, catalog.Publication{
		Tenant:   tenant.String(),
		SourceID: sourceID,
		Start:    start,
		End:      end,
		Packs:    refs,
	})
	if err != nil {
		t.Fatal(err)
	}
	return next
}

func decodeQuerySamples(t *testing.T, blocks []storage.MetricBlock, minTS, maxTS int64) map[string]map[int64]uint64 {
	t.Helper()
	out := map[string]map[int64]uint64{}
	for i := range blocks {
		var mn storage.MetricName
		if err := mn.Unmarshal(blocks[i].MetricName); err != nil {
			t.Fatal(err)
		}
		name := mn.String()
		if err := blocks[i].Block.UnmarshalData(); err != nil {
			t.Fatal(err)
		}
		ts, vs := blocks[i].Block.AppendRowsWithTimeRangeFilter(nil, nil, storage.TimeRange{MinTimestamp: minTS, MaxTimestamp: maxTS})
		if out[name] == nil {
			out[name] = map[int64]uint64{}
		}
		for j, timestamp := range ts {
			bits := math.Float64bits(vs[j])
			if decimal.IsStaleNaN(vs[j]) {
				bits = math.Float64bits(decimal.StaleNaN)
			}
			out[name][timestamp] = bits
		}
	}
	return out
}

func TestCompactorEndToEndReadParityAndDeferredDeletion(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	hourMS := int64(time.Hour / time.Millisecond)
	origin := (1700000000000 / hourMS) * hourMS
	tenant := pack.Tenant{AccountID: 1, ProjectID: 0}
	fp := strings.Repeat("a", 64)
	contract := catalog.Contract{
		CoverageStart: origin,
		WindowMS:      hourMS,
		DedupMS:       1,
		AgeMS:         2 * hourMS,
		LatenessMS:    hourMS,
		Tenants:       []string{tenant.String()},
		Sources:       []catalog.Source{{ID: "hot", Fingerprint: fp}},
	}
	blobDir := filepath.Join(root, "blobs")
	localBlobs, err := objectstore.NewLocal(blobDir, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	store := &countingStore{Local: localBlobs}
	blobLoc := catalog.BlobLocator{Type: "local", Path: blobDir}
	db, err := catalog.CreateSQLite(ctx, filepath.Join(root, "catalog"), "compact-e2e", contract, blobLoc)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	labelsA := map[string]string{"__name__": "http_requests_total", "job": "api", "instance": "a:8080"}
	labelsB := map[string]string{"__name__": "temp_celsius", "job": "sensor", "instance": "b:8080"}
	nameA := pack.MetricName(tenant, labelsA).MarshalNoAccountIDProjectID(nil)
	nameB := pack.MetricName(tenant, labelsB).MarshalNoAccountIDProjectID(nil)

	// Publish 25 hourly windows (24h bucket + 1 trailing uncompacted hour).
	// Include duplicate timestamps (testing VM dedup), StaleNaN, and scale jumps.
	var gen uint64
	for h := int64(0); h < 25; h++ {
		wStart := origin + h*hourMS
		wEnd := wStart + hourMS
		var series []pack.CompactedSeries
		if h != 5 { // Leave hour 5 empty to verify mixed empty+non-empty spans.
			samplesA := []pack.DecimalSample{
				pack.DecimalSampleFromFloat(wStart+10_000, float64(h*10+1)),
				pack.DecimalSampleFromFloat(wStart+10_000, float64(h*10+2)), // duplicate ts -> max wins
				pack.DecimalSampleFromFloat(wStart+30_000, decimal.StaleNaN),
				pack.DecimalSampleFromFloat(wStart+60_000, 1e-10),
				pack.DecimalSampleFromFloat(wStart+90_000, 1e10),
			}
			samplesB := []pack.DecimalSample{
				pack.DecimalSampleFromFloat(wStart+15_000, 20.5+float64(h)*0.25),
			}
			series = []pack.CompactedSeries{
				{Labels: labelsA, NativeName: nameA, Samples: samplesA},
				{Labels: labelsB, NativeName: nameB, Samples: samplesB},
			}
		}
		gen = publishSyntheticWindow(t, ctx, db, store, tenant, "hot", gen, wStart, wEnd, series)
	}

	makeReader := func() *cold.Reader {
		return &cold.Reader{
			Store:              store,
			Repository:         db,
			BlobLocator:        blobLoc,
			Tenants:            map[string]bool{tenant.String(): true},
			Sources:            []string{"hot"},
			SourceFingerprints: map[string]string{"hot": fp},
			CoverageStart:      origin,
			DedupMS:            1,
			LatenessMS:         hourMS,
			Age:                2 * time.Hour,
			Window:             time.Hour,
			CacheBytes:         16 << 20,
		}
	}

	// Capture exact query results BEFORE compaction across full 25h and sub-range [3.5h, 14.5h].
	readerBefore := makeReader()
	sqFull := &storage.SearchQuery{AccountID: 1, ProjectID: 0, MinTimestamp: origin, MaxTimestamp: origin + 25*hourMS - 1}
	sqSub := &storage.SearchQuery{AccountID: 1, ProjectID: 0, MinTimestamp: origin + 3*hourMS + 1800_000, MaxTimestamp: origin + 14*hourMS + 1800_000}
	blocksFullBefore, err := readerBefore.Search(ctx, sqFull)
	if err != nil {
		t.Fatal(err)
	}
	wantFull := decodeQuerySamples(t, blocksFullBefore, sqFull.MinTimestamp, sqFull.MaxTimestamp)
	blocksSubBefore, err := readerBefore.Search(ctx, sqSub)
	if err != nil {
		t.Fatal(err)
	}
	wantSub := decodeQuerySamples(t, blocksSubBefore, sqSub.MinTimestamp, sqSub.MaxTimestamp)

	// Failure before commit must leave catalog unchanged and stage pending objects.
	compFail := &archive.Compactor{
		Store:        store,
		Catalog:      db,
		TargetWindow: 24 * time.Hour,
		Hook: func(stage string) error {
			if stage == "verified" {
				return errors.New("injected crash before commit")
			}
			return nil
		},
	}
	if _, err := compFail.RunPass(ctx); err == nil {
		t.Fatal("expected injected error before commit")
	}
	counts, err := db.UnpublishedObjects(ctx)
	if err != nil || counts.Pending != 2 || counts.Retired != 0 {
		t.Fatalf("ledger after failed compaction: %+v %v", counts, err)
	}

	// Run real compaction pass: 24 hourly windows -> 1 daily compacted span.
	comp := &archive.Compactor{
		Store:        store,
		Catalog:      db,
		TargetWindow: 24 * time.Hour,
	}
	res, err := comp.RunPass(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Spans != 1 || res.ReplacedWindows != 24 || res.OldPacks != 23 || res.NewPacks != 1 || res.More {
		t.Fatalf("unexpected compaction result: %+v", res)
	}
	// Second pass is a no-op (only 1 trailing hour remains).
	res2, err := comp.RunPass(ctx)
	if err != nil || res2.Spans != 0 {
		t.Fatalf("expected no-op second compaction pass, got %+v %v", res2, err)
	}

	// The hourly packs have no range of names, the new pack has one.
	plan, err := db.Select(ctx, catalog.Selection{Tenant: tenant.String(), Start: origin, End: origin + 25*hourMS})
	if err != nil || len(plan.Windows) != 2 || len(plan.Windows[0].Packs) != 1 || len(plan.Windows[1].Packs) != 1 {
		t.Fatalf("%+v %v", plan, err)
	}
	if got, want := plan.Windows[0].Packs[0].Names, (catalog.NameRange{Recorded: true, Min: "http_requests_total", Max: "temp_celsius"}); got != want || plan.Windows[1].Packs[0].Names.Recorded {
		t.Fatalf("names of the compacted pack: %+v", got)
	}

	// Superseded 23 packs (46 keys) must be retired in ledger; collect them via GC!
	countsAfter, err := db.UnpublishedObjects(ctx)
	if err != nil || countsAfter.Retired != 46 || countsAfter.Pending != 2 {
		t.Fatalf("ledger after compaction: %+v %v", countsAfter, err)
	}

	// Query AFTER compaction with fresh uncached reader: verify exact parity & huge GET reduction!
	store.resetReads()
	readerAfter := makeReader()
	blocksFullAfter, err := readerAfter.Search(ctx, sqFull)
	if err != nil {
		t.Fatal(err)
	}
	gotFull := decodeQuerySamples(t, blocksFullAfter, sqFull.MinTimestamp, sqFull.MaxTimestamp)
	if fmt.Sprint(gotFull) != fmt.Sprint(wantFull) {
		t.Fatalf("full query mismatch after compaction:\ngot:  %v\nwant: %v", gotFull, wantFull)
	}
	// Only 2 index GETs (1 compacted 24h span + 1 trailing hour) instead of 24!
	if store.gets.Load() != 2 {
		t.Fatalf("expected 2 index GETs after compaction, got %d", store.gets.Load())
	}

	blocksSubAfter, err := makeReader().Search(ctx, sqSub)
	if err != nil {
		t.Fatal(err)
	}
	gotSub := decodeQuerySamples(t, blocksSubAfter, sqSub.MinTimestamp, sqSub.MaxTimestamp)
	if fmt.Sprint(gotSub) != fmt.Sprint(wantSub) {
		t.Fatalf("sub-range query mismatch after compaction:\ngot:  %v\nwant: %v", gotSub, wantSub)
	}
}

// TestCompactionMeasurement90Days measures GET count, downloaded bytes, catalog
// plan size, and latency for a 90-day (2,160 hourly windows) query before and
// after compacting into 24-hour spans (Issue #45 criterion 1).
func TestCompactionMeasurement90Days(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	hourMS := int64(time.Hour / time.Millisecond)
	origin := (1700000000000 / hourMS) * hourMS
	tenant := pack.Tenant{AccountID: 1, ProjectID: 0}
	fp := strings.Repeat("b", 64)
	contract := catalog.Contract{
		CoverageStart: origin,
		WindowMS:      hourMS,
		DedupMS:       1,
		AgeMS:         2 * hourMS,
		LatenessMS:    hourMS,
		Tenants:       []string{tenant.String()},
		Sources:       []catalog.Source{{ID: "hot", Fingerprint: fp}},
	}
	blobDir := filepath.Join(root, "blobs")
	localBlobs, err := objectstore.NewLocal(blobDir, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	store := &countingStore{Local: localBlobs}
	blobLoc := catalog.BlobLocator{Type: "local", Path: blobDir}
	db, err := catalog.CreateSQLite(ctx, filepath.Join(root, "catalog"), "measure-90d", contract, blobLoc)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Default to 3 days (72 hourly windows) in ordinary go test; set
	// VMTIER_MEASURE_COMPACTION_90D=1 for the full 90-day (2,160-window) measurement.
	days := int64(3)
	if os.Getenv("VMTIER_MEASURE_COMPACTION_90D") == "1" {
		days = 90
	}
	hours := days * 24
	const numSeries = 5
	labels := make([]map[string]string, numSeries)
	names := make([][]byte, numSeries)
	for s := range numSeries {
		labels[s] = map[string]string{"__name__": "node_cpu_seconds_total", "host": fmt.Sprintf("node-%02d", s)}
		names[s] = pack.MetricName(tenant, labels[s]).MarshalNoAccountIDProjectID(nil)
	}

	var gen uint64
	for h := int64(0); h < hours; h++ {
		wStart := origin + h*hourMS
		wEnd := wStart + hourMS
		series := make([]pack.CompactedSeries, numSeries)
		for s := range numSeries {
			series[s] = pack.CompactedSeries{
				Labels:     labels[s],
				NativeName: names[s],
				Samples: []pack.DecimalSample{
					pack.DecimalSampleFromFloat(wStart+60_000, float64(h*100+int64(s))),
					pack.DecimalSampleFromFloat(wStart+1800_000, float64(h*100+int64(s))+0.5),
				},
			}
		}
		gen = publishSyntheticWindow(t, ctx, db, store, tenant, "hot", gen, wStart, wEnd, series)
	}

	newReader := func() *cold.Reader {
		return &cold.Reader{
			Store:              store,
			Repository:         db,
			BlobLocator:        blobLoc,
			Tenants:            map[string]bool{tenant.String(): true},
			Sources:            []string{"hot"},
			SourceFingerprints: map[string]string{"hot": fp},
			CoverageStart:      origin,
			DedupMS:            1,
			LatenessMS:         hourMS,
			Age:                2 * time.Hour,
			Window:             time.Hour,
			CacheBytes:         0,
		}
	}

	sq := &storage.SearchQuery{
		AccountID: 1, ProjectID: 0,
		MinTimestamp: origin, MaxTimestamp: origin + hours*hourMS - 1,
		TagFilterss: [][]storage.TagFilter{{{Key: []byte("host"), Value: []byte("node-00")}}},
	}

	// Measure BEFORE compaction (uncached 90-day narrow query).
	planBefore, err := db.Select(ctx, catalog.Selection{Tenant: tenant.String(), Start: origin, End: origin + hours*hourMS})
	if err != nil {
		t.Fatal(err)
	}
	store.resetReads()
	t0 := time.Now()
	blocksBefore, err := newReader().Search(ctx, sq)
	if err != nil {
		t.Fatal(err)
	}
	durBefore := time.Since(t0)
	idxBefore, rangeBefore, bytesBefore := store.gets.Load(), store.rangeGets.Load(), store.readBytes.Load()
	want := decodeQuerySamples(t, blocksBefore, sq.MinTimestamp, sq.MaxTimestamp)

	// Compact all 90 days into 24-hour spans.
	comp := &archive.Compactor{
		Store:        store,
		Catalog:      db,
		TargetWindow: 24 * time.Hour,
		MaxSpans:     100,
	}
	res, err := comp.RunPass(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Spans != int(days) || res.ReplacedWindows != int(hours) {
		t.Fatalf("compacted %+v, want %d spans / %d windows", res, days, hours)
	}

	// Measure AFTER compaction (uncached 90-day narrow query).
	planAfter, err := db.Select(ctx, catalog.Selection{Tenant: tenant.String(), Start: origin, End: origin + hours*hourMS})
	if err != nil {
		t.Fatal(err)
	}
	store.resetReads()
	t1 := time.Now()
	blocksAfter, err := newReader().Search(ctx, sq)
	if err != nil {
		t.Fatal(err)
	}
	durAfter := time.Since(t1)
	idxAfter, rangeAfter, bytesAfter := store.gets.Load(), store.rangeGets.Load(), store.readBytes.Load()
	got := decodeQuerySamples(t, blocksAfter, sq.MinTimestamp, sq.MaxTimestamp)

	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatal("90-day query results differed after compaction")
	}
	if idxAfter*24 != idxBefore || rangeAfter*24 != rangeBefore {
		t.Fatalf("expected 24x GET reduction: before=(%d,%d) after=(%d,%d)", idxBefore, rangeBefore, idxAfter, rangeAfter)
	}
	t.Logf("90-day narrow query BEFORE compaction: plan_windows=%d index_gets=%d range_gets=%d total_gets=%d bytes=%d latency=%s",
		len(planBefore.Windows), idxBefore, rangeBefore, idxBefore+rangeBefore, bytesBefore, durBefore)
	t.Logf("90-day narrow query AFTER  compaction: plan_windows=%d index_gets=%d range_gets=%d total_gets=%d bytes=%d latency=%s (old_bytes=%d new_bytes=%d)",
		len(planAfter.Windows), idxAfter, rangeAfter, idxAfter+rangeAfter, bytesAfter, durAfter, res.OldBytes, res.NewBytes)
}

// Compaction keeps the configured limit of rows, which it would otherwise undo for the
// windows that it merges, and does not compact the result again.
func TestCompactorKeepsTheRowLimit(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	const hour = int64(3600000)
	tenant := pack.Tenant{AccountID: 1}
	contract := catalog.Contract{CoverageStart: 0, WindowMS: hour, DedupMS: 1, AgeMS: 2 * hour, LatenessMS: hour,
		Tenants: []string{tenant.String()}, Sources: []catalog.Source{{ID: "hot", Fingerprint: strings.Repeat("c", 64)}}}
	blobs, err := objectstore.NewLocal(filepath.Join(root, "blobs"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer blobs.Close()
	db, err := catalog.CreateSQLite(ctx, filepath.Join(root, "catalog"), "compact-rows", contract, catalog.BlobLocator{Type: "local", Path: filepath.Join(root, "blobs")})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	labels := map[string]string{"__name__": "m"}
	name := pack.MetricName(tenant, labels).MarshalNoAccountIDProjectID(nil)
	var gen uint64
	for h := range int64(2) {
		samples := make([]pack.DecimalSample, 200)
		for i := range samples {
			samples[i] = pack.DecimalSample{Timestamp: h*hour + int64(i)*1000, Value: int64(i)}
		}
		gen = publishSyntheticWindow(t, ctx, db, blobs, tenant, "hot", gen, h*hour, (h+1)*hour, []pack.CompactedSeries{{Labels: labels, NativeName: name, Samples: samples}})
	}
	comp := &archive.Compactor{Store: blobs, Catalog: db, TargetWindow: 2 * time.Hour, PackLimits: pack.Limits{MaxBlockRows: 150}}
	for pass, spans := range []int{1, 0} {
		if res, err := comp.RunPass(ctx); err != nil || res.Spans != spans {
			t.Fatalf("pass %d: %+v: %v", pass+1, res, err)
		}
	}
	plan, err := db.Select(ctx, catalog.Selection{Tenant: tenant.String(), Start: 0, End: 2 * hour})
	if err != nil || len(plan.Windows) != 1 || len(plan.Windows[0].Packs) != 1 {
		t.Fatalf("%+v: %v", plan, err)
	}
	data, err := blobs.Get(ctx, plan.Windows[0].Packs[0].IndexKey)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := pack.ParseIndex(data, pack.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	var rows []int
	for _, b := range idx.Series[0].Blocks {
		rows = append(rows, b.Rows)
	}
	if !slices.Equal(rows, []int{150, 150, 100}) {
		t.Fatalf("blocks of %v rows, want at most 150 each", rows)
	}
}

func TestCompactorDoesNotLoopOnMultiPackSpans(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	hourMS := int64(time.Hour / time.Millisecond)
	origin := (1700000000000 / hourMS) * hourMS
	tenant := pack.Tenant{AccountID: 1, ProjectID: 0}
	fp := strings.Repeat("c", 64)
	contract := catalog.Contract{
		CoverageStart: origin, WindowMS: hourMS, DedupMS: 1,
		AgeMS: 2 * hourMS, LatenessMS: hourMS,
		Tenants: []string{tenant.String()},
		Sources: []catalog.Source{{ID: "hot", Fingerprint: fp}},
	}
	local, err := objectstore.NewLocal(filepath.Join(root, "blobs"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	store := &countingStore{Local: local}
	blobLoc := catalog.BlobLocator{Type: "local", Path: filepath.Join(root, "blobs")}
	db, err := catalog.CreateSQLite(ctx, filepath.Join(root, "catalog"), "compact-multipack-noloop", contract, blobLoc)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	// Publish 2 hourly windows with 2 distinct series so MaxBlocks=1 forces the
	// compacted 2h span to commit as 2 packs.
	s0Labels := map[string]string{"__name__": "m", "i": "0"}
	s1Labels := map[string]string{"__name__": "m", "i": "1"}
	s0Name := pack.MetricName(tenant, s0Labels).MarshalNoAccountIDProjectID(nil)
	s1Name := pack.MetricName(tenant, s1Labels).MarshalNoAccountIDProjectID(nil)
	var gen uint64
	for h := int64(0); h < 2; h++ {
		wStart := origin + h*hourMS
		gen = publishSyntheticWindow(t, ctx, db, store, tenant, "hot", gen, wStart, wStart+hourMS, []pack.CompactedSeries{
			{Labels: s0Labels, NativeName: s0Name, Samples: []pack.DecimalSample{pack.DecimalSampleFromFloat(wStart+1000, float64(h+1))}},
			{Labels: s1Labels, NativeName: s1Name, Samples: []pack.DecimalSample{pack.DecimalSampleFromFloat(wStart+2000, float64(h+10))}},
		})
	}

	comp := &archive.Compactor{
		Store:        store,
		Catalog:      db,
		TargetWindow: 2 * time.Hour,
		PackLimits:   pack.Limits{MaxBlocks: 1},
	}
	res1, err := comp.RunPass(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res1.Spans != 1 || res1.NewPacks != 2 || res1.More {
		t.Fatalf("pass 1: %+v, want 1 span with 2 packs and More=false", res1)
	}

	// Pass 2 must be a complete no-op with zero object reads/writes.
	store.resetReads()
	beforeCounts, err := db.UnpublishedObjects(ctx)
	if err != nil {
		t.Fatal(err)
	}
	res2, err := comp.RunPass(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res2.Spans != 0 || res2.More || store.gets.Load() != 0 || store.rangeGets.Load() != 0 {
		t.Fatalf("pass 2 re-compacted multi-pack span: res=%+v gets=%d range=%d", res2, store.gets.Load(), store.rangeGets.Load())
	}
	afterCounts, err := db.UnpublishedObjects(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if afterCounts != beforeCounts {
		t.Fatalf("pass 2 created orphan ledger records: before=%+v after=%+v", beforeCounts, afterCounts)
	}
}

func TestCompactorSubdividesAndSkipsOnSampleLimit(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	hourMS := int64(time.Hour / time.Millisecond)
	origin := (1700000000000 / hourMS) * hourMS
	t1 := pack.Tenant{AccountID: 1, ProjectID: 0}
	t2 := pack.Tenant{AccountID: 2, ProjectID: 0}
	fp := strings.Repeat("d", 64)
	contract := catalog.Contract{
		CoverageStart: origin, WindowMS: hourMS, DedupMS: 1,
		AgeMS: 2 * hourMS, LatenessMS: hourMS,
		Tenants: []string{t1.String(), t2.String()},
		Sources: []catalog.Source{{ID: "hot", Fingerprint: fp}},
	}
	local, err := objectstore.NewLocal(filepath.Join(root, "blobs"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	store := &countingStore{Local: local}
	blobLoc := catalog.BlobLocator{Type: "local", Path: filepath.Join(root, "blobs")}
	db, err := catalog.CreateSQLite(ctx, filepath.Join(root, "catalog"), "compact-sample-subdivide", contract, blobLoc)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	lbl := map[string]string{"__name__": "dense"}
	name1 := pack.MetricName(t1, lbl).MarshalNoAccountIDProjectID(nil)
	name2 := pack.MetricName(t2, lbl).MarshalNoAccountIDProjectID(nil)
	var gen uint64
	// Tenant 1 has 4 hourly windows × 10 samples = 40 samples (> MaxSamples=25).
	for h := int64(0); h < 4; h++ {
		wStart := origin + h*hourMS
		rows := make([]pack.DecimalSample, 10)
		for i := range 10 {
			rows[i] = pack.DecimalSampleFromFloat(wStart+int64(i+1)*1000, float64(h*100+int64(i)))
		}
		gen = publishSyntheticWindow(t, ctx, db, store, t1, "hot", gen, wStart, wStart+hourMS, []pack.CompactedSeries{
			{Labels: lbl, NativeName: name1, Samples: rows},
		})
	}
	// Tenant 2 has 4 hourly windows × 2 samples = 8 samples (must not be starved!).
	for h := int64(0); h < 4; h++ {
		wStart := origin + h*hourMS
		gen = publishSyntheticWindow(t, ctx, db, store, t2, "hot", gen, wStart, wStart+hourMS, []pack.CompactedSeries{
			{Labels: lbl, NativeName: name2, Samples: []pack.DecimalSample{
				pack.DecimalSampleFromFloat(wStart+1000, float64(h)),
				pack.DecimalSampleFromFloat(wStart+2000, float64(h)+0.5),
			}},
		})
	}

	comp := &archive.Compactor{
		Store:        store,
		Catalog:      db,
		TargetWindow: 4 * time.Hour,
		MaxSamples:   25,
		MaxSpans:     10,
	}
	// Pass 1 subdivides tenant 1 (4->2 spans of 20 samples) AND compacts tenant 2 (4->1 span).
	res1, err := comp.RunPass(ctx)
	if err != nil {
		t.Fatalf("pass 1 failed on sample limit instead of subdividing: %v", err)
	}
	if res1.Spans != 3 || res1.ReplacedWindows != 8 {
		t.Fatalf("pass 1: %+v, want 3 spans / 8 replaced windows", res1)
	}

	// Pass 2 attempts tenant 1's remaining 2-span pair (40 > 25), marks it skipped without failing.
	res2, err := comp.RunPass(ctx)
	if err != nil || res2.Spans != 0 {
		t.Fatalf("pass 2: res=%+v err=%v", res2, err)
	}

	// Pass 3 skips tenant 1 immediately with zero S3 reads.
	store.resetReads()
	res3, err := comp.RunPass(ctx)
	if err != nil || res3.Spans != 0 || store.gets.Load() != 0 {
		t.Fatalf("pass 3 did not skip uncompactable pair: res=%+v gets=%d err=%v", res3, store.gets.Load(), err)
	}
}

// A backup taken before a compaction references the superseded objects. It
// stays usable until garbage collection deletes them. After that, a restore
// still succeeds with the same coverage, but queries over the compacted range
// fail with an error; a backup taken after the compaction is not affected
// (docs/adr/0038-backups-and-superseded-objects.md).
func TestCompactionInvalidatesOlderBackupAfterCollection(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	hourMS := time.Hour.Milliseconds()
	origin := (1700000000000 / (4 * hourMS)) * 4 * hourMS
	end := origin + 4*hourMS
	tenant := pack.Tenant{AccountID: 1}
	fp := strings.Repeat("e", 64)
	blobLoc := catalog.BlobLocator{Type: "local", Path: filepath.Join(root, "blobs")}
	store, err := objectstore.NewLocal(blobLoc.Path, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	catalogDir := filepath.Join(root, "catalog")
	db, err := catalog.CreateSQLite(ctx, catalogDir, "backup-compaction", catalog.Contract{
		CoverageStart: origin, WindowMS: hourMS, DedupMS: 1,
		AgeMS: 2 * hourMS, LatenessMS: hourMS,
		Tenants: []string{tenant.String()},
		Sources: []catalog.Source{{ID: "hot", Fingerprint: fp}},
	}, blobLoc)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	labels := map[string]string{"__name__": "backup_metric"}
	name := pack.MetricName(tenant, labels).MarshalNoAccountIDProjectID(nil)
	var gen uint64
	for start := origin; start < end; start += hourMS {
		gen = publishSyntheticWindow(t, ctx, db, store, tenant, "hot", gen, start, start+hourMS, []pack.CompactedSeries{
			{Labels: labels, NativeName: name, Samples: []pack.DecimalSample{pack.DecimalSampleFromFloat(start+1000, float64(gen+1))}},
		})
	}

	query := func(repo *catalog.SQLite) (map[string]map[int64]uint64, error) {
		reader := &cold.Reader{
			Store: store, Repository: repo, BlobLocator: blobLoc,
			Tenants: map[string]bool{tenant.String(): true},
			Sources: []string{"hot"}, SourceFingerprints: map[string]string{"hot": fp},
			CoverageStart: origin, DedupMS: 1, LatenessMS: hourMS,
			Age: 2 * time.Hour, Window: time.Hour,
		}
		blocks, err := reader.Search(ctx, &storage.SearchQuery{AccountID: 1, MinTimestamp: origin, MaxTimestamp: end - 1})
		if err != nil {
			return nil, err
		}
		return decodeQuerySamples(t, blocks, origin, end-1), nil
	}
	want, err := query(db)
	if err != nil || len(want) != 1 {
		t.Fatalf("query before compaction: %v %v", want, err)
	}
	requireSamples := func(step string, repo *catalog.SQLite) {
		t.Helper()
		if got, err := query(repo); err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: got %v, want %v, error %v", step, got, want, err)
		}
	}
	backup := func(name string) string {
		t.Helper()
		dir := filepath.Join(root, name)
		if err := db.Backup(ctx, dir); err != nil {
			t.Fatal(err)
		}
		return dir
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
	// collect moves the ledger times back by age and runs one pass with the
	// default minimum age of 24 hours.
	collect := func(age time.Duration) int {
		t.Helper()
		ledger, err := sql.Open("sqlite3", "file:"+filepath.Join(catalogDir, catalog.SQLiteFile))
		if err != nil {
			t.Fatal(err)
		}
		defer ledger.Close()
		if _, err := ledger.ExecContext(ctx, `UPDATE pending_objects SET created_ms=created_ms-?`, age.Milliseconds()); err != nil {
			t.Fatal(err)
		}
		result, err := (&archive.Collector{Store: store, Catalog: db, MinAge: 24 * time.Hour}).RunPass(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return result.Deleted
	}

	before := backup("backup-before")
	requireSamples("restore before the compaction", restore(before, "restored-before-compaction"))
	result, err := (&archive.Compactor{Store: store, Catalog: db, TargetWindow: 4 * time.Hour}).RunPass(ctx)
	if err != nil || result.Spans != 1 || result.ReplacedWindows != 4 {
		t.Fatalf("compaction: %+v %v", result, err)
	}
	after := backup("backup-after")

	if deleted := collect(23 * time.Hour); deleted != 0 {
		t.Fatalf("collection deleted %d objects before the minimum age", deleted)
	}
	requireSamples("older backup within the minimum age", restore(before, "restored-within-age"))

	if deleted := collect(2 * time.Hour); deleted != 8 {
		t.Fatalf("collection deleted %d objects, want the 8 superseded ones", deleted)
	}
	requireSamples("live catalog after the collection", db)
	requireSamples("newer backup after the collection", restore(after, "restored-newer"))
	stale := restore(before, "restored-stale")
	status, err := stale.Status(ctx)
	if err != nil || len(status.Coverage) != 1 || status.Coverage[0].Start != origin || status.Coverage[0].End != end {
		t.Fatalf("status of the older backup: %+v %v", status, err)
	}
	if got, err := query(stale); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("older backup after the collection: got %v, error %v, want %v", got, err, objectstore.ErrNotFound)
	}
}
