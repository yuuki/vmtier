package pack

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"math/rand"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
)

// nativeRecord is one exported block of a series.
type nativeRecord struct {
	labels map[string]string
	ts     []int64
	values []float64
}

// floatRecord builds a record from float64 values as vmstorage stores them.
func floatRecord(name string, ts []int64, values ...float64) nativeRecord {
	return nativeRecord{labels: map[string]string{"__name__": name}, ts: ts, values: values}
}

// nativeExport frames records as one native export of the window [start,end).
func nativeExport(start, end int64, records ...nativeRecord) []byte {
	out := encoding.MarshalInt64(nil, start)
	out = encoding.MarshalInt64(out, end-1)
	for _, r := range records {
		name := MetricName(Tenant{}, r.labels).MarshalNoAccountIDProjectID(nil)
		values, scale := decimal.AppendFloatToDecimal(nil, r.values)
		var b storage.Block
		b.Init(&storage.TSID{}, r.ts, values, scale, 64)
		payload := b.MarshalPortable(nil)
		out = encoding.MarshalUint32(out, uint32(len(name)))
		out = append(out, name...)
		out = encoding.MarshalUint32(out, uint32(len(payload)))
		out = append(out, payload...)
	}
	return out
}

// builtPack is one emitted pack.
type builtPack struct {
	idx  *Index
	data []byte
}

func collectPacks(dst *[]builtPack) func(*Index, []byte) error {
	return func(idx *Index, data []byte) error {
		*dst = append(*dst, builtPack{idx, append([]byte(nil), data...)})
		return nil
	}
}

// viewSample is a sample as a query returns it: its float64 bits.
type viewSample struct {
	ts   int64
	bits uint64
}

// queryView returns what stock vmselect computes from packs for each series:
// every block is loaded as the gateway serves it, the rows of a series are
// merged in timestamp order, with rows of one timestamp in the given tie
// order, and deduplicated with the 1 ms interval. It also returns the number
// of rows that the gateway serves before deduplication.
func queryView(t *testing.T, packs []builtPack, reverseTies bool) (map[string][]viewSample, int) {
	t.Helper()
	type row struct {
		ts int64
		v  float64
	}
	rows := map[string][]row{}
	served := 0
	for _, p := range packs {
		for si, s := range p.idx.Series {
			key, _ := json.Marshal(s.Labels)
			for bi, ref := range s.Blocks {
				mb, err := LoadBlock(p.idx, si, bi, p.data[ref.Offset:ref.Offset+ref.Length])
				if err != nil {
					t.Fatalf("published block does not load: %v", err)
				}
				if mb == nil {
					continue
				}
				if err := mb.Block.UnmarshalData(); err != nil {
					t.Fatal(err)
				}
				ts, vs := mb.Block.AppendRowsWithTimeRangeFilter(nil, nil, storage.TimeRange{MinTimestamp: math.MinInt64, MaxTimestamp: math.MaxInt64})
				for i := range ts {
					rows[string(key)] = append(rows[string(key)], row{ts[i], vs[i]})
				}
				served += len(ts)
			}
		}
	}
	out := map[string][]viewSample{}
	for key, series := range rows {
		if reverseTies {
			for i, j := 0, len(series)-1; i < j; i, j = i+1, j-1 {
				series[i], series[j] = series[j], series[i]
			}
		}
		sort.SliceStable(series, func(i, j int) bool { return series[i].ts < series[j].ts })
		ts, vs := make([]int64, len(series)), make([]float64, len(series))
		for i, r := range series {
			ts[i], vs[i] = r.ts, r.v
		}
		ts, vs = storage.DeduplicateSamples(ts, vs, 1)
		for i := range ts {
			out[key] = append(out[key], viewSample{ts[i], math.Float64bits(vs[i])})
		}
	}
	return out, served
}

func sameView(a, b map[string][]viewSample) bool {
	return compareViews(a, b, false)
}

// sameViewExceptZeroSign also accepts zeros of different sign. The pinned
// deduplicator keeps the last zero of a timestamp whose greatest values are
// +0 and -0, so the sign of such a sample follows the order of the rows, in
// stock VictoriaMetrics as in the packs.
func sameViewExceptZeroSign(a, b map[string][]viewSample) bool {
	return compareViews(a, b, true)
}

func compareViews(a, b map[string][]viewSample, ignoreZeroSign bool) bool {
	if len(a) != len(b) {
		return false
	}
	const signBit = uint64(1) << 63
	for key, rows := range a {
		other, ok := b[key]
		if !ok || len(rows) != len(other) {
			return false
		}
		for i := range rows {
			zeros := ignoreZeroSign && rows[i].bits&^signBit == 0 && other[i].bits&^signBit == 0
			if rows[i].ts != other[i].ts || (rows[i].bits != other[i].bits && !zeros) {
				return false
			}
		}
	}
	return true
}

// blocksBySeries counts the stored blocks of each series.
func blocksBySeries(packs []builtPack) map[string]int {
	out := map[string]int{}
	for _, p := range packs {
		for _, s := range p.idx.Series {
			key, _ := json.Marshal(s.Labels)
			out[string(key)] += len(s.Blocks)
		}
	}
	return out
}

// requireNormalized asserts the stored form of normalized packs: every block
// lies inside the window, and no series holds two rows of one timestamp, so
// the rows that the gateway serves are exactly the samples of the query view.
func requireNormalized(t *testing.T, packs []builtPack, start, end int64, stats BuildStats) {
	t.Helper()
	view, served := queryView(t, packs, false)
	logical, stored, blocks := 0, 0, 0
	for _, rows := range view {
		logical += len(rows)
	}
	for _, p := range packs {
		if p.idx.Start != start || p.idx.End != end || p.idx.Version != FormatVersion {
			t.Fatalf("normalized pack changed the coverage or the format: %+v", p.idx)
		}
		for _, s := range p.idx.Series {
			for _, ref := range s.Blocks {
				if ref.MinTimestamp < start || ref.MaxTimestamp >= end {
					t.Fatalf("normalized block [%d,%d] leaves the window [%d,%d)", ref.MinTimestamp, ref.MaxTimestamp, start, end)
				}
				stored += ref.Rows
				blocks++
			}
		}
	}
	if stored != logical || served != logical {
		t.Fatalf("normalized packs store %d rows and serve %d, but a query returns %d samples", stored, served, logical)
	}
	if stats.StoredSamples != stored || stats.StoredBlocks != blocks {
		t.Fatalf("stored statistics %+v differ from the packs: rows=%d blocks=%d", stats, stored, blocks)
	}
}

func TestNormalizedPacksReturnTheSamplesOfPhysicalPacks(t *testing.T) {
	const start, end = int64(1000), int64(2000)
	stale := decimal.StaleNaN
	inf := math.Inf(1)
	seq := func(from, to, step int64) []int64 {
		var out []int64
		for ts := from; ts <= to; ts += step {
			out = append(out, ts)
		}
		return out
	}
	ramp := func(ts []int64, offset float64) []float64 {
		out := make([]float64, len(ts))
		for i := range ts {
			out[i] = offset + float64(i)
		}
		return out
	}
	crossing := seq(700, 2300, 100)
	for _, tc := range []struct {
		name            string
		records         []nativeRecord
		physical, store int
	}{
		{"replica overlap", []nativeRecord{
			floatRecord("x", seq(1000, 1900, 100), ramp(seq(1000, 1900, 100), 1)...),
			floatRecord("x", seq(1000, 1900, 100), ramp(seq(1000, 1900, 100), 1)...),
		}, 20, 10},
		{"conflicting replicas keep the greatest value", []nativeRecord{
			floatRecord("x", []int64{1000, 1100, 1200}, 1, 9, 3),
			floatRecord("x", []int64{1000, 1100, 1200}, 2, 4, 3),
		}, 6, 3},
		{"blocks that cross both window boundaries", []nativeRecord{
			floatRecord("x", crossing, ramp(crossing, 10)...),
			floatRecord("x", crossing, ramp(crossing, 10)...),
		}, 34, 10},
		{"boundary milliseconds", []nativeRecord{
			floatRecord("x", []int64{999, 1000, 1999, 2000}, 1, 2, 3, 4),
		}, 4, 2},
		{"a number replaces a stale marker of its timestamp", []nativeRecord{
			floatRecord("x", []int64{1000, 1100, 1200}, stale, 5, stale),
			floatRecord("x", []int64{1000, 1100, 1200}, 7, stale, stale),
		}, 6, 3},
		{"special values", []nativeRecord{
			floatRecord("x", []int64{1000, 1100, 1200, 1300}, inf, -inf, 1.5, -inf),
			floatRecord("x", []int64{1000, 1100, 1200, 1300}, 2, 3, inf, stale),
		}, 8, 4},
		{"counter reset", []nativeRecord{
			floatRecord("x", seq(1000, 1500, 100), 5, 6, 7, 0, 1, 2),
			floatRecord("x", seq(1300, 1900, 100), 0, 1, 2, 3, 4, 5, 6),
		}, 13, 10},
		{"different decimal scales", []nativeRecord{
			floatRecord("x", []int64{1000, 1200}, 0.001, 0.002),
			floatRecord("x", []int64{1100, 1300}, 1e9, 2e9),
			floatRecord("x", []int64{1400}, 1.5e-300),
			floatRecord("x", []int64{1500}, 1.5e300),
		}, 6, 6},
		{"several series", []nativeRecord{
			floatRecord("b", []int64{1000, 1100}, 1, 2),
			floatRecord("a", []int64{1000, 1100}, 3, 4),
			floatRecord("b", []int64{1100, 1200}, 2, 5),
			floatRecord("outside", []int64{100, 200}, 1, 2),
		}, 8, 5},
		{"only rows outside the window", []nativeRecord{
			floatRecord("x", []int64{0, 999}, 1, 2),
			floatRecord("x", []int64{2000, 3000}, 1, 2),
		}, 4, 0},
		{"empty", nil, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			export := nativeExport(start, end, tc.records...)
			var physical, normalized []builtPack
			physicalStats, err := BuildPacksMeasured(bytes.NewReader(export), Tenant{1, 2}, start, end, Limits{}, 16, 1000, collectPacks(&physical))
			if err != nil {
				t.Fatal(err)
			}
			peak, last := int64(0), int64(-1)
			stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{1, 2}, start, end, Limits{}, 16, 1000, NormalizerObserver{Retained: func(n int64) { peak, last = max(peak, n), n }}, collectPacks(&normalized))
			if err != nil {
				t.Fatal(err)
			}
			if stats.PhysicalSamples != tc.physical || stats.PhysicalSamples != physicalStats.PhysicalSamples || stats.Records != physicalStats.Records || stats.NativeInputBytes != int64(len(export)) || stats.NativeInputBytes != physicalStats.NativeInputBytes {
				t.Fatalf("input accounting differs: normalized %+v, physical %+v", stats, physicalStats)
			}
			if stats.StoredSamples != tc.store || stats.StoredSamples > physicalStats.StoredSamples {
				t.Fatalf("stored rows: normalized %+v, physical %+v", stats, physicalStats)
			}
			if (tc.store == 0) != (len(normalized) == 0) || (tc.store > 0 && peak == 0) || last != 0 {
				t.Fatalf("packs=%d peak=%d last=%d", len(normalized), peak, last)
			}
			requireNormalized(t, normalized, start, end, stats)
			for _, p := range normalized {
				requirePublishable(t, p.idx, p.data, Limits{})
			}
			want, _ := queryView(t, physical, false)
			reversed, _ := queryView(t, physical, true)
			got, _ := queryView(t, normalized, false)
			if !sameView(want, got) || !sameView(reversed, got) {
				t.Fatalf("query view differs:\nphysical   %v\nreversed   %v\nnormalized %v", want, reversed, got)
			}
		})
	}
}

func TestNormalizedPacksKeepNativeNamesAndDecimalPairs(t *testing.T) {
	labels := map[string]string{"__name__": "counter", "job": "j", "instance": "i", "aaa": "first"}
	// The values need all digits of the decimal mantissa: a conversion through
	// float64 would change them.
	export, _ := nativeFixture(200, 401, labels, []int64{100, 200, 300, 400, 500}, []int64{9007199254740991, 9007199254740992, 9007199254740993, -9007199254740993, 7}, -3)
	var packs []builtPack
	if _, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{7, 8}, 200, 401, Limits{}, 4, 100, NormalizerObserver{}, collectPacks(&packs)); err != nil {
		t.Fatal(err)
	}
	if len(packs) != 1 || len(packs[0].idx.Series) != 1 || len(packs[0].idx.Series[0].Blocks) != 1 {
		t.Fatalf("packs: %+v", packs)
	}
	want := MetricName(Tenant{}, labels).MarshalNoAccountIDProjectID(nil)
	if !bytes.Equal(packs[0].idx.Series[0].NativeName, want) {
		t.Fatal("native name changed")
	}
	pb, err := decodePortable(packs[0].data)
	if err != nil {
		t.Fatal(err)
	}
	if pb.scale != -3 || len(pb.ts) != 3 || pb.ts[0] != 200 || pb.ts[2] != 400 || pb.values[0] != 9007199254740992 || pb.values[1] != 9007199254740993 || pb.values[2] != -9007199254740993 {
		t.Fatalf("decimal pairs changed: %+v", pb)
	}
}

func TestNormalizedPacksRotateAndKeepInputBounds(t *testing.T) {
	const start, end = int64(100), int64(200)
	records := []nativeRecord{
		floatRecord("a", []int64{90, 100, 110}, 1, 2, 3),
		floatRecord("b", []int64{120, 130}, 3, 4),
		floatRecord("c", []int64{140, 200}, 5, 6),
		floatRecord("a", []int64{90, 100, 110}, 1, 2, 3),
	}
	export := nativeExport(start, end, records...)
	var packs []builtPack
	stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{1, 2}, start, end, Limits{MaxBlocks: 1}, 3, 10, NormalizerObserver{}, collectPacks(&packs))
	if err != nil || len(packs) != 3 || stats.PhysicalSamples != 10 || stats.StoredSamples != 5 || stats.StoredBlocks != 3 {
		t.Fatalf("rotation: packs=%d stats=%+v err=%v", len(packs), stats, err)
	}
	requireNormalized(t, packs, start, end, stats)
	// Series are placed in the order of their canonical labels, whatever the
	// order of the export.
	for i, name := range []string{"a", "b", "c"} {
		if got := packs[i].idx.Series[0].Labels["__name__"]; got != name {
			t.Fatalf("pack %d holds %q", i, got)
		}
	}
	for name, tc := range map[string]struct {
		data       []byte
		limits     Limits
		maxSamples int
		want       string
	}{
		// Five samples remain of the ten exported rows.
		"samples":         {export, Limits{}, 4, "sample"},
		"physical rows":   {export, Limits{MaxReadRows: 9}, 10, "physical sample"},
		"input bytes":     {export, Limits{MaxReadBytes: int64(len(export)) - 1}, 10, "input limit"},
		"truncated":       {export[:len(export)-1], Limits{}, 10, "native block"},
		"header mismatch": {nativeExport(start+1, end, records...), Limits{}, 10, "header"},
		"oversized block": {export, Limits{MaxBlockBytes: 4}, 10, "frame length"},
	} {
		t.Run(name, func(t *testing.T) {
			emitted := 0
			_, err := BuildNormalizedPacks(bytes.NewReader(tc.data), Tenant{1, 2}, start, end, tc.limits, 3, tc.maxSamples, NormalizerObserver{}, func(*Index, []byte) error {
				emitted++
				return nil
			})
			if err == nil || !strings.Contains(err.Error(), tc.want) || errors.Is(err, ErrNotNormalizable) {
				t.Fatalf("error: %v", err)
			}
			// A window is normalized only after its export ended successfully.
			if emitted != 0 {
				t.Fatalf("%d packs emitted before the failure", emitted)
			}
		})
	}
	callback := errors.New("upload failed")
	if _, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{1, 2}, start, end, Limits{}, 3, 10, NormalizerObserver{}, func(*Index, []byte) error { return callback }); !errors.Is(err, callback) || errors.Is(err, ErrNotNormalizable) {
		t.Fatalf("callback error: %v", err)
	}
	if _, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{1, 2}, start, end, Limits{}, 0, 10, NormalizerObserver{}, collectPacks(&packs)); err == nil {
		t.Fatal("invalid pack bound accepted")
	}
	if _, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{1, 2}, start, end, Limits{}, 3, 10, NormalizerObserver{}, nil); err == nil {
		t.Fatal("nil callback accepted")
	}
}

// scaleRecord frames one exported block of series x with raw decimal values.
func scaleRecord(ts []int64, value int64, scale int16) []byte {
	values := make([]int64, len(ts))
	for i := range values {
		values[i] = value
	}
	export, _ := nativeFixture(0, 1, map[string]string{"__name__": "x"}, ts, values, scale)
	return export[16:]
}

func exportOf(start, end int64, records ...[]byte) []byte {
	out := encoding.MarshalInt64(nil, start)
	out = encoding.MarshalInt64(out, end-1)
	for _, r := range records {
		out = append(out, r...)
	}
	return out
}

// Two exported blocks of one series whose decimal scales have no common
// lossless scale interleave after the merge. Each normalized block would hold
// a single sample: 1,200 blocks in place of two. The builder refuses that form
// before it emits a pack, and the caller archives the window unchanged.
func TestSeriesThatNeedsMoreBlocksThanItsExportIsNotNormalized(t *testing.T) {
	const start, end, rows = int64(0), int64(4000), 600
	odd, even := make([]int64, rows), make([]int64, rows)
	for i := range odd {
		even[i], odd[i] = int64(2*i), int64(2*i+1)
	}
	export := exportOf(start, end, scaleRecord(even, 3, 0), scaleRecord(odd, 7, 40))
	var physical, normalized []builtPack
	if err := BuildPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 1024, 10000, collectPacks(&physical)); err != nil || len(physical) != 1 {
		t.Fatalf("physical packs=%d: %v", len(physical), err)
	}
	peak, last := int64(0), int64(-1)
	stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 1024, 10000, NormalizerObserver{Retained: func(n int64) { peak, last = max(peak, n), n }}, collectPacks(&normalized))
	if !errors.Is(err, ErrNotNormalizable) || !strings.Contains(err.Error(), "more normalized blocks than its 2 exported blocks") {
		t.Fatalf("error: %v", err)
	}
	if len(normalized) != 0 {
		t.Fatalf("%d packs emitted for a window that is not normalized", len(normalized))
	}
	if stats.PhysicalSamples != 2*rows || stats.NativeInputBytes != int64(len(export)) || stats.StoredSamples != 0 {
		t.Fatalf("statistics: %+v", stats)
	}
	if peak < 2*rows*normalizerRowBytes || last != 0 {
		t.Fatalf("observed peak=%d last=%d", peak, last)
	}
}

// Exported blocks of different scales that follow each other are split only
// between them: the normalized form has one block for each run of samples
// that one scale can hold, not the many blocks of a repeated halving.
func TestNormalizedBlocksSplitOnlyWhereTheScaleForcesIt(t *testing.T) {
	const start, end, rows = int64(0), int64(20000), 5000
	first, second := make([]int64, rows), make([]int64, rows)
	for i := range first {
		first[i], second[i] = int64(i), int64(rows+i)
	}
	export := exportOf(start, end, scaleRecord(first, 3, 0), scaleRecord(second, 7, 40))
	var physical, normalized []builtPack
	if err := BuildPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 16, 100000, collectPacks(&physical)); err != nil {
		t.Fatal(err)
	}
	stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 16, 100000, NormalizerObserver{}, collectPacks(&normalized))
	if err != nil || stats.StoredBlocks != 2 || stats.StoredSamples != 2*rows {
		t.Fatalf("stats=%+v err=%v", stats, err)
	}
	requireNormalized(t, normalized, start, end, stats)
	for _, ref := range normalized[0].idx.Series[0].Blocks {
		if ref.Rows != rows {
			t.Fatalf("block of %d rows: the split is not at the change of scale", ref.Rows)
		}
	}
	want, _ := queryView(t, physical, false)
	got, _ := queryView(t, normalized, false)
	if !sameView(want, got) {
		t.Fatal("query view differs")
	}
}

// A lower limit of rows divides the blocks, and nothing else: the samples and the
// places where the samples force a new block stay.
func TestNormalizedBlocksKeepTheRowLimit(t *testing.T) {
	const start, end = int64(0), int64(100000)
	rng := rand.New(rand.NewSource(1))
	splits := 0
	for round := range 60 {
		var records [][]byte
		for ts := int64(rng.Intn(50)); ts < end; {
			rows := make([]int64, 1+rng.Intn(3000))
			for i := range rows {
				rows[i], ts = ts, ts+int64(1+rng.Intn(20))
			}
			records = append(records, scaleRecord(rows, int64(1+rng.Intn(9)), int16(40*rng.Intn(3))))
		}
		export := exportOf(start, end, records...)
		build := func(rows int) (map[string][]viewSample, []int, error) {
			var packs []builtPack
			stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{MaxBlockRows: rows}, 16, 1000000, NormalizerObserver{}, collectPacks(&packs))
			if err != nil {
				return nil, nil, err
			}
			requireNormalized(t, packs, start, end, stats)
			var blocks []int
			for _, ref := range packs[0].idx.Series[0].Blocks {
				blocks = append(blocks, ref.Rows)
			}
			view, _ := queryView(t, packs, false)
			return view, blocks, nil
		}
		want, whole, err := build(0)
		if err != nil {
			t.Fatal(err)
		}
		if len(whole) > len(records) {
			t.Fatalf("%d blocks for %d exported blocks", len(whole), len(records))
		}
		for _, limit := range []int{128, 1000, 1024, 8191} {
			got, blocks, err := build(limit)
			if err != nil {
				t.Fatalf("round %d, %d rows: %v", round, limit, err)
			}
			if !sameView(want, got) {
				t.Fatalf("round %d, %d rows: the samples changed", round, limit)
			}
			var divided []int
			for _, rows := range whole {
				for ; rows > limit; rows -= limit {
					divided = append(divided, limit)
				}
				divided = append(divided, rows)
			}
			if !slices.Equal(blocks, divided) {
				t.Fatalf("round %d: blocks of %v rows, want %v", round, blocks, divided)
			}
			if len(blocks) > len(whole) {
				splits++
			}
		}
	}
	if splits == 0 {
		t.Fatal("no limit divided a block")
	}
	for _, rows := range []int{-1, 1, MinBlockRows - 1, defaultBlockRows + 1} {
		if _, err := EffectiveLimits(Limits{MaxBlockRows: rows}); err == nil {
			t.Errorf("a limit of %d rows was accepted", rows)
		}
	}
}

// A run of samples of several scales is encoded with one scale, for which each value
// comes back exactly. A part of the run would get another scale for itself, and split
// at almost every sample. The limit of rows therefore divides the encoded run: it neither
// sends the window to the exported form nor multiplies the blocks of a compaction.
func TestRowLimitKeepsTheScaleOfARun(t *testing.T) {
	const start, end, rows = int64(0), int64(10000), 4000
	rng := rand.New(rand.NewSource(1))
	fine, coarse := make([]int64, 0, rows), make([]int64, rows)
	for len(fine) < rows {
		v := 1700000000*1e8 + rng.Int63n(1e11)
		if decimal.ToFloat(v*10, -9) != decimal.ToFloat(v, -8) {
			fine = append(fine, v*10)
		}
	}
	fine[0]++ // The only value with nine digits after the point keeps the scale of the run.
	even, odd := make([]int64, rows), make([]int64, rows)
	var samples []DecimalSample
	for i := range rows {
		even[i], odd[i], coarse[i] = int64(2*i), int64(2*i+1), 1700000000+int64(i%7)
		samples = append(samples, DecimalSample{Timestamp: even[i], Value: fine[i], Scale: -9}, DecimalSample{Timestamp: odd[i], Value: coarse[i]})
	}
	var records [][]byte
	for _, r := range []struct {
		ts, vs []int64
		scale  int16
	}{{even, fine, -9}, {odd, coarse, 0}} {
		export, _ := nativeFixture(start, end, map[string]string{"__name__": "x"}, r.ts, r.vs, r.scale)
		records = append(records, export[16:])
	}
	export := exportOf(start, end, records...)
	for _, limit := range []int{128, 1024, 4096, defaultBlockRows} {
		want := (2*rows + limit - 1) / limit
		var packs []builtPack
		stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{MaxBlockRows: limit}, 1, 10000, NormalizerObserver{}, collectPacks(&packs))
		if err != nil || stats.StoredBlocks != want {
			t.Fatalf("%d rows: %d blocks, want %d: %v", limit, stats.StoredBlocks, want, err)
		}
		l := DefaultLimits()
		l.MaxBlockRows = limit
		blocks, err := encodeCompactedBlocks(samples, l)
		if err != nil || len(blocks) != want {
			t.Fatalf("compaction, %d rows: %d blocks, want %d: %v", limit, len(blocks), want, err)
		}
		i := 0
		for _, block := range blocks {
			pb, err := decodePortable(block.payload)
			if err != nil {
				t.Fatal(err)
			}
			for j, v := range decimal.AppendDecimalToFloat(nil, pb.values, pb.scale) {
				if pb.ts[j] != samples[i].Timestamp || !sameCompactedValue(v, samples[i].Float64()) {
					t.Fatalf("%d rows: sample %d changed", limit, i)
				}
				i++
			}
		}
		if i != len(samples) {
			t.Fatalf("%d rows: %d samples of %d", limit, i, len(samples))
		}
	}
}

// Series whose samples no scale can join still leave the window to the exported form
// with a lower limit of rows.
func TestRowLimitDoesNotAdmitAlternatingScales(t *testing.T) {
	const start, end, rows = int64(0), int64(4000), 600
	odd, even := make([]int64, rows), make([]int64, rows)
	for i := range odd {
		even[i], odd[i] = int64(2*i), int64(2*i+1)
	}
	around := slices.Concat(even[:rows/2], even[rows/2+10:])
	for name, export := range map[string][]byte{
		"alternating": exportOf(start, end, scaleRecord(even, 3, 0), scaleRecord(odd, 7, 40)),
		// Three runs from two exported blocks: one block too many.
		"one inside the other": exportOf(start, end, scaleRecord(around, 3, 0), scaleRecord(even[rows/2:rows/2+10], 7, 40)),
	} {
		for _, limit := range []int{128, defaultBlockRows} {
			var packs []builtPack
			_, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{MaxBlockRows: limit}, 1024, 10000, NormalizerObserver{}, collectPacks(&packs))
			if !errors.Is(err, ErrNotNormalizable) || len(packs) != 0 {
				t.Fatalf("%s, %d rows: %d packs: %v", name, limit, len(packs), err)
			}
		}
	}
}

// A clipped block can need more bytes than the exported block that it comes
// from, so the normalized form can need more packs than the exported one. The
// builder finds that before it emits a pack.
func TestNormalizedBlocksThatDoNotFitThePacksEmitNothing(t *testing.T) {
	const start, end = int64(1000), int64(2000)
	var records []nativeRecord
	for _, name := range []string{"a", "b"} {
		ts, values := make([]int64, 400), make([]float64, 400)
		for i := range ts {
			ts[i], values[i] = int64(10*i), 5
		}
		records = append(records, nativeRecord{labels: map[string]string{"__name__": name}, ts: ts, values: values})
	}
	export := nativeExport(start, end, records...)
	var physical, normalized []builtPack
	if err := BuildPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 16, 10000, collectPacks(&physical)); err != nil || len(physical) != 1 {
		t.Fatalf("physical packs=%d: %v", len(physical), err)
	}
	stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 16, 10000, NormalizerObserver{}, collectPacks(&normalized))
	if err != nil || len(normalized) != 1 {
		t.Fatalf("normalized packs=%d: %v", len(normalized), err)
	}
	requireNormalized(t, normalized, start, end, stats)
	exported, clipped := physical[0].idx.Size, normalized[0].idx.Size
	if clipped <= exported {
		t.Skipf("the pinned codec stores the clipped blocks in %d bytes and the exported ones in %d", clipped, exported)
	}
	// One pack of the exported size holds the exported form only.
	limits := Limits{MaxPackBytes: exported}
	physical, normalized = nil, nil
	if err := BuildPacks(bytes.NewReader(export), Tenant{}, start, end, limits, 1, 10000, collectPacks(&physical)); err != nil || len(physical) != 1 {
		t.Fatalf("physical packs=%d: %v", len(physical), err)
	}
	_, err = BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, limits, 1, 10000, NormalizerObserver{}, collectPacks(&normalized))
	if !errors.Is(err, ErrNotNormalizable) || !strings.Contains(err.Error(), "pack count limit") {
		t.Fatalf("error: %v", err)
	}
	if len(normalized) != 0 {
		t.Fatalf("%d packs emitted for a window that is not normalized", len(normalized))
	}
}

// Zero with a scale beyond the float64 range decodes alone to 0*Inf, an
// ordinary NaN, but the batch decoder of the pinned VM serves a block of such
// zeros as zeros. The normalized form does not judge such a block: the
// exported form does.
func TestBlockThatOnlyTheBatchDecoderServesIsNotNormalized(t *testing.T) {
	export, _ := nativeFixture(0, 100, map[string]string{"__name__": "x"}, []int64{1, 2}, []int64{0, 0}, 400)
	emitted := 0
	_, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, 0, 100, Limits{}, 4, 100, NormalizerObserver{}, func(*Index, []byte) error {
		emitted++
		return nil
	})
	if !errors.Is(err, ErrNotNormalizable) || !strings.Contains(err.Error(), "ordinary NaN") || emitted != 0 {
		t.Fatalf("emitted=%d error: %v", emitted, err)
	}
	var physical []builtPack
	if err := BuildPacks(bytes.NewReader(export), Tenant{}, 0, 100, Limits{}, 4, 100, collectPacks(&physical)); err != nil {
		t.Fatal(err)
	}
	view, _ := queryView(t, physical, false)
	for _, rows := range view {
		for _, r := range rows {
			if r.bits != 0 {
				t.Fatalf("exported form serves %v", view)
			}
		}
	}
}

// A pack index rejects a label that is not valid UTF-8. The exported form
// meets that when it completes the pack; the normalized form must meet it
// before it emits an earlier pack of the window.
func TestInvalidLabelFailsBeforeAnyNormalizedPackIsEmitted(t *testing.T) {
	export := nativeExport(0, 100, floatRecord("a", []int64{1}, 1),
		nativeRecord{labels: map[string]string{"__name__": "b", "l": "\xff"}, ts: []int64{1}, values: []float64{1}})
	limits := Limits{MaxBlocks: 1}
	if err := BuildPacks(bytes.NewReader(export), Tenant{}, 0, 100, limits, 4, 100, func(*Index, []byte) error { return nil }); err == nil || !strings.Contains(err.Error(), "UTF-8") {
		t.Fatalf("exported form: %v", err)
	}
	emitted := 0
	_, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, 0, 100, limits, 4, 100, NormalizerObserver{}, func(*Index, []byte) error {
		emitted++
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "UTF-8") || emitted != 0 {
		t.Fatalf("emitted=%d error: %v", emitted, err)
	}
}

// A record without a row inside the window is not stored, so its native name
// must not fail the window: BuildPacks accepts a second label order there.
// Nothing of such a record is retained.
func TestRecordOutsideTheWindowDoesNotAffectTheNormalizedForm(t *testing.T) {
	const start, end = int64(1000), int64(2000)
	var a, b storage.MetricName
	a.MetricGroup, b.MetricGroup = []byte("x"), []byte("x")
	a.AddTag("p", "1")
	a.AddTag("q", "2")
	b.AddTag("q", "2")
	b.AddTag("p", "1")
	record := func(mn *storage.MetricName, ts ...int64) []byte {
		name := mn.MarshalNoAccountIDProjectID(nil)
		var blk storage.Block
		blk.Init(&storage.TSID{}, ts, make([]int64, len(ts)), 0, 64)
		payload := blk.MarshalPortable(nil)
		out := encoding.MarshalUint32(nil, uint32(len(name)))
		out = append(out, name...)
		out = encoding.MarshalUint32(out, uint32(len(payload)))
		return append(out, payload...)
	}
	export := exportOf(start, end, record(&a, 1100, 1200), record(&b, 900, 2100))
	var physical, normalized []builtPack
	if err := BuildPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 4, 100, collectPacks(&physical)); err != nil {
		t.Fatal(err)
	}
	stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 4, 100, NormalizerObserver{}, collectPacks(&normalized))
	if err != nil || stats.StoredSamples != 2 || stats.Records != 2 || stats.PhysicalSamples != 4 {
		t.Fatalf("stats=%+v err=%v", stats, err)
	}
	want, _ := queryView(t, physical, false)
	got, _ := queryView(t, normalized, false)
	if !sameView(want, got) {
		t.Fatal("query view differs")
	}
	// Both label orders inside the window fail in both forms.
	export = exportOf(start, end, record(&a, 1100), record(&b, 1200))
	if err := BuildPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 4, 100, func(*Index, []byte) error { return nil }); err == nil {
		t.Fatal("exported form accepted two label orders of one series")
	}
	if _, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 4, 100, NormalizerObserver{}, func(*Index, []byte) error { return nil }); err == nil || errors.Is(err, ErrNotNormalizable) {
		t.Fatalf("error: %v", err)
	}
	// A window whose every record lies outside retains nothing.
	peak := int64(0)
	export = exportOf(start, end, record(&a, 900, 2100), record(&b, 100))
	if stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 4, 100, NormalizerObserver{Retained: func(n int64) { peak = max(peak, n) }}, func(*Index, []byte) error { return nil }); err != nil || peak != 0 || stats.StoredSamples != 0 {
		t.Fatalf("peak=%d stats=%+v err=%v", peak, stats, err)
	}
}

// A negative value below the float64 range decodes to -0. When +0 and -0
// conflict at one timestamp, the pinned deduplicator keeps the last one, and
// the normalized form stores exactly that zero for the order of the export.
func TestConflictingZerosKeepTheSignThatThePinnedDeduplicatorSelects(t *testing.T) {
	value, scale := decimal.FromFloat(-1e-310)
	if f := decimal.ToFloat(value, scale); f != 0 || !math.Signbit(f) {
		t.Fatalf("%v is not a negative zero", f)
	}
	positive, negative := scaleRecord([]int64{10}, 0, 0), scaleRecord([]int64{10}, value, scale)
	signs := map[bool]int{}
	for _, export := range [][]byte{exportOf(0, 100, positive, negative), exportOf(0, 100, negative, positive)} {
		var physical, normalized []builtPack
		if err := BuildPacks(bytes.NewReader(export), Tenant{}, 0, 100, Limits{}, 16, 1000, collectPacks(&physical)); err != nil {
			t.Fatal(err)
		}
		stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, 0, 100, Limits{}, 16, 1000, NormalizerObserver{}, collectPacks(&normalized))
		if err != nil {
			t.Fatal(err)
		}
		requireNormalized(t, normalized, 0, 100, stats)
		want, _ := queryView(t, physical, false)
		got, _ := queryView(t, normalized, false)
		if !sameView(want, got) {
			t.Fatalf("physical %x, normalized %x", want, got)
		}
		for _, rows := range got {
			signs[rows[0].bits != 0]++
		}
	}
	if signs[true] != 1 || signs[false] != 1 {
		t.Fatalf("the two export orders must keep different zeros: %v", signs)
	}
}

func TestDeduplicateDecimalSamplesFollowsThePinnedSemantics(t *testing.T) {
	stale, _ := decimal.FromFloat(decimal.StaleNaN)
	infPos, _ := decimal.FromFloat(math.Inf(1))
	infNeg, _ := decimal.FromFloat(math.Inf(-1))
	d := func(ts, v int64, scale int16) DecimalSample { return DecimalSample{ts, v, scale} }
	for name, tc := range map[string]struct{ in, want []DecimalSample }{
		"greatest value":           {[]DecimalSample{d(1, 5, 0), d(1, 9, 0), d(1, 7, 0)}, []DecimalSample{d(1, 9, 0)}},
		"number after stale":       {[]DecimalSample{d(1, stale, 0), d(1, 2, 0)}, []DecimalSample{d(1, 2, 0)}},
		"number before stale":      {[]DecimalSample{d(1, 2, 0), d(1, stale, 0)}, []DecimalSample{d(1, 2, 0)}},
		"only stale markers":       {[]DecimalSample{d(1, stale, 0), d(1, stale, 0)}, []DecimalSample{d(1, stale, 0)}},
		"positive infinity":        {[]DecimalSample{d(1, infPos, 0), d(1, 2, 0), d(1, stale, 0)}, []DecimalSample{d(1, infPos, 0)}},
		"negative infinity":        {[]DecimalSample{d(1, infNeg, 0), d(1, stale, 0)}, []DecimalSample{d(1, infNeg, 0)}},
		"negative infinity loses":  {[]DecimalSample{d(1, infNeg, 0), d(1, -5, 0)}, []DecimalSample{d(1, -5, 0)}},
		"scales compare by value":  {[]DecimalSample{d(1, 15, -1), d(1, 2, 0), d(1, 1, 0)}, []DecimalSample{d(1, 2, 0)}},
		"unordered input":          {[]DecimalSample{d(3, 1, 0), d(1, 1, 0), d(2, 4, 0), d(1, 3, 0)}, []DecimalSample{d(1, 3, 0), d(2, 4, 0), d(3, 1, 0)}},
		"adjacent milliseconds":    {[]DecimalSample{d(1, 1, 0), d(2, 2, 0), d(3, 3, 0)}, []DecimalSample{d(1, 1, 0), d(2, 2, 0), d(3, 3, 0)}},
		"winner keeps its decimal": {[]DecimalSample{d(1, 25, -1), d(1, 1, 0)}, []DecimalSample{d(1, 25, -1)}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := DeduplicateDecimalSamples(append([]DecimalSample(nil), tc.in...))
			if err != nil || len(got) != len(tc.want) {
				t.Fatalf("got %v, want %v: %v", got, tc.want, err)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("got %v, want %v", got, tc.want)
				}
			}
		})
	}
	if got, err := DeduplicateDecimalSamples(nil); err != nil || got != nil {
		t.Fatalf("empty input: %v %v", got, err)
	}
}

// fuzzValues are the values of the deduplication fuzz target: numbers that
// tie and conflict, both zeros, both infinities and the stale marker.
var fuzzValues = []float64{0, math.Copysign(0, -1), 1, 2, -1, 0.5, 1e-9, 1e18, math.Inf(1), math.Inf(-1), decimal.StaleNaN}

// FuzzDeduplicationIgnoresOrderAndGrouping checks the property that makes
// normalization exact (ADR 0021): the 1 ms deduplicator returns the same
// samples for every order of the rows of one timestamp, and deduplicating a
// part of the rows first does not change the result. Stock vmselect merges
// the normalized Cold rows with Hot rows in an order vmtier does not control.
// The sign of a zero is the one exception: of +0 and -0 at one timestamp the
// deduplicator keeps the last one, whatever is archived.
func FuzzDeduplicationIgnoresOrderAndGrouping(f *testing.F) {
	f.Add([]byte{0, 1, 0, 9, 1, 2, 1, 9, 2, 9, 2, 9}, uint8(4), int64(1))
	f.Add([]byte{0, 7, 0, 8, 0, 1, 3, 3, 3, 4, 5, 9, 5, 0}, uint8(7), int64(42))
	f.Fuzz(func(t *testing.T, data []byte, split uint8, seed int64) {
		if len(data) > 512 {
			return
		}
		type row struct {
			ts int64
			v  float64
		}
		var rows []row
		for i := 0; i+1 < len(data); i += 2 {
			rows = append(rows, row{int64(data[i] % 16), fuzzValues[int(data[i+1])%len(fuzzValues)]})
		}
		dedup := func(in []row, rng *rand.Rand) []row {
			in = append([]row(nil), in...)
			rng.Shuffle(len(in), func(i, j int) { in[i], in[j] = in[j], in[i] })
			sort.SliceStable(in, func(i, j int) bool { return in[i].ts < in[j].ts })
			ts, vs := make([]int64, len(in)), make([]float64, len(in))
			for i, r := range in {
				ts[i], vs[i] = r.ts, r.v
			}
			ts, vs = storage.DeduplicateSamples(ts, vs, 1)
			out := make([]row, len(ts))
			for i := range ts {
				out[i] = row{ts[i], vs[i]}
			}
			return out
		}
		rng := rand.New(rand.NewSource(seed))
		want := dedup(rows, rng)
		cut := 0
		if len(rows) > 0 {
			cut = int(split) % (len(rows) + 1)
		}
		// The archived part is deduplicated first; the rest stands for the
		// rows that another storage node returns for the same series.
		merged := append(dedup(rows[:cut], rng), rows[cut:]...)
		for round := 0; round < 3; round++ {
			got := dedup(merged, rng)
			if len(got) != len(want) {
				t.Fatalf("got %v, want %v", got, want)
			}
			for i := range got {
				zeros := got[i].v == 0 && want[i].v == 0
				if got[i].ts != want[i].ts || (math.Float64bits(got[i].v) != math.Float64bits(want[i].v) && !zeros) {
					t.Fatalf("got %v, want %v", got, want)
				}
			}
		}
		for i := 1; i < len(want); i++ {
			if want[i].ts <= want[i-1].ts {
				t.Fatalf("a timestamp survived twice: %v", want)
			}
		}
	})
}

// FuzzBuildNormalizedPacks checks normalization against the physical path on
// arbitrary native exports: when both forms can be built, stock vmselect
// computes the same samples from them, bit for bit, and the normalized packs
// hold no row that a query cannot return.
func FuzzBuildNormalizedPacks(f *testing.F) {
	seeds := nativeSeeds()
	seeds = append(seeds,
		nativeExport(0, 100, floatRecord("x", []int64{0, 10, 20}, 1, decimal.StaleNaN, 3), floatRecord("x", []int64{0, 10, 20}, 2, 5, decimal.StaleNaN)),
		nativeExport(0, 100, floatRecord("x", []int64{-5, 0, 99, 100}, 1, 2, 3, 4), floatRecord("y", []int64{50}, math.Inf(1)), floatRecord("x", []int64{0, 99}, 1e-12, 1e12)),
		// Zeros of both signs at one timestamp, a block that only the batch
		// decoder serves, and scales without a common lossless scale.
		exportOf(0, 100, scaleRecord([]int64{10}, 0, 0), scaleRecord([]int64{10}, -1, -310), scaleRecord([]int64{10, 20}, 0, 0)),
		exportOf(0, 100, scaleRecord([]int64{1, 2}, 0, 400)),
		nativeExport(0, 100, floatRecord("a", []int64{1}, 1), nativeRecord{labels: map[string]string{"__name__": "b", "l": "\xff"}, ts: []int64{1}, values: []float64{1}}),
		exportOf(0, 100, scaleRecord([]int64{0, 2, 4}, 3, 0), scaleRecord([]int64{1, 3, 5}, 7, 40)),
		exportOf(0, 100, scaleRecord([]int64{0, 1, 2}, 3, 0), scaleRecord([]int64{3, 4, 5}, 7, 40), scaleRecord([]int64{-5, 100}, 1, 0)),
	)
	for _, seed := range seeds {
		f.Add(seed, uint8(0))
		f.Add(seed, uint8(3))
	}
	f.Fuzz(func(t *testing.T, data []byte, maxBlocks uint8) {
		if len(data) > 1<<16 {
			return
		}
		limits := fuzzLimits
		limits.MaxBlocks = int(maxBlocks%4) + 1
		var normalized []builtPack
		stats, err := BuildNormalizedPacks(bytes.NewReader(data), Tenant{3, 4}, 0, 100, limits, 1024, 10000000, NormalizerObserver{}, func(idx *Index, packData []byte) error {
			if len(idx.Series) == 0 {
				t.Fatal("empty pack emitted")
			}
			requirePublishable(t, idx, packData, limits)
			return collectPacks(&normalized)(idx, packData)
		})
		var physical []builtPack
		physicalStats, physicalErr := BuildPacksMeasured(bytes.NewReader(data), Tenant{3, 4}, 0, 100, limits, 1024, 10000000, collectPacks(&physical))
		if err != nil {
			// The normalized form adds no failure of the input itself: it
			// fails only where the physical path fails, or it leaves the
			// window to the physical path before it emits a pack.
			if physicalErr == nil && !errors.Is(err, ErrNotNormalizable) {
				t.Fatalf("normalization failed on an export that the physical path accepts: %v", err)
			}
			if errors.Is(err, ErrNotNormalizable) && len(normalized) != 0 {
				t.Fatalf("%d packs emitted for a window that is not normalized: %v", len(normalized), err)
			}
			return
		}
		requireNormalized(t, normalized, 0, 100, stats)
		if physicalErr != nil {
			return
		}
		if stats.PhysicalSamples != physicalStats.PhysicalSamples || stats.Records != physicalStats.Records || stats.NativeInputBytes != physicalStats.NativeInputBytes || stats.StoredSamples > physicalStats.StoredSamples {
			t.Fatalf("accounting differs: normalized %+v, physical %+v", stats, physicalStats)
		}
		// No series has more blocks than in the physical form.
		exported := blocksBySeries(physical)
		for key, blocks := range blocksBySeries(normalized) {
			if blocks > exported[key] {
				t.Fatalf("series %s has %d normalized blocks and %d exported blocks", key, blocks, exported[key])
			}
		}
		// The physical packs hold the rows of a series in the order of the
		// export, so their view in that order is what the pinned deduplicator
		// returns for the export. Another order of equal timestamps can only
		// change the sign of a zero.
		want, _ := queryView(t, physical, false)
		reversed, _ := queryView(t, physical, true)
		got, _ := queryView(t, normalized, false)
		if !sameView(want, got) || !sameViewExceptZeroSign(reversed, got) {
			t.Fatalf("query view differs:\nphysical   %v\nnormalized %v", want, got)
		}
	})
}
