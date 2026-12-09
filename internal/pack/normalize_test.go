package pack

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"math/rand"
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
	if len(a) != len(b) {
		return false
	}
	for key, rows := range a {
		other, ok := b[key]
		if !ok || len(rows) != len(other) {
			return false
		}
		for i := range rows {
			if rows[i] != other[i] {
				return false
			}
		}
	}
	return true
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
			stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{1, 2}, start, end, Limits{}, 16, 1000, func(n int64) { peak, last = max(peak, n), n }, collectPacks(&normalized))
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
	if _, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{7, 8}, 200, 401, Limits{}, 4, 100, nil, collectPacks(&packs)); err != nil {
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
	stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{1, 2}, start, end, Limits{MaxBlocks: 1}, 3, 10, nil, collectPacks(&packs))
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
		// The cap counts every exported row, also the rows that clipping and
		// deduplication remove afterwards.
		"physical rows":   {export, Limits{}, 9, "physical sample"},
		"input bytes":     {export, Limits{MaxInputBytes: int64(len(export)) - 1}, 10, "input limit"},
		"truncated":       {export[:len(export)-1], Limits{}, 10, "native block"},
		"header mismatch": {nativeExport(start+1, end, records...), Limits{}, 10, "header"},
		"oversized block": {export, Limits{MaxBlockBytes: 4}, 10, "frame length"},
	} {
		t.Run(name, func(t *testing.T) {
			emitted := 0
			_, err := BuildNormalizedPacks(bytes.NewReader(tc.data), Tenant{1, 2}, start, end, tc.limits, 3, tc.maxSamples, nil, func(*Index, []byte) error {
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
	if _, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{1, 2}, start, end, Limits{}, 3, 10, nil, func(*Index, []byte) error { return callback }); !errors.Is(err, callback) || errors.Is(err, ErrNotNormalizable) {
		t.Fatalf("callback error: %v", err)
	}
	if _, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{1, 2}, start, end, Limits{}, 0, 10, nil, collectPacks(&packs)); err == nil {
		t.Fatal("invalid pack bound accepted")
	}
	if _, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{1, 2}, start, end, Limits{}, 3, 10, nil, nil); err == nil {
		t.Fatal("nil callback accepted")
	}
}

// Two exported blocks of one series whose decimal scales have no common
// lossless scale interleave after the merge. Each normalized block then holds
// a single sample, which needs more packs than the window may have, while the
// two exported blocks fit. The caller archives such a window unchanged.
func TestWindowThatCannotBeNormalizedKeepsThePhysicalPath(t *testing.T) {
	const start, end, rows = int64(0), int64(4000), 600
	odd, even := make([]int64, rows), make([]int64, rows)
	small, large := make([]int64, rows), make([]int64, rows)
	for i := range odd {
		even[i], odd[i] = int64(2*i), int64(2*i+1)
		small[i], large[i] = 3, 7
	}
	first, _ := nativeFixture(start, end, map[string]string{"__name__": "x"}, even, small, 0)
	second, _ := nativeFixture(start, end, map[string]string{"__name__": "x"}, odd, large, 40)
	export := append(append([]byte(nil), first...), second[16:]...)
	limits := Limits{MaxBlocks: 1}
	var physical, normalized []builtPack
	if err := BuildPacks(bytes.NewReader(export), Tenant{}, start, end, limits, 1024, 10000, collectPacks(&physical)); err != nil || len(physical) != 2 {
		t.Fatalf("physical packs=%d: %v", len(physical), err)
	}
	stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, limits, 1024, 10000, nil, collectPacks(&normalized))
	if !errors.Is(err, ErrNotNormalizable) || !strings.Contains(err.Error(), "pack count limit") {
		t.Fatalf("error: %v", err)
	}
	if stats.PhysicalSamples != 2*rows || stats.NativeInputBytes != int64(len(export)) {
		t.Fatalf("partial statistics lost: %+v", stats)
	}
	// With enough packs the same window is normalized into one-sample blocks
	// that return the same samples.
	normalized = nil
	stats, err = BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 1024, 10000, nil, collectPacks(&normalized))
	if err != nil || stats.StoredBlocks != 2*rows {
		t.Fatalf("stats=%+v err=%v", stats, err)
	}
	requireNormalized(t, normalized, start, end, stats)
	want, _ := queryView(t, physical, false)
	got, _ := queryView(t, normalized, false)
	if !sameView(want, got) {
		t.Fatal("query view differs")
	}
}

func TestOrdinaryNaNIsRejectedWithoutFallback(t *testing.T) {
	// Zero with a scale beyond the float64 range decodes to 0*Inf.
	export, _ := nativeFixture(0, 100, map[string]string{"__name__": "x"}, []int64{1, 2}, []int64{0, 0}, 400)
	_, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, 0, 100, Limits{}, 4, 100, nil, func(*Index, []byte) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "ordinary NaN") || errors.Is(err, ErrNotNormalizable) {
		t.Fatalf("error: %v", err)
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
// tie and conflict, both infinities and the stale marker.
var fuzzValues = []float64{0, 1, 2, -1, 0.5, 1e-9, 1e18, math.Inf(1), math.Inf(-1), decimal.StaleNaN}

// FuzzDeduplicationIgnoresOrderAndGrouping checks the property that makes
// normalization exact (ADR 0021): the 1 ms deduplicator returns the same
// samples for every order of the rows of one timestamp, and deduplicating a
// part of the rows first does not change the result. Stock vmselect merges
// the normalized Cold rows with Hot rows in an order vmtier does not control.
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
				if got[i].ts != want[i].ts || math.Float64bits(got[i].v) != math.Float64bits(want[i].v) {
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
		stats, err := BuildNormalizedPacks(bytes.NewReader(data), Tenant{3, 4}, 0, 100, limits, 1024, 10000000, nil, func(idx *Index, packData []byte) error {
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
			// fails only where the physical path fails, where it cannot store
			// the window, or on a value that no form can serve.
			if physicalErr == nil && !errors.Is(err, ErrNotNormalizable) && !errors.Is(err, errOrdinaryNaN) {
				t.Fatalf("normalization failed on an export that the physical path accepts: %v", err)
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
		want, _ := queryView(t, physical, false)
		reversed, _ := queryView(t, physical, true)
		got, _ := queryView(t, normalized, false)
		if !sameView(want, got) || !sameView(reversed, got) {
			t.Fatalf("query view differs:\nphysical   %v\nnormalized %v", want, got)
		}
	})
}
