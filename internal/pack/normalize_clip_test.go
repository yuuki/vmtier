package pack

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// wideExport returns an export in which every series has two replicas of one
// block of rows samples, 1 s apart from time zero, with values that do not
// compress well.
func wideExport(start, end int64, series, rows int) []byte {
	rng := rand.New(rand.NewSource(1))
	var records []nativeRecord
	for s := range series {
		ts, values := make([]int64, rows), make([]float64, rows)
		for i := range ts {
			ts[i], values[i] = int64(i)*1000, float64(rng.Intn(1_000_000))/100
		}
		r := floatRecord(fmt.Sprintf("m%03d", s), ts, values...)
		records = append(records, r, r)
	}
	return nativeExport(start, end, records...)
}

// Full blocks that reach far outside the window are the normal case for a
// series that is older than one block. Only their rows inside the window may
// count towards the bounds of the memory.
func TestNormalizerRetainsOnlyRowsInsideTheWindow(t *testing.T) {
	const start, end, series, rows, inside = int64(4_000_000), int64(4_100_000), 20, 8192, 100
	export := wideExport(start, end, series, rows)
	limits := Limits{MaxInputBytes: int64(len(export)) / 20}
	var peak int64
	var packs, want []builtPack
	stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, limits, 16, series*inside, NormalizerObserver{Retained: func(n int64) { peak = max(peak, n) }}, collectPacks(&packs))
	if err != nil {
		t.Fatal(err)
	}
	if stats.PhysicalSamples != 2*series*rows || stats.NativeInputBytes != int64(len(export)) || stats.StoredSamples != series*inside {
		t.Fatalf("statistics: %+v", stats)
	}
	if peak > int64(len(export))/10 {
		t.Fatalf("retained %d bytes of an export of %d bytes", peak, len(export))
	}
	requireNormalized(t, packs, start, end, stats)
	// The exported form of the same window has to hold every row.
	if err := BuildPacks(bytes.NewReader(export), Tenant{}, start, end, limits, 16, 2*series*rows, collectPacks(&want)); err == nil {
		t.Fatal("the exported form fits the input limit; the test shows nothing")
	}
	want = nil
	if err := BuildPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 16, 2*series*rows, collectPacks(&want)); err != nil {
		t.Fatal(err)
	}
	wantView, _ := queryView(t, want, false)
	gotView, _ := queryView(t, packs, false)
	if len(gotView) != series || !sameView(wantView, gotView) {
		t.Fatal("clipping on arrival changed the samples of the window")
	}
}

// An exceeded bound must fail the window before a pack is emitted, and must
// not send it to the exported form, which has lower bounds.
func TestNormalizerBoundsFailBeforeAnyPack(t *testing.T) {
	const start, end, series, rows, inside = int64(4_000_000), int64(4_100_000), 4, 8192, 100
	export := wideExport(start, end, series, rows)
	refused := errors.New("refused by the observer")
	for name, tc := range map[string]struct {
		limits     Limits
		maxSamples int
		observer   NormalizerObserver
		want       string
	}{
		"at the bounds":        {Limits{MaxReadBytes: int64(len(export)), MaxReadRows: 2 * series * rows}, series * inside, NormalizerObserver{}, ""},
		"bytes read":           {Limits{MaxReadBytes: int64(len(export)) - 1}, series * inside, NormalizerObserver{}, "input limit"},
		"rows read":            {Limits{MaxReadRows: 2*series*rows - 1}, series * inside, NormalizerObserver{}, "physical samples read"},
		"rows retained":        {Limits{MaxInputBytes: 500}, series * inside, NormalizerObserver{}, "inside the window exceed the input limit"},
		"far below the export": {Limits{MaxReadBytes: int64(len(export)) / 3}, series * inside, NormalizerObserver{}, "bytes read"},
		"deduplicated samples": {Limits{}, series*inside - 1, NormalizerObserver{}, "deduplicated samples"},
		"rows of one series":   {Limits{}, 2*inside - 1, NormalizerObserver{}, "one series"},
		"observer":             {Limits{}, series * inside, NormalizerObserver{Series: func(map[string]string, []DecimalSample) error { return refused }}, refused.Error()},
	} {
		t.Run(name, func(t *testing.T) {
			var packs []builtPack
			_, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, tc.limits, 16, tc.maxSamples, tc.observer, collectPacks(&packs))
			if tc.want == "" {
				if err != nil || len(packs) != 1 {
					t.Fatalf("packs=%d: %v", len(packs), err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.want) || errors.Is(err, ErrNotNormalizable) || len(packs) != 0 {
				t.Fatalf("packs=%d: %v", len(packs), err)
			}
		})
	}
}

func TestNormalizerShowsEachDeduplicatedSeries(t *testing.T) {
	const start, end = int64(100), int64(200)
	export := nativeExport(start, end,
		floatRecord("b", []int64{90, 100, 199, 200}, 1, 2, 3, 4),
		floatRecord("a", []int64{150}, 7),
		floatRecord("b", []int64{100, 150}, 5, 6))
	var got []string
	observer := NormalizerObserver{Series: func(labels map[string]string, samples []DecimalSample) error {
		line := labels["__name__"]
		for _, s := range samples {
			line += fmt.Sprintf(" %d=%v", s.Timestamp, s.Float64())
		}
		got = append(got, line)
		return nil
	}}
	if _, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 4, 100, observer, func(*Index, []byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if want := []string{"a 150=7", "b 100=5 150=6 199=3"}; !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// Whatever clipBlock returns, its rows inside the window are those of the
// exported block: the same decimal pairs, not only the same float64 values.
func TestClipBlockKeepsDecimalPairs(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	special := []int64{0, 1<<63 - 1, -1 << 63, 1<<63 - 2, -1<<63 + 1, 9007199254740993, 120, -120}
	left, right := 0, 0
	for range 3000 {
		n := 1 + rng.Intn(300)
		if rng.Intn(20) == 0 {
			n = 8192
		}
		ts, values := make([]int64, n), make([]int64, n)
		at := int64(rng.Intn(50))
		mode := rng.Intn(4)
		for i := range ts {
			at += int64(rng.Intn(4)) // equal timestamps occur in exported blocks
			ts[i] = at
			switch mode {
			case 0:
				values[i] = special[rng.Intn(len(special))]
			case 1:
				values[i] = int64(i) * 100
			case 2:
				values[i] = int64(rng.Uint64())
			default:
				values[i] = 5
			}
		}
		scale := int16(rng.Intn(800) - 400)
		_, payload := nativeFixture(0, 1, map[string]string{"__name__": "x"}, ts, values, scale)
		pb, err := decodePortable(payload)
		if err != nil {
			t.Fatal(err)
		}
		start := int64(rng.Intn(int(at) + 2))
		w := &normalizedWindow{start: start, end: start + 1 + int64(rng.Intn(int(at)+2))}
		lo, hi := w.bounds(pb.ts)
		if lo == hi {
			continue
		}
		clipped := clipBlock(pb, lo, hi, payload)
		if len(clipped) > len(payload) {
			t.Fatalf("clipping grew a block from %d to %d bytes", len(payload), len(clipped))
		}
		got, err := decodePortable(clipped)
		if err != nil {
			t.Fatal(err)
		}
		glo, ghi := w.bounds(got.ts)
		if got.scale != pb.scale || !slices.Equal(got.ts[glo:ghi], pb.ts[lo:hi]) || !slices.Equal(got.values[glo:ghi], pb.values[lo:hi]) {
			t.Fatalf("clipping changed rows %d:%d of a block of %d rows", lo, hi, n)
		}
		if len(got.ts) == n {
			continue
		}
		if len(got.ts) != hi-lo {
			t.Fatalf("a clipped block holds %d rows for %d rows inside the window", len(got.ts), hi-lo)
		}
		if hi == n {
			left++
		}
		if lo == 0 {
			right++
		}
	}
	if left < 100 || right < 100 {
		t.Fatalf("only %d and %d blocks that cross one boundary were clipped", left, right)
	}
}

// The names of the series count towards the limit of the retained input.
func TestNormalizerCountsSeriesNames(t *testing.T) {
	const start, end = int64(0), int64(100)
	var records []nativeRecord
	names, blocks := 0, 0
	for i := range 50 {
		r := floatRecord(fmt.Sprintf("%s%02d", strings.Repeat("n", 400), i), []int64{1}, 1)
		frame := nativeExport(start, end, r)
		name := len(MetricName(Tenant{}, r.labels).MarshalNoAccountIDProjectID(nil))
		names, blocks = names+name, blocks+len(frame)-16-8-name
		records = append(records, r)
	}
	export := nativeExport(start, end, records...)
	for _, missing := range []int64{0, 1} {
		_, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{MaxInputBytes: int64(names+blocks) - missing}, 16, 100, NormalizerObserver{}, func(*Index, []byte) error { return nil })
		if (err == nil) != (missing == 0) || err != nil && !strings.Contains(err.Error(), "inside the window exceed the input limit") {
			t.Fatalf("limit %d bytes below the retained input: %v", missing, err)
		}
	}
}

// Each series needs a normalized block, so a window with too many series
// cannot be normalized. The normalizer finds that out before the export ends,
// keeps nothing from then on, and still counts the whole export.
func TestNormalizerDropsAWindowWithTooManySeries(t *testing.T) {
	const start, end, fit = int64(0), int64(100), 20
	for name, tc := range map[string]struct{ series, limit int }{
		"by count": {200, fit * normalizedBlockOverhead},
		// The blocks fit by their count, but not with their bytes.
		"by bytes": {fit, fit*normalizedBlockOverhead + 1},
	} {
		t.Run(name, func(t *testing.T) {
			var records []nativeRecord
			for i := range tc.series {
				records = append(records, floatRecord(fmt.Sprintf("m%03d", i), []int64{1}, 1))
			}
			export := nativeExport(start, end, records...)
			peak, last := int64(0), int64(-1)
			var packs []builtPack
			stats, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{MaxInputBytes: int64(tc.limit)}, 16, 1000, NormalizerObserver{Retained: func(n int64) { peak, last = max(peak, n), n }}, collectPacks(&packs))
			if !errors.Is(err, ErrNotNormalizable) || !strings.Contains(err.Error(), "normalized blocks exceed the input limit") || len(packs) != 0 {
				t.Fatalf("packs=%d: %v", len(packs), err)
			}
			if stats.PhysicalSamples != tc.series || stats.NativeInputBytes != int64(len(export)) {
				t.Fatalf("statistics: %+v", stats)
			}
			if peak > fit*600 || last != 0 {
				t.Fatalf("observed peak=%d last=%d", peak, last)
			}
		})
	}
}

// A limit of the samples decides before a series that is not normalizable,
// wherever that series is in the order of the labels.
func TestSampleLimitDecidesBeforeNormalization(t *testing.T) {
	const start, end = int64(0), int64(4000)
	odd, even := make([]int64, 600), make([]int64, 600)
	for i := range odd {
		even[i], odd[i] = int64(2*i), int64(2*i+1)
	}
	for _, other := range []string{"a", "z"} { // before and after the series "x"
		export := exportOf(start, end, scaleRecord(even, 3, 0), scaleRecord(odd, 7, 40), nativeExport(start, end, floatRecord(other, []int64{1, 2}, 1, 2))[16:])
		for limit, notNormalizable := range map[int]bool{1202: true, 1201: false} {
			_, err := BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 16, limit, NormalizerObserver{}, func(*Index, []byte) error { return nil })
			if err == nil || errors.Is(err, ErrNotNormalizable) != notNormalizable {
				t.Fatalf("limit of %d samples with series %q: %v", limit, other, err)
			}
		}
	}
}
