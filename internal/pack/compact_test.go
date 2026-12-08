package pack

import (
	"math"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
)

func TestBuildCompactedPacksRoundTripAndLosslessSplit(t *testing.T) {
	tenant := Tenant{AccountID: 1, ProjectID: 2}
	labels := map[string]string{"__name__": "cpu_usage", "host": "a"}
	mn := MetricName(tenant, labels)
	nativeName := mn.MarshalNoAccountIDProjectID(nil)

	// Include extreme decimal scale jumps (1e-12 and 1e12), StaleNaN, +Inf, -Inf, and zero.
	// A single VM decimal scale cannot keep both 1e-12 and 1e12 lossless; the builder
	// must split into separate blocks so every sample round-trips bit-for-bit.
	ts := []int64{1000, 2000, 3000, 4000, 5000, 6000, 7000}
	vs := []float64{1e-12, 1e12, decimal.StaleNaN, math.Inf(1), math.Inf(-1), 0, 42.125}
	samples := make([]DecimalSample, len(ts))
	for i := range ts {
		samples[i] = DecimalSampleFromFloat(ts[i], vs[i])
	}

	var packs []struct {
		idx  *Index
		data []byte
	}
	stats, err := BuildCompactedPacks(tenant, 0, 10000, []CompactedSeries{{
		Labels:     labels,
		NativeName: nativeName,
		Samples:    samples,
	}}, DefaultLimits(), 8, func(idx *Index, data []byte) error {
		indexBytes, err := MarshalIndex(idx, DefaultLimits())
		if err != nil {
			return err
		}
		parsed, err := ParseIndex(indexBytes, DefaultLimits())
		if err != nil {
			return err
		}
		packs = append(packs, struct {
			idx  *Index
			data []byte
		}{idx: parsed, data: append([]byte(nil), data...)})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(packs) != 1 || stats.PhysicalSamples != len(ts) {
		t.Fatalf("unexpected pack count %d or stats %+v", len(packs), stats)
	}
	if len(packs[0].idx.Series) != 1 || len(packs[0].idx.Series[0].Blocks) < 2 {
		t.Fatalf("expected extreme scale jump to split into >=2 blocks, got %d", len(packs[0].idx.Series[0].Blocks))
	}
	var gotTS []int64
	var gotVS []float64
	idx := packs[0].idx
	for bi, b := range idx.Series[0].Blocks {
		mb, err := LoadBlock(idx, 0, bi, packs[0].data[b.Offset:b.Offset+b.Length])
		if err != nil {
			t.Fatal(err)
		}
		if err := mb.Block.UnmarshalData(); err != nil {
			t.Fatal(err)
		}
		bts, bvs := mb.Block.AppendRowsWithTimeRangeFilter(nil, nil, storage.TimeRange{MinTimestamp: 0, MaxTimestamp: 9999})
		gotTS = append(gotTS, bts...)
		gotVS = append(gotVS, bvs...)
	}
	if len(gotTS) != len(samples) {
		t.Fatalf("decoded %d samples, want %d", len(gotTS), len(samples))
	}
	for i, want := range samples {
		if gotTS[i] != want.Timestamp || !sameCompactedValue(gotVS[i], want.Float64()) {
			t.Fatalf("sample %d mismatch: got (%d,%v), want (%d,%v)", i, gotTS[i], gotVS[i], want.Timestamp, want.Float64())
		}
	}
}

func TestBuildCompactedPacksEmptyAndRotation(t *testing.T) {
	tenant := Tenant{AccountID: 7, ProjectID: 0}
	var called int
	stats, err := BuildCompactedPacks(tenant, 0, 3600000, nil, DefaultLimits(), 8, func(*Index, []byte) error {
		called++
		return nil
	})
	if err != nil || called != 0 || stats.PhysicalSamples != 0 {
		t.Fatalf("empty compaction: called=%d stats=%+v err=%v", called, stats, err)
	}

	// Force pack rotation by limiting MaxBlocks to 1 with > maxCompactedBlockRows rows.
	labels := map[string]string{"__name__": "m", "i": "1"}
	nativeName := MetricName(tenant, labels).MarshalNoAccountIDProjectID(nil)
	n := maxCompactedBlockRows + 10
	samples := make([]DecimalSample, n)
	for i := range n {
		samples[i] = DecimalSampleFromFloat(int64(i)*100, float64(i))
	}
	limits := DefaultLimits()
	limits.MaxBlocks = 1
	var packCount int
	_, err = BuildCompactedPacks(tenant, 0, int64(n)*100+1, []CompactedSeries{{
		Labels: labels, NativeName: nativeName, Samples: samples,
	}}, limits, 4, func(idx *Index, data []byte) error {
		packCount++
		return ValidateIndex(idx, limits)
	})
	if err != nil {
		t.Fatal(err)
	}
	if packCount != 2 {
		t.Fatalf("expected 2 rotated packs, got %d", packCount)
	}
}

func FuzzCompactBlockRoundTrip(f *testing.F) {
	f.Add(int64(1000), float64(1.5), int64(2000), float64(1e12), int64(3000), float64(1e-12))
	f.Add(int64(914), float64(0.3), int64(1924), float64(2.000000000028e+12), int64(3058), float64(3.3333333333332996e-13))
	f.Add(int64(0), decimal.StaleNaN, int64(1), math.Inf(1), int64(2), math.Inf(-1))
	f.Fuzz(func(t *testing.T, t0 int64, v0 float64, t1 int64, v1 float64, t2 int64, v2 float64) {
		ts := []int64{t0, t1, t2}
		vs := []float64{v0, v1, v2}
		for i := range ts {
			if ts[i] < 0 {
				ts[i] = -ts[i]
			}
			if ts[i] > math.MaxInt64/4 {
				ts[i] %= math.MaxInt64 / 4
			}
		}
		if ts[1] < ts[0] {
			ts[0], ts[1] = ts[1], ts[0]
		}
		if ts[2] < ts[1] {
			ts[1], ts[2] = ts[2], ts[1]
		}
		if ts[1] < ts[0] {
			ts[0], ts[1] = ts[1], ts[0]
		}
		samples := make([]DecimalSample, 3)
		for i := range vs {
			if math.IsNaN(vs[i]) {
				vs[i] = decimal.StaleNaN
			}
			samples[i] = DecimalSampleFromFloat(ts[i], vs[i])
		}
		blocks, err := encodeCompactedBlocks(samples, DefaultLimits().MaxBlockBytes)
		if err != nil {
			t.Fatalf("encodeCompactedBlocks(%v): %v", samples, err)
		}
		var gotTS []int64
		var gotVS []float64
		for _, blk := range blocks {
			pb, err := decodePortable(blk.payload)
			if err != nil {
				t.Fatalf("decodePortable: %v", err)
			}
			gotTS = append(gotTS, pb.ts...)
			gotVS = append(gotVS, decimal.AppendDecimalToFloat(nil, pb.values, pb.scale)...)
		}
		if len(gotTS) != len(samples) {
			t.Fatalf("decoded %d rows, want %d", len(gotTS), len(samples))
		}
		for i, want := range samples {
			if gotTS[i] != want.Timestamp || !sameCompactedValue(gotVS[i], want.Float64()) {
				t.Fatalf("row %d mismatch: got (%d,%v), want (%d,%v)", i, gotTS[i], gotVS[i], want.Timestamp, want.Float64())
			}
		}
	})
}

func TestCompactBlockLargeChunkAndAlternatingScales(t *testing.T) {
	// Exceed maxCompactedBlockRows (8192) with alternating scales and special
	// values to verify O(N) calibration and multi-chunk splitting parity.
	const n = maxCompactedBlockRows + 500
	samples := make([]DecimalSample, n)
	pattern := []float64{1e-6, 1.5, 1e6, 0, decimal.StaleNaN, math.Inf(1), math.Inf(-1), 2.5e-4, 42.0}
	for i := range n {
		samples[i] = DecimalSampleFromFloat(int64(1_000_000+i*1000), pattern[i%len(pattern)])
	}
	blocks, err := encodeCompactedBlocks(samples, DefaultLimits().MaxBlockBytes)
	if err != nil {
		t.Fatalf("encodeCompactedBlocks: %v", err)
	}
	if len(blocks) < 2 {
		t.Fatalf("expected >= 2 blocks for %d rows, got %d", n, len(blocks))
	}
	var gotTS []int64
	var gotVS []float64
	for _, blk := range blocks {
		pb, err := decodePortable(blk.payload)
		if err != nil {
			t.Fatalf("decodePortable: %v", err)
		}
		gotTS = append(gotTS, pb.ts...)
		gotVS = append(gotVS, decimal.AppendDecimalToFloat(nil, pb.values, pb.scale)...)
	}
	if len(gotTS) != n {
		t.Fatalf("decoded %d rows, want %d", len(gotTS), n)
	}
	for i, want := range samples {
		if gotTS[i] != want.Timestamp || !sameCompactedValue(gotVS[i], want.Float64()) {
			t.Fatalf("row %d mismatch: got (%d,%v), want (%d,%v)", i, gotTS[i], gotVS[i], want.Timestamp, want.Float64())
		}
	}
}
