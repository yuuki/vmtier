package pack

import (
	"bytes"
	"fmt"
	"strconv"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
)

// This codec microbenchmark is intentionally separate from S3/HTTP throughput.
// 1,000 series, 128 samples per series, 1-second scrape, 2 indexed labels.
func benchmarkNative() []byte {
	data := encoding.MarshalInt64(nil, 0)
	data = encoding.MarshalInt64(data, 128000-1)
	ts := make([]int64, 128)
	vs := make([]int64, 128)
	for i := range ts {
		ts[i] = int64(i) * 1000
		vs[i] = int64(i*i*17 + i%7)
	}
	for i := 0; i < 1000; i++ {
		b, _ := nativeFixture(0, 128000, map[string]string{"__name__": "benchmark_counter", "instance": strconv.Itoa(i)}, ts, vs, -3)
		data = append(data, b[16:]...)
	}
	return data
}

func BenchmarkBuildNativePack(b *testing.B) {
	native := benchmarkNative()
	b.SetBytes(int64(len(native)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := Build(bytes.NewReader(native), Tenant{1, 0}, 0, 128000, Limits{}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPortableToWire(b *testing.B) {
	native := benchmarkNative()
	idx, data, err := Build(bytes.NewReader(native), Tenant{1, 0}, 0, 128000, Limits{})
	if err != nil {
		b.Fatal(err)
	}
	ref := idx.Series[0].Blocks[0]
	payload := data[ref.Offset : ref.Offset+ref.Length]
	b.SetBytes(int64(len(payload)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := LoadBlock(idx, 0, 0, payload); err != nil {
			b.Fatal(err)
		}
	}
}

// Every Cold query that misses the cache parses and validates the index of each
// selected pack before any Range GET.
func BenchmarkParseIndex(b *testing.B) {
	idx, _, err := Build(bytes.NewReader(benchmarkNative()), Tenant{1, 0}, 0, 128000, Limits{})
	if err != nil {
		b.Fatal(err)
	}
	encoded, err := MarshalIndex(idx, Limits{})
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(encoded)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ParseIndex(encoded, Limits{}); err != nil {
			b.Fatal(err)
		}
	}
}

// replicatedWindowExport returns the native export of a one-hour window as a
// Hot cluster with two replicas returns it: each series has a two-hour block
// on each storage node, so three of four exported rows cannot be returned by
// a query of the window.
func replicatedWindowExport(series int) (export []byte, start, end int64) {
	const interval, hour = int64(30000), int64(3600000)
	start, end = 10*hour, 11*hour
	ts := make([]int64, 2*hour/interval)
	values := make([]float64, len(ts))
	records := make([]nativeRecord, 0, 2*series)
	for i := 0; i < series; i++ {
		for j := range ts {
			ts[j] = start - hour + int64(j)*interval
			values[j] = float64(i*100 + j%97)
		}
		record := nativeRecord{labels: map[string]string{"__name__": "load", "instance": fmt.Sprintf("%05d", i)}, ts: append([]int64(nil), ts...), values: append([]float64(nil), values...)}
		records = append(records, record, record)
	}
	return nativeExport(start, end, records...), start, end
}

// BenchmarkBuildWindowForms compares the exported and the normalized form of
// one replicated window: the build cost, and the rows and bytes of the packs.
func BenchmarkBuildWindowForms(b *testing.B) {
	export, start, end := replicatedWindowExport(2000)
	discard := func(*Index, []byte) error { return nil }
	for _, form := range []string{"exported", "normalized"} {
		b.Run(form, func(b *testing.B) {
			b.SetBytes(int64(len(export)))
			b.ReportAllocs()
			var stats BuildStats
			var err error
			for i := 0; i < b.N; i++ {
				if form == "normalized" {
					stats, err = BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 1024, 5000000, nil, discard)
				} else {
					stats, err = BuildPacksMeasured(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 1024, 5000000, discard)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(stats.StoredSamples), "stored_rows")
			b.ReportMetric(float64(stats.PhysicalSamples), "exported_rows")
		})
	}
}
