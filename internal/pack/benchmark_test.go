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
					stats, err = BuildNormalizedPacks(bytes.NewReader(export), Tenant{}, start, end, Limits{}, 1024, 5000000, NormalizerObserver{}, discard)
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

// indexBenchmarkPack builds one pack at the default series limit: 10,000
// series with eight labels, 200 metric names, a pod label with a value for
// each series, and one block of 240 samples for each series.
func indexBenchmarkPack(b *testing.B) (*Index, []byte) {
	b.Helper()
	const interval, hour = int64(15000), int64(3600000)
	start, end := 10*hour, 11*hour
	ts := make([]int64, hour/interval)
	values := make([]float64, len(ts))
	records := make([]nativeRecord, 0, 10000)
	for i := 0; i < cap(records); i++ {
		for j := range ts {
			ts[j] = start + int64(j)*interval
			values[j] = float64(i*100 + j%97)
		}
		records = append(records, nativeRecord{labels: map[string]string{
			"__name__":  fmt.Sprintf("http_server_request_duration_seconds_bucket_%03d", i%200),
			"job":       fmt.Sprintf("kubernetes-pods-%d", i%7),
			"instance":  fmt.Sprintf("10.%d.%d.%d:9100", i%250, (i/250)%250, i%13),
			"namespace": fmt.Sprintf("team-%02d", i%40),
			"pod":       fmt.Sprintf("service-%04d-7d9f8c6b5-%05d", i%500, i),
			"container": fmt.Sprintf("app-%d", i%20),
			"le":        strconv.Itoa(i % 15),
			"cluster":   "prod-ap-northeast-1",
		}, ts: append([]int64(nil), ts...), values: append([]float64(nil), values...)})
	}
	idx, data, err := Build(bytes.NewReader(nativeExport(start, end, records...)), Tenant{1, 0}, start, end, Limits{})
	if err != nil {
		b.Fatal(err)
	}
	return idx, data
}

// BenchmarkIndexSteps separates the steps of a selective Cold query on one
// pack (issue #85): decoding the index, selecting the series of two equality
// matchers (50 of 10,000), and decoding one selected block. The JSON index
// is decoded completely before its series are scanned; the binary index is
// opened in place and only the selected series are decoded.
func BenchmarkIndexSteps(b *testing.B) {
	idx, data := indexBenchmarkPack(b)
	jsonIndex, err := MarshalIndex(idx, Limits{})
	if err != nil {
		b.Fatal(err)
	}
	binaryIndex, err := MarshalBinaryIndex(idx, Limits{})
	if err != nil {
		b.Fatal(err)
	}
	const metric, namespace, want = "http_server_request_duration_seconds_bucket_007", "team-07", 50
	b.Run("json/decode", func(b *testing.B) {
		b.SetBytes(int64(len(jsonIndex)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := ParseIndex(jsonIndex, Limits{}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("json/select", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			selected := 0
			for _, s := range idx.Series {
				if s.Labels["__name__"] == metric && s.Labels["namespace"] == namespace {
					selected++
				}
			}
			if selected != want {
				b.Fatalf("selected %d series", selected)
			}
		}
	})
	selection := [][]LabelPredicate{{{Name: "__name__", Value: metric}, {Name: "namespace", Value: namespace}}}
	b.Run("binary/open_and_select", func(b *testing.B) {
		b.SetBytes(int64(len(binaryIndex)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			view, err := OpenIndexView(binaryIndex, Limits{})
			if err != nil {
				b.Fatal(err)
			}
			candidates, err := view.Candidates(selection)
			if err != nil || len(candidates) != want {
				b.Fatalf("selected %d series: %v", len(candidates), err)
			}
			for _, c := range candidates {
				if _, err := view.Series(c); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("binary/decode_all_series", func(b *testing.B) {
		b.SetBytes(int64(len(binaryIndex)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			view, err := OpenIndexView(binaryIndex, Limits{})
			if err != nil {
				b.Fatal(err)
			}
			for s := 0; s < view.SeriesCount(); s++ {
				if _, err := view.Series(s); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("binary/complete_decode", func(b *testing.B) {
		b.SetBytes(int64(len(binaryIndex)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := ParseIndex(binaryIndex, Limits{}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("binary/encode", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := MarshalBinaryIndex(idx, Limits{}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("json/encode", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := MarshalIndex(idx, Limits{}); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("sizes", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = len(jsonIndex)
		}
		b.ReportMetric(float64(len(jsonIndex)), "json_index_bytes")
		b.ReportMetric(float64(len(binaryIndex)), "binary_index_bytes")
		b.ReportMetric(float64(len(data)), "pack_bytes")
	})
	b.Run("load_block", func(b *testing.B) {
		ref := idx.Series[7].Blocks[0]
		payload := data[ref.Offset : ref.Offset+ref.Length]
		b.SetBytes(int64(len(payload)))
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := LoadBlock(idx, 7, 0, payload); err != nil {
				b.Fatal(err)
			}
		}
	})
}
