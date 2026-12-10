package cold

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/querylimit"
)

// measurementScale is the size of the fixture of TestIndexEncodingMeasurement.
type measurementScale struct {
	Windows int `json:"windows"`
	Packs   int `json:"packs_per_window"`
	Series  int `json:"series_per_pack"`
	Samples int `json:"samples_per_series"`
}

const measurementHour = int64(3600000)

var measurementOrigin = 472222 * measurementHour

// measurementLabels are the labels of series i of a tenant: 200 metric names
// and a pod label with a distinct value for each series, as a Kubernetes
// workload has them.
func measurementLabels(i int) map[string]string {
	return map[string]string{
		"__name__":  fmt.Sprintf("http_server_request_duration_seconds_bucket_%03d", i%200),
		"job":       fmt.Sprintf("kubernetes-pods-%d", i%7),
		"instance":  fmt.Sprintf("10.%d.%d.%d:9100", i%250, (i/250)%250, i%13),
		"namespace": fmt.Sprintf("team-%02d", i%40),
		"pod":       fmt.Sprintf("service-%04d-7d9f8c6b5-%05d", i%500, i),
		"container": fmt.Sprintf("app-%d", i%20),
		"le":        strconv.Itoa(i % 15),
		"cluster":   "prod-ap-northeast-1",
	}
}

type measurementCatalog struct {
	reader                       *Reader
	blobs                        *objectstore.Local
	packs, indexBytes, dataBytes int64
}

// measurementFixture publishes hourly windows of one tenant with the index
// of every pack in one encoding. The same scale gives the same series and
// samples for either encoding.
func measurementFixture(t *testing.T, scale measurementScale, indexEncoding pack.IndexEncoding) *measurementCatalog {
	t.Helper()
	root := t.TempDir()
	blobDir := filepath.Join(root, "blobs")
	blobs, err := objectstore.NewLocal(blobDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = blobs.Close() })
	contract := catalog.Contract{CoverageStart: measurementOrigin, WindowMS: measurementHour, DedupMS: 1, AgeMS: 2 * measurementHour,
		Tenants: []string{"1:0"}, Sources: []catalog.Source{{ID: "hot", Fingerprint: fp}}}
	locator := catalog.BlobLocator{Type: "local", Path: blobDir}
	db, err := catalog.CreateSQLite(ctx, filepath.Join(root, "catalog"), "index-measurement", contract, locator)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	out := &measurementCatalog{blobs: blobs}
	tenant := pack.Tenant{AccountID: 1}
	rng := rand.New(rand.NewSource(85))
	ts, vs := make([]int64, scale.Samples), make([]int64, scale.Samples)
	for window := 0; window < scale.Windows; window++ {
		start := measurementOrigin + int64(window)*measurementHour
		var refs []catalog.PackRef
		var objects []catalog.PendingObject
		for p := 0; p < scale.Packs; p++ {
			native := encoding.MarshalInt64(nil, start)
			native = encoding.MarshalInt64(native, start+measurementHour-1)
			for s := 0; s < scale.Series; s++ {
				name := pack.MetricName(tenant, measurementLabels(p*scale.Series+s)).MarshalNoAccountIDProjectID(nil)
				value := rng.Int63n(1 << 20)
				for j := range ts {
					value += rng.Int63n(50)
					ts[j], vs[j] = start+int64(j)*measurementHour/int64(scale.Samples), value
				}
				var block storage.Block
				block.Init(&storage.TSID{}, ts, vs, 0, 64)
				payload := block.MarshalPortable(nil)
				native = encoding.MarshalUint32(native, uint32(len(name)))
				native = append(native, name...)
				native = encoding.MarshalUint32(native, uint32(len(payload)))
				native = append(native, payload...)
			}
			idx, data, err := pack.Build(bytes.NewReader(native), tenant, start, start+measurementHour, pack.Limits{})
			if err != nil {
				t.Fatal(err)
			}
			ref := putEncodedPack(t, blobs, "1:0", idx, data, indexEncoding)
			refs = append(refs, ref)
			objects = append(objects, catalog.PendingObject{Key: ref.DataKey, Bytes: ref.DataBytes}, catalog.PendingObject{Key: ref.IndexKey, Bytes: ref.IndexBytes})
			out.packs++
			out.indexBytes += ref.IndexBytes
			out.dataBytes += ref.DataBytes
		}
		state, err := db.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.RecordPendingObjects(ctx, "1:0", objects); err != nil {
			t.Fatal(err)
		}
		if _, err := db.PublishWindow(ctx, state.Generation, catalog.Publication{Tenant: "1:0", SourceID: "hot", Start: start, End: start + measurementHour, Packs: refs}); err != nil {
			t.Fatal(err)
		}
	}
	out.reader = &Reader{Store: blobs, Repository: db, BlobLocator: locator, Tenants: map[string]bool{"1:0": true}, Sources: []string{"hot"},
		SourceFingerprints: map[string]string{"hot": fp}, CoverageStart: measurementOrigin, DedupMS: 1, Age: 2 * time.Hour, Window: time.Hour,
		MaxQueryBytes: 1 << 30, CacheBytes: 256 << 20}
	return out
}

type measurement struct {
	Query           string  `json:"query"`
	Windows         int     `json:"windows"`
	Encoding        string  `json:"index_encoding"`
	Cache           string  `json:"cache"`
	Series          int     `json:"series"`
	Blocks          int     `json:"blocks"`
	IndexGets       uint64  `json:"index_gets"`
	RangeGets       uint64  `json:"range_gets"`
	DownloadedBytes uint64  `json:"downloaded_bytes"`
	LatencyMS       float64 `json:"latency_ms"`
	IndexDecodeMS   float64 `json:"index_decode_ms"`
	WorkPeakBytes   uint64  `json:"query_work_peak_bytes"`
	IndexPeakBytes  uint64  `json:"query_index_estimate_peak_bytes"`
	AllocatedBytes  uint64  `json:"go_allocated_bytes"`
	Error           string  `json:"error,omitempty"`
}

type measuredQuery struct {
	name    string
	filters []storage.TagFilter
}

func measuredQueries() []measuredQuery {
	eq := func(k, v string) storage.TagFilter { return filter(k, v, false, false) }
	re := func(k, v string) storage.TagFilter { return filter(k, v, false, true) }
	metric := "http_server_request_duration_seconds_bucket_"
	return []measuredQuery{
		{`no series: {__name__="absent"}`, []storage.TagFilter{eq("__name__", "absent")}},
		{`one series: {pod="service-0007-7d9f8c6b5-00007"}`, []storage.TagFilter{eq("pod", "service-0007-7d9f8c6b5-00007")}},
		{`narrow: {__name__="..._007",namespace="team-07"}`, []storage.TagFilter{eq("__name__", metric+"007"), eq("namespace", "team-07")}},
		{`regexp on a label with a value per series: {pod=~"service-0001-.*"}`, []storage.TagFilter{re("pod", "service-0001-.*")}},
		{`medium: {__name__=~"..._00."} (5% of series)`, []storage.TagFilter{re("__name__", metric+"00.")}},
		{`negative and equality: {job!="kubernetes-pods-0",le="3"}`, []storage.TagFilter{filter("job", "kubernetes-pods-0", true, false), eq("le", "3")}},
		{`broad: {job="kubernetes-pods-0"} (14% of series)`, []storage.TagFilter{eq("job", "kubernetes-pods-0")}},
		{`all series: {cluster=~".+"}`, []storage.TagFilter{re("cluster", ".+")}},
	}
}

// measureSearch runs one search and records its requests, time and work.
func measureSearch(f *measurementCatalog, reader *Reader, sq *storage.SearchQuery) (measurement, error) {
	before := f.blobs.Stats()
	decodeBefore := reader.indexNanos[0].Load() + reader.indexNanos[1].Load()
	var memBefore, memAfter runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&memBefore)
	started := time.Now()
	blocks, err := reader.Search(ctx, sq)
	latency := time.Since(started)
	runtime.ReadMemStats(&memAfter)
	after, work := f.blobs.Stats(), reader.WorkStats()
	m := measurement{Blocks: len(blocks),
		IndexGets: after.Gets - before.Gets, RangeGets: after.RangeGets - before.RangeGets, DownloadedBytes: after.DownloadedBytes - before.DownloadedBytes,
		LatencyMS:     float64(latency.Microseconds()) / 1000,
		IndexDecodeMS: float64((reader.indexNanos[0].Load()+reader.indexNanos[1].Load()-decodeBefore)/1000) / 1000,
		WorkPeakBytes: work.PeakBytes, IndexPeakBytes: work.IndexEstimatePeakBytes, AllocatedBytes: memAfter.TotalAlloc - memBefore.TotalAlloc}
	if err != nil {
		m.Error = err.Error()
	}
	return m, err
}

// TestIndexEncodingMeasurement compares the JSON and the binary index on the
// same windows (issue #85). For searches of different selectivity, over one
// window and over every window, with an empty and with a warm cache, it
// records GETs, downloaded bytes, latency, index decode time and query work.
// Both encodings must return the same rows with the same requests. The
// default fixture is small; VMTIER_INDEX_MEASUREMENT="windows,packs,series,
// samples" sets the scale and VMTIER_INDEX_MEASUREMENT_REPORT names a JSON
// report to write.
func TestIndexEncodingMeasurement(t *testing.T) {
	scale := measurementScale{Windows: 3, Packs: 2, Series: 300, Samples: 60}
	env := os.Getenv("VMTIER_INDEX_MEASUREMENT")
	if env != "" {
		if _, err := fmt.Sscanf(env, "%d,%d,%d,%d", &scale.Windows, &scale.Packs, &scale.Series, &scale.Samples); err != nil {
			t.Fatal(err)
		}
	}
	type caseResult struct {
		rows []seriesRows
		m    []measurement
	}
	queries, ranges := measuredQueries(), []int{1, scale.Windows}
	run := func(indexEncoding pack.IndexEncoding, label string) ([]caseResult, *measurementCatalog) {
		f := measurementFixture(t, scale, indexEncoding)
		var out []caseResult
		for _, q := range queries {
			for _, windows := range ranges {
				// Each case starts with an empty cache: a new reader shares
				// only the catalog and the object store.
				reader := &Reader{Store: f.reader.Store, Repository: f.reader.Repository, BlobLocator: f.reader.BlobLocator, Tenants: f.reader.Tenants,
					Sources: f.reader.Sources, SourceFingerprints: f.reader.SourceFingerprints, CoverageStart: f.reader.CoverageStart, DedupMS: 1,
					Age: f.reader.Age, Window: f.reader.Window, MaxQueryBytes: f.reader.MaxQueryBytes, CacheBytes: f.reader.CacheBytes}
				sq := storage.NewSearchQuery(1, 0, measurementOrigin, measurementOrigin+int64(windows)*measurementHour-1, [][]storage.TagFilter{q.filters}, 1<<30)
				var res caseResult
				for _, cache := range []string{"empty", "warm"} {
					// A search that exceeds a query limit is recorded: both
					// encodings must refuse it for the same reason.
					m, err := measureSearch(f, reader, sq)
					if err != nil && querylimit.Reason(err) == "" {
						t.Fatalf("%s over %d windows with %s indexes: %v", q.name, windows, label, err)
					}
					m.Query, m.Windows, m.Encoding, m.Cache = q.name, windows, label, cache
					res.m = append(res.m, m)
				}
				if res.m[0].Error == "" {
					res.rows = searchRows(t, reader, sq)
				}
				for i := range res.m {
					res.m[i].Series = len(res.rows)
				}
				out = append(out, res)
			}
		}
		return out, f
	}
	jsonResults, jsonFixture := run(pack.IndexEncodingJSON, "json")
	binaryResults, binaryFixture := run(pack.IndexEncodingBinary, "binary")
	var all []measurement
	var decoded [2]atomic.Uint64
	for i := range jsonResults {
		old, selective := jsonResults[i], binaryResults[i]
		if !reflect.DeepEqual(old.rows, selective.rows) {
			t.Fatalf("%s: the encodings return different rows", old.m[0].Query)
		}
		for j := range old.m {
			if old.m[j].Error != selective.m[j].Error {
				t.Fatalf("the encodings end differently:\n%+v\n%+v", old.m[j], selective.m[j])
			}
			// With the default fixture every object fits the cache, so both
			// encodings issue the same requests and a warm search issues none.
			if env == "" && (old.m[j].RangeGets != selective.m[j].RangeGets || old.m[j].IndexGets != selective.m[j].IndexGets || old.m[j].Blocks != selective.m[j].Blocks) {
				t.Fatalf("the encodings issue different requests:\n%+v\n%+v", old.m[j], selective.m[j])
			}
			if env == "" && old.m[j].Cache == "warm" && old.m[j].DownloadedBytes+selective.m[j].DownloadedBytes != 0 {
				t.Fatalf("warm search read objects:\n%+v\n%+v", old.m[j], selective.m[j])
			}
			decoded[0].Add(uint64(old.m[j].IndexDecodeMS * 1000))
			decoded[1].Add(uint64(selective.m[j].IndexDecodeMS * 1000))
			for _, m := range []measurement{old.m[j], selective.m[j]} {
				all = append(all, m)
				t.Logf("%-68s windows=%-3d cache=%-5s %-6s series=%-6d gets=%d+%d bytes=%-10d latency=%9.2fms decode=%9.2fms work_peak=%-10d alloc=%d %s",
					m.Query, m.Windows, m.Cache, m.Encoding, m.Series, m.IndexGets, m.RangeGets, m.DownloadedBytes, m.LatencyMS, m.IndexDecodeMS, m.WorkPeakBytes, m.AllocatedBytes, m.Error)
			}
		}
	}
	if binaryFixture.indexBytes >= jsonFixture.indexBytes || binaryFixture.dataBytes != jsonFixture.dataBytes {
		t.Fatalf("index bytes: JSON %d, binary %d", jsonFixture.indexBytes, binaryFixture.indexBytes)
	}
	if decoded[1].Load() >= decoded[0].Load() {
		t.Fatalf("binary indexes took %dus to decode, JSON indexes %dus", decoded[1].Load(), decoded[0].Load())
	}
	t.Logf("packs=%d data=%d bytes, JSON indexes=%d bytes, binary indexes=%d bytes", jsonFixture.packs, jsonFixture.dataBytes, jsonFixture.indexBytes, binaryFixture.indexBytes)
	if path := os.Getenv("VMTIER_INDEX_MEASUREMENT_REPORT"); path != "" {
		report := map[string]any{
			"issue": 85, "fixture": scale, "go": runtime.Version(), "gomaxprocs": runtime.GOMAXPROCS(0), "os_arch": runtime.GOOS + "/" + runtime.GOARCH,
			"object_store": "local directory", "cache_bytes": jsonFixture.reader.CacheBytes, "max_query_bytes": jsonFixture.reader.MaxQueryBytes,
			"packs": jsonFixture.packs, "data_bytes": jsonFixture.dataBytes, "json_index_bytes": jsonFixture.indexBytes, "binary_index_bytes": binaryFixture.indexBytes,
			"measurements": all,
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(data, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}
