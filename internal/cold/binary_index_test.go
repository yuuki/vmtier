package cold

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/gateway"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/querylimit"
)

// putEncodedPack uploads data and its directory in the given index encoding
// and returns the descriptor that a publication would commit.
func putEncodedPack(t testing.TB, s objectstore.BlobStore, tenant string, idx *pack.Index, data []byte, want pack.IndexEncoding) catalog.PackRef {
	t.Helper()
	index, got, err := pack.EncodeIndex(idx, pack.Limits{}, want)
	if err != nil || got != want {
		t.Fatalf("index encoding %d, want %d: %v", got, want, err)
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	prefix := "tenants/" + tenant + "/attempts/" + hex.EncodeToString(nonce[:]) + "/"
	ref := catalog.PackRef{DataKey: prefix + "data.pack", IndexKey: prefix + "index", DataSHA256: idx.SHA256,
		IndexSHA256: pack.Sum(index), DataBytes: idx.Size, IndexBytes: int64(len(index))}
	if err := s.Put(ctx, ref.DataKey, data); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, ref.IndexKey, index); err != nil {
		t.Fatal(err)
	}
	return ref
}

type seriesFixture struct {
	labels map[string]string
	ts     []int64
}

// buildPack builds one pack of the window [start,start+100) from series whose
// timestamps are offsets into the window. Each sample has the value of its
// timestamp.
func buildPack(t testing.TB, tenant pack.Tenant, start int64, series []seriesFixture) (*pack.Index, []byte) {
	t.Helper()
	native := encoding.MarshalInt64(nil, start)
	native = encoding.MarshalInt64(native, start+99)
	for _, s := range series {
		name := pack.MetricName(tenant, s.labels).MarshalNoAccountIDProjectID(nil)
		ts, vs := make([]int64, len(s.ts)), make([]int64, len(s.ts))
		for i, offset := range s.ts {
			ts[i], vs[i] = start+offset, start+offset
		}
		var block storage.Block
		block.Init(&storage.TSID{}, ts, vs, 0, 64)
		payload := block.MarshalPortable(nil)
		native = encoding.MarshalUint32(native, uint32(len(name)))
		native = append(native, name...)
		native = encoding.MarshalUint32(native, uint32(len(payload)))
		native = append(native, payload...)
	}
	idx, data, err := pack.Build(bytes.NewReader(native), tenant, start, start+100, pack.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	return idx, data
}

// differentialSeries are the series of one window, split over two packs. They
// share, omit and repeat labels, and one label has an empty value.
func differentialSeries(window int) [][]seriesFixture {
	early, late, wide := []int64{5, 15}, []int64{60, 80}, []int64{0, 50, 99}
	first := []seriesFixture{
		{map[string]string{"__name__": "up", "job": "api", "instance": "a:1", "env": "prod"}, wide},
		{map[string]string{"__name__": "up", "job": "api", "instance": "b:1", "env": "dev"}, early},
		{map[string]string{"__name__": "up", "job": "db", "instance": "c:1"}, late},
		{map[string]string{"__name__": "http_requests_total", "job": "api", "code": "200", "env": "prod"}, wide},
		{map[string]string{"__name__": "http_requests_total", "job": "api", "code": "500", "env": ""}, early},
		{map[string]string{"__name__": "http_requests_total", "job": "api", "code": "500", "env": ""}, late},
	}
	second := []seriesFixture{
		{map[string]string{"__name__": "up", "job": "cache", "instance": "d:1", "env": "prod"}, late},
		{map[string]string{"__name__": "cpu_seconds_total", "job": "db", "cpu": "0", "mode": "idle"}, wide},
		{map[string]string{"__name__": "cpu_seconds_total", "job": "db", "cpu": "1", "mode": "user"}, early},
		{map[string]string{"__name__": "", "job": "unnamed"}, wide},
		{map[string]string{"__name__": fmt.Sprintf("only_window_%d", window), "job": "api"}, wide},
	}
	return [][]seriesFixture{first, second}
}

// differentialFixture publishes three windows of the same series for tenant
// 1:2 and one window for tenant 2:1, with every index in one encoding.
func differentialFixture(t testing.TB, encoding pack.IndexEncoding) *testFixture {
	t.Helper()
	root := t.TempDir()
	blobDir := filepath.Join(root, "blobs")
	blobs, err := objectstore.NewLocal(blobDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = blobs.Close() })
	tenants := []string{"1:2", "2:1"}
	contract := catalog.Contract{CoverageStart: 0, WindowMS: 100, DedupMS: 1, AgeMS: longAge.Milliseconds(), Tenants: tenants, Sources: []catalog.Source{{ID: "hot", Fingerprint: fp}}}
	locator := catalog.BlobLocator{Type: "local", Path: blobDir}
	db, err := catalog.CreateSQLite(ctx, filepath.Join(root, "catalog"), "binary-index-test", contract, locator)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	f := &testFixture{blobs: blobs, db: db, blobDir: blobDir}
	f.reader = &Reader{Store: blobs, Repository: db, BlobLocator: locator, Tenants: map[string]bool{"1:2": true, "2:1": true},
		Sources: []string{"hot"}, SourceFingerprints: map[string]string{"hot": fp}, CoverageStart: 0, DedupMS: 1,
		Age: longAge, Window: 100_000_000, MaxQueryBytes: 8 << 20, CacheBytes: 1 << 20}
	publishWindow := func(tenant pack.Tenant, window int) {
		var refs []catalog.PackRef
		for _, series := range differentialSeries(window) {
			idx, data := buildPack(t, tenant, int64(window)*100, series)
			refs = append(refs, putEncodedPack(t, blobs, tenant.String(), idx, data, encoding))
		}
		state, err := db.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var objects []catalog.PendingObject
		for _, ref := range refs {
			objects = append(objects, catalog.PendingObject{Key: ref.DataKey, Bytes: ref.DataBytes}, catalog.PendingObject{Key: ref.IndexKey, Bytes: ref.IndexBytes})
		}
		if err := db.RecordPendingObjects(ctx, tenant.String(), objects); err != nil {
			t.Fatal(err)
		}
		if _, err := db.PublishWindow(ctx, state.Generation, catalog.Publication{Tenant: tenant.String(), SourceID: "hot", Start: int64(window) * 100, End: int64(window)*100 + 100, Packs: refs}); err != nil {
			t.Fatal(err)
		}
		f.refs = append(f.refs, refs...)
	}
	for window := 0; window < 3; window++ {
		publishWindow(pack.Tenant{AccountID: 1, ProjectID: 2}, window)
	}
	publishWindow(pack.Tenant{AccountID: 2, ProjectID: 1}, 0)
	return f
}

func filter(key, value string, negative, regexp bool) storage.TagFilter {
	f := storage.TagFilter{Value: []byte(value), IsNegative: negative, IsRegexp: regexp}
	if key != "__name__" {
		f.Key = []byte(key)
	}
	return f
}

// differentialFilters cover equality, regular expressions and negative
// matchers on present, missing and empty labels, alone and combined.
func differentialFilters() map[string][][]storage.TagFilter {
	eq := func(k, v string) storage.TagFilter { return filter(k, v, false, false) }
	ne := func(k, v string) storage.TagFilter { return filter(k, v, true, false) }
	re := func(k, v string) storage.TagFilter { return filter(k, v, false, true) }
	nre := func(k, v string) storage.TagFilter { return filter(k, v, true, true) }
	one := func(fs ...storage.TagFilter) [][]storage.TagFilter { return [][]storage.TagFilter{fs} }
	return map[string][][]storage.TagFilter{
		"no filter":                 nil,
		"metric":                    one(eq("__name__", "up")),
		"metric not present":        one(eq("__name__", "absent")),
		"empty metric name":         one(eq("__name__", "")),
		"metric regexp":             one(re("__name__", "http_.*|cpu_.*")),
		"metric negative":           one(ne("__name__", "up")),
		"metric of one window":      one(eq("__name__", "only_window_1")),
		"label equality":            one(eq("job", "api")),
		"label value of another":    one(eq("job", "200")),
		"two equalities":            one(eq("__name__", "up"), eq("job", "api")),
		"empty intersection":        one(eq("job", "db"), eq("code", "500")),
		"missing label equality":    one(eq("zone", "x")),
		"missing label is empty":    one(eq("zone", "")),
		"label is empty or missing": one(eq("env", "")),
		"label is set":              one(ne("env", "")),
		"label not value":           one(ne("env", "prod")),
		"regexp prefix":             one(re("instance", "a.*")),
		"regexp alternatives":       one(re("code", "200|500")),
		"regexp matches empty":      one(re("env", "prod|")),
		"regexp any":                one(re("env", ".*")),
		"regexp non-empty":          one(re("env", ".+")),
		"negative regexp any":       one(nre("env", ".*")),
		"negative regexp non-empty": one(nre("env", ".+")),
		"negative regexp":           one(nre("job", "api|db")),
		"negative regexp of empty":  one(nre("env", "prod|")),
		"regexp of missing label":   one(re("zone", ".+")),
		"mixed":                     one(eq("__name__", "up"), re("instance", "[ab]:1"), ne("env", "dev")),
		"mixed with negative only":  one(ne("job", "api"), nre("mode", "idle")),
		"disjunction":               {{eq("job", "db")}, {eq("code", "500")}},
		"disjunction with broad":    {{eq("job", "db")}, {ne("job", "db")}},
		"disjunction with absent":   {{eq("zone", "x")}, {eq("__name__", "up"), re("env", "prod")}},
	}
}

type seriesRows struct {
	Name       string
	Timestamps []int64
	Values     []float64
}

// searchRows returns the rows of a search for each series, in a canonical
// order that does not depend on the order of blocks.
func searchRows(t testing.TB, r *Reader, sq *storage.SearchQuery) []seriesRows {
	t.Helper()
	blocks, err := r.Search(ctx, sq)
	if err != nil {
		t.Fatal(err)
	}
	type row struct {
		ts int64
		v  float64
	}
	byName := map[string][]row{}
	for i := range blocks {
		if err := blocks[i].Block.UnmarshalData(); err != nil {
			t.Fatal(err)
		}
		ts, vs := blocks[i].Block.AppendRowsWithTimeRangeFilter(nil, nil, storage.TimeRange{MinTimestamp: math.MinInt64, MaxTimestamp: math.MaxInt64})
		for j := range ts {
			byName[string(blocks[i].MetricName)] = append(byName[string(blocks[i].MetricName)], row{ts[j], vs[j]})
		}
	}
	out := make([]seriesRows, 0, len(byName))
	for name, rows := range byName {
		sort.Slice(rows, func(i, j int) bool { return rows[i].ts < rows[j].ts })
		s := seriesRows{Name: name}
		for _, r := range rows {
			s.Timestamps, s.Values = append(s.Timestamps, r.ts), append(s.Values, r.v)
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// The binary index must return exactly the result of the JSON index for
// sample searches and for the label, label value and series APIs.
func TestBinaryIndexReturnsTheResultsOfTheJSONIndex(t *testing.T) {
	old, selective := differentialFixture(t, pack.IndexEncodingJSON), differentialFixture(t, pack.IndexEncodingBinary)
	oldAPI, selectiveAPI := gateway.New(old.reader, gateway.Limits{}), gateway.New(selective.reader, gateway.Limits{})
	ranges := [][2]int64{{0, 299}, {0, 99}, {100, 199}, {150, 260}, {20, 40}, {56, 59}, {99, 100}, {299, 299}, {300, 400}, {0, math.MaxInt64}}
	nonEmpty := 0
	for name, filters := range differentialFilters() {
		for _, tr := range ranges {
			for _, tenant := range [][2]uint32{{1, 2}, {2, 1}} {
				sq := storage.NewSearchQuery(tenant[0], tenant[1], tr[0], tr[1], filters, 1000)
				what := fmt.Sprintf("%s [%d,%d] tenant %v", name, tr[0], tr[1], tenant)
				want, got := searchRows(t, old.reader, sq), searchRows(t, selective.reader, sq)
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("%s: samples differ:\n%v\n%v", what, got, want)
				}
				nonEmpty += len(want)
				wantNames, err := oldAPI.SearchMetricNames(ctx, nil, sq)
				if err != nil {
					t.Fatal(err)
				}
				gotNames, err := selectiveAPI.SearchMetricNames(ctx, nil, sq)
				if err != nil || !reflect.DeepEqual(gotNames, wantNames) {
					t.Fatalf("%s: series differ: %v\n%q\n%q", what, err, gotNames, wantNames)
				}
				wantLabels, err := oldAPI.LabelNames(ctx, nil, sq, 1000)
				if err != nil {
					t.Fatal(err)
				}
				gotLabels, err := selectiveAPI.LabelNames(ctx, nil, sq, 1000)
				if err != nil || !reflect.DeepEqual(gotLabels, wantLabels) {
					t.Fatalf("%s: label names differ: %v\n%q\n%q", what, err, gotLabels, wantLabels)
				}
				for _, label := range append([]string{"__name__", "zone"}, wantLabels...) {
					wantValues, err := oldAPI.LabelValues(ctx, nil, sq, label, 1000)
					if err != nil {
						t.Fatal(err)
					}
					gotValues, err := selectiveAPI.LabelValues(ctx, nil, sq, label, 1000)
					if err != nil || !reflect.DeepEqual(gotValues, wantValues) {
						t.Fatalf("%s: values of %q differ: %v\n%q\n%q", what, label, err, gotValues, wantValues)
					}
				}
			}
		}
	}
	if nonEmpty == 0 {
		t.Fatal("no search returned a series")
	}
	if json, binary := old.reader.IndexReads(); json == 0 || binary != 0 {
		t.Fatalf("JSON fixture read %d JSON and %d binary indexes", json, binary)
	}
	if json, binary := selective.reader.IndexReads(); json != 0 || binary == 0 {
		t.Fatalf("binary fixture read %d JSON and %d binary indexes", json, binary)
	}
}

// One catalog can hold packs of both encodings: the reader recognizes each
// index from its bytes.
func TestReaderMixesIndexEncodings(t *testing.T) {
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	tenant := pack.Tenant{AccountID: 1, ProjectID: 2}
	for window, encoding := range []pack.IndexEncoding{pack.IndexEncodingJSON, pack.IndexEncodingBinary} {
		idx, data := buildPack(t, tenant, int64(window)*100, differentialSeries(window)[0])
		publish(t, f.db, "1:2", "hot", int64(window)*100, putEncodedPack(t, f.blobs, "1:2", idx, data, encoding))
	}
	sq := storage.NewSearchQuery(1, 2, 0, 199, [][]storage.TagFilter{{filter("__name__", "up", false, false), filter("job", "api", false, false)}}, 100)
	rows := searchRows(t, f.reader, sq)
	if len(rows) != 2 || len(rows[0].Timestamps) != 4 || len(rows[1].Timestamps) != 6 {
		t.Fatalf("rows of both windows: %+v", rows)
	}
	if json, binary := f.reader.IndexReads(); json != 1 || binary != 1 {
		t.Fatalf("read %d JSON and %d binary indexes", json, binary)
	}
}

// A selective search reads only the payload of the matching series, and a
// search that no series can match reads no payload.
func TestBinaryIndexNarrowsPayloadReads(t *testing.T) {
	f := differentialFixture(t, pack.IndexEncodingBinary)
	f.reader.CacheBytes = 0
	before := f.blobs.Stats()
	sq := storage.NewSearchQuery(1, 2, 0, 99, [][]storage.TagFilter{{filter("job", "none", false, false)}}, 100)
	if rows := searchRows(t, f.reader, sq); len(rows) != 0 {
		t.Fatalf("unexpected rows: %v", rows)
	}
	after := f.blobs.Stats()
	if after.RangeGets != before.RangeGets || after.Gets-before.Gets != 2 {
		t.Fatalf("unmatched search read payload: %+v -> %+v", before, after)
	}
	sq = storage.NewSearchQuery(1, 2, 0, 99, [][]storage.TagFilter{{filter("instance", "c:1", false, false)}}, 100)
	if rows := searchRows(t, f.reader, sq); len(rows) != 1 {
		t.Fatalf("rows: %v", rows)
	}
	if final := f.blobs.Stats(); final.RangeGets-after.RangeGets != 1 {
		t.Fatalf("selective search issued %d Range GETs", final.RangeGets-after.RangeGets)
	}
}

// replaceIndex overwrites the stored index of ref with data.
func replaceIndex(t *testing.T, f *testFixture, ref catalog.PackRef, data []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(f.blobDir, filepath.FromSlash(ref.IndexKey)), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// A binary index that is missing, changed, truncated or bound to another
// pack fails the search; it never yields an empty or partial result.
func TestBinaryIndexFailsClosed(t *testing.T) {
	sq := func() *storage.SearchQuery {
		return storage.NewSearchQuery(1, 2, 0, 99, [][]storage.TagFilter{{filter("job", "none", false, false)}}, 100)
	}
	t.Run("changed byte", func(t *testing.T) {
		f := differentialFixture(t, pack.IndexEncodingBinary)
		f.reader.CacheBytes = 0
		original, err := f.blobs.Get(ctx, f.refs[0].IndexKey)
		if err != nil {
			t.Fatal(err)
		}
		for _, at := range []int{0, 9, 40, len(original) / 2, len(original) - 1} {
			changed := append([]byte(nil), original...)
			changed[at] ^= 1
			replaceIndex(t, f, f.refs[0], changed)
			if _, err := f.reader.Search(ctx, sq()); err == nil || !strings.Contains(err.Error(), "checksum") {
				t.Fatalf("changed byte %d: %v", at, err)
			}
		}
		replaceIndex(t, f, f.refs[0], original[:len(original)-1])
		if _, err := f.reader.Search(ctx, sq()); err == nil {
			t.Fatal("truncated index accepted")
		}
		if err := os.Remove(filepath.Join(f.blobDir, filepath.FromSlash(f.refs[0].IndexKey))); err != nil {
			t.Fatal(err)
		}
		if _, err := f.reader.Search(ctx, sq()); err == nil {
			t.Fatal("missing index accepted")
		}
	})
	// The catalog records the checksum of whichever bytes were published. An
	// index with a valid checksum that does not describe the committed
	// window, tenant or pack is refused from its header.
	republish := func(t *testing.T, change func(*pack.Index)) error {
		f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
		idx, data := buildPack(t, pack.Tenant{AccountID: 1, ProjectID: 2}, 0, differentialSeries(0)[0])
		ref := putEncodedPack(t, f.blobs, "1:2", idx, data, pack.IndexEncodingBinary)
		changed := *idx
		change(&changed)
		index, err := pack.MarshalBinaryIndex(&changed, pack.Limits{})
		if err != nil {
			t.Fatal(err)
		}
		replaceIndex(t, f, ref, index)
		ref.IndexSHA256, ref.IndexBytes = pack.Sum(index), int64(len(index))
		publish(t, f.db, "1:2", "hot", 0, ref)
		_, err = f.reader.Search(ctx, sq())
		return err
	}
	for name, change := range map[string]func(*pack.Index){
		"other tenant":   func(idx *pack.Index) { idx.Tenant = pack.Tenant{AccountID: 9, ProjectID: 9} },
		"other window":   func(idx *pack.Index) { idx.End++ },
		"other checksum": func(idx *pack.Index) { idx.SHA256 = pack.Sum([]byte("other")) },
	} {
		t.Run(name, func(t *testing.T) {
			if err := republish(t, change); err == nil || !strings.Contains(err.Error(), "disagrees with committed") {
				t.Fatalf("index of %s accepted: %v", name, err)
			}
		})
	}
	t.Run("payload", func(t *testing.T) {
		f := differentialFixture(t, pack.IndexEncodingBinary)
		f.reader.CacheBytes = 0
		path := filepath.Join(f.blobDir, filepath.FromSlash(f.refs[0].DataKey))
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		data[len(data)/2] ^= 1
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := f.reader.Search(ctx, storage.NewSearchQuery(1, 2, 0, 99, nil, 100)); err == nil {
			t.Fatal("changed payload accepted")
		}
	})
}

// The query budget covers the index bytes and the decoded series of a binary
// index; a refusal names its reason, and cancellation stops the selection.
func TestBinaryIndexBudgetAndCancellation(t *testing.T) {
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	var series []seriesFixture
	for i := 0; i < 200; i++ {
		series = append(series, seriesFixture{map[string]string{"__name__": "load", "instance": fmt.Sprintf("host-%03d", i)}, []int64{10, 20}})
	}
	idx, data := buildPack(t, pack.Tenant{AccountID: 1, ProjectID: 2}, 0, series)
	ref := putEncodedPack(t, f.blobs, "1:2", idx, data, pack.IndexEncodingBinary)
	publish(t, f.db, "1:2", "hot", 0, ref)
	all := storage.NewSearchQuery(1, 2, 0, 99, nil, 1000)
	one := storage.NewSearchQuery(1, 2, 0, 99, [][]storage.TagFilter{{filter("instance", "host-007", false, false)}}, 1000)
	f.reader.MaxQueryBytes = ref.IndexBytes - 1
	if _, err := f.reader.Search(ctx, all); querylimit.Reason(err) != querylimit.ReadBytes {
		t.Fatalf("index bytes not charged: %v", err)
	}
	// A search that keeps no series still pays for the selection itself.
	none := storage.NewSearchQuery(1, 2, 0, 99, [][]storage.TagFilter{{filter("instance", "nope", false, false)}}, 1000)
	f.reader.MaxQueryBytes = ref.IndexBytes
	if _, err := f.reader.Search(ctx, none); querylimit.Reason(err) != querylimit.DecodedBytes {
		t.Fatalf("selection not charged: %v", err)
	}
	// The budget holds the index and a few decoded series, not all of them.
	f.reader.MaxQueryBytes = ref.IndexBytes + 4096
	if _, err := f.reader.Search(ctx, all); querylimit.Reason(err) != querylimit.DecodedBytes {
		t.Fatalf("decoded series not charged: %v", err)
	}
	if blocks, err := f.reader.Search(ctx, one); err != nil || len(blocks) != 1 {
		t.Fatalf("selective search refused: %d blocks, %v", len(blocks), err)
	}
	if work := f.reader.WorkStats(); work.IndexEstimatePeakBytes == 0 {
		t.Fatal("no index work recorded")
	}
	f.reader.MaxQueryBytes = 8 << 20
	if blocks, err := f.reader.Search(ctx, all); err != nil || len(blocks) != 200 {
		t.Fatalf("broad search: %d blocks, %v", len(blocks), err)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := f.reader.Search(canceled, all); err == nil {
		t.Fatal("canceled search succeeded")
	}
}
