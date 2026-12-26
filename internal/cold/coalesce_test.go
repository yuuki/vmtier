package cold

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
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

type rangeCall struct{ offset, length int64 }
type recordingRanges struct {
	objectstore.BlobStore
	calls []rangeCall
	alter func([]byte) ([]byte, error)
}

func (s *recordingRanges) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	s.calls = append(s.calls, rangeCall{offset, length})
	b, err := s.BlobStore.GetRange(ctx, key, offset, length)
	if err == nil && s.alter != nil {
		return s.alter(b)
	}
	return b, err
}

// Interleaved series deliberately make directory order differ from byte order.
func adjacentFixture(t *testing.T, count, rows int) (*Reader, *recordingRanges, *pack.Index, int64) {
	return adjacentNamedFixture(t, count, rows, "")
}

func adjacentNamedFixture(t *testing.T, count, rows int, extraLabel string) (*Reader, *recordingRanges, *pack.Index, int64) {
	t.Helper()
	tenant := pack.Tenant{AccountID: 1, ProjectID: 2}
	native := encoding.MarshalInt64(nil, 0)
	native = encoding.MarshalInt64(native, 99)
	rng := rand.New(rand.NewSource(10))
	for i := 0; i < count; i++ {
		label := "keep"
		if i%3 == 1 {
			label = "skip"
		}
		labels := map[string]string{"__name__": fmt.Sprintf("metric%d", i%3), "job": label}
		if extraLabel != "" {
			labels["wide"] = extraLabel
		}
		name := pack.MetricName(tenant, labels).MarshalNoAccountIDProjectID(nil)
		ts, vs := make([]int64, rows), make([]int64, rows)
		for j := range ts {
			ts[j], vs[j] = 10, int64(i+1)
			if rows > 3 {
				vs[j] = rng.Int63()
			}
		}
		var block storage.Block
		block.Init(&storage.TSID{}, ts, vs, 0, 64)
		payload := block.MarshalPortable(nil)
		native = encoding.MarshalUint32(native, uint32(len(name)))
		native = append(native, name...)
		native = encoding.MarshalUint32(native, uint32(len(payload)))
		native = append(native, payload...)
	}
	idx, data, err := pack.Build(bytes.NewReader(native), tenant, 0, 100, pack.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	ref := putPack(t, f.blobs, "1:2", idx, data)
	publish(t, f.db, "1:2", "hot", 0, ref)
	store := &recordingRanges{BlobStore: f.blobs}
	f.reader.Store, f.reader.MaxQueryBytes, f.reader.CacheBytes = store, 128<<20, 0
	return f.reader, store, idx, ref.IndexBytes
}

func TestAdjacentRangesSamplesAndMetadata(t *testing.T) {
	r, store, idx, _ := adjacentFixture(t, 4, 3)
	r.CacheBytes = 1 << 20
	got, err := r.Search(ctx, query())
	if err != nil {
		t.Fatal(err)
	}
	assertValues(t, got, 1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4)
	if !reflect.DeepEqual(store.calls, []rangeCall{{0, idx.Size}}) {
		t.Fatalf("four adjacent blocks should use one GET: %v", store.calls)
	}
	api := gateway.New(r, gateway.Limits{})
	names, err := api.LabelNames(context.Background(), nil, query(), 100)
	if err != nil || !reflect.DeepEqual(names, []string{"__name__", "job"}) {
		t.Fatalf("label names: %v, %v", names, err)
	}
	labels, err := api.LabelValues(context.Background(), nil, query(), "job", 100)
	if err != nil || !reflect.DeepEqual(labels, []string{"keep", "skip"}) {
		t.Fatalf("label values: %v, %v", labels, err)
	}
	series, err := api.SearchMetricNames(context.Background(), nil, query())
	var wantSeries []string
	for _, series := range idx.Series {
		wantSeries = append(wantSeries, string(pack.MetricName(idx.Tenant, series.Labels).Marshal(nil)))
	}
	sort.Strings(wantSeries)
	if err != nil || !reflect.DeepEqual(series, wantSeries) {
		t.Fatalf("series discovery: %v, %v; want %v", series, err, wantSeries)
	}
	got, err = r.Search(ctx, query())
	if err != nil {
		t.Fatal(err)
	}
	assertValues(t, got, 1, 1, 1, 2, 2, 2, 3, 3, 3, 4, 4, 4)
	if len(store.calls) != 1 {
		t.Fatalf("warm sample/metadata reads downloaded ranges: %v", store.calls)
	}
	// Metadata still requires an actual sample in the requested time interval.
	q := storage.NewSearchQuery(1, 2, 11, 99, nil, 100)
	names, err = api.LabelNames(context.Background(), nil, q, 100)
	if err != nil || len(names) != 0 {
		t.Fatalf("metadata ignored sample time: %v %v", names, err)
	}
}

// A small gap between selected blocks is read with them. Its bytes are not used:
// they are neither verified, cached nor returned.
func TestNearBlocksShareOneRange(t *testing.T) {
	r, store, idx, _ := adjacentFixture(t, 4, 3)
	r.CacheBytes = 1 << 20
	gap := idx.Series[1].Blocks[0]
	if idx.Series[1].Labels["job"] != "skip" {
		t.Fatalf("fixture order changed: %v", idx.Series[1].Labels)
	}
	store.alter = func(b []byte) ([]byte, error) {
		if int64(len(b)) == gap.Length {
			b[0] ^= 1
		} else {
			b[gap.Offset] ^= 1
		}
		return b, nil
	}
	q := query()
	q.TagFilterss = [][]storage.TagFilter{{{Key: []byte("job"), Value: []byte("keep")}}}
	for range 2 {
		got, err := r.Search(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		assertValues(t, got, 1, 1, 1, 3, 3, 3, 4, 4, 4)
	}
	if !reflect.DeepEqual(store.calls, []rangeCall{{0, idx.Size}}) {
		t.Fatalf("three near blocks should use one GET: %v", store.calls)
	}
	// The query reads the damaged block itself, because the range did not cache it.
	if _, err := r.Search(ctx, query()); err == nil || len(store.calls) != 2 || store.calls[1] != (rangeCall{gap.Offset, gap.Length}) {
		t.Fatalf("the gap was cached or not verified: %v %v", err, store.calls)
	}
}

// Gaps never make a query fail: without room in the limit it reads the blocks apart.
func TestGapsStayWithinTheQueryLimit(t *testing.T) {
	r, store, idx, indexBytes := adjacentFixture(t, 4, 3)
	q := query()
	q.TagFilterss = [][]storage.TagFilter{{{Key: []byte("job"), Value: []byte("keep")}}}
	cost := indexBytes + pack.IndexMemoryEstimate(idx)
	for _, series := range idx.Series {
		for _, b := range series.Blocks {
			if series.Labels["job"] == "keep" {
				cost += b.Length + int64(b.Rows)*32 + int64(len(series.NativeName))*2 + 512
			}
		}
	}
	gap := idx.Series[1].Blocks[0].Length
	for _, c := range []struct {
		limit int64
		gets  int
	}{{cost, 2}, {cost + gap - 1, 2}, {cost + gap, 1}} {
		store.calls, r.MaxQueryBytes = nil, c.limit
		got, err := r.Search(ctx, q)
		if err != nil {
			t.Fatalf("limit %d: %v", c.limit, err)
		}
		assertValues(t, got, 1, 1, 1, 3, 3, 3, 4, 4, 4)
		if len(store.calls) != c.gets {
			t.Errorf("limit %d with a gap of %d bytes: %v, want %d reads", c.limit-cost, gap, store.calls, c.gets)
		}
	}
	r.MaxQueryBytes = cost - 1
	if _, err := r.Search(ctx, q); querylimit.Reason(err) == "" {
		t.Fatalf("limit exceeded without a refusal: %v", err)
	}
}

func TestCombinedRangeBounds(t *testing.T) {
	const kib = 1 << 10
	r := &Reader{CacheBytes: 1 << 20}
	at := func(offset, length int64) selectedBlock {
		return selectedBlock{ref: pack.BlockRef{Offset: offset, Length: length, SHA256: strings.Repeat("a", 64)}}
	}
	many := make([]selectedBlock, 40)
	for i := range many {
		many[i] = at(int64(i)*200*kib, kib)
	}
	cached := []selectedBlock{at(0, 10), at(20, 12), at(40, 10)}
	r.cachePut(blockCacheKey("data", cached[1].ref), make([]byte, 12))
	for _, c := range []struct {
		name         string
		blocks       []selectedBlock
		allowance    int64
		last         int
		length, gaps int64
	}{
		{"adjacent", []selectedBlock{at(5, 10), at(15, 10)}, 0, 2, 20, 0},
		{"largest gap", []selectedBlock{at(0, 10), at(10+256*kib, 10)}, 1 << 30, 2, 20 + 256*kib, 256 * kib},
		{"gap too large", []selectedBlock{at(0, 10), at(11+256*kib, 10)}, 1 << 30, 1, 10, 0},
		{"allowance for one gap", []selectedBlock{at(0, 10), at(20, 10), at(40, 10)}, 19, 2, 30, 10},
		{"no allowance", []selectedBlock{at(0, 10), at(20, 10)}, 0, 1, 10, 0},
		{"overlap", []selectedBlock{at(0, 10), at(5, 10)}, 1 << 30, 1, 10, 0},
		{"cached block", cached, 1 << 30, 1, 10, 0},
		{"range limit", many, 1 << 30, 21, 20*200*kib + kib, 20 * 199 * kib},
	} {
		last, length, gaps := r.combinedRange("data", c.blocks, 0, c.allowance)
		if last != c.last || length != c.length || gaps != c.gaps {
			t.Errorf("%s: %d blocks, %d bytes with %d in gaps, want %d, %d and %d", c.name, last, length, gaps, c.last, c.length, c.gaps)
		}
	}
}

// The estimate counts the ranges that the query then reads, whatever its limit.
func TestRequestEstimateMatchesRanges(t *testing.T) {
	r, store, idx, _ := adjacentFixture(t, 60, 100)
	plan, err := r.Repository.Select(ctx, catalog.Selection{Tenant: "1:2", Start: 0, End: 100})
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1))
	for range 200 {
		var blocks []selectedBlock
		var size int64
		for i, series := range idx.Series {
			for j, b := range series.Blocks {
				if rng.Intn(3) == 0 {
					blocks = append(blocks, selectedBlock{i, j, b})
					size += b.Length
				}
			}
		}
		sort.Slice(blocks, func(i, j int) bool { return blocks[i].ref.Offset < blocks[j].ref.Offset })
		store.calls = nil
		s := &packSearch{r: r, limit: rng.Int63n(2 * idx.Size)}
		want := r.blockRequests("tenants", blocks, s.gapAllowance())
		got, err := s.readBlocks(ctx, plan.Windows[0].Packs[0].DataKey, idx, blocks)
		if err != nil || len(got) != len(blocks) {
			t.Fatalf("%d of %d blocks: %v", len(got), len(blocks), err)
		}
		var read int64
		for _, call := range store.calls {
			read += call.length
		}
		if len(store.calls) != want || read-size != s.gapBytes || s.gapBytes > s.limit || s.work.gaps != 0 {
			t.Fatalf("%d reads, estimate %d; %d bytes in gaps, counted %d, limit %d", len(store.calls), want, read-size, s.gapBytes, s.limit)
		}
	}
}

// All blocks of a range that another query cached meanwhile are at their offsets.
func TestCachedRangeKeepsOffsets(t *testing.T) {
	r := &Reader{CacheBytes: 1 << 20}
	group := []selectedBlock{
		{ref: pack.BlockRef{Offset: 5, Length: 2, SHA256: strings.Repeat("a", 64)}},
		{ref: pack.BlockRef{Offset: 10, Length: 3, SHA256: strings.Repeat("b", 64)}},
	}
	r.cachePut(blockCacheKey("data", group[0].ref), []byte("ab"))
	if got := r.cachedRange("data", group, 8); got != nil {
		t.Fatalf("a range without its last block: %q", got)
	}
	r.cachePut(blockCacheKey("data", group[1].ref), []byte("cde"))
	if got := r.cachedRange("data", group, 8); string(got) != "ab\x00\x00\x00cde" {
		t.Fatalf("%q", got)
	}
}

func TestAdjacentRangesRejectInvalidResponsesAndCancellation(t *testing.T) {
	for _, mode := range []string{"truncated", "oversized", "corrupt-last", "error", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			r, store, _, _ := adjacentFixture(t, 4, 3)
			c, cancel := context.WithCancel(ctx)
			defer cancel()
			store.alter = func(b []byte) ([]byte, error) {
				switch mode {
				case "truncated":
					return b[:len(b)-1], nil
				case "oversized":
					return append(b, 0), nil
				case "corrupt-last":
					b[len(b)-1] ^= 1
				case "error":
					return nil, errors.New("backend unavailable")
				case "cancel":
					cancel()
				}
				return b, nil
			}
			got, err := r.Search(c, query())
			if err == nil || got != nil {
				t.Fatalf("failed combined response returned partial success: %v %v", got, err)
			}
			if len(store.calls) != 1 {
				t.Fatalf("failure did not exercise combined read: %v", store.calls)
			}
			if mode == "cancel" && !errors.Is(err, context.Canceled) {
				t.Fatalf("lost cancellation: %v", err)
			}
			// Bytes or a length other than recorded count as one corrupt read;
			// a backend error or a cancellation does not.
			want := uint64(0)
			if mode == "corrupt-last" || mode == "truncated" || mode == "oversized" {
				want = 1
			}
			if got := r.CorruptReads.Load(); got != want {
				t.Fatalf("corrupt reads=%d want %d", got, want)
			}
		})
	}
}

func TestAdjacentRangesChargeAllBytesBeforeRead(t *testing.T) {
	r, store, idx, indexBytes := adjacentFixture(t, 4, 3)
	cost := indexBytes + pack.IndexMemoryEstimate(idx) + idx.Size + 4*3*32
	for _, series := range idx.Series {
		cost += int64(len(series.Blocks)) * (int64(len(series.NativeName))*2 + 512)
	}
	r.MaxQueryBytes = cost - 1
	if got, err := r.Search(ctx, query()); err == nil || got != nil || len(store.calls) != 0 {
		t.Fatalf("over-budget combined range was read: %v %v %v", got, err, store.calls)
	}
	r.MaxQueryBytes = cost
	if _, err := r.Search(ctx, query()); err != nil {
		t.Fatalf("exact budget rejected: %v", err)
	}
}

func TestAdjacentRangeReadSizeBound(t *testing.T) {
	r, store, idx, _ := adjacentFixture(t, 80, 8192)
	if idx.Size <= maxCombinedRangeBytes {
		t.Fatalf("fixture must exceed combined range cap: %d", idx.Size)
	}
	got, err := r.Search(ctx, query())
	if err != nil || len(got) != 80 {
		t.Fatalf("bounded read failed: %d %v", len(got), err)
	}
	if len(store.calls) < 2 || len(store.calls) >= 80 {
		t.Fatalf("unexpected GET count: %d", len(store.calls))
	}
	var end int64
	for _, call := range store.calls {
		if call.length > maxCombinedRangeBytes || call.offset != end {
			t.Fatalf("oversized or gapped GET: %v", call)
		}
		end += call.length
	}
	if end != idx.Size {
		t.Fatalf("incomplete reads: %d != %d", end, idx.Size)
	}
}

func TestRepeatedNamesCannotAmplifyTinyBlockMemoryPastBudget(t *testing.T) {
	r, store, _, _ := adjacentNamedFixture(t, 2000, 1, strings.Repeat("x", 1024))
	r.MaxQueryBytes = 2 << 20
	if got, err := r.Search(ctx, query()); err == nil || got != nil || len(store.calls) != 0 {
		t.Fatalf("repeated native names were not charged before payload I/O: result=%d err=%v reads=%d", len(got), err, len(store.calls))
	}
	r.MaxQueryBytes = 16 << 20
	got, err := r.Search(ctx, query())
	if err != nil || len(got) != 2000 {
		t.Fatalf("larger bounded query did not recover: result=%d err=%v", len(got), err)
	}
	work := r.WorkStats()
	if work.ResultEstimateBytes < 4<<20 || work.IndexEstimatePeakBytes == 0 || work.PeakBytes > uint64(r.MaxQueryBytes) {
		t.Fatalf("component accounting missed repeated names: %+v", work)
	}
}
