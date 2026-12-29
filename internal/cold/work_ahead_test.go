package cold

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/gateway"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/querylimit"
)

const workAheadProperty = "\n=== VERIFICATION FAILURE (reads) ===\nproperty: S-READ-7 WorkAheadKeepsTheOutcome\n"

// rangeStore holds the reads of blocks until the test lets them go, by the key of
// their object, and delays every read by up to a random time.
type rangeStore struct {
	*budgetStore
	holds map[string]chan struct{}
	delay time.Duration

	mu            sync.Mutex
	running, peak int
}

func (s *rangeStore) sleep() {
	if s.delay > 0 {
		time.Sleep(time.Duration(rand.Int63n(int64(s.delay))))
	}
}

func (s *rangeStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.sleep()
	return s.budgetStore.Get(ctx, key)
}

func (s *rangeStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	s.mu.Lock()
	s.running++
	s.peak = max(s.peak, s.running)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.running--
		s.mu.Unlock()
	}()
	s.sleep()
	if hold := s.holds[key]; hold != nil {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.budgetStore.GetRange(ctx, key, offset, length)
}

func (s *rangeStore) ranges() (running, peak int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running, s.peak
}

// While a query waits for the blocks of one pack it reads those of the next packs,
// at most as many at a time as the store allows, and returns them in the order of the
// packs.
func TestBlocksAreReadAhead(t *testing.T) {
	for _, c := range []struct{ concurrent, want int }{{0, 8}, {8, 4}, {1, 1}} {
		f, budget, q := aheadFixture(t, 12)
		budget.concurrent, f.reader.MaxQueryBytes = c.concurrent, 128<<20
		packs := planned(t, f)
		// Warm the indexes, so that only blocks are read.
		q.MinTimestamp, q.MaxTimestamp = 95, 1199
		q.TagFilterss = [][]storage.TagFilter{{filter("job", "none", false, false)}}
		if _, err := f.reader.Search(t.Context(), q); err != nil {
			t.Fatal(err)
		}
		q.TagFilterss = nil
		q.MinTimestamp = 0
		store := &rangeStore{budgetStore: budget, holds: map[string]chan struct{}{}}
		for _, p := range packs {
			store.holds[p.Ref.DataKey] = make(chan struct{})
		}
		f.reader.Store = store
		var got []storage.MetricBlock
		var err error
		done := make(chan struct{})
		go func() {
			defer close(done)
			got, err = f.reader.Search(t.Context(), q)
		}()
		eventually(t, workAheadProperty+"blocks are not read ahead", func() bool { n, _ := store.ranges(); return n == c.want })
		// The last read ends first.
		for _, p := range slices.Backward(packs) {
			close(store.holds[p.Ref.DataKey])
		}
		<-done
		if err != nil {
			t.Fatal(err)
		}
		var want []float64
		for i := range 12 {
			want = append(want, float64(i), float64(i), float64(i))
		}
		assertValues(t, got, want...)
		if _, peak := store.ranges(); peak != c.want {
			t.Errorf("%s%d requests in flight: %d reads of blocks at a time, want %d", aheadProperty, c.concurrent, peak, c.want)
		}
	}
}

// workFixture publishes packs of several series with many rows, so that the work of
// a few packs reaches the limits of a query. Each pack has up to the given number of
// series.
func workFixture(t *testing.T, rng *rand.Rand, encoding pack.IndexEncoding, windows, most int) (*testFixture, []selectedPack) {
	t.Helper()
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	tenant := pack.Tenant{AccountID: 1, ProjectID: 2}
	for i := range int64(windows) {
		var series []seriesFixture
		for j := range 1 + rng.Intn(most) {
			ts := make([]int64, 1+rng.Intn(8192))
			for k := range ts {
				ts[k] = int64(k * 100 / len(ts))
			}
			series = append(series, seriesFixture{map[string]string{"__name__": "up", "job": fmt.Sprint(j % 2), "instance": fmt.Sprint(j)}, ts})
		}
		idx, data := buildPack(t, tenant, i*100, series)
		publish(t, f.db, "1:2", "hot", i*100, putEncodedPack(t, f.blobs, "1:2", idx, data, encoding))
	}
	return f, planned(t, f)
}

// A query that works ahead ends as one that takes one pack after another, for every
// limit and damaged object: with the same blocks or the same error.
func TestWorkAheadKeepsTheOutcome(t *testing.T) {
	rng := rand.New(rand.NewSource(174))
	const windows = 6
	peak, outcomes := 0, map[string]int{}
	for _, encoding := range []pack.IndexEncoding{pack.IndexEncodingBinary, pack.IndexEncodingJSON} {
		// Only a pack that needs more than 4 MiB can be refused ahead of its turn, after
		// the ranges of the pack before it had room. These have up to 40 series.
		for _, c := range []struct {
			series int
			limit  int64
		}{{8, 14 << 20}, {8, 14 << 20}, {8, 14 << 20}, {40, 60 << 20}} {
			f, packs := workFixture(t, rng, encoding, windows, c.series)
			for range 40 {
				var restores []func()
				if rng.Intn(3) == 0 {
					// With two damaged packs the query must report the first one.
					for _, i := range rng.Perm(windows)[:1+rng.Intn(2)] {
						key := packs[i].Ref.DataKey
						if rng.Intn(2) == 0 {
							key = packs[i].Ref.IndexKey
						}
						restores = append(restores, damage(t, filepath.Join(f.blobDir, key)))
					}
				}
				q := storage.NewSearchQuery(1, 2, 0, windows*100-1, nil, 100)
				if rng.Intn(2) == 0 {
					q.TagFilterss = [][]storage.TagFilter{{filter("job", "1", false, false)}}
				}
				f.reader.MaxQueryBytes = 1 + rng.Int63n(c.limit)
				if rng.Intn(4) == 0 {
					f.reader.MaxQueryBytes = 128 << 20
				}
				cache := []int64{0, 1 << 20}[rng.Intn(2)]
				var used uint64
				search := func(concurrent int) ([]storage.MetricBlock, error) {
					store := &rangeStore{budgetStore: &budgetStore{BlobStore: f.blobs, concurrent: concurrent}, delay: 200 * time.Microsecond}
					r := &Reader{Store: store, Repository: f.reader.Repository, BlobLocator: f.reader.BlobLocator, Tenants: f.reader.Tenants, Sources: f.reader.Sources,
						SourceFingerprints: f.reader.SourceFingerprints, CoverageStart: f.reader.CoverageStart, DedupMS: f.reader.DedupMS, Age: f.reader.Age, Window: f.reader.Window,
						MaxQueryBytes: f.reader.MaxQueryBytes, CacheBytes: cache}
					got, err := r.Search(t.Context(), q)
					work := r.WorkStats()
					used = work.PeakBytes
					if work.PeakBytes > uint64(r.MaxQueryBytes) && querylimit.Reason(err) == "" {
						t.Errorf("%speak of %d bytes with a limit of %d", workAheadProperty, work.PeakBytes, r.MaxQueryBytes)
					}
					if concurrent == 0 {
						_, n := store.ranges()
						peak = max(peak, n)
					}
					eventually(t, workAheadProperty+"reads remain after the query", func() bool { return r.CacheStats().Inflight == 0 })
					return got, err
				}
				want, wantErr := search(1)
				if rng.Intn(2) == 0 {
					// The limit is near the bytes that the query needs without work ahead, so
					// that a few indexes decide.
					f.reader.MaxQueryBytes = max(1, int64(used)+rng.Int63n(8192)-2048)
					want, wantErr = search(1)
				}
				got, err := search(0)
				if fmt.Sprint(err) != fmt.Sprint(wantErr) || !reflect.DeepEqual(values(t, got), values(t, want)) {
					t.Fatalf("%slimit %d: %d blocks, %v; one pack after another: %d blocks, %v", workAheadProperty, f.reader.MaxQueryBytes, len(got), err, len(want), wantErr)
				}
				switch {
				case err == nil:
					outcomes["success"]++
				case querylimit.Reason(err) != "":
					outcomes["refused"]++
				default:
					outcomes["damaged"]++
				}
				for _, restore := range restores {
					restore()
				}
			}
		}
	}
	if peak < 4 || outcomes["success"] < 20 || outcomes["refused"] < 20 || outcomes["damaged"] < 20 {
		t.Fatalf("the test reaches too little: %d reads at a time, %v", peak, outcomes)
	}
}

// damage changes the first byte of a file, and returns the function that restores it.
func damage(t *testing.T, path string) func() {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	changed := slices.Clone(data)
	changed[0]++
	if err := os.WriteFile(path, changed, 0600); err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
}

// A query that knows that a later pack is damaged still reports the pack before it
// that fails.
func TestLaterFailureWaitsForItsTurn(t *testing.T) {
	f, budget, q := aheadFixture(t, 3)
	f.reader.MaxQueryBytes = 128 << 20
	packs := planned(t, f)
	if err := os.Remove(filepath.Join(f.blobDir, packs[1].Ref.IndexKey)); err != nil {
		t.Fatal(err)
	}
	restore := damage(t, filepath.Join(f.blobDir, packs[0].Ref.DataKey))
	search := func() error {
		// The index of the first pack arrives after the failure of the second one.
		hold := make(chan struct{})
		budget.holds = map[string]chan struct{}{packs[0].Ref.IndexKey: hold}
		before, _, _ := budget.count()
		var err error
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, err = f.reader.Search(t.Context(), q)
		}()
		eventually(t, "the indexes are not read", func() bool {
			indexes, _, running := budget.count()
			return indexes >= before+2 && running == 1 && f.reader.CacheStats().Inflight == 1
		})
		close(hold)
		<-done
		return err
	}
	if err := search(); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("%sthe first pack is damaged: %v", workAheadProperty, err)
	}
	restore()
	f.reader.cache.entries, f.reader.cache.used = nil, 0
	f.reader.cache.lru.Init()
	if err := search(); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("%sthe second pack has no index: %v", workAheadProperty, err)
	}
}

// Work ahead leaves room for the gaps of the range that a query waits for.
func TestWorkAheadLeavesRoomForGaps(t *testing.T) {
	// A JSON index needs more room than this before it is decoded ahead.
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	for i := range int64(3) {
		idx, data := buildPack(t, pack.Tenant{AccountID: 1, ProjectID: 2}, i*100, []seriesFixture{{map[string]string{"__name__": "up"}, []int64{1, 2, 3}}})
		publish(t, f.db, "1:2", "hot", i*100, putEncodedPack(t, f.blobs, "1:2", idx, data, pack.IndexEncodingBinary))
	}
	f.reader.Store = &budgetStore{BlobStore: f.blobs}
	q := storage.NewSearchQuery(1, 2, 0, 299, nil, 100)
	f.reader.CacheBytes = 0
	packs := planned(t, f)
	for i := range packs {
		packs[i].Start, packs[i].End = int64(i)*100, int64(i+1)*100
	}
	matcher, err := gateway.CompileMatcher(q.TagFilterss)
	if err != nil {
		t.Fatal(err)
	}
	prepare := func(limit int64) *packSearch {
		s := &packSearch{r: f.reader, sq: q, tenant: "1:2", matcher: matcher, selected: packs, limit: limit, aheadLimit: 8, ahead: map[int]*aheadRead{}, packs: map[int]*packWork{}}
		s.readAhead(t.Context(), 0)
		for i := range packs {
			if s.ahead[i] != nil {
				<-s.ahead[i].flight.done
			}
		}
		return s
	}
	s := prepare(1 << 30)
	if !s.selectAhead(t.Context(), 1) {
		t.Fatal("a pack that fits was not selected")
	}
	used := s.work.used()
	s.abandonAhead()
	if s.work.used() != 0 || s.pending != 0 {
		t.Fatalf("%s%d bytes and %d blocks remain charged", workAheadProperty, s.work.used(), s.pending)
	}
	for _, c := range []struct {
		room int64
		want bool
	}{{maxCombinedRangeBytes - 1, false}, {maxCombinedRangeBytes, true}} {
		s := prepare(used + c.room)
		before := s.work.used()
		if got := s.selectAhead(t.Context(), 1); got != c.want {
			t.Errorf("%sroom of %d bytes: selected %t, want %t", workAheadProperty, c.room, got, c.want)
		}
		if !c.want && s.work.used() != before {
			t.Errorf("%sa pack that waits for its turn charged %d bytes, want %d", workAheadProperty, s.work.used(), before)
		}
		s.abandonAhead()
		if s.work.used() != 0 {
			t.Errorf("%s%d bytes remain charged", workAheadProperty, s.work.used())
		}
	}
	// A range starts only if the gaps of two ranges fit.
	for _, c := range []struct {
		room int64
		want bool
	}{{2*maxCombinedRangeBytes - 1, false}, {2 * maxCombinedRangeBytes, true}} {
		s := prepare(used + c.room)
		if !s.selectAhead(t.Context(), 1) {
			t.Fatal("not selected")
		}
		if got := s.startRanges(t.Context(), packs[1].Ref.DataKey, s.packs[1]); got != c.want {
			t.Errorf("%sroom of %d bytes: range started %t, want %t", workAheadProperty, c.room, got, c.want)
		}
		s.abandonAhead()
		eventually(t, "abandoned reads remain", func() bool { return f.reader.CacheStats().Inflight == 0 })
	}
}

// fullRangeQueue refuses the first read of blocks of each object.
type fullRangeQueue struct {
	*budgetStore
	mu   sync.Mutex
	seen map[string]bool
}

func (s *fullRangeQueue) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	s.mu.Lock()
	refuse := !s.seen[key]
	s.seen[key] = true
	s.mu.Unlock()
	if refuse {
		return nil, fmt.Errorf("get: %w", objectstore.ErrRequestQueueFull)
	}
	return s.budgetStore.GetRange(ctx, key, offset, length)
}

// A read of blocks ahead that finds the request queue full does not fail the query.
func TestFullRequestQueueDoesNotFailBlocksAhead(t *testing.T) {
	f, budget, q := aheadFixture(t, 12)
	f.reader.MaxQueryBytes = 128 << 20
	f.reader.Store = &fullRangeQueue{budgetStore: budget, seen: map[string]bool{}}
	if got, err := f.reader.Search(t.Context(), q); err != nil || len(got) != 12 {
		t.Fatalf("%s%d blocks: %v", aheadProperty, len(got), err)
	}
}

// A query counts the blocks of every pack against its limit of 100,000, also those of
// the pack that it reads while it selects the next one.
func TestWorkAheadCountsEveryBlock(t *testing.T) {
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	for i := range int64(2) {
		var series []seriesFixture
		for j := range 5500 {
			for k := range int64(10) {
				series = append(series, seriesFixture{map[string]string{"__name__": "up", "instance": fmt.Sprint(j)}, []int64{k * 5}})
			}
		}
		idx, data := buildPack(t, pack.Tenant{AccountID: 1, ProjectID: 2}, i*100, series)
		publish(t, f.db, "1:2", "hot", i*100, putEncodedPack(t, f.blobs, "1:2", idx, data, pack.IndexEncodingBinary))
	}
	f.reader.MaxQueryBytes = 512 << 20
	for _, concurrent := range []int{1, 0} {
		f.reader.Store = &budgetStore{BlobStore: f.blobs, concurrent: concurrent}
		got, err := f.reader.Search(t.Context(), storage.NewSearchQuery(1, 2, 0, 199, nil, 100000))
		if querylimit.Reason(err) != querylimit.DecodedBytes {
			t.Errorf("%s%d requests in flight: 110,000 blocks: got %d, %v", workAheadProperty, concurrent, len(got), err)
		}
	}
}

// A query that knows that the blocks of a later pack are missing still reports the
// damaged blocks of the pack before it.
func TestLaterBlockFailureWaitsForItsTurn(t *testing.T) {
	f, budget, q := aheadFixture(t, 3)
	f.reader.MaxQueryBytes = 128 << 20
	packs := planned(t, f)
	damage(t, filepath.Join(f.blobDir, packs[0].Ref.DataKey))
	if err := os.Remove(filepath.Join(f.blobDir, packs[1].Ref.DataKey)); err != nil {
		t.Fatal(err)
	}
	hold := make(chan struct{})
	store := &rangeStore{budgetStore: budget, holds: map[string]chan struct{}{packs[0].Ref.DataKey: hold}}
	f.reader.Store = store
	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, err = f.reader.Search(t.Context(), q)
	}()
	eventually(t, "the later blocks are not read", func() bool {
		_, ranges, _ := budget.count()
		running, _ := store.ranges()
		return ranges == 2 && running == 1 && f.reader.CacheStats().Inflight == 1
	})
	close(hold)
	<-done
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("%sthe first pack is damaged: %v", workAheadProperty, err)
	}
}

// While a query waits for one range it starts another whenever one of its reads ends.
// It takes no more than its share of the reads ahead when other queries run.
func TestBlocksAreReadWhileAQueryWaits(t *testing.T) {
	for _, c := range []struct {
		others int64
		want   int
	}{{0, 8}, {1, 4}, {3, 2}, {20, 1}} {
		f, budget, q := aheadFixture(t, 12)
		f.reader.MaxQueryBytes = 128 << 20
		store := &rangeStore{budgetStore: budget, holds: map[string]chan struct{}{}}
		packs := planned(t, f)
		for _, p := range packs {
			store.holds[p.Ref.DataKey] = make(chan struct{})
		}
		f.reader.Store = store
		f.reader.searches.Store(c.others)
		var got []storage.MetricBlock
		var err error
		done := make(chan struct{})
		go func() {
			defer close(done)
			got, err = f.reader.Search(t.Context(), q)
		}()
		what := fmt.Sprintf("%s%d other queries: the query does not have %d reads of blocks", aheadProperty, c.others, c.want)
		eventually(t, what, func() bool { n, _ := store.ranges(); return n == c.want })
		// The second read ends while the query waits for the first one. The window of the
		// query has 8 packs, so with all of them in flight nothing follows.
		if c.want > 1 && c.want < 8 {
			close(store.holds[packs[1].Ref.DataKey])
			eventually(t, what+" after one of them ended", func() bool {
				n, _ := store.ranges()
				_, ended, _ := budget.count()
				return n == c.want && ended == 1
			})
		}
		for i, p := range packs {
			if i != 1 || c.want == 1 || c.want == 8 {
				close(store.holds[p.Ref.DataKey])
			}
		}
		<-done
		if _, peak := store.ranges(); err != nil || peak != c.want {
			t.Errorf("%s%d other queries: %d reads of blocks at a time, want %d: %v", aheadProperty, c.others, peak, c.want, err)
		}
		var want []float64
		for i := range 12 {
			want = append(want, float64(i), float64(i), float64(i))
		}
		assertValues(t, got, want...)
		if n := f.reader.searches.Load(); n != c.others {
			t.Errorf("%d queries remain counted, want %d", n, c.others)
		}
	}
}

// The reads ahead of a query do not make its estimate of the requests stricter: the
// room that they hold is free again when the query reads the ranges that remain.
func TestWorkAheadKeepsTheRequestEstimate(t *testing.T) {
	f, budget, _ := aheadFixture(t, 3)
	packs := planned(t, f)
	const limit = 16 << 20
	budget.interval = time.Second
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	// 20 blocks with gaps of 100 KB fit into one range, if the query has room for them.
	var blocks []selectedBlock
	for i := range int64(20) {
		blocks = append(blocks, selectedBlock{ref: pack.BlockRef{Offset: i * 100_000, Length: 10}})
	}
	later := &packWork{idx: &pack.Index{}, charged: queryWork{read: 1 << 20, decoded: 1 << 20, result: 1 << 20, index: 1 << 20}}
	s := &packSearch{r: f.reader, selected: packs, limit: limit, ahead: map[int]*aheadRead{}, packs: map[int]*packWork{2: later}, gapBytes: 4 << 20}
	s.work = queryWork{ahead: limit - 8<<20, gaps: 4 << 20, read: 1 << 20, decoded: 1 << 20, result: 1 << 20, index: 1 << 20}
	if err := s.checkRequests(ctx, len(packs), packs[1].Ref.DataKey, blocks); err != nil {
		t.Errorf("%swork ahead made the estimate stricter: %v", requestProperty, err)
	}
	// Without it the same bytes leave no room.
	s.work, s.packs = queryWork{read: limit}, map[int]*packWork{}
	if err := s.checkRequests(ctx, len(packs), packs[1].Ref.DataKey, blocks); querylimit.Reason(err) != querylimit.RequestBudget {
		t.Errorf("%s20 requests at one a second end after 10 seconds: %v", requestProperty, err)
	}
}

// A selected pack whose remaining ranges cannot be read in time any more is refused in
// its turn.
func TestRequestsAreCheckedInTurn(t *testing.T) {
	f, budget, _ := aheadFixture(t, 3)
	budget.interval = time.Second
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var blocks []selectedBlock
	for i := range int64(20) {
		blocks = append(blocks, selectedBlock{ref: pack.BlockRef{Offset: i * maxCombinedRangeBytes, Length: 10}})
	}
	s := &packSearch{r: f.reader, selected: planned(t, f), limit: 128 << 20, ahead: map[int]*aheadRead{}, packs: map[int]*packWork{2: {idx: &pack.Index{}, blocks: blocks}}, pending: 20}
	if err := s.readPack(ctx, 2); querylimit.Reason(err) != querylimit.RequestBudget {
		t.Errorf("%s20 requests at one a second end after 10 seconds: %v", requestProperty, err)
	}
	if _, ranges, _ := budget.count(); ranges != 0 {
		t.Errorf("%s%d ranges were read", requestProperty, ranges)
	}
}

// A JSON index is decoded ahead only if its largest decoded size fits, and an index
// that did not fit is not decoded again and again.
func TestJSONIndexesAheadStayWithinTheLimit(t *testing.T) {
	const windows = 3
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	var parsed, encoded int64
	for i := range int64(windows) {
		series := []seriesFixture{{map[string]string{"__name__": "up", "job": "1"}, []int64{1}}}
		for j := range 9000 {
			series = append(series, seriesFixture{map[string]string{"__name__": "up", "a": fmt.Sprint(j) + strings.Repeat("x", 250), "job": "0"}, []int64{1}})
		}
		idx, data := buildPack(t, pack.Tenant{AccountID: 1, ProjectID: 2}, i*100, series)
		ref := putEncodedPack(t, f.blobs, "1:2", idx, data, pack.IndexEncodingJSON)
		parsed, encoded = pack.IndexMemoryEstimate(idx), ref.IndexBytes
		publish(t, f.db, "1:2", "hot", i*100, ref)
	}
	q := storage.NewSearchQuery(1, 2, 0, windows*100-1, [][]storage.TagFilter{{filter("job", "1", false, false)}}, 100)
	// The query needs 8 MiB to read ahead, and one more decoded index has 11 MB.
	for extra := int64(7 << 20); extra < 14<<20; extra += 1 << 20 {
		r := &Reader{Store: &rangeStore{budgetStore: &budgetStore{BlobStore: f.blobs}, delay: time.Millisecond}, Repository: f.reader.Repository, BlobLocator: f.reader.BlobLocator, Tenants: f.reader.Tenants, Sources: f.reader.Sources,
			SourceFingerprints: f.reader.SourceFingerprints, CoverageStart: f.reader.CoverageStart, DedupMS: f.reader.DedupMS, Age: f.reader.Age, Window: f.reader.Window,
			MaxQueryBytes: windows*encoded + parsed + 1<<20 + extra}
		if _, err := r.Search(t.Context(), q); err != nil {
			t.Fatal(err)
		}
		if peak := r.WorkStats().PeakBytes; peak > uint64(r.MaxQueryBytes) {
			t.Errorf("%speak of %d bytes with a limit of %d", workAheadProperty, peak, r.MaxQueryBytes)
		}
		if n, _ := r.IndexReads(); n != windows {
			t.Errorf("limit %d: %d JSON indexes counted, want %d", r.MaxQueryBytes, n, windows)
		}
	}
}

// maxParsedRatio holds for the index with the least text for its decoded size: many
// labels with short names and values, and one block for each series.
func TestMaxParsedRatio(t *testing.T) {
	for _, labels := range []int{0, 1, 5, 25} {
		var series []seriesFixture
		for i := range 500 {
			l := map[string]string{"__name__": fmt.Sprint(i)}
			for j := range labels {
				l[string(rune('a'+j))] = "1"
			}
			series = append(series, seriesFixture{l, []int64{1}})
		}
		idx, _ := buildPack(t, pack.Tenant{AccountID: 1, ProjectID: 2}, 0, series)
		data, _, err := pack.EncodeIndex(idx, pack.Limits{}, pack.IndexEncodingJSON)
		if err != nil {
			t.Fatal(err)
		}
		parsed, err := pack.ParseIndex(data, pack.Limits{})
		if err != nil {
			t.Fatal(err)
		}
		if got, most := pack.IndexMemoryEstimate(parsed), maxParsedRatio*int64(len(data))/2; got > most {
			t.Errorf("%d labels: %d bytes decoded from %d, want at most half of the bound", labels, got, len(data))
		}
	}
}

// A later pack that does not fit ahead of its turn is no refusal: in its turn the query
// has the room that the work ahead must leave.
func TestRefusalAheadIsDecidedAgain(t *testing.T) {
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	rows := make([]int64, 8192)
	for i := range rows {
		rows[i] = int64(i * 100 / len(rows))
	}
	for i := range int64(2) {
		series := []seriesFixture{{map[string]string{"__name__": "up"}, []int64{1}}}
		if i == 1 {
			// 24 blocks of 256 KiB when decoded are 6 MiB.
			for j := range 24 {
				series = append(series, seriesFixture{map[string]string{"__name__": "up", "instance": fmt.Sprint(j)}, rows})
			}
		}
		idx, data := buildPack(t, pack.Tenant{AccountID: 1, ProjectID: 2}, i*100, series)
		publish(t, f.db, "1:2", "hot", i*100, putEncodedPack(t, f.blobs, "1:2", idx, data, pack.IndexEncodingBinary))
	}
	f.reader.Store = &budgetStore{BlobStore: f.blobs}
	packs := planned(t, f)
	for i := range packs {
		packs[i].Start, packs[i].End = int64(i)*100, int64(i+1)*100
	}
	q := storage.NewSearchQuery(1, 2, 0, 199, nil, 100)
	matcher, err := gateway.CompileMatcher(q.TagFilterss)
	if err != nil {
		t.Fatal(err)
	}
	s := &packSearch{r: f.reader, sq: q, tenant: "1:2", matcher: matcher, selected: packs, limit: 9 << 20, aheadLimit: 8, ahead: map[int]*aheadRead{}, packs: map[int]*packWork{}}
	defer s.abandonAhead()
	s.readAhead(t.Context(), 0)
	<-s.ahead[1].flight.done
	if s.selectAhead(t.Context(), 1) || s.packs[1] == nil {
		t.Fatal("the second pack fits ahead of its turn, so the test shows nothing")
	}
	for turn := range packs {
		if err := s.readPack(t.Context(), turn); err != nil {
			t.Fatalf("%sthe query has room for pack %d in its turn: %v", workAheadProperty, turn, err)
		}
	}
	if len(s.result) != 26 {
		t.Fatalf("%s%d blocks, want 26", workAheadProperty, len(s.result))
	}
}
