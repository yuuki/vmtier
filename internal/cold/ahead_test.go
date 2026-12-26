package cold

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/querylimit"
)

const (
	aheadProperty   = "\n=== VERIFICATION FAILURE (reads) ===\nproperty: S-SHARE-3 ReadsAheadLeaveRoom\n"
	requestProperty = "\n=== VERIFICATION FAILURE (reads) ===\nproperty: S-BUD-3 RefusedQueryCannotFinish\n"
)

// budgetStore holds each index read until the test lets it go, and has the request
// budget of a store with an interval between requests.
type budgetStore struct {
	objectstore.BlobStore
	concurrent int
	// The next request waits, and each later one for one interval more.
	wait, interval time.Duration
	hold           chan struct{}            // nil: no index read waits
	free           string                   // the index that does not wait
	holds          map[string]chan struct{} // the channels of single indexes instead of hold

	mu                             sync.Mutex
	indexes, ranges, running, peak int
}

func (s *budgetStore) MaxConcurrentRequests() int { return s.concurrent }
func (s *budgetStore) MaxQueuedRequests() int     { return 1000 }
func (s *budgetStore) EarliestRequest(n int) time.Time {
	return time.Now().Add(s.wait + time.Duration(n-1)*s.interval)
}

func (s *budgetStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	s.indexes++
	s.running++
	s.peak = max(s.peak, s.running)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.running--
		s.mu.Unlock()
	}()
	hold := s.hold
	if s.holds != nil {
		hold = s.holds[key]
	}
	if hold != nil && key != s.free {
		select {
		case <-hold:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.BlobStore.Get(ctx, key)
}

func (s *budgetStore) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	s.mu.Lock()
	s.ranges++
	s.mu.Unlock()
	return s.BlobStore.GetRange(ctx, key, offset, length)
}

func (s *budgetStore) count() (indexes, ranges, running int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.indexes, s.ranges, s.running
}

// aheadFixture publishes windows with one pack each, whose value is the number of
// the window.
func aheadFixture(t *testing.T, windows int) (*testFixture, *budgetStore, *storage.SearchQuery) {
	t.Helper()
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	for i := range int64(windows) {
		publish(t, f.db, "1:2", "hot", i*100, writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, i*100, i))
	}
	store := &budgetStore{BlobStore: f.blobs}
	f.reader.Store = store
	return f, store, storage.NewSearchQuery(1, 2, 0, int64(windows)*100-1, nil, 100)
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for until := time.Now().Add(5 * time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(until) {
			t.Fatal(what)
		}
	}
}

// A query reads the indexes of its next packs at the same time, at most as many as
// the store allows, and returns the blocks in the order of the packs.
func TestIndexesAreReadAhead(t *testing.T) {
	for _, c := range []struct{ concurrent, want int }{{0, 8}, {8, 4}, {100, 8}, {1, 1}} {
		f, store, q := aheadFixture(t, 12)
		store.concurrent, store.holds = c.concurrent, map[string]chan struct{}{}
		packs := planned(t, f)
		for _, p := range packs {
			store.holds[p.Ref.IndexKey] = make(chan struct{})
		}
		done := make(chan struct{})
		var got []storage.MetricBlock
		var err error
		go func() {
			defer close(done)
			got, err = f.reader.Search(t.Context(), q)
		}()
		eventually(t, "reads did not start", func() bool { _, _, running := store.count(); return running == c.want })
		for i := range 12 {
			close(store.holds[packs[i].Ref.IndexKey])
			// The next read starts as soon as the query took one.
			want := min(c.want, 11-i)
			eventually(t, "the reads ahead do not go on", func() bool { _, _, running := store.count(); return running == want })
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
		if indexes, _, _ := store.count(); indexes != 12 || store.peak != c.want {
			t.Errorf("%d requests in flight: %d reads, %d at a time, want %d", c.concurrent, indexes, store.peak, c.want)
		}
	}
}

// Reads ahead leave shared reads for every other query of the stock server.
func TestReadsAheadLeaveSharedReads(t *testing.T) {
	f, store, q := aheadFixture(t, 40)
	store.hold = make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	var queries sync.WaitGroup
	search := func(first int64) {
		q := *q
		q.MinTimestamp = first * 100
		queries.Go(func() { _, _ = f.reader.Search(ctx, &q) })
	}
	search(0)
	eventually(t, "reads ahead did not start", func() bool { _, _, running := store.count(); return running == maxReadsAhead })
	search(20)
	eventually(t, "the second query did not start", func() bool { _, _, running := store.count(); return running > maxReadsAhead })
	time.Sleep(10 * time.Millisecond)
	// Six more queries need a read now, the rest of the eight of the server.
	started := make(chan struct{})
	for i := range 6 {
		queries.Go(func() {
			_, err := f.reader.sharedRead(ctx, string(rune('a'+i)), func(ctx context.Context) ([]byte, error) {
				started <- struct{}{}
				<-ctx.Done()
				return nil, ctx.Err()
			})
			if querylimit.Reason(err) != "" {
				t.Errorf("%sa read was refused: %v", aheadProperty, err)
				started <- struct{}{}
			}
		})
	}
	for range 6 {
		<-started
	}
	cancel()
	queries.Wait()
	eventually(t, "canceled reads remain", func() bool { return f.reader.CacheStats().Inflight == 0 })
}

// A query that fails gives up the reads that it started ahead.
func TestFailedQueryAbandonsReadsAhead(t *testing.T) {
	f, store, q := aheadFixture(t, 12)
	plan, err := f.db.Select(t.Context(), catalog.Selection{Tenant: "1:2", Start: 0, End: 100})
	if err != nil {
		t.Fatal(err)
	}
	store.free = plan.Windows[0].Packs[0].IndexKey
	if err := os.WriteFile(filepath.Join(f.blobDir, store.free), []byte("corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	store.hold = make(chan struct{})
	if _, err := f.reader.Search(t.Context(), q); err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatal(err)
	}
	eventually(t, "abandoned reads remain", func() bool { return f.reader.CacheStats().Inflight == 0 })
	if indexes, _, _ := store.count(); indexes > maxReadsAhead {
		t.Errorf("%d reads", indexes)
	}
}

// A query is refused before its first read if the request budget cannot admit its
// reads before the deadline, and only then.
func TestQueryBeyondTheRequestBudget(t *testing.T) {
	const windows = 10
	search := func(f *testFixture, q *storage.SearchQuery, limit time.Duration) error {
		ctx, cancel := context.WithTimeout(t.Context(), limit)
		defer cancel()
		_, err := f.reader.Search(ctx, q)
		return err
	}
	t.Run("indexes", func(t *testing.T) {
		f, store, q := aheadFixture(t, windows)
		store.interval = time.Hour
		if err := search(f, q, 8*time.Hour); querylimit.Reason(err) != querylimit.RequestBudget {
			t.Fatalf("%s%v", requestProperty, err)
		}
		if indexes, _, _ := store.count(); indexes != 0 {
			t.Fatalf("%d reads before the refusal", indexes)
		}
		if err := search(f, q, 10*time.Hour); err != nil {
			t.Fatalf("%sa query that needs %d requests: %v", requestProperty, windows, err)
		}
		// Cached objects need no request.
		if err := search(f, q, time.Minute); err != nil {
			t.Fatalf("%sa query of cached objects: %v", requestProperty, err)
		}
	})
	t.Run("blocks", func(t *testing.T) {
		f, store, q := aheadFixture(t, windows)
		// No block has a sample in this range, so only the index is read.
		q.MinTimestamp, q.MaxTimestamp = 95, 99
		if err := search(f, q, time.Minute); err != nil {
			t.Fatal(err)
		}
		q.MinTimestamp, store.wait = 0, time.Hour
		if err := search(f, q, time.Minute); querylimit.Reason(err) != querylimit.RequestBudget {
			t.Fatalf("%s%v", requestProperty, err)
		}
		if indexes, ranges, _ := store.count(); indexes != 1 || ranges != 0 {
			t.Fatalf("%d reads of indexes and %d of blocks", indexes, ranges)
		}
	})
	t.Run("no deadline or budget", func(t *testing.T) {
		f, store, q := aheadFixture(t, windows)
		store.interval = time.Hour
		if _, err := f.reader.Search(t.Context(), q); err != nil {
			t.Fatal(err)
		}
		f.reader.Store = f.blobs
		if err := search(f, q, time.Minute); err != nil {
			t.Fatal(err)
		}
	})
}

// A query whose indexes alone exceed its limit fails before the first read. Reads
// ahead are charged once, and never make a query fail that could read its indexes
// one after another.
func TestReadsAheadStayWithinTheQueryLimit(t *testing.T) {
	f, store, q := aheadFixture(t, 12)
	packs := planned(t, f)
	var indexes, largest int64
	for _, p := range packs {
		indexes += p.Ref.IndexBytes
		largest = max(largest, p.Ref.IndexBytes)
	}
	s := packSearch{limit: indexes - 1, selected: packs}
	if err := s.checkIndexBytes(); querylimit.Reason(err) != querylimit.ReadBytes {
		t.Error(err)
	}
	s.limit = indexes
	if err := s.checkIndexBytes(); err != nil {
		t.Error(err)
	}
	// Find the smallest limit of a query that reads nothing ahead.
	search := func(limit int64, concurrent int) error {
		store.concurrent, f.reader.MaxQueryBytes = concurrent, limit
		f.reader.cache.mu.Lock()
		f.reader.cache.entries, f.reader.cache.used = nil, 0
		f.reader.cache.lru.Init()
		f.reader.cache.mu.Unlock()
		_, err := f.reader.Search(t.Context(), q)
		return err
	}
	low, high := int64(1), int64(1<<20)
	for low < high {
		if mid := (low + high) / 2; search(mid, 1) == nil {
			high = mid
		} else {
			low = mid + 1
		}
	}
	for _, limit := range []int64{low, low + largest/2, low + largest, low + 3*largest} {
		before, work := f.blobs.Stats(), f.reader.WorkStats()
		if err := search(limit, 0); err != nil {
			t.Fatalf("limit %d, enough without reads ahead: %v", limit, err)
		}
		after := f.blobs.Stats()
		if charged, read := f.reader.WorkStats().ReadBytes-work.ReadBytes, after.DownloadedBytes-before.DownloadedBytes; charged > read {
			t.Errorf("%d bytes charged, %d read", charged, read)
		}
	}
	if err := search(low-1, 0); querylimit.Reason(err) == "" {
		t.Errorf("limit %d: %v", low-1, err)
	}
}

// A query gives up its reads ahead before it fails for its limit, and starts one
// only if its bytes fit.
func TestReadsAheadYieldToTheirQuery(t *testing.T) {
	f, store, _ := aheadFixture(t, 4)
	packs := planned(t, f)
	store.hold = make(chan struct{})
	two := packs[0].Ref.IndexBytes + packs[1].Ref.IndexBytes
	s := &packSearch{r: f.reader, selected: packs, limit: two + 1, aheadLimit: 4, ahead: map[int]*aheadRead{}}
	s.readAhead(t.Context(), 0)
	if len(s.ahead) != 2 || s.work.used() != two {
		t.Fatalf("%d reads ahead with %d bytes, want 2 with %d", len(s.ahead), s.work.used(), two)
	}
	if s.exceeds(1) || len(s.ahead) != 2 {
		t.Fatal("reads ahead that fit were given up")
	}
	if s.exceeds(two) || len(s.ahead) != 0 || s.work.used() != 0 {
		t.Fatalf("%d reads ahead remain with %d bytes", len(s.ahead), s.work.used())
	}
	eventually(t, "abandoned reads remain", func() bool { return f.reader.CacheStats().Inflight == 0 })
	if s.readAhead(t.Context(), 0); len(s.ahead) != 0 {
		t.Fatal("a query at its limit reads ahead again")
	}
	if !s.exceeds(two + 2) {
		t.Fatal("the limit does not hold")
	}
}

// A query whose indexes alone exceed its limit fails before its first read.
func TestIndexesBeyondTheQueryLimitAreNotRead(t *testing.T) {
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	tenant := pack.Tenant{AccountID: 1, ProjectID: 2}
	var series []seriesFixture
	for i := range 100 {
		series = append(series, seriesFixture{map[string]string{"__name__": "up", "instance": fmt.Sprint(i)}, []int64{10}})
	}
	var indexes int64
	for i := range int64(3) {
		idx, data := buildPack(t, tenant, i*100, series)
		ref := putEncodedPack(t, f.blobs, "1:2", idx, data, pack.IndexEncodingBinary)
		publish(t, f.db, "1:2", "hot", i*100, ref)
		indexes += ref.IndexBytes
	}
	f.reader.MaxQueryBytes = indexes - 1
	q := storage.NewSearchQuery(1, 2, 0, 299, nil, 1000)
	if _, err := f.reader.Search(t.Context(), q); querylimit.Reason(err) != querylimit.ReadBytes {
		t.Fatal(err)
	}
	if n := f.blobs.Stats().DownloadedBytes; n != 0 {
		t.Fatalf("%d bytes read", n)
	}
}

// planned returns the packs of an aheadFixture in their order.
func planned(t *testing.T, f *testFixture) (packs []selectedPack) {
	t.Helper()
	plan, err := f.db.Select(t.Context(), catalog.Selection{Tenant: "1:2", Start: 0, End: 1200})
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range plan.Windows {
		packs = append(packs, selectedPack{Ref: w.Packs[0]})
	}
	return packs
}

// A read ahead does not join a canceled read, does not start for a canceled query,
// and is not needed for a cached index.
func TestReadAheadStartsOnlyWhatItMay(t *testing.T) {
	f, store, _ := aheadFixture(t, 3)
	packs := planned(t, f)
	r := f.reader
	store.hold = make(chan struct{})
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if read, ok := r.startAhead(canceled, packs[0], 0, 8); read != nil || ok || r.CacheStats().Inflight != 0 {
		t.Fatalf("a canceled query started a read: %v %t", read, ok)
	}

	unwind := make(chan struct{})
	first, stop := context.WithCancel(t.Context())
	started, left := make(chan struct{}), make(chan struct{})
	ck := r.indexCacheKey(packs[1])
	go func() {
		defer close(left)
		_, _ = r.sharedRead(first, ck, func(ctx context.Context) ([]byte, error) {
			close(started)
			<-unwind
			return nil, ctx.Err()
		})
	}()
	<-started
	stop()
	<-left
	if read, ok := r.startAhead(t.Context(), packs[1], 0, 8); read != nil || ok {
		t.Fatal("\n=== VERIFICATION FAILURE (reads) ===\nproperty: S-SHARE-1 SharedReadsIsolated\na read ahead joined a canceled read")
	}
	close(unwind)
	eventually(t, "the canceled read remains", func() bool { return r.CacheStats().Inflight == 0 })

	read, ok := r.startAhead(t.Context(), packs[2], 0, 8)
	if read == nil || !ok {
		t.Fatal("no read started")
	}
	store.hold <- struct{}{}
	if _, err := r.awaitFlight(t.Context(), read.flight, read.leave); err != nil {
		t.Fatal(err)
	}
	if read, ok := r.startAhead(t.Context(), packs[2], 0, 8); read != nil || !ok {
		t.Fatalf("a cached index: %v %t", read, ok)
	}
}

// The estimate of the requests leaves out what is cached, what is being read, and
// what the query itself reads ahead, and counts combined ranges once.
func TestRequestEstimateCountsOnlyNewReads(t *testing.T) {
	f, store, _ := aheadFixture(t, 4)
	packs := planned(t, f)
	r := f.reader
	s := &packSearch{r: r, selected: packs, limit: 1 << 20, aheadLimit: 1, ahead: map[int]*aheadRead{}}
	check := func(what string, got, want int) {
		t.Helper()
		if got != want {
			t.Errorf("%s%s: %d requests, want %d", requestProperty, what, got, want)
		}
	}
	check("nothing read", s.missingIndexes(0), 4)
	check("later packs", s.missingIndexes(3), 1)
	store.hold = make(chan struct{})
	s.readAhead(t.Context(), 0)
	check("a read ahead", s.missingIndexes(0), 3)
	other := &packSearch{r: r, selected: packs}
	check("a read of another query", other.missingIndexes(0), 3)
	s.abandonAhead()
	eventually(t, "the abandoned read remains", func() bool { return r.CacheStats().Inflight == 0 })
	check("an abandoned read", s.missingIndexes(0), 4)

	// Without a cache only the query itself has the bytes of its read ahead.
	r.CacheBytes = 0
	s.readAhead(t.Context(), 0)
	store.hold <- struct{}{}
	<-s.ahead[0].flight.done
	check("a read ahead that ended", s.missingIndexes(0), 3)
	s.abandonAhead()
	r.CacheBytes = 1 << 20

	blocks := make([]selectedBlock, 4)
	for i, offset := range []int64{0, 10, 20, 100} {
		blocks[i].ref = pack.BlockRef{Offset: offset, Length: 10, SHA256: strings.Repeat("a", 64)}
	}
	check("two ranges", r.blockRequests("data", blocks, gapRoom{}), 2)
	r.cachePut(blockCacheKey("data", blocks[1].ref), make([]byte, 10))
	check("a cached block between two others", r.blockRequests("data", blocks, gapRoom{}), 2)
	r.cachePut(blockCacheKey("data", blocks[0].ref), make([]byte, 10))
	check("two cached blocks", r.blockRequests("data", blocks, gapRoom{}), 2)
	hold, done := make(chan struct{}), make(chan struct{})
	started := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = r.sharedRead(t.Context(), rangeCacheKey("data", blocks[3:], 10), func(context.Context) ([]byte, error) {
			close(started)
			<-hold
			return nil, nil
		})
	}()
	<-started
	check("a range that is being read", r.blockRequests("data", blocks, gapRoom{}), 1)
	close(hold)
	<-done
}

// An expired deadline is a timeout, not a refusal.
func TestExpiredDeadlineIsNoRefusal(t *testing.T) {
	f, store, _ := aheadFixture(t, 1)
	store.interval = time.Hour
	s := &packSearch{r: f.reader, selected: planned(t, f), indexRequests: 1}
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if err := s.checkRequests(ctx, 0, "", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

// fullQueue refuses the first read of an index, as the queue of the S3 budget does
// when other requests fill it.
type fullQueue struct {
	*budgetStore
	key  string
	once sync.Once
}

func (s *fullQueue) Get(ctx context.Context, key string) (data []byte, err error) {
	if key == s.key {
		s.once.Do(func() { err = fmt.Errorf("get: %w", objectstore.ErrRequestQueueFull) })
	}
	if err != nil {
		return nil, err
	}
	return s.budgetStore.Get(ctx, key)
}

// A read ahead that finds the request queue full does not fail the query, which
// reads the index again in its turn.
func TestFullRequestQueueDoesNotFailReadsAhead(t *testing.T) {
	f, store, q := aheadFixture(t, 12)
	f.reader.Store = &fullQueue{budgetStore: store, key: planned(t, f)[3].Ref.IndexKey}
	if got, err := f.reader.Search(t.Context(), q); err != nil || len(got) != 12 {
		t.Fatalf("%d blocks: %v", len(got), err)
	}
}

// s3Store serves the objects of a fixture through the S3 client.
func s3Store(t *testing.T, f *testFixture, hold <-chan struct{}, rate float64, concurrent, queued int) *objectstore.S3 {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hold != nil {
			<-hold
		}
		http.ServeFile(w, r, filepath.Join(f.blobDir, strings.TrimPrefix(r.URL.Path, "/bucket/")))
	}))
	t.Cleanup(server.Close)
	s, err := objectstore.NewS3(objectstore.S3Config{Endpoint: server.URL, Bucket: "bucket", RequestsPerSecond: rate, MaxConcurrentRequests: concurrent, MaxQueuedRequests: queued})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// With the S3 client, reads ahead never overflow the request queue by themselves,
// and a query that cannot finish is refused before its first request.
func TestReadsAheadWithTheS3Budget(t *testing.T) {
	for _, c := range []struct{ concurrent, queued, ahead int }{{8, 1, 0}, {8, 2, 1}, {16, 4, 2}, {8, 64, 4}, {100, 1000, 8}, {1, 64, 0}} {
		f, _, q := aheadFixture(t, 12)
		f.reader.Store = s3Store(t, f, nil, 40, c.concurrent, c.queued)
		if got := f.reader.readsAhead(); got != c.ahead {
			t.Errorf("%d in flight, %d queued: %d reads ahead, want %d", c.concurrent, c.queued, got, c.ahead)
		}
		if got, err := f.reader.Search(t.Context(), q); err != nil || len(got) != 12 {
			t.Errorf("%d in flight, %d queued: %d blocks: %v", c.concurrent, c.queued, len(got), err)
		}
	}
	f, _, q := aheadFixture(t, 12)
	store := s3Store(t, f, nil, 1, 8, 64)
	f.reader.Store = store
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := f.reader.Search(ctx, q); querylimit.Reason(err) != querylimit.RequestBudget {
		t.Errorf("%s%v", requestProperty, err)
	}
	if n := store.BudgetStats().Attempts; n != 0 {
		t.Errorf("%d requests before the refusal", n)
	}
}

// The S3 client keeps the error of a full queue recognizable.
func TestFullS3QueueIsRecognized(t *testing.T) {
	f, _, _ := aheadFixture(t, 1)
	hold := make(chan struct{})
	store := s3Store(t, f, hold, 1000, 1, 1)
	key := planned(t, f)[0].Ref.IndexKey
	var reads sync.WaitGroup
	for i := range 2 {
		reads.Go(func() { _, _ = store.Get(t.Context(), key) })
		eventually(t, "no request waits", func() bool { s := store.BudgetStats(); return s.InFlightRequests+s.QueuedRequests == i+1 })
	}
	if _, err := store.Get(t.Context(), key); !errors.Is(err, objectstore.ErrRequestQueueFull) {
		t.Error(err)
	}
	close(hold)
	reads.Wait()
}

// Disk waits at the same time are charged once.
func TestDiskWaitsAheadAreChargedOnce(t *testing.T) {
	start := time.Now()
	s := packSearch{diskBudget: 100}
	for _, c := range []struct{ from, to, left time.Duration }{
		{0, 30, 70},   // the first wait
		{0, 40, 60},   // 10 more than the first
		{10, 35, 60},  // within the others
		{50, 60, 50},  // after a pause
		{55, 200, 0},  // more than is left
		{200, 210, 0}, // nothing is left
	} {
		if s.chargeDisk(c.to-c.from, start.Add(c.to)); s.diskBudget != c.left {
			t.Errorf("wait from %d to %d: %d left, want %d", c.from, c.to, s.diskBudget, c.left)
		}
	}
}

// With a disk cache, reads ahead leave its jobs for fills, and a query is not
// refused for indexes that the cache has or, during its recovery, may have.
func TestReadsAheadWithDiskCache(t *testing.T) {
	f, store, q := aheadFixture(t, 4)
	f.reader.CacheBytes = 0
	q.MinTimestamp, q.MaxTimestamp = 95, 399
	q.TagFilterss = [][]storage.TagFilter{{filter("job", "none", false, false)}}
	_, start := diskFixture(t, f)
	start()
	if got := f.reader.readsAhead(); got != 1 {
		t.Errorf("%d reads ahead with 2 jobs and 1 fill, want 1", got)
	}
	search := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		_, err := f.reader.Search(ctx, q)
		return err
	}
	for f.reader.Disk.Stats().Entries < 4 {
		if err := search(); err != nil {
			t.Fatal(err)
		}
		waitDisk(t, f.reader.Disk)
	}
	store.wait = time.Hour
	if err := search(); err != nil {
		t.Fatalf("%sa query of indexes on disk: %v", requestProperty, err)
	}
	f.reader.Disk.Close()
	if err := search(); querylimit.Reason(err) != querylimit.RequestBudget {
		t.Fatalf("%sa closed cache holds nothing: %v", requestProperty, err)
	}
}
