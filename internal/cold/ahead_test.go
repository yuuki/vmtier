package cold

import (
	"context"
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
	hold           chan struct{} // nil: no index read waits
	free           string        // the index that does not wait

	mu                             sync.Mutex
	indexes, ranges, running, peak int
}

func (s *budgetStore) MaxConcurrentRequests() int { return s.concurrent }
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
	if s.hold != nil && key != s.free {
		select {
		case <-s.hold:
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
		store.concurrent, store.hold = c.concurrent, make(chan struct{})
		done := make(chan struct{})
		var got []storage.MetricBlock
		var err error
		go func() {
			defer close(done)
			got, err = f.reader.Search(t.Context(), q)
		}()
		eventually(t, "reads did not start", func() bool { _, _, running := store.count(); return running == c.want })
		for range 12 {
			store.hold <- struct{}{}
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

// The indexes of all packs are charged before the first read, and stay charged once.
func TestIndexBytesAreReservedBeforeReads(t *testing.T) {
	selected := make([]selectedPack, 3)
	for i := range selected {
		selected[i].Ref.IndexBytes = 4
	}
	s := packSearch{limit: 11, selected: selected}
	if err := s.reserveIndexes(); querylimit.Reason(err) != querylimit.ReadBytes {
		t.Error(err)
	}
	s = packSearch{limit: 12, selected: selected}
	if err := s.reserveIndexes(); err != nil || s.work.used() != 12 {
		t.Errorf("%d bytes: %v", s.work.used(), err)
	}
	f, _, q := aheadFixture(t, 4)
	if _, err := f.reader.Search(t.Context(), q); err != nil {
		t.Fatal(err)
	}
	stats := f.blobs.Stats()
	if work := f.reader.WorkStats(); work.ReadBytes != stats.DownloadedBytes {
		t.Errorf("%d bytes charged, %d read", work.ReadBytes, stats.DownloadedBytes)
	}
}
