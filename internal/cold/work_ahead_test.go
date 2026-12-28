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
// a few packs reaches the limits of a query.
func workFixture(t *testing.T, rng *rand.Rand, encoding pack.IndexEncoding, windows int) (*testFixture, []selectedPack) {
	t.Helper()
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	tenant := pack.Tenant{AccountID: 1, ProjectID: 2}
	for i := range int64(windows) {
		var series []seriesFixture
		for j := range 1 + rng.Intn(8) {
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
		for range 4 {
			f, packs := workFixture(t, rng, encoding, windows)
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
				f.reader.MaxQueryBytes = 1 + rng.Int63n(14<<20)
				if rng.Intn(4) == 0 {
					f.reader.MaxQueryBytes = 64 << 20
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
	f, _, q := aheadFixture(t, 3)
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
