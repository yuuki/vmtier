package cold

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/cold/indexdisk"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

// A query over many packs uses the whole rate of the store. A query over a few packs
// that begins later must not have to share the rate equally with it.
func TestShortQueryPassesALongOne(t *testing.T) {
	const property = "\n=== VERIFICATION FAILURE (reads) ===\nproperty: S-BUD-2 BudgetOrderAndPacing\n"
	const long, short = 120, 10
	f := newFixture(t, longAge, []string{"1:2"}, []string{"hot"})
	blockOwner := map[string]bool{} // whether a data object belongs to the long query
	var refs [long + short]catalog.PackRef
	for i := range refs {
		idx, data := buildPack(t, pack.Tenant{AccountID: 1, ProjectID: 2}, int64(i)*100, []seriesFixture{{labels: map[string]string{"__name__": "up", "job": "1"}, ts: []int64{1}}})
		refs[i] = putEncodedPack(t, f.blobs, "1:2", idx, data, pack.IndexEncodingBinary)
		publish(t, f.db, "1:2", "hot", int64(i)*100, refs[i])
		blockOwner[refs[i].DataKey], blockOwner[refs[i].IndexKey] = i < long, i < long
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	var longRequests, shortRequests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/bucket/")
		if blockOwner[key] {
			longRequests.Add(1)
		} else {
			shortRequests.Add(1)
		}
		http.ServeFile(w, r, filepath.Join(f.blobDir, key))
	}))
	defer server.Close()
	store, err := objectstore.NewS3(objectstore.S3Config{Endpoint: server.URL, Bucket: "bucket", RequestsPerSecond: 200, MaxConcurrentRequests: 32, MaxQueuedRequests: 256})
	if err != nil {
		t.Fatal(err)
	}
	r := f.reader
	r.Store = store
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		_, _ = r.Search(ctx, storage.NewSearchQuery(1, 2, 0, long*100-1, nil, 1<<30))
	}()
	defer func() { cancel(); <-ended }()
	for longRequests.Load() < 30 {
		select {
		case <-ended:
			t.Fatal("the long query ended too early")
		default:
		}
	}
	before := longRequests.Load()
	if _, err := r.Search(t.Context(), storage.NewSearchQuery(1, 2, long*100, (long+short)*100-1, nil, 1<<30)); err != nil {
		t.Fatal(err)
	}
	others, own := longRequests.Load()-before, shortRequests.Load()
	t.Logf("%d requests of the short query, %d of the long one meanwhile", own, others)
	if own != 2*short || others > own*7/10 {
		t.Errorf("%s%d requests of the long query while the short one sent %d", property, others, own)
	}
}

// A query that begins to need an object that a long query reads ahead must not wait
// behind the other reads of the long query.
func TestJoinedReadGetsTheTurnOfTheShortQuery(t *testing.T) {
	const property = "\n=== VERIFICATION FAILURE (reads) ===\nproperty: S-BUD-2 BudgetOrderAndPacing\n"
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	for _, ahead := range []bool{false, true} {
		var mu sync.Mutex
		var order []string
		server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			order = append(order, strings.TrimPrefix(r.URL.Path, "/bucket/"))
		}))
		defer server.Close()
		store, err := objectstore.NewS3(objectstore.S3Config{Endpoint: server.URL, Bucket: "bucket", RequestsPerSecond: 4, MaxConcurrentRequests: 32, MaxQueuedRequests: 64})
		if err != nil {
			t.Fatal(err)
		}
		r := &Reader{Store: store}
		read := func(key string) flightFunc {
			return func(ctx context.Context, _ *indexdisk.Waiters) ([]byte, error) { return store.Get(ctx, key) }
		}
		long, short := objectstore.WithQuery(t.Context()), objectstore.WithQuery(t.Context())
		var flights []*sharedRead
		for i, key := range []string{"a", "b", "c", "d", "e", "f"} {
			flight, _, err := r.joinFlight(long, key, nil, read(key))
			if err != nil {
				t.Fatal(err)
			}
			flights = append(flights, flight)
			for s := store.BudgetStats(); s.Attempts+uint64(s.QueuedRequests) != uint64(i+1); s = store.BudgetStats() {
				time.Sleep(time.Millisecond)
			}
		}
		if ahead {
			if _, _, ok := r.tryFlight(short, "f", nil, maxSharedReads, nil); !ok {
				t.Fatal("the read cannot be joined")
			}
		} else if _, _, err := r.joinFlight(short, "f", nil, nil); err != nil {
			t.Fatal(err)
		}
		for _, flight := range flights {
			<-flight.done
		}
		if got := strings.Join(order, ""); got != "afbcde" {
			t.Errorf("%sahead %t: requests in the order %s, want afbcde", property, ahead, got)
		}
	}
}
