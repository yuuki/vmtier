package archive

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
)

type observedBlobs struct {
	objectstore.BlobStore
	mu   sync.Mutex
	puts map[string]int
}

func (s *observedBlobs) Put(ctx context.Context, key string, data []byte) error {
	s.mu.Lock()
	s.puts[key]++
	s.mu.Unlock()
	return s.BlobStore.Put(ctx, key, data)
}
func (s *observedBlobs) snapshot() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := map[string]int{}
	for k, n := range s.puts {
		m[k] = n
	}
	return m
}

// observe makes the archiver count its PUTs for each key.
func observe(a *Archiver) *observedBlobs {
	blobs := &observedBlobs{BlobStore: a.Store, puts: map[string]int{}}
	a.Store = blobs
	return blobs
}

// Two writers can upload concurrently to plain PUT object stores. The catalog
// serializes publication; losing uploads must never touch the winner's keys.
func TestCompetingWritersUseDisjointAttemptKeys(t *testing.T) {
	cfg := baseConfig("")
	server, calls := sourceServer(t, cfg, "")
	defer server.Close()
	cfg.Sources[0].URL = server.URL
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	cfg.Hook = func(stage string) error {
		if stage == "verified" {
			ready <- struct{}{}
			<-release
		}
		return nil
	}
	a, _ := newSQLiteArchiver(t, cfg)
	blobs := observe(a)
	errorsOut := make(chan error, 2)
	for i := 0; i < 2; i++ {
		writer := restartedArchiver(a, cfg)
		go func() { _, e := writer.RunPass(context.Background(), oneWindowNow); errorsOut <- e }()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-ready:
		case e := <-errorsOut:
			t.Fatalf("writer failed before barrier: %v", e)
		case <-time.After(10 * time.Second):
			t.Fatal("writers did not reach publication barrier")
		}
	}
	close(release)
	wins, losses := 0, 0
	for i := 0; i < 2; i++ {
		e := <-errorsOut
		// The loser replays the committed window with another publication.
		if e == nil {
			wins++
		} else if errors.Is(e, catalog.ErrInvalidPublication) && strings.Contains(e.Error(), "committed window differs") {
			losses++
		} else {
			t.Fatalf("unexpected publish error %v", e)
		}
	}
	if wins != 1 || losses != 1 {
		t.Fatalf("wins=%d losses=%d", wins, losses)
	}
	requireCoverage(t, a.Catalog, 1, cfg.EndMS)
	winner := publishedObjects(t, a.Catalog, cfg, "7:3")
	if len(winner) != 2 {
		t.Fatalf("losing writer changed winner: %v", winner)
	}
	puts := blobs.snapshot()
	if len(puts) != 4 {
		t.Fatalf("expected four disjoint uploads, got %v", puts)
	}
	for key, n := range puts {
		if n != 1 || !strings.Contains(key, "/attempts/") {
			t.Fatalf("key reused or missing attempt identity %s: %d", key, n)
		}
	}
	if puts[winner[0]] != 1 || puts[winner[1]] != 1 {
		t.Fatal("winner keys were overwritten or missing")
	}
	// The loser's two objects stay recorded for garbage collection.
	if pendingObjects(t, a.Catalog) != 2 {
		t.Fatalf("ledger holds %d unpublished keys, want the loser's 2", pendingObjects(t, a.Catalog))
	}
	// A retry by the loser finds the window committed and does nothing.
	cfg.Hook = nil
	before := calls.Load()
	r, e := restartedArchiver(a, cfg).RunPass(context.Background(), oneWindowNow)
	if e != nil {
		t.Fatal(e)
	}
	if r.CommittedWindows != 0 || calls.Load() != before || len(blobs.snapshot()) != 4 {
		t.Fatal("committed retry rewrote blobs")
	}
	requireCoverage(t, a.Catalog, 1, cfg.EndMS)
}

func TestAmbiguousPutLeavesOnlyUnpublishedUniqueOrphan(t *testing.T) {
	cfg := baseConfig("")
	server, _ := sourceServer(t, cfg, "")
	defer server.Close()
	cfg.Sources[0].URL = server.URL
	a, _ := newSQLiteArchiver(t, cfg)
	blobs := observe(a)
	ctx := context.Background()
	if _, e := (&Archiver{Store: faultBlobs{blobs, "ambiguous-put"}, Catalog: a.Catalog, Config: cfg}).RunPass(ctx, oneWindowNow); e == nil {
		t.Fatal("ambiguous upload accepted")
	}
	before := blobs.snapshot()
	if len(before) != 1 {
		t.Fatal("expected one uncertain upload")
	}
	requireCoverage(t, a.Catalog, 0, cfg.CoverageStart)
	// The uncertain key and its unused index key were recorded before the PUT.
	if pendingObjects(t, a.Catalog) != 2 {
		t.Fatalf("uncertain PUT left %d ledger records, want 2", pendingObjects(t, a.Catalog))
	}
	if _, e := a.RunPass(ctx, oneWindowNow); e != nil {
		t.Fatal(e)
	}
	after := blobs.snapshot()
	if len(after) != 3 {
		t.Fatalf("retry must allocate new keys, got %v", after)
	}
	requireCoverage(t, a.Catalog, 1, cfg.EndMS)
	requireFreshKeys(t, a.Catalog, cfg, before)
	for key := range before {
		if after[key] != 1 {
			t.Fatal("orphan was overwritten")
		}
	}
	if pendingObjects(t, a.Catalog) != 2 {
		t.Fatal("retry consumed or dropped the uncertain attempt's ledger records")
	}
}

// unreadableCatalog fails every catalog read and refuses every publication.
type unreadableCatalog struct{ catalog.Repository }

func (unreadableCatalog) Status(context.Context) (catalog.Status, error) {
	return catalog.Status{}, errors.New("catalog unavailable")
}
func (unreadableCatalog) PublishWindow(context.Context, uint64, catalog.Publication) (uint64, error) {
	return 0, errors.New("must not publish")
}

// Published objects exist in the store, but coverage comes from the catalog
// only: without it the archiver neither exports nor uploads.
func TestUnavailableCatalogCannotFallBackToObjects(t *testing.T) {
	cfg := baseConfig("")
	server, calls := sourceServer(t, cfg, "")
	defer server.Close()
	cfg.Sources[0].URL = server.URL
	a, _ := newSQLiteArchiver(t, cfg)
	blobs := observe(a)
	ctx := context.Background()
	if _, e := a.RunPass(ctx, oneWindowNow); e != nil {
		t.Fatal(e)
	}
	before := calls.Load()
	down := &Archiver{Store: blobs, Catalog: unreadableCatalog{a.Catalog}, Config: cfg}
	// The next window is eligible at this time.
	if r, e := down.RunPass(ctx, testNow); e == nil || r.CommittedWindows != 0 {
		t.Fatalf("unavailable catalog accepted: %+v %v", r, e)
	}
	if len(blobs.snapshot()) != 2 || calls.Load() != before {
		t.Fatal("exported or uploaded despite unavailable catalog")
	}
	requireCoverage(t, a.Catalog, 1, cfg.EndMS)
	if pendingObjects(t, a.Catalog) != 0 {
		t.Fatal("unavailable catalog recorded object keys")
	}
}

// Changing the lateness policy after publication can reopen an immutable Cold
// window. Reject policy drift before export, upload or even a no-op pass.
func TestPolicyChangesRejectedBeforeAnyUpload(t *testing.T) {
	cfg := baseConfig("")
	server, _ := sourceServer(t, cfg, "")
	cfg.Sources[0].URL = server.URL
	a, _ := newSQLiteArchiver(t, cfg)
	blobs := observe(a)
	if _, err := a.RunPass(context.Background(), oneWindowNow); err != nil {
		server.Close()
		t.Fatal(err)
	}
	server.Close() // Any attempt to re-export must also fail this test's error check.
	before := blobs.snapshot()
	if len(before) != 2 {
		t.Fatalf("unexpected uploads: %v", before)
	}
	for name, mutate := range map[string]func(*Config){
		"age":      func(c *Config) { c.Age += time.Hour },
		"lateness": func(c *Config) { c.Lateness += time.Minute },
		"reopen published windows": func(c *Config) {
			c.Age = 6 * time.Hour
			c.Lateness = 5 * time.Hour
		},
	} {
		t.Run(name, func(t *testing.T) {
			changed := cfg
			mutate(&changed)
			// Both a pass with nothing to archive and a pass with an eligible
			// window must fail on the contract.
			for _, now := range []time.Time{oneWindowNow, testNow.Add(6 * time.Hour)} {
				if _, err := restartedArchiver(a, changed).RunPass(context.Background(), now); err == nil || !strings.Contains(err.Error(), "catalog contract differs") {
					t.Fatalf("expected early policy rejection, got %v", err)
				}
			}
			after := blobs.snapshot()
			if len(after) != len(before) {
				t.Fatal("policy mismatch uploaded new objects")
			}
			for key, n := range before {
				if after[key] != n {
					t.Fatal("policy mismatch overwrote an object")
				}
			}
			state, err := a.Catalog.Status(context.Background())
			if err != nil || state.Generation != 1 || state.Contract.AgeMS != cfg.Age.Milliseconds() || state.Contract.LatenessMS != cfg.Lateness.Milliseconds() {
				t.Fatalf("policy rejection changed the catalog: %+v %v", state, err)
			}
			requireCoverage(t, a.Catalog, 1, cfg.EndMS)
		})
	}
}
