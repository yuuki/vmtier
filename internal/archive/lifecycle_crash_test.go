package archive

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
)

// Crash tests with a real process.
//
// The simulation (lifecycle_dst_test.go) stops a process by discarding its
// memory inside one test process. It does not show that the catalog file and
// the store directory of a process that the operating system killed can be
// opened again. These tests do: a child process runs the real archiver or
// collector against a SQLite catalog and a directory store, stops at a chosen
// point, and the parent kills it with SIGKILL. The parent then opens the
// catalog and the store, checks the safety properties, runs the recovery (a
// new archiver and collector), and checks that every window is published and
// that no object is left that the catalog does not account for.
//
// Limits: SIGKILL keeps the operating system's page cache, so these tests do
// not show durability across a power loss; SQLite's synchronous=FULL and the
// store's fsync are relied on for that and are not tested here.

const (
	crashChildEnv = "VMTIER_LIFECYCLE_CRASH_CHILD"
	crashRootEnv  = "VMTIER_LIFECYCLE_CRASH_ROOT"
)

// crashConfig is the configuration that the parent and the child share.
func crashConfig(t *testing.T) Config {
	source := &sqliteSource{exports: map[string]int{}}
	cfg := baseConfig("http://source.invalid")
	cfg.HTTPClient = &http.Client{Transport: inProcessSource{t, source.handler(t)}}
	return cfg
}

// openCrashWorld opens the catalog and the store under root for checks.
func openCrashWorld(t *testing.T, cfg Config, root string, create bool) *lifecycleWorld {
	t.Helper()
	blobDir, catalogDir := filepath.Join(root, "blobs"), filepath.Join(root, "catalog")
	blobs, err := objectstore.NewLocal(blobDir, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	var repo *catalog.SQLite
	if create {
		repo, err = catalog.CreateSQLite(context.Background(), catalogDir, "lifecycle-crash", archiveContract(cfg), catalog.BlobLocator{Type: "local", Path: blobDir})
	} else {
		repo, err = catalog.OpenSQLite(context.Background(), catalogDir, "lifecycle-crash")
	}
	if err != nil {
		t.Fatalf("open the catalog after the crash: %v", err)
	}
	u := url.URL{Scheme: "file", Path: filepath.Join(catalogDir, catalog.SQLiteFile), RawQuery: "mode=ro&_busy_timeout=5000"}
	ledger, err := sql.Open("sqlite3", u.String())
	if err != nil {
		t.Fatal(err)
	}
	return &lifecycleWorld{t: t, cfg: cfg, repo: repo, blobs: blobs, blobDir: blobDir, ledger: ledger, windows: 2,
		modelKey: map[string]int{}, implKey: map[int]string{}, strays: map[string]bool{}, packs: map[[2]string][]coldSample{}}
}

func (w *lifecycleWorld) closeStores() {
	w.ledger.Close()
	w.repo.Close()
	w.blobs.Close()
}

// stopHere tells the parent that the child reached its point and waits to be
// killed.
func stopHere(root string) {
	if err := os.WriteFile(filepath.Join(root, "reached"), nil, 0o644); err != nil {
		panic(err)
	}
	select {}
}

// stoppingStore stops the process around its n-th PUT or deletion.
type stoppingStore struct {
	*objectstore.Local
	root            string
	putsBefore      int32 // stop after this many PUTs took effect
	deletesBefore   int32 // stop before the deletion with this number (1-based)
	puts, deletions atomic.Int32
}

func (s *stoppingStore) Put(ctx context.Context, key string, data []byte) error {
	err := s.Local.Put(ctx, key, data)
	if n := s.puts.Add(1); s.putsBefore > 0 && n == s.putsBefore {
		stopHere(s.root)
	}
	return err
}

func (s *stoppingStore) Delete(ctx context.Context, key string) error {
	if n := s.deletions.Add(1); s.deletesBefore > 0 && n == s.deletesBefore {
		stopHere(s.root)
	}
	return s.Local.Delete(ctx, key)
}

// TestLifecycleCrashChild is the child process. It does nothing in a normal
// test run.
func TestLifecycleCrashChild(t *testing.T) {
	point, root := os.Getenv(crashChildEnv), os.Getenv(crashRootEnv)
	if point == "" {
		return
	}
	cfg := crashConfig(t)
	blobs, err := objectstore.NewLocal(filepath.Join(root, "blobs"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := catalog.OpenSQLite(context.Background(), filepath.Join(root, "catalog"), "lifecycle-crash")
	if err != nil {
		t.Fatal(err)
	}
	store := &stoppingStore{Local: blobs, root: root}
	kind, arg, _ := strings.Cut(point, ":")
	switch kind {
	case "hook":
		cfg.Hook = func(stage string) error {
			if stage == arg {
				stopHere(root)
			}
			return nil
		}
	case "put":
		n, _ := strconv.Atoi(arg)
		store.putsBefore = int32(n)
	case "delete":
		n, _ := strconv.Atoi(arg)
		store.deletesBefore = int32(n)
	default:
		t.Fatalf("unknown crash point %q", point)
	}
	if kind == "delete" {
		collector := &Collector{Store: store, Catalog: repo, MinAge: time.Millisecond}
		_, err = collector.RunPass(context.Background())
	} else {
		_, err = (&Archiver{Store: store, Catalog: repo, Config: cfg}).RunPass(context.Background(), testNow)
	}
	t.Fatalf("the child returned without reaching %s: %v", point, err)
}

func TestLifecycleProcessCrash(t *testing.T) {
	if testing.Short() {
		t.Skip("starts child processes")
	}
	// What the killed process must have left: stored objects, ledger
	// records in a state, and the generation. It shows that the process
	// stopped where the test names it.
	points := []struct {
		name, point string
		// orphans prepares a failed attempt, so that the collector has keys.
		orphans          bool
		objects, records int
		state            string
		generation       uint64
	}{
		{"between the payload and the index upload", "put:1", false, 1, 2, "Pending", 0},
		{"after both uploads, before the read back", "hook:uploaded", false, 2, 2, "Pending", 0},
		{"after the read back and the checks against the source", "hook:exported", false, 2, 2, "Pending", 0},
		{"immediately before the publication", "hook:verified", false, 2, 2, "Pending", 0},
		{"after the publication commits", "hook:committed", false, 2, 0, "", 1},
		{"after the claim, before the first deletion", "delete:1", true, 2, 2, "Deleting", 0},
		{"between two deletions", "delete:2", true, 1, 2, "Deleting", 0},
	}
	for _, p := range points {
		t.Run(p.name, func(t *testing.T) {
			crashAndRecover(t, p.point, p.orphans, func(w *lifecycleWorld) {
				status, _ := w.plan()
				rows := w.ledgerRows()
				for key, row := range rows {
					if row.state != p.state {
						t.Fatalf("after SIGKILL at %s the ledger record of %s is %s, want %s", p.point, key, row.state, p.state)
					}
				}
				if objects := len(storedObjects(t, w.blobDir)); objects != p.objects || len(rows) != p.records || status.Generation != p.generation {
					t.Fatalf("after SIGKILL at %s: %d objects, %d ledger records, generation %d; want %d, %d, %d",
						p.point, objects, len(rows), status.Generation, p.objects, p.records, p.generation)
				}
			})
		})
	}
}

func crashAndRecover(t *testing.T, point string, orphans bool, left func(*lifecycleWorld)) {
	ctx := context.Background()
	root := t.TempDir()
	cfg := crashConfig(t)
	w := openCrashWorld(t, cfg, root, true)
	if orphans {
		// An attempt that fails after its uploads leaves two pending keys
		// and their objects.
		failing := cfg
		failing.Hook = func(stage string) error {
			if stage == "verified" {
				return errors.New("injected failure before the publication")
			}
			return nil
		}
		if _, err := (&Archiver{Store: w.blobs, Catalog: w.repo, Config: failing}).RunPass(ctx, testNow); err == nil {
			t.Fatal("the prepared attempt did not fail")
		}
		time.Sleep(5 * time.Millisecond)
	}
	w.closeStores()

	child := exec.Command(os.Args[0], "-test.run=^TestLifecycleCrashChild$", "-test.count=1")
	child.Env = append(os.Environ(), crashChildEnv+"="+point, crashRootEnv+"="+root)
	var output strings.Builder
	child.Stdout, child.Stderr = &output, &output
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- child.Wait() }()
	deadline := time.After(60 * time.Second)
	for reached := false; !reached; {
		select {
		case err := <-exited:
			t.Fatalf("the child exited before it reached %s: %v\n%s", point, err, output.String())
		case <-deadline:
			_ = child.Process.Kill()
			<-exited
			t.Fatalf("the child did not reach %s in time\n%s", point, output.String())
		case <-time.After(5 * time.Millisecond):
			_, err := os.Stat(filepath.Join(root, "reached"))
			reached = err == nil
		}
	}
	if err := child.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	<-exited

	// The state that the killed process left.
	w = openCrashWorld(t, cfg, root, false)
	defer w.closeStores()
	if v := w.checkInvariants(); v != nil {
		t.Fatalf("after SIGKILL at %s: %v", point, v)
	}
	left(w)
	// Recovery: new processes finish the windows and collect the rest.
	time.Sleep(5 * time.Millisecond)
	for pass := 0; pass < 4; pass++ {
		if _, err := (&Archiver{Store: w.blobs, Catalog: w.repo, Config: cfg}).RunPass(ctx, testNow); err != nil {
			t.Fatalf("recovery pass %d: %v", pass, err)
		}
		if v := w.checkInvariants(); v != nil {
			t.Fatalf("during recovery from %s: %v", point, v)
		}
	}
	time.Sleep(5 * time.Millisecond)
	collector := &Collector{Store: w.blobs, Catalog: w.repo, MinAge: time.Millisecond}
	if _, err := collector.RunPass(ctx); err != nil {
		t.Fatalf("collection after recovery: %v", err)
	}
	if v := w.checkInvariants(); v != nil {
		t.Fatalf("after recovery from %s: %v", point, v)
	}
	status, plan := w.plan()
	if status.Generation != 2 || len(plan.Windows) != 2 {
		t.Fatalf("recovery from %s published %d windows at generation %d, want 2", point, len(plan.Windows), status.Generation)
	}
	// Nothing is left but the published objects: every orphan of the killed
	// process was recorded, so the collector found and deleted it.
	published := w.publishedKeys()
	for _, key := range storedObjects(t, w.blobDir) {
		if !published[key] {
			t.Fatalf("%s: recovery from %s left the unpublished object %s", propStoredObjectsAccounted, point, key)
		}
	}
	if rows := w.ledgerRows(); len(rows) != 0 {
		t.Fatalf("recovery from %s left ledger records: %v", point, fmt.Sprint(rows))
	}
}
