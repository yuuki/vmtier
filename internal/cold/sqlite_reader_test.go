package cold

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

func TestSQLiteReaderMultiplePacksEmptyWindowsAndTenantIsolation(t *testing.T) {
	f := unpublishedFixture(t, longAge)
	first := writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, 0, 5)
	second := writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, 0, 7)
	publish(t, f.db, "1:2", "hot", 0, first, second)
	publish(t, f.db, "1:2", "hot", 100)
	other := writePack(t, f.blobs, pack.Tenant{AccountID: 2, ProjectID: 1}, 0, 9)
	publish(t, f.db, "2:1", "hot", 0, other)
	for i := 0; i < 2; i++ {
		got, err := f.reader.Search(ctx, query())
		if err != nil {
			t.Fatal(err)
		}
		assertValues(t, got, 5, 5, 5, 7, 7, 7)
	}
	if f.blobs.Stats().RangeGets != 2 || f.reader.CacheHits.Load() < 4 {
		t.Fatal("SQLite reader did not reuse immutable pack cache")
	}
	got, err := f.reader.Search(ctx, storage.NewSearchQuery(2, 1, 0, 99, nil, 100))
	if err != nil {
		t.Fatal(err)
	}
	assertValues(t, got, 9, 9, 9)
	for _, bounds := range [][2]int64{{100, 199}, {100, 100}, {math.MaxInt64, math.MaxInt64}} {
		got, err := f.reader.Search(ctx, storage.NewSearchQuery(1, 2, bounds[0], bounds[1], nil, 100))
		if err != nil || len(got) != 0 {
			t.Fatalf("empty interval %v: %v %v", bounds, got, err)
		}
	}
	got, err = f.reader.Search(ctx, storage.NewSearchQuery(1, 2, 0, math.MaxInt64, nil, 100))
	if err != nil {
		t.Fatalf("metadata timestamp bound overflowed: %v", err)
	}
	assertValues(t, got, 5, 5, 5, 7, 7, 7)
	if _, err := f.reader.Search(ctx, storage.NewSearchQuery(9, 9, 0, 99, nil, 100)); err == nil {
		t.Fatal("unknown tenant accepted")
	}
}

func TestSQLiteReaderRequiresEverySourceCoverage(t *testing.T) {
	f := unpublishedFixture(t, time.Millisecond, "hot", "other")
	for _, source := range []string{"hot", "other"} {
		ref := writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, 0, 5)
		publish(t, f.db, "1:2", source, 0, ref)
	}
	ref := writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, 100, 8)
	publish(t, f.db, "1:2", "hot", 100, ref)
	if _, err := f.reader.Search(ctx, query()); err != nil {
		t.Fatalf("covered old interval failed: %v", err)
	}
	q := storage.NewSearchQuery(1, 2, 100, 199, nil, 100)
	if _, err := f.reader.Search(ctx, q); err == nil {
		t.Fatal("one complete source hid another source's coverage gap")
	}
	if _, err := f.reader.Ready(ctx); err == nil {
		t.Fatal("incomplete current coverage reported ready")
	}
	publish(t, f.db, "1:2", "other", 100)
	got, err := f.reader.Search(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	assertValues(t, got, 8, 8, 8)
	if _, err := f.reader.Search(ctx, storage.NewSearchQuery(2, 1, 0, 99, nil, 100)); err == nil {
		t.Fatal("an initialized but unpublished stream became an empty success")
	}
}

func TestSQLiteReaderWarmCacheStillRequiresAuthority(t *testing.T) {
	f := unpublishedFixture(t, longAge)
	ref := writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, 0, 5)
	publish(t, f.db, "1:2", "hot", 0, ref)
	if _, err := f.reader.Search(ctx, query()); err != nil {
		t.Fatal(err)
	}
	before := f.blobs.Stats()
	if err := f.db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.reader.Search(ctx, query()); err == nil {
		t.Fatal("warm-cache query ignored unavailable authority")
	}
	if _, err := f.reader.Ready(ctx); err == nil {
		t.Fatal("closed SQLite authority reported ready")
	}
	if f.blobs.Stats() != before {
		t.Fatal("blob I/O happened after authority failure")
	}
}

// A stored window that disagrees with its publication digest fails the query,
// although the cache already holds every object that the window references.
func TestSQLiteReaderWarmCacheStillChecksPublicationDigest(t *testing.T) {
	for name, damage := range map[string]string{
		"changed digest": `UPDATE windows SET digest=lower(hex(zeroblob(32)))`,
		"lost pack":      `DELETE FROM packs; UPDATE windows SET pack_count=0`,
	} {
		t.Run(name, func(t *testing.T) {
			f := fixture(t)
			for range 2 {
				got, err := f.reader.Search(ctx, query())
				if err != nil {
					t.Fatal(err)
				}
				assertValues(t, got, 5, 5, 5)
			}
			before := f.blobs.Stats()
			db, err := sql.Open("sqlite3", "file:"+filepath.Join(filepath.Dir(f.blobDir), "catalog", catalog.SQLiteFile)+"?mode=rw&_busy_timeout=5000")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.Exec(damage); err != nil {
				t.Fatal(err)
			}
			if got, err := f.reader.Search(ctx, query()); err == nil {
				t.Fatalf("warm-cache query ignored the digest mismatch: %d blocks", len(got))
			}
			if f.blobs.Stats() != before {
				t.Fatal("blob I/O happened after the digest mismatch")
			}
		})
	}
}

func TestSQLiteReaderRejectsChangedContractAndLocator(t *testing.T) {
	cases := map[string]func(*Reader){
		"age":    func(r *Reader) { r.Age += time.Millisecond },
		"late":   func(r *Reader) { r.LatenessMS = 1 },
		"window": func(r *Reader) { r.Window *= 2 },
		"source": func(r *Reader) { r.SourceFingerprints["hot"] = strings.Repeat("b", 64) },
		"source set": func(r *Reader) {
			r.Sources = []string{"other"}
			r.SourceFingerprints = map[string]string{"other": fp}
		},
		"shards": func(r *Reader) {
			sharded := catalog.ShardedSource{ID: "hot", URLFingerprint: fp, Tree: &seriesgroup.Node{Label: "__name__", Prefixes: []string{"x"}}}
			shards, _ := sharded.Shards()
			r.Sources, r.SourceFingerprints, r.ShardedSources = nil, map[string]string{}, []catalog.ShardedSource{sharded}
			for _, s := range shards {
				r.Sources = append(r.Sources, s.ID)
				r.SourceFingerprints[s.ID] = s.Fingerprint
			}
		},
		"start":  func(r *Reader) { r.CoverageStart = 100 },
		"dedup":  func(r *Reader) { r.DedupMS = 2 },
		"tenant": func(r *Reader) { r.Tenants["3:4"] = true },
		"blob":   func(r *Reader) { r.BlobLocator.Path += "-different" },
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			f := unpublishedFixture(t, longAge)
			ref := writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, 0, 5)
			publish(t, f.db, "1:2", "hot", 0, ref)
			if _, err := f.reader.Search(ctx, query()); err != nil {
				t.Fatal(err)
			}
			before := f.blobs.Stats()
			change(f.reader)
			if _, err := f.reader.Search(ctx, query()); err == nil {
				t.Fatal("changed contract/location accepted with warm cache")
			}
			if _, err := f.reader.Ready(ctx); err == nil {
				t.Fatal("changed contract/location reported ready")
			}
			if f.blobs.Stats() != before {
				t.Fatal("blob I/O before validating fixed contract")
			}
		})
	}
}

func TestSQLiteReaderValidatesPackDescriptorsAndBudgets(t *testing.T) {
	for name, alter := range map[string]func(*catalog.PackRef){
		"index size": func(ref *catalog.PackRef) { ref.IndexBytes++ },
		"data size":  func(ref *catalog.PackRef) { ref.DataBytes++ },
		"data sum":   func(ref *catalog.PackRef) { ref.DataSHA256 = strings.Repeat("b", 64) },
	} {
		t.Run(name, func(t *testing.T) {
			f := unpublishedFixture(t, longAge)
			ref := writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, 0, 5)
			alter(&ref)
			publish(t, f.db, "1:2", "hot", 0, ref)
			if _, err := f.reader.Search(ctx, query()); err == nil {
				t.Fatal("index/descriptor disagreement became successful query")
			}
			if f.blobs.Stats().RangeGets != 0 {
				t.Fatal("read payload before checking its descriptor")
			}
		})
	}
	f := unpublishedFixture(t, longAge)
	ref := writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, 0, 5)
	publish(t, f.db, "1:2", "hot", 0, ref)
	before := f.blobs.Stats()
	f.reader.MaxQueryBytes = 1
	if _, err := f.reader.Search(ctx, query()); err == nil {
		t.Fatal("catalog/query byte budget ignored")
	}
	if f.blobs.Stats() != before {
		t.Fatal("read blobs for an over-budget plan")
	}
	f.reader.MaxQueryBytes = 1 << 20
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := f.reader.Search(canceled, query()); !errors.Is(err, context.Canceled) {
		t.Fatalf("lost cancellation: %v", err)
	}
}

// Readiness considers the streams this process is configured for. A stream
// added to the catalog for a later configuration does not make every gateway
// unready while it lags; a gateway configured with it reports the lag.
func TestReadinessConsidersConfiguredStreams(t *testing.T) {
	// The required end is 200 now and stays below 1000 for the test.
	age := time.Since(time.UnixMilli(250)).Truncate(time.Millisecond)
	f := unpublishedFixture(t, age, "hot", "extra")
	for _, tenant := range []string{"1:2", "2:1"} {
		for start := int64(0); start < 1000; start += 100 {
			publish(t, f.db, tenant, "hot", start)
		}
	}
	if _, err := f.reader.Ready(ctx); err == nil || !strings.Contains(err.Error(), "archive coverage") {
		t.Fatalf("lagging configured source reported ready: %v", err)
	}
	f.reader.Sources = []string{"hot"}
	delete(f.reader.SourceFingerprints, "extra")
	if coverage, err := f.reader.Ready(ctx); err != nil || coverage["1:2"] != 1000 {
		t.Fatalf("unconfigured lagging source made the gateway unready: %v %v", coverage, err)
	}
}

type cancelAfterSelection struct {
	catalog.Repository
	cancel context.CancelFunc
}

func (r cancelAfterSelection) Select(ctx context.Context, sel catalog.Selection) (catalog.QueryPlan, error) {
	plan, err := r.Repository.Select(ctx, sel)
	r.cancel()
	return plan, err
}

// Replay coldread_no_finish_deadline. With no objects to read, the last
// context check is the only one between selecting the plan and success.
func TestReaderCanceledAfterEmptyPlan(t *testing.T) {
	f := unpublishedFixture(t, longAge)
	req, cancel := context.WithCancel(ctx)
	defer cancel()
	f.reader.Repository = cancelAfterSelection{f.db, cancel}
	if _, err := f.reader.Search(req, query()); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled query with an empty plan returned %v", err)
	}
}
