package cold

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

var ctx = context.Background()

const fp = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// writePack builds one pack of tenant for the window [start,start+100) and
// uploads it under a fresh attempt prefix. It publishes nothing.
func writePack(t *testing.T, s objectstore.BlobStore, tenant pack.Tenant, start, value int64) catalog.PackRef {
	t.Helper()
	name := pack.MetricName(tenant, map[string]string{"__name__": "cold", "job": "test"}).MarshalNoAccountIDProjectID(nil)
	var b storage.Block
	b.Init(&storage.TSID{}, []int64{start + 10, start + 20, start + 90}, []int64{value, value, value}, 0, 64)
	payload := b.MarshalPortable(nil)
	native := encoding.MarshalInt64(nil, start)
	native = encoding.MarshalInt64(native, start+99)
	native = encoding.MarshalUint32(native, uint32(len(name)))
	native = append(native, name...)
	native = encoding.MarshalUint32(native, uint32(len(payload)))
	native = append(native, payload...)
	idx, data, err := pack.Build(bytes.NewReader(native), tenant, start, start+100, pack.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	return putPack(t, s, tenant.String(), idx, data)
}

// putPack uploads data and the directory idx under a fresh attempt prefix of
// tenant and returns the descriptor that a publication would commit.
func putPack(t *testing.T, s objectstore.BlobStore, tenant string, idx *pack.Index, data []byte) catalog.PackRef {
	t.Helper()
	index, err := pack.MarshalIndex(idx, pack.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	prefix := "tenants/" + tenant + "/attempts/" + hex.EncodeToString(nonce[:]) + "/"
	ref := catalog.PackRef{DataKey: prefix + "data.pack", IndexKey: prefix + "index.json", DataSHA256: idx.SHA256,
		IndexSHA256: pack.Sum(index), DataBytes: idx.Size, IndexBytes: int64(len(index))}
	if err := s.Put(ctx, ref.DataKey, data); err != nil {
		t.Fatal(err)
	}
	if err := s.Put(ctx, ref.IndexKey, index); err != nil {
		t.Fatal(err)
	}
	return ref
}

// recordPending records the object keys of refs in the catalog's ledger, as
// an archive attempt does before its uploads.
func recordPending(t *testing.T, db *catalog.SQLite, tenant string, refs ...catalog.PackRef) {
	t.Helper()
	var objects []catalog.PendingObject
	for _, ref := range refs {
		objects = append(objects, catalog.PendingObject{Key: ref.DataKey, Bytes: ref.DataBytes}, catalog.PendingObject{Key: ref.IndexKey, Bytes: ref.IndexBytes})
	}
	if len(objects) == 0 {
		return
	}
	if err := db.RecordPendingObjects(ctx, tenant, objects); err != nil {
		t.Fatal(err)
	}
}

// publish commits the window [start,start+100) of one stream with refs, at
// the catalog's current generation.
func publish(t *testing.T, db *catalog.SQLite, tenant, source string, start int64, refs ...catalog.PackRef) {
	t.Helper()
	s, err := db.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	recordPending(t, db, tenant, refs...)
	_, err = db.PublishWindow(ctx, s.Generation, catalog.Publication{Tenant: tenant, SourceID: source, Start: start, End: start + 100, Packs: refs})
	if err != nil {
		t.Fatal(err)
	}
}

type testFixture struct {
	reader  *Reader
	blobs   *objectstore.Local
	db      *catalog.SQLite
	blobDir string
	// refs holds the pack that fixture published for each tenant.
	refs []catalog.PackRef
}

const longAge = 100 * 365 * 24 * time.Hour

// newFixture creates a catalog and a blob directory with no published window.
func newFixture(t *testing.T, age time.Duration, tenants, sources []string) *testFixture {
	t.Helper()
	root := t.TempDir()
	blobDir := filepath.Join(root, "blobs")
	blobs, err := objectstore.NewLocal(blobDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = blobs.Close() })
	contract := catalog.Contract{CoverageStart: 0, WindowMS: 100, DedupMS: 1, AgeMS: age.Milliseconds(), Tenants: tenants}
	configured, fingerprints := map[string]bool{}, map[string]string{}
	for _, tenant := range tenants {
		configured[tenant] = true
	}
	for _, source := range sources {
		contract.Sources = append(contract.Sources, catalog.Source{ID: source, Fingerprint: fp})
		fingerprints[source] = fp
	}
	locator := catalog.BlobLocator{Type: "local", Path: blobDir}
	db, err := catalog.CreateSQLite(ctx, filepath.Join(root, "catalog"), "cold-reader-test", contract, locator)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	r := &Reader{Store: blobs, Repository: db, BlobLocator: locator, Tenants: configured,
		Sources: sources, SourceFingerprints: fingerprints, CoverageStart: 0, DedupMS: 1,
		Age: age, Window: 100 * time.Millisecond, MaxQueryBytes: 1 << 20, CacheBytes: 1 << 20}
	return &testFixture{reader: r, blobs: blobs, db: db, blobDir: blobDir}
}

// unpublishedFixture has the tenants 1:2 and 2:1 and no published window.
func unpublishedFixture(t *testing.T, age time.Duration, sources ...string) *testFixture {
	t.Helper()
	if len(sources) == 0 {
		sources = []string{"hot"}
	}
	return newFixture(t, age, []string{"1:2", "2:1"}, sources)
}

// fixture publishes the window [0,100) of source "hot" for each tenant, with
// one pack whose samples are 5 for the first tenant, 9 for the second.
func fixture(t *testing.T, tenants ...pack.Tenant) *testFixture {
	t.Helper()
	return fixtureWithAge(t, longAge, tenants...)
}
func fixtureWithAge(t *testing.T, age time.Duration, tenants ...pack.Tenant) *testFixture {
	t.Helper()
	if len(tenants) == 0 {
		tenants = []pack.Tenant{{AccountID: 1, ProjectID: 2}}
	}
	var names []string
	for _, tenant := range tenants {
		names = append(names, tenant.String())
	}
	f := newFixture(t, age, names, []string{"hot"})
	for i, tenant := range tenants {
		ref := writePack(t, f.blobs, tenant, 0, 5+int64(i)*4)
		publish(t, f.db, tenant.String(), "hot", 0, ref)
		f.refs = append(f.refs, ref)
	}
	return f
}
func query() *storage.SearchQuery { return storage.NewSearchQuery(1, 2, 0, 99, nil, 100) }
func values(t *testing.T, blocks []storage.MetricBlock) []float64 {
	t.Helper()
	var out []float64
	for i := range blocks {
		if err := blocks[i].Block.UnmarshalData(); err != nil {
			t.Fatal(err)
		}
		_, v := blocks[i].Block.AppendRowsWithTimeRangeFilter(nil, nil, storage.TimeRange{MinTimestamp: 0, MaxTimestamp: 1000000})
		out = append(out, v...)
	}
	return out
}
func assertValues(t *testing.T, got []storage.MetricBlock, want ...float64) {
	t.Helper()
	vs := values(t, got)
	if len(vs) != len(want) {
		t.Fatalf("values=%v, want %v", vs, want)
	}
	for i := range want {
		if vs[i] != want[i] {
			t.Fatalf("values=%v, want %v", vs, want)
		}
	}
}

func TestReaderFiltersBeforeRangeGet(t *testing.T) {
	f := fixture(t)
	r := f.reader
	q := query()
	q.TagFilterss = [][]storage.TagFilter{{{Key: []byte("job"), Value: []byte("other")}}}
	blocks, err := r.Search(ctx, q)
	if err != nil || len(blocks) != 0 {
		t.Fatalf("mismatch search: %v %v", blocks, err)
	}
	if f.blobs.Stats().RangeGets != 0 {
		t.Fatal("unmatched payload downloaded")
	}
	q = query()
	q.MinTimestamp = 101
	q.MaxTimestamp = 199
	blocks, err = r.Search(ctx, q)
	if err != nil || len(blocks) != 0 {
		t.Fatalf("time search: %v %v", blocks, err)
	}
	if f.blobs.Stats().RangeGets != 0 {
		t.Fatal("out-of-range payload downloaded")
	}
}
func TestReaderCorruptionAndAbsentObjectsFailClosed(t *testing.T) {
	for _, target := range []string{"data", "index", "index-oversized"} {
		t.Run(target, func(t *testing.T) {
			f := fixture(t)
			r := f.reader
			r.CacheBytes = 0
			key := f.refs[0].DataKey
			if target != "data" {
				key = f.refs[0].IndexKey
			}
			corrupt := []byte("corrupt")
			if target == "index-oversized" {
				original, err := os.ReadFile(filepath.Join(f.blobDir, key))
				if err != nil {
					t.Fatal(err)
				}
				corrupt = append(original, 0)
			}
			if err := os.WriteFile(filepath.Join(f.blobDir, key), corrupt, 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Search(ctx, query()); err == nil {
				t.Fatal("corrupt object became success")
			}
			if got := r.CorruptReads.Load(); got != 1 {
				t.Fatalf("corrupt reads=%d want 1", got)
			}
			if err := os.Remove(filepath.Join(f.blobDir, key)); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Search(ctx, query()); err == nil {
				t.Fatal("absent object became success")
			}
			// An absent object is an error, but not corrupt data.
			if got := r.CorruptReads.Load(); got != 1 {
				t.Fatalf("absent object counted as corrupt: %d", got)
			}
		})
	}
}
func TestReaderBudgetCancellationAndCoverage(t *testing.T) {
	f := fixture(t)
	r := f.reader
	r.MaxQueryBytes = 1
	if _, err := r.Search(ctx, query()); err == nil {
		t.Fatal("byte budget not enforced")
	}
	if f.blobs.Stats().RangeGets != 0 {
		t.Fatal("payload read after index exceeded budget")
	}
	r.MaxQueryBytes = 1 << 20
	c, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := r.Search(c, query()); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation lost: %v", err)
	}
	r = fixtureWithAge(t, time.Millisecond).reader
	q := query()
	q.MinTimestamp = 100
	q.MaxTimestamp = 200
	if _, err := r.Search(ctx, q); err == nil {
		t.Fatal("unarchived old coverage became empty success")
	}
	if _, err := r.Ready(ctx); err == nil {
		t.Fatal("incomplete coverage reported ready")
	}
	r.Window = 0
	if _, err := r.Search(ctx, query()); err == nil {
		t.Fatal("zero window accepted")
	}
}
func TestReaderIndexTenantMismatch(t *testing.T) {
	f := unpublishedFixture(t, longAge)
	ref := writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, 0, 5)
	data, err := f.blobs.Get(ctx, ref.IndexKey)
	if err != nil {
		t.Fatal(err)
	}
	idx, err := pack.ParseIndex(data, pack.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	idx.Tenant = pack.Tenant{AccountID: 8, ProjectID: 9}
	bad, err := pack.MarshalIndex(idx, pack.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	ref.IndexKey = "tenants/1:2/different-tenant-index.json"
	ref.IndexSHA256 = pack.Sum(bad)
	ref.IndexBytes = int64(len(bad))
	if err := f.blobs.Put(ctx, ref.IndexKey, bad); err != nil {
		t.Fatal(err)
	}
	publish(t, f.db, "1:2", "hot", 0, ref)
	if _, err := f.reader.Search(ctx, query()); err == nil || !strings.Contains(err.Error(), "index disagrees with committed catalog") {
		t.Fatalf("index tenant mismatch accepted: %v", err)
	}
	if f.blobs.Stats().RangeGets != 0 {
		t.Fatal("read payload of another tenant's index")
	}
}

type switchingBlobs struct {
	objectstore.BlobStore
	once          sync.Once
	key           string
	switchCatalog func()
}

func (s *switchingBlobs) Get(c context.Context, k string) ([]byte, error) {
	if k == s.key {
		s.once.Do(s.switchCatalog)
	}
	return s.BlobStore.Get(c, k)
}

// A publication that commits while a query reads does not change that query's
// selection; the next query sees it and reads its payload.
func TestGenerationSnapshotAndCacheIdentity(t *testing.T) {
	f := fixture(t)
	r := f.reader
	next := writePack(t, f.blobs, pack.Tenant{AccountID: 1, ProjectID: 2}, 100, 9)
	wrapped := &switchingBlobs{BlobStore: f.blobs, key: f.refs[0].IndexKey}
	wrapped.switchCatalog = func() { publish(t, f.db, "1:2", "hot", 100, next) }
	r.Store = wrapped
	q := query()
	q.MaxTimestamp = 199
	first, err := r.Search(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	assertValues(t, first, 5, 5, 5)
	second, err := r.Search(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	assertValues(t, second, 5, 5, 5, 9, 9, 9)
	if f.blobs.Stats().RangeGets != 2 {
		t.Fatalf("new generation did not load new immutable payload: %+v", f.blobs.Stats())
	}
}

func TestLosingWriterUploadsCannotAlterPublishedResults(t *testing.T) {
	first, second := pack.Tenant{AccountID: 1, ProjectID: 2}, pack.Tenant{AccountID: 2, ProjectID: 1}
	f := fixture(t, first, second)
	state, err := f.db.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// Three writers start from one generation and upload before publishing.
	generation := state.Generation
	winnerRef := writePack(t, f.blobs, first, 100, 9)
	loserRef := writePack(t, f.blobs, first, 100, 99)
	staleRef := writePack(t, f.blobs, second, 100, 77)
	if winnerRef.DataKey == loserRef.DataKey || winnerRef.IndexKey == loserRef.IndexKey {
		t.Fatal("writers reused nonce keys")
	}
	recordPending(t, f.db, "1:2", winnerRef, loserRef)
	recordPending(t, f.db, "2:1", staleRef)
	window := func(tenant string, ref catalog.PackRef) catalog.Publication {
		return catalog.Publication{Tenant: tenant, SourceID: "hot", Start: 100, End: 200, Packs: []catalog.PackRef{ref}}
	}
	if _, err := f.db.PublishWindow(ctx, generation, window("1:2", winnerRef)); err != nil {
		t.Fatal(err)
	}
	// The same window with other objects is not a replay of the committed one.
	if _, err := f.db.PublishWindow(ctx, generation, window("1:2", loserRef)); !errors.Is(err, catalog.ErrInvalidPublication) {
		t.Fatalf("losing writer replaced a committed window: %v", err)
	}
	// Another stream's window at the generation the winner advanced conflicts.
	if _, err := f.db.PublishWindow(ctx, generation, window("2:1", staleRef)); !errors.Is(err, catalog.ErrConflict) {
		t.Fatalf("stale writer did not conflict: %v", err)
	}
	// Uploaded loser blobs remain as orphans; the reader consults only the catalog.
	blocks, err := f.reader.Search(ctx, storage.NewSearchQuery(1, 2, 100, 199, nil, 100))
	if err != nil {
		t.Fatal(err)
	}
	assertValues(t, blocks, 9, 9, 9)
	blocks, err = f.reader.Search(ctx, storage.NewSearchQuery(2, 1, 100, 199, nil, 100))
	if err != nil || len(blocks) != 0 {
		t.Fatalf("unpublished upload of a stale writer was served: %v %v", blocks, err)
	}
	plan, err := f.db.Select(ctx, catalog.Selection{Tenant: "1:2", Start: 0, End: 200})
	if err != nil {
		t.Fatal(err)
	}
	if plan.Generation != generation+1 || len(plan.Windows) != 2 || len(plan.Windows[1].Packs) != 1 || plan.Windows[1].Packs[0] != winnerRef {
		t.Fatalf("loser changed publication: %+v", plan)
	}
}

type outageRepository struct {
	catalog.Repository
	fail              atomic.Bool
	statuses, selects atomic.Uint64
}

func (s *outageRepository) Status(c context.Context) (catalog.Status, error) {
	s.statuses.Add(1)
	if s.fail.Load() {
		return catalog.Status{}, errors.New("injected catalog outage")
	}
	return s.Repository.Status(c)
}
func (s *outageRepository) Select(c context.Context, sel catalog.Selection) (catalog.QueryPlan, error) {
	s.selects.Add(1)
	if s.fail.Load() {
		return catalog.QueryPlan{}, errors.New("injected catalog outage")
	}
	return s.Repository.Select(c, sel)
}
func TestCatalogOutageFailsClosedEvenWithWarmBlobCache(t *testing.T) {
	f := fixture(t)
	r := f.reader
	repository := &outageRepository{Repository: f.db}
	r.Repository = repository
	for i := 0; i < 2; i++ {
		blocks, err := r.Search(ctx, query())
		if err != nil {
			t.Fatal(err)
		}
		assertValues(t, blocks, 5, 5, 5)
	}
	hits := r.CacheHits.Load()
	if hits == 0 {
		t.Fatal("cache not warmed")
	}
	// A valid snapshot of the catalog state is deliberately present in the
	// blob store. It is not the catalog.
	state, err := f.db.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.blobs.Put(ctx, "catalog.json", snapshot); err != nil {
		t.Fatal(err)
	}
	before := f.blobs.Stats()
	repository.fail.Store(true)
	if _, err := r.Search(ctx, query()); err == nil {
		t.Fatal("warm cache masked catalog outage")
	}
	if _, err := r.Ready(ctx); err == nil {
		t.Fatal("catalog outage reported ready")
	}
	if f.blobs.Stats() != before || r.CacheHits.Load() != hits {
		t.Fatal("reader used blob fallback after catalog outage")
	}
	if repository.statuses.Load() != 4 || repository.selects.Load() != 2 {
		t.Fatalf("each query/readiness must consult the catalog: %d statuses, %d selections", repository.statuses.Load(), repository.selects.Load())
	}
}
func TestReadinessNeverFetchesSnapshotFromBlobStore(t *testing.T) {
	f := fixture(t)
	if err := f.blobs.Put(ctx, "catalog.json", []byte("not a catalog")); err != nil {
		t.Fatal(err)
	}
	before := f.blobs.Stats()
	if _, err := f.reader.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	if f.blobs.Stats() != before {
		t.Fatal("readiness consulted blob storage")
	}
}

// A catalog that has published nothing is not ready once a window is due, and
// a query of that window is an error, never an empty result.
func TestUnpublishedCatalogIsNotReady(t *testing.T) {
	f := unpublishedFixture(t, time.Millisecond)
	state, err := f.db.Status(ctx)
	if err != nil || state.Generation != 0 {
		t.Fatalf("fixture published: %+v %v", state, err)
	}
	if _, err := f.reader.Ready(ctx); err == nil {
		t.Fatal("generation zero reported ready")
	}
	if _, err := f.reader.Search(ctx, query()); err == nil {
		t.Fatal("unpublished catalog became empty success")
	}
	if got := f.blobs.Stats(); got.Gets != 0 || got.RangeGets != 0 {
		t.Fatalf("unpublished catalog read blobs: %+v", got)
	}
}

// A committed pack without series, such as the zero-byte data pack of a
// window imported from an earlier catalog format, is an empty result.
func TestEmptyCommittedCoverage(t *testing.T) {
	f := unpublishedFixture(t, longAge)
	idx := pack.Index{Version: pack.FormatVersion, VMVersion: pack.VMVersion, VMRevision: pack.VMRevision, Tenant: pack.Tenant{AccountID: 1, ProjectID: 2}, Start: 0, End: 100, SHA256: pack.Sum(nil), Series: []pack.Series{}}
	ref := putPack(t, f.blobs, "1:2", &idx, nil)
	if ref.DataBytes != 0 {
		t.Fatalf("empty pack has %d data bytes", ref.DataBytes)
	}
	publish(t, f.db, "1:2", "hot", 0, ref)
	if blocks, err := f.reader.Search(ctx, query()); err != nil || len(blocks) != 0 {
		t.Fatalf("empty committed window: %v %v", blocks, err)
	}
	if f.blobs.Stats().RangeGets != 0 {
		t.Fatal("read the payload of an empty pack")
	}
	if _, err := f.reader.Ready(ctx); err != nil {
		t.Fatal(err)
	}
}
func TestConcurrentSearchCacheIsImmutable(t *testing.T) {
	f := fixture(t)
	r := f.reader
	var wg sync.WaitGroup
	for n := 0; n < 12; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 3; i++ {
				blocks, err := r.Search(ctx, query())
				if err != nil {
					t.Errorf("concurrent search: %v", err)
					return
				}
				if len(blocks) != 1 {
					t.Errorf("wrong block count %d", len(blocks))
					return
				}
				blocks[0].MetricName[0] ^= 1
				blocks[0].Block.Reset()
			}
		}()
	}
	wg.Wait()
	blocks, err := r.Search(ctx, query())
	if err != nil {
		t.Fatal(err)
	}
	assertValues(t, blocks, 5, 5, 5)
}

type boundRecordingBlobs struct {
	*objectstore.Local
	bounds []int64
}

func (s *boundRecordingBlobs) GetBounded(c context.Context, k string, max int64) ([]byte, error) {
	s.bounds = append(s.bounds, max)
	return s.Local.GetBounded(c, k, max)
}

// The reader bounds each index read by the size that the catalog records, so
// an object store cannot make it buffer a larger object before the checksum.
func TestReaderBoundsIndexReadByCatalogSize(t *testing.T) {
	f := fixture(t)
	recording := &boundRecordingBlobs{Local: f.blobs}
	f.reader.Store = recording
	if _, err := f.reader.Search(ctx, query()); err != nil {
		t.Fatal(err)
	}
	if len(recording.bounds) != 1 || recording.bounds[0] != f.refs[0].IndexBytes {
		t.Fatalf("index read bounds %v, want [%d]", recording.bounds, f.refs[0].IndexBytes)
	}
	// An object above the recorded size is refused by its size, before the
	// checksum: a reader with an empty cache and the right checksum fails.
	fresh := fixture(t)
	ref := fresh.refs[0]
	if _, err := fresh.reader.cached(ctx, ref.IndexKey, 0, -1, ref.IndexSHA256, ref.IndexBytes-1); err == nil || !strings.Contains(err.Error(), "oversized") {
		t.Fatalf("index above its recorded size: %v", err)
	}
}
