package cold

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/cold/indexdisk"
	"github.com/yuuki/vmtier/internal/pack"
)

func waitDisk(t *testing.T, m *indexdisk.Manager) {
	t.Helper()
	until := time.Now().Add(5 * time.Second)
	for time.Now().Before(until) {
		if s := m.Stats(); s.Active && s.Jobs == 0 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("disk did not settle", m.Stats())
}

func TestPersistentIndexReader(t *testing.T) {
	f := fixture(t)
	f.reader.CacheBytes = 0
	dir, start := diskFixture(t, f)
	search := func() {
		got, err := f.reader.Search(t.Context(), query())
		if err != nil {
			t.Fatal(err)
		}
		assertValues(t, got, 5, 5, 5)
		waitDisk(t, f.reader.Disk)
	}
	start()
	search()
	if f.reader.Disk.Stats().WrittenBytes == 0 {
		t.Fatal("nothing persisted")
	}
	f.reader.Disk.Close()
	start()
	before := f.blobs.Stats()
	search()
	after := f.blobs.Stats()
	if after.Gets != before.Gets || after.RangeGets != before.RangeGets+1 || f.reader.Disk.Stats().Hits != 1 {
		t.Fatal(before, after, f.reader.Disk.Stats())
	}
	files, err := filepath.Glob(filepath.Join(dir, "idx-*"))
	if err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
	if err = os.WriteFile(files[0], []byte("bad"), 0600); err != nil {
		t.Fatal(err)
	}
	search()
	if f.blobs.Stats().Gets != after.Gets+1 || f.reader.Disk.Stats().Corruptions != 1 {
		t.Fatal("failed to repair corrupt hit")
	}
	if err = f.db.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = f.reader.Search(t.Context(), query()); err == nil {
		t.Fatal("served without catalog")
	}
}

func diskFixture(t *testing.T, f *testFixture) (string, func()) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	cfg := indexdisk.Config{Dir: dir, MaxBytes: 1 << 20, MaxEntries: 5, MaxIO: 2, MaxFills: 1, MaxBufferBytes: 32 << 20, ReadTimeoutMS: 1000, QueryWaitMS: 2000, Eviction: "lru"}
	start := func() {
		m, err := indexdisk.Start(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(m.Close)
		f.reader.Disk = m
		waitDisk(t, m)
	}

	return dir, start
}

// A complete disk index can answer an empty selector while the object
// store is unavailable. A matching cold block still needs a range read.
func TestBinaryDiskIndexOutage(t *testing.T) {
	f := unpublishedFixture(t, longAge)
	tenant := pack.Tenant{AccountID: 1, ProjectID: 2}
	idx, data := buildPack(t, tenant, 0, differentialSeries(0)[0])
	ref := putEncodedPack(t, f.blobs, "1:2", idx, data, pack.IndexEncodingBinary)
	publish(t, f.db, "1:2", "hot", 0, ref)
	f.reader.CacheBytes = 0
	_, start := diskFixture(t, f)
	start()
	sq := storage.NewSearchQuery(1, 2, 0, 99, [][]storage.TagFilter{{filter("job", "none", false, false)}}, 100)
	if rows := searchRows(t, f.reader, sq); len(rows) != 0 {
		t.Fatal(rows)
	}
	waitDisk(t, f.reader.Disk)
	f.reader.Disk.Close()
	start()
	for _, name := range []string{ref.IndexKey, ref.DataKey} {
		if err := os.Remove(filepath.Join(f.blobDir, name)); err != nil {
			t.Fatal(err)
		}
	}
	if rows := searchRows(t, f.reader, sq); len(rows) != 0 {
		t.Fatal(rows)
	}
	if _, err := f.reader.Search(t.Context(), query()); err == nil {
		t.Fatal("index hit hid missing payload")
	}
	if f.reader.Disk.Stats().Hits != 2 {
		t.Fatal(f.reader.Disk.Stats())
	}
}
