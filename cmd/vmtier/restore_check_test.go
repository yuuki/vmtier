package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/objectstore"
)

const hourMS = int64(time.Hour / time.Millisecond)

// restoreCheckFixture backs up a catalog of count one-hour windows from c's
// coverage start for every tenant, each with two packs. It returns the backup
// and the blob store.
func restoreCheckFixture(t *testing.T, root string, c config.Config, count int) (string, *objectstore.Local) {
	t.Helper()
	ctx := context.Background()
	file, dir := sqliteCatalogConfig(t, root, c, "original", "original")
	if err := run([]string{"catalog", "init", "-config", file}); err != nil {
		t.Fatal(err)
	}
	blobs, err := objectstore.NewLocal(c.Store.Path, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { blobs.Close() })
	db, err := catalog.OpenSQLite(ctx, dir, "original")
	if err != nil {
		t.Fatal(err)
	}
	var generation uint64
	for _, tenant := range c.Tenants {
		for i := range count {
			var refs []catalog.PackRef
			for n := range 2 {
				key := packKey(tenant, i, n)
				ref := catalog.PackRef{
					DataKey: key + ".pack", IndexKey: key + ".json",
					DataSHA256: strings.Repeat("a", 64), IndexSHA256: strings.Repeat("b", 64), DataBytes: 4, IndexBytes: 4,
				}
				if err := db.RecordPendingObjects(ctx, tenant, []catalog.PendingObject{{Key: ref.DataKey, Bytes: 4}, {Key: ref.IndexKey, Bytes: 4}}); err != nil {
					t.Fatal(err)
				}
				for _, key := range []string{ref.DataKey, ref.IndexKey} {
					if err := blobs.Put(ctx, key, []byte("data")); err != nil {
						t.Fatal(err)
					}
				}
				refs = append(refs, ref)
			}
			start := c.CoverageStart + int64(i)*hourMS
			if generation, err = db.PublishWindow(ctx, generation, catalog.Publication{Tenant: tenant, SourceID: "hot", Start: start, End: start + hourMS, Packs: refs}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(root, "backup")
	if err := run([]string{"catalog", "backup", "-config", file, "-out", backup}); err != nil {
		t.Fatal(err)
	}
	return backup, blobs
}

// packKey is the key of pack n of window i, without its suffix.
func packKey(tenant string, i, n int) string {
	return fmt.Sprintf("tenants/%s/attempts/w%d-%d/x", tenant, i, n)
}

func windowKey(i int) string { return packKey("1:2", i, 0) }

func deleteObjects(t *testing.T, blobs *objectstore.Local, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if err := blobs.Delete(context.Background(), key); err != nil {
			t.Fatal(err)
		}
	}
}

// Restore with -check-objects creates a catalog only when every referenced
// object exists, and otherwise names the affected ranges. Without the flag a
// restore does not look at the store.
func TestCatalogRestoreChecksObjects(t *testing.T) {
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	backup, blobs := restoreCheckFixture(t, root, c, 6)

	complete, _ := sqliteCatalogConfig(t, root, c, "complete", "complete")
	if err := run([]string{"catalog", "restore", "-config", complete, "-backup", backup, "-check-objects"}); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"status", "-config", complete}); err != nil {
		t.Fatal(err)
	}

	// Windows 1 and 2 are adjacent; window 4 lost only its index.
	deleteObjects(t, blobs, windowKey(1)+".pack", windowKey(1)+".json", windowKey(2)+".pack", windowKey(4)+".json")
	stale, staleDir := sqliteCatalogConfig(t, root, c, "stale", "stale")
	err := run([]string{"catalog", "restore", "-config", stale, "-backup", backup, "-check-objects"})
	if !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("restore with missing objects: %v", err)
	}
	at := func(i int64) int64 { return c.CoverageStart + i*hourMS }
	for _, want := range []string{
		"4 of 24 checked objects",
		fmt.Sprintf("tenant 1:2 source hot [%d,%d), tenant 1:2 source hot [%d,%d);", at(1), at(3), at(4), at(5)),
	} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error lacks %q: %v", want, err)
		}
	}
	if _, err := os.Stat(staleDir); !os.IsNotExist(err) {
		t.Fatalf("a refused restore created the catalog: %v", err)
	}
	if strings.Contains(err.Error(), "store is available") {
		t.Fatalf("a partial loss blames the store: %v", err)
	}
	if left, err := filepath.Glob(filepath.Join(root, ".vmtier-stage-*")); err != nil || len(left) != 0 {
		t.Fatalf("a refused restore left staging directories: %v %v", left, err)
	}

	if err := run([]string{"catalog", "restore", "-config", stale, "-backup", backup}); err != nil {
		t.Fatalf("restore without the check: %v", err)
	}
}

// An answer that does not tell whether an object exists is an error, never a
// missing or an existing object.
func TestCatalogRestoreCheckFailsWithoutAnAnswer(t *testing.T) {
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	backup, blobs := restoreCheckFixture(t, root, c, 3)
	key := windowKey(2) + ".json"
	deleteObjects(t, blobs, key)
	if err := os.Mkdir(filepath.Join(c.Store.Path, key), 0700); err != nil {
		t.Fatal(err)
	}
	file, dir := sqliteCatalogConfig(t, root, c, "restored", "restored")
	err := run([]string{"catalog", "restore", "-config", file, "-backup", backup, "-check-objects"})
	if err == nil || errors.Is(err, objectstore.ErrNotFound) || !strings.Contains(err.Error(), "check object "+key) {
		t.Fatalf("restore with an unreadable object: %v", err)
	}
	// A loss found before the failure is still reported.
	deleteObjects(t, blobs, windowKey(0)+".pack")
	err = run([]string{"catalog", "restore", "-config", file, "-backup", backup, "-check-objects"})
	want := fmt.Sprintf("tenant 1:2 source hot [%d,%d);", c.CoverageStart, c.CoverageStart+hourMS)
	if !errors.Is(err, objectstore.ErrNotFound) || !strings.Contains(err.Error(), "check is incomplete: check object "+key) || !strings.Contains(err.Error(), want) {
		t.Fatalf("restore with a missing and an unreadable object: %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("a refused restore created the catalog: %v", err)
	}
}

// Every stream and every pack is checked, and ranges of different streams
// stay separate.
func TestCatalogRestoreChecksEveryStreamAndPack(t *testing.T) {
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	c.Tenants = []string{"1:2", "3:4"}
	backup, blobs := restoreCheckFixture(t, root, c, 2)
	file, _ := sqliteCatalogConfig(t, root, c, "restored", "restored")
	restore := func() error {
		return run([]string{"catalog", "restore", "-config", file, "-backup", backup, "-check-objects"})
	}
	start, middle, end := c.CoverageStart, c.CoverageStart+hourMS, c.CoverageStart+2*hourMS
	deleteObjects(t, blobs, packKey("3:4", 1, 1)+".pack")
	if err := restore(); !errors.Is(err, objectstore.ErrNotFound) || !strings.Contains(err.Error(), fmt.Sprintf("1 of 16 checked objects that the backup references do not exist, so queries would fail over tenant 3:4 source hot [%d,%d);", middle, end)) {
		t.Fatalf("loss in the last pack of the last stream: %v", err)
	}
	// The other tenant loses the window before, so the ranges touch.
	var o objectCheck
	o.add(catalog.Window{Tenant: "1:2", SourceID: "hot", Start: start, End: middle})
	o.add(catalog.Window{Tenant: "3:4", SourceID: "hot", Start: middle, End: end})
	o.add(catalog.Window{Tenant: "3:4", SourceID: "cold", Start: end, End: end + hourMS})
	if len(o.ranges) != 3 {
		t.Fatalf("ranges of different streams merged: %v", o.ranges)
	}
}

// When nothing is found, the store is a likelier cause than the backup, and
// an absent local store is neither created nor taken for deleted objects.
func TestCatalogRestoreCheckSuspectsTheStore(t *testing.T) {
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	backup, _ := restoreCheckFixture(t, root, c, 1)
	file, _ := sqliteCatalogConfig(t, root, c, "restored", "restored")
	args := []string{"catalog", "restore", "-config", file, "-backup", backup, "-check-objects"}
	if err := os.RemoveAll(c.Store.Path); err != nil {
		t.Fatal(err)
	}
	if err := run(args); !errors.Is(err, os.ErrNotExist) || errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("restore without the store directory: %v", err)
	}
	if _, err := os.Stat(c.Store.Path); !os.IsNotExist(err) {
		t.Fatalf("the check created the store directory: %v", err)
	}
	if err := os.Mkdir(c.Store.Path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := run(args); !errors.Is(err, objectstore.ErrNotFound) || !strings.Contains(err.Error(), "check first that the store is available") || !strings.Contains(err.Error(), "restore a newer backup") {
		t.Fatalf("restore with an empty store: %v", err)
	}
}

// A compacted span is checked until its whole interval is past the retention,
// and only its own objects count, not the ones that it superseded.
func TestObjectCheckOfACompactedSpan(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	c.ColdRetention = "480h"
	c.Service.OrphanGCInterval = "1h"
	_, blobs := restoreCheckFixture(t, root, c, 4)
	file, dir := sqliteCatalogConfig(t, root, c, "original", "original")
	loaded, err := config.Read(file)
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.OpenSQLite(ctx, dir, "original")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	start, end := c.CoverageStart, c.CoverageStart+4*hourMS
	status, err := db.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := db.Select(ctx, catalog.Selection{Tenant: "1:2", SourceID: "hot", Start: start, End: end})
	if err != nil {
		t.Fatal(err)
	}
	compaction := catalog.Compaction{Tenant: "1:2", SourceID: "hot", Start: start, End: end}
	for _, w := range plan.Windows {
		digest, err := catalog.PublicationDigest(status.Contract, w.Publication)
		if err != nil {
			t.Fatal(err)
		}
		compaction.ExpectedDigests = append(compaction.ExpectedDigests, digest)
		for _, ref := range w.Packs {
			deleteObjects(t, blobs, ref.DataKey, ref.IndexKey)
		}
	}
	span := catalog.PackRef{
		DataKey: "tenants/1:2/attempts/span/x.pack", IndexKey: "tenants/1:2/attempts/span/x.json",
		DataSHA256: strings.Repeat("c", 64), IndexSHA256: strings.Repeat("d", 64), DataBytes: 4, IndexBytes: 4,
	}
	compaction.Packs = []catalog.PackRef{span}
	if err := db.RecordPendingObjects(ctx, "1:2", []catalog.PendingObject{{Key: span.DataKey, Bytes: 4}, {Key: span.IndexKey, Bytes: 4}}); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{span.DataKey, span.IndexKey} {
		if err := blobs.Put(ctx, key, []byte("data")); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.CompactWindows(ctx, compaction); err != nil {
		t.Fatal(err)
	}

	at := func(boundary int64) time.Time { return time.UnixMilli(boundary + hourMS).Add(480 * time.Hour) }
	if err := checkRestoredObjects(ctx, loaded, db, at(start)); err != nil {
		t.Fatalf("superseded objects: %v", err)
	}
	deleteObjects(t, blobs, span.DataKey)
	err = checkRestoredObjects(ctx, loaded, db, at(end-hourMS))
	if !errors.Is(err, objectstore.ErrNotFound) || !strings.Contains(err.Error(), fmt.Sprintf("1 of 2 checked objects that the backup references do not exist, so queries would fail over tenant 1:2 source hot [%d,%d);", start, end)) {
		t.Fatalf("span that straddles the boundary: %v", err)
	}
	if err := checkRestoredObjects(ctx, loaded, db, at(end)); err != nil {
		t.Fatalf("span past the retention: %v", err)
	}
}

// emptyObjectS3 serves one empty object and answers as S3 does: a range of it
// is not satisfiable, and other keys do not exist.
func emptyObjectS3(t *testing.T, key string) *objectstore.S3 {
	t.Helper()
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		switch {
		case r.URL.Path != "/bucket/"+key:
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, "<Error><Code>NoSuchKey</Code></Error>")
		case r.Header.Get("Range") != "":
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			fmt.Fprint(w, "<Error><Code>InvalidRange</Code></Error>")
		default:
			w.Header().Set("Content-Length", "0")
		}
	}))
	t.Cleanup(server.Close)
	s3, err := objectstore.NewS3(objectstore.S3Config{Endpoint: server.URL, Bucket: "bucket", Region: "us-east-1", MaxObjectBytes: 1024, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return s3
}

// A window imported from a JSON v2 catalog can reference an empty data pack.
func TestObjectCheckAcceptsAnEmptyObject(t *testing.T) {
	const empty, absent = "tenants/1:2/attempts/empty/x.pack", "tenants/1:2/attempts/absent/x.pack"
	ctx := context.Background()
	local, err := objectstore.NewLocal(t.TempDir(), 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer local.Close()
	if err := local.Put(ctx, empty, nil); err != nil {
		t.Fatal(err)
	}
	for name, store := range map[string]objectstore.BlobStore{"local": local, "s3": emptyObjectS3(t, empty)} {
		var o objectCheck
		if err := o.checkObject(ctx, store, empty, 0); err != nil || o.objects != 1 || o.missing != 0 {
			t.Fatalf("%s: existing empty object: %+v %v", name, o, err)
		}
		if err := o.checkObject(ctx, store, absent, 0); err != nil || o.objects != 2 || o.missing != 1 {
			t.Fatalf("%s: missing empty object: %+v %v", name, o, err)
		}
	}
}

// rangeRecorder fails every whole-object read and records the ranges.
type rangeRecorder struct {
	objectstore.BlobStore
	reads []string
}

func (r *rangeRecorder) GetRange(_ context.Context, key string, offset, length int64) ([]byte, error) {
	r.reads = append(r.reads, fmt.Sprintf("%s %d+%d", key, offset, length))
	return []byte("x"), nil
}

func TestObjectCheckReadsOneBytePerObject(t *testing.T) {
	store := &rangeRecorder{}
	var o objectCheck
	w := catalog.Window{Packs: []catalog.PackRef{{DataKey: "d", IndexKey: "i", DataBytes: 9, IndexBytes: 9}}}
	if err := o.checkWindow(context.Background(), store, w); err != nil || o.objects != 2 || o.err() != nil {
		t.Fatalf("check: %+v %v", o, err)
	}
	if got := strings.Join(store.reads, ", "); got != "i 0+1, d 0+1" {
		t.Fatalf("reads: %s", got)
	}
}

func TestObjectCheckBoundsTheReport(t *testing.T) {
	o := objectCheck{objects: 100, missing: maxReportedMissingRanges + 3}
	for i := range int64(maxReportedMissingRanges + 3) {
		o.add(catalog.Window{Tenant: "1:2", SourceID: "hot", Start: 2 * i, End: 2*i + 1})
	}
	if got := o.err().Error(); strings.Count(got, "tenant 1:2") != maxReportedMissingRanges || !strings.Contains(got, " and 3 more ranges;") {
		t.Fatalf("report: %s", got)
	}
}

// The first collection passes of the restored service retire the windows past
// cold_retention, so their deleted objects do not make a backup unusable.
func TestCatalogRestoreCheckSkipsWindowsPastColdRetention(t *testing.T) {
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	c.ColdRetention = "480h"
	c.Service.OrphanGCInterval = "1h"
	backup, blobs := restoreCheckFixture(t, root, c, 4)
	file, dir := sqliteCatalogConfig(t, root, c, "original", "original")
	loaded, err := config.Read(file)
	if err != nil {
		t.Fatal(err)
	}
	// The boundary is the end of window 1 until the last millisecond of the
	// hour, although window 2 is then older than the retention, too.
	boundary := c.CoverageStart + 2*hourMS
	now := time.UnixMilli(boundary + 2*hourMS - 1).Add(480 * time.Hour)
	check := func(name string) error {
		s, err := catalog.RestoreSQLiteChecked(context.Background(), backup, filepath.Join(filepath.Dir(dir), name), name, func(ctx context.Context, s *catalog.SQLite) error {
			return checkRestoredObjects(ctx, loaded, s, now)
		})
		if err != nil {
			return err
		}
		return s.Close()
	}
	deleteObjects(t, blobs, windowKey(0)+".pack", windowKey(1)+".pack")
	if err := check("expired"); err != nil {
		t.Fatalf("windows past the retention: %v", err)
	}
	deleteObjects(t, blobs, windowKey(2)+".pack")
	if err := check("retained"); !errors.Is(err, objectstore.ErrNotFound) || !strings.Contains(err.Error(), "1 of 8 checked objects") {
		t.Fatalf("window within the retention: %v", err)
	}
}
