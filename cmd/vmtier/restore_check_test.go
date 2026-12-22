package main

import (
	"context"
	"errors"
	"fmt"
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
// coverage start, each with one pack. It returns the backup and the blob store.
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
	for i := range count {
		ref := catalog.PackRef{
			DataKey: windowKey(i) + ".pack", IndexKey: windowKey(i) + ".json",
			DataSHA256: strings.Repeat("a", 64), IndexSHA256: strings.Repeat("b", 64), DataBytes: 4, IndexBytes: 4,
		}
		if err := db.RecordPendingObjects(ctx, "1:2", []catalog.PendingObject{{Key: ref.DataKey, Bytes: 4}, {Key: ref.IndexKey, Bytes: 4}}); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{ref.DataKey, ref.IndexKey} {
			if err := blobs.Put(ctx, key, []byte("data")); err != nil {
				t.Fatal(err)
			}
		}
		start := c.CoverageStart + int64(i)*hourMS
		if _, err := db.PublishWindow(ctx, uint64(i), catalog.Publication{Tenant: "1:2", SourceID: "hot", Start: start, End: start + hourMS, Packs: []catalog.PackRef{ref}}); err != nil {
			t.Fatal(err)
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

func windowKey(i int) string { return fmt.Sprintf("tenants/1:2/attempts/w%d/x", i) }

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
		"4 of 12 objects",
		fmt.Sprintf("tenant 1:2 source hot [%d,%d), tenant 1:2 source hot [%d,%d);", at(1), at(3), at(4), at(5)),
	} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error lacks %q: %v", want, err)
		}
	}
	if _, err := os.Stat(staleDir); !os.IsNotExist(err) {
		t.Fatalf("a refused restore created the catalog: %v", err)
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
	backup, blobs := restoreCheckFixture(t, root, c, 1)
	key := windowKey(0) + ".json"
	deleteObjects(t, blobs, key)
	if err := os.Mkdir(filepath.Join(c.Store.Path, key), 0700); err != nil {
		t.Fatal(err)
	}
	file, dir := sqliteCatalogConfig(t, root, c, "restored", "restored")
	err := run([]string{"catalog", "restore", "-config", file, "-backup", backup, "-check-objects"})
	if err == nil || errors.Is(err, objectstore.ErrNotFound) || !strings.Contains(err.Error(), "check object "+key) {
		t.Fatalf("restore with an unreadable object: %v", err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("a refused restore created the catalog: %v", err)
	}
}

// The first collection pass of the restored service retires the windows past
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
	// At now the boundary is the end of window 1.
	boundary := c.CoverageStart + 2*hourMS
	now := time.UnixMilli(boundary + hourMS).Add(480 * time.Hour)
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
	if err := check("retained"); !errors.Is(err, objectstore.ErrNotFound) || !strings.Contains(err.Error(), "1 of 4 objects") {
		t.Fatalf("window within the retention: %v", err)
	}
}
