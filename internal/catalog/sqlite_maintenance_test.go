package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// maintenanceFixture creates a SQLite catalog of two tenants at dir, each
// with the two published one-pack windows [100,200) and [200,300).
func maintenanceFixture(t *testing.T, dir, id string) *SQLite {
	t.Helper()
	c := contract()
	c.Tenants = []string{"1:2", "7:9"}
	s, err := CreateSQLite(context.Background(), dir, id, c, BlobLocator{Type: "s3", Bucket: "test-bucket", Region: "us-east-1", Prefix: "archive"})
	if err != nil {
		t.Fatal(err)
	}
	var generation uint64
	for start := int64(100); start < 300; start += 100 {
		for _, tenant := range c.Tenants {
			p := sqlitePublication(tenant, "a", start, 1)
			recordPublication(t, s, p)
			if generation, err = s.PublishWindow(context.Background(), generation, p); err != nil {
				t.Fatal(err)
			}
		}
	}
	return s
}

func assertNoMaintenanceDestination(t *testing.T, dest string) {
	t.Helper()
	if _, err := os.Lstat(dest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed maintenance published destination: %v", err)
	}
	stages, err := filepath.Glob(filepath.Join(filepath.Dir(dest), ".vmtier-stage-*"))
	if err != nil || len(stages) != 0 {
		t.Fatalf("staging directories were not cleaned: %v %v", stages, err)
	}
}

func TestSQLiteBackupRestoreSnapshotAndCatchUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	root := t.TempDir()
	original := maintenanceFixture(t, filepath.Join(root, "original"), "sqlite-original")
	defer original.Close()
	before, err := original.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(root, "backup")
	if err := original.Backup(ctx, backup); err != nil {
		t.Fatal(err)
	}
	if err := original.Backup(ctx, backup); err == nil {
		t.Fatal("backup overwrote an existing destination")
	}
	if _, err := original.PublishWindow(ctx, before.Generation, Publication{Tenant: "1:2", SourceID: "a", Start: 300, End: 400}); err != nil {
		t.Fatal(err)
	}
	restored, err := RestoreSQLite(ctx, backup, filepath.Join(root, "restored"), "sqlite-restored")
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	after, err := restored.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	before.ID = "sqlite-restored"
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("restore changed snapshot: before=%+v after=%+v", before, after)
	}
	plan, err := restored.Select(ctx, Selection{Tenant: "1:2", Start: 100, End: 400})
	if err != nil || plan.CoverageEnd != 300 || len(plan.Windows) != 2 {
		t.Fatalf("backup was not a stable snapshot: %+v %v", plan, err)
	}
	// Recovery can rearchive the missing suffix independently for each stream.
	gen, err := restored.PublishWindow(ctx, after.Generation, Publication{Tenant: "1:2", SourceID: "a", Start: 300, End: 400})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := restored.PublishWindow(ctx, gen, Publication{Tenant: "7:9", SourceID: "a", Start: 300, End: 400}); err != nil {
		t.Fatal(err)
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSQLite(ctx, filepath.Join(root, "restored"), "sqlite-restored")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	status, err := reopened.Status(ctx)
	if err != nil || status.Generation != after.Generation+2 {
		t.Fatalf("restored catch-up was not durable: %+v %v", status, err)
	}
}

func TestSQLiteRestoreRejectsDamagedBackupWithoutPartialDestination(t *testing.T) {
	for _, scenario := range []string{"checksum", "metadata", "references", "same-id", "existing-destination"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			root := t.TempDir()
			s := maintenanceFixture(t, filepath.Join(root, "source"), "sqlite-source")
			defer s.Close()
			backup := filepath.Join(root, "backup")
			if scenario == "references" {
				// This is structurally valid SQLite, but not a complete publication.
				if _, err := s.db.ExecContext(ctx, "UPDATE windows SET pack_count=0 WHERE id=1"); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Backup(ctx, backup); err != nil {
				t.Fatal(err)
			}
			dest := filepath.Join(root, "failed")
			newID := "sqlite-target"
			switch scenario {
			case "checksum":
				f, err := os.OpenFile(filepath.Join(backup, SQLiteFile), os.O_WRONLY, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.WriteAt([]byte("bad"), 128); err != nil {
					t.Fatal(err)
				}
				f.Close()
			case "metadata":
				meta, err := readBackupMetadata(filepath.Join(backup, backupMetadataFile))
				if err != nil {
					t.Fatal(err)
				}
				meta.Status.Generation++
				data, _ := json.Marshal(meta)
				if err := os.WriteFile(filepath.Join(backup, backupMetadataFile), data, 0600); err != nil {
					t.Fatal(err)
				}
			case "same-id":
				newID = "sqlite-source"
			case "existing-destination":
				if err := os.Mkdir(dest, 0700); err != nil {
					t.Fatal(err)
				}
			}
			if restored, err := RestoreSQLite(ctx, backup, dest, newID); err == nil {
				restored.Close()
				t.Fatal("invalid restore succeeded")
			}
			if scenario == "existing-destination" {
				entries, err := os.ReadDir(dest)
				if err != nil || len(entries) != 0 {
					t.Fatalf("existing directory changed: %v %v", entries, err)
				}
			} else {
				assertNoMaintenanceDestination(t, dest)
			}
		})
	}
}
