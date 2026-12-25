package catalog

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestMultipartLedgerContract(t *testing.T) {
	for name, fixture := range map[string]func(*testing.T) ledgerFixture{
		"sqlite":   func(t *testing.T) ledgerFixture { return sqliteLedgerFixtureFor(t, hourContract()) },
		"postgres": func(t *testing.T) ledgerFixture { return postgresLedgerFixtureFor(t, hourContract()) },
	} {
		t.Run(name, func(t *testing.T) {
			f := fixture(t)
			ctx := context.Background()
			mp := f.repo.(MultipartLedger)

			// Record two pending objects: one multipart, one single-PUT.
			mpKey := "tenants/1:2/attempts/mp1/data.pack"
			singleKey := "tenants/1:2/attempts/mp1/idx.json"
			if err := f.repo.RecordPendingObjects(ctx, "1:2", []PendingObject{
				{Key: mpKey, Bytes: 16 << 20},
				{Key: singleKey, Bytes: 4096},
			}); err != nil {
				t.Fatal(err)
			}

			// Invalid keys or upload IDs are rejected.
			for _, badID := range []string{"", "bad\nid", "bad\x00id", strings.Repeat("u", 1025)} {
				if err := mp.RecordMultipartUpload(ctx, mpKey, badID); !errors.Is(err, ErrInvalidPublication) {
					t.Fatalf("invalid upload ID %q accepted: %v", badID, err)
				}
			}
			if err := mp.RecordMultipartUpload(ctx, "../escape", "upload-1"); !errors.Is(err, ErrInvalidPublication) {
				t.Fatalf("invalid key accepted: %v", err)
			}
			if err := mp.RecordMultipartUpload(ctx, "tenants/9:9/attempts/x/a.pack", "upload-1"); !errors.Is(err, ErrInvalidPublication) {
				t.Fatalf("unconfigured tenant accepted: %v", err)
			}
			// Unknown key fails with ErrUnrecordedObject.
			if err := mp.RecordMultipartUpload(ctx, "tenants/1:2/attempts/missing/a.pack", "upload-1"); !errors.Is(err, ErrUnrecordedObject) {
				t.Fatalf("unknown key: %v", err)
			}

			// Valid record succeeds once; recording a second upload ID for the same key fails.
			if err := mp.RecordMultipartUpload(ctx, mpKey, "2~upload-abc+/="); err != nil {
				t.Fatal(err)
			}
			if err := mp.RecordMultipartUpload(ctx, mpKey, "2~upload-second"); !errors.Is(err, ErrUnrecordedObject) {
				t.Fatalf("second upload ID accepted: %v", err)
			}

			// Publishing a window with a recorded multipart upload consumes the row and upload ID.
			pub := hourPublication("1:2", "a", 1, 1)
			recordPublication(t, f.repo, pub)
			if err := mp.RecordMultipartUpload(ctx, pub.Packs[0].DataKey, "upload-published"); err != nil {
				t.Fatal(err)
			}
			if _, err := f.publish(0, pub); err != nil {
				t.Fatal(err)
			}
			// Recording an upload ID for an already published key fails.
			if err := mp.RecordMultipartUpload(ctx, pub.Packs[0].DataKey, "upload-late"); !errors.Is(err, ErrUnrecordedObject) {
				t.Fatalf("published key accepted upload ID: %v", err)
			}

			// Claim returns the abandoned multipart upload ID alongside the single-PUT key.
			f.age(2 * time.Hour)
			claimed, err := mp.ClaimUnpublishedObjectsWithUploads(ctx, time.Hour, 10)
			if err != nil {
				t.Fatal(err)
			}
			want := []ClaimedObject{
				{Key: mpKey, UploadID: "2~upload-abc+/="},
				{Key: singleKey, UploadID: ""},
			}
			slices.SortFunc(claimed, func(a, b ClaimedObject) int { return strings.Compare(a.Key, b.Key) })
			if !reflect.DeepEqual(claimed, want) {
				t.Fatalf("claimed=%+v, want %+v", claimed, want)
			}

			// Recording an upload ID after GC claimed the key fails with ErrUnrecordedObject.
			if err := mp.RecordMultipartUpload(ctx, singleKey, "upload-after-claim"); !errors.Is(err, ErrUnrecordedObject) {
				t.Fatalf("claimed key accepted upload ID: %v", err)
			}

			// Forgetting deletes both records cleanly.
			if err := f.repo.ForgetDeletedObjects(ctx, []string{mpKey, singleKey}); err != nil {
				t.Fatal(err)
			}
			counts, err := f.repo.UnpublishedObjects(ctx)
			if err != nil || counts != (UnpublishedObjectCounts{}) {
				t.Fatalf("expected empty ledger, got %+v %v", counts, err)
			}
		})
	}
}

func TestSQLiteBackupRestorePreservesAndValidatesUploadID(t *testing.T) {
	ctx := context.Background()
	s := sqliteTestStore(t, contract())
	key := "tenants/1:2/attempts/backup/data.pack"
	if err := s.RecordPendingObjects(ctx, "1:2", []PendingObject{{Key: key, Bytes: 16 << 20}}); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordMultipartUpload(ctx, key, "upload-preserved"); err != nil {
		t.Fatal(err)
	}
	backupDir := filepath.Join(t.TempDir(), "backup")
	if err := s.Backup(ctx, backupDir); err != nil {
		t.Fatal(err)
	}
	restoredDir := filepath.Join(t.TempDir(), "restored")
	restored, err := RestoreSQLite(ctx, backupDir, restoredDir, "restored-mp")
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	restored.now = func() time.Time { return time.Now().Add(2 * time.Hour) }
	claimed, err := restored.ClaimUnpublishedObjectsWithUploads(ctx, time.Hour, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 1 || claimed[0].Key != key || claimed[0].UploadID != "upload-preserved" {
		t.Fatalf("restored claimed=%+v", claimed)
	}

	// CHECK constraints reject retired rows carrying an upload_id and multi-byte
	// UTF-8 upload IDs whose octet_length exceeds 1024 even when rune length <= 1024.
	bad := sqliteTestStore(t, contract())
	if _, err := bad.db.Exec(`INSERT INTO pending_objects(object_key,created_ms,state,object_bytes,upload_id) VALUES('tenants/1:2/attempts/bad/x.pack',0,'retired',10,'bad-upload')`); err == nil {
		t.Fatal("CHECK allowed retired ledger row with upload_id")
	}
	if _, err := bad.db.Exec(`INSERT INTO pending_objects(object_key,created_ms,state,object_bytes,upload_id) VALUES('tenants/1:2/attempts/bad/mb.pack',0,'pending',10,?)`, strings.Repeat("あ", 400)); err == nil {
		t.Fatal("CHECK allowed multi-byte upload_id over 1024 UTF-8 bytes")
	}
	// Even if a damaged database bypassed CHECK constraints, claim, backup
	// integrity check, and restored-ledger validation all reject it.
	if _, err := bad.db.Exec(`PRAGMA ignore_check_constraints = ON; INSERT INTO pending_objects(object_key,created_ms,state,object_bytes,upload_id) VALUES('tenants/1:2/attempts/bad/x.pack',0,'retired',10,'bad-upload'); PRAGMA ignore_check_constraints = OFF;`); err != nil {
		t.Fatal(err)
	}
	if _, err := bad.ClaimUnpublishedObjectsWithUploads(ctx, time.Millisecond, 10); err == nil {
		t.Fatal("claim accepted retired ledger row with upload_id")
	}
	if err := bad.Backup(ctx, filepath.Join(t.TempDir(), "bad-backup")); err == nil {
		t.Fatal("backup accepted CHECK-violating retired ledger row with upload_id")
	}
	tx, err := bad.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	st, err := readSQLiteStatus(ctx, tx, bad.id)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkRestoredLedger(ctx, tx, st); err == nil {
		t.Fatal("checkRestoredLedger accepted retired ledger row with upload_id")
	}
}

func TestSQLiteUpgradeSchema4To5MatchesFreshShape(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	// Start from a fresh schema 5 DB, downgrade pending_objects to schema 4 shape, then upgrade.
	dir := filepath.Join(root, "v4")
	s, err := CreateSQLite(ctx, dir, "v4-cat", hourContract(), BlobLocator{Type: "s3", Bucket: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RecordPendingObjects(ctx, "1:2", []PendingObject{{Key: "tenants/1:2/attempts/old/a.pack", Bytes: 100}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`ALTER TABLE pending_objects DROP COLUMN upload_id; ALTER TABLE packs DROP COLUMN max_name; ALTER TABLE packs DROP COLUMN min_name; UPDATE catalog_state SET schema_version=4`); err != nil {
		t.Fatal(err)
	}
	s.Close()

	status, err := UpgradeSQLite(ctx, dir, "v4-cat")
	if err != nil {
		t.Fatal(err)
	}
	if status.SchemaVersion != SQLiteSchemaVersion {
		t.Fatalf("schema version=%d, want %d", status.SchemaVersion, SQLiteSchemaVersion)
	}
	freshDir := filepath.Join(root, "fresh")
	fresh, err := CreateSQLite(ctx, freshDir, "fresh", hourContract(), BlobLocator{Type: "s3", Bucket: "test"})
	if err != nil {
		t.Fatal(err)
	}
	fresh.Close()
	if got, want := sqliteShape(t, filepath.Join(dir, SQLiteFile)), sqliteShape(t, filepath.Join(freshDir, SQLiteFile)); !reflect.DeepEqual(got, want) {
		t.Fatalf("upgraded schema 4->5 differs from fresh:\ngot  %v\nwant %v", got, want)
	}
}

func TestPostgresUpgradeSchema5To6AndImportUploadID(t *testing.T) {
	ctx, dsn, db := postgresTestDatabase(t)
	createReleasedPostgres4(t, ctx, db, "released-v5", hourContract())
	if _, err := db.ExecContext(ctx, `CREATE INDEX windows_end ON windows(end_ms, start_ms, tenant, source_id); UPDATE catalog_state SET schema_version=5`); err != nil {
		t.Fatal(err)
	}
	if err := UpgradePostgres(ctx, dsn, "released-v5"); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenPostgres(ctx, dsn, "released-v5")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	// Verify fresh PG shape matches upgraded schema 5->6 shape.
	freshCtx, freshDSN, freshDB := postgresTestDatabase(t)
	fresh, err := CreatePostgres(freshCtx, freshDSN, "fresh", hourContract(), BlobLocator{Type: "s3", Bucket: "test"})
	if err != nil {
		t.Fatal(err)
	}
	fresh.Close()
	if got, want := postgresShape(t, ctx, db), postgresShape(t, freshCtx, freshDB); !reflect.DeepEqual(got, want) {
		t.Fatalf("upgraded PG schema 5->6 differs from fresh:\ngot  %v\nwant %v", got, want)
	}

	// Verify SQLite-to-PostgreSQL import preserves pending upload_id.
	src := sqliteTestStore(t, hourContract())
	mpKey := "tenants/1:2/attempts/imp/mp.pack"
	if err := src.RecordPendingObjects(ctx, "1:2", []PendingObject{{Key: mpKey, Bytes: 16 << 20}}); err != nil {
		t.Fatal(err)
	}
	if err := src.RecordMultipartUpload(ctx, mpKey, "upload-from-sqlite"); err != nil {
		t.Fatal(err)
	}
	_, dstDSN, _ := postgresTestDatabase(t)
	dst, err := ImportSQLiteToPostgres(ctx, src, dstDSN, "pg-imported-mp")
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	time.Sleep(5 * time.Millisecond)
	claimed, err := dst.ClaimUnpublishedObjectsWithUploads(ctx, time.Millisecond, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 1 || claimed[0].Key != mpKey || claimed[0].UploadID != "upload-from-sqlite" {
		t.Fatalf("imported PG claimed=%+v", claimed)
	}
}

func TestPostgresForeignIncarnationCannotRecordOrClaimMultipart(t *testing.T) {
	ctx, _, db, p := postgresTestStore(t, contract())
	key := "tenants/1:2/attempts/foreign/mp.pack"
	if err := p.RecordPendingObjects(ctx, "1:2", []PendingObject{{Key: key, Bytes: 16 << 20}}); err != nil {
		t.Fatal(err)
	}
	if err := p.RecordMultipartUpload(ctx, key, "upload-foreign"); err != nil {
		t.Fatal(err)
	}
	// Simulate backup/restore onto another database incarnation.
	if _, err := db.ExecContext(ctx, `UPDATE pending_objects SET incarnation='other-incarnation', created_ms=0 WHERE object_key=$1`, key); err != nil {
		t.Fatal(err)
	}
	claimed, err := p.ClaimUnpublishedObjectsWithUploads(ctx, time.Millisecond, 10)
	if err != nil || len(claimed) != 0 {
		t.Fatalf("foreign multipart upload was claimed: %+v %v", claimed, err)
	}
	// Another pending key of a foreign incarnation cannot have an upload ID attached either.
	key2 := "tenants/1:2/attempts/foreign/mp2.pack"
	if err := p.RecordPendingObjects(ctx, "1:2", []PendingObject{{Key: key2, Bytes: 16 << 20}}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE pending_objects SET incarnation='other-incarnation' WHERE object_key=$1`, key2); err != nil {
		t.Fatal(err)
	}
	if err := p.RecordMultipartUpload(ctx, key2, "upload-blocked"); !errors.Is(err, ErrUnrecordedObject) {
		t.Fatalf("foreign key accepted upload ID: %v", err)
	}
}
