package catalog

import (
	"context"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestSQLiteCompactWindowsSelectRetireAndRestore(t *testing.T) {
	ctx := context.Background()
	c := hourContract()
	c.Tenants = []string{"1:0"}
	c.Sources = []Source{{ID: "hot", Fingerprint: strings.Repeat("1", 64)}}
	s := sqliteTestStore(t, c)
	now := time.UnixMilli(10 * hourMS)
	s.now = func() time.Time { return now }

	// Publish 4 contiguous hourly windows: [1h,2h), [2h,3h), [3h,4h), [4h,5h).
	var digests []string
	var oldPacks []PackRef
	for i := int64(1); i <= 4; i++ {
		p := hourPublication("1:0", "hot", i, 1)
		recordPublication(t, s, p)
		if _, err := s.PublishWindow(ctx, uint64(i-1), p); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
		d, err := PublicationDigest(c, p)
		if err != nil {
			t.Fatal(err)
		}
		digests = append(digests, d)
		oldPacks = append(oldPacks, p.Packs...)
	}

	// Compact the first 3 windows [1h, 4h) into one span with 1 pack.
	newRef := PackRef{
		DataKey: "tenants/1:0/attempts/compact-1.pack", IndexKey: "tenants/1:0/attempts/compact-1.json",
		DataSHA256: strings.Repeat("c", 64), IndexSHA256: strings.Repeat("d", 64),
		DataBytes: 500, IndexBytes: 50,
	}
	comp := Compaction{
		Tenant:          "1:0",
		SourceID:        "hot",
		Start:           1 * hourMS,
		End:             4 * hourMS,
		ExpectedDigests: digests[:3],
		Packs:           []PackRef{newRef},
	}

	// Unrecorded new pack keys must fail with ErrUnrecordedObject.
	if _, err := s.CompactWindows(ctx, comp); !errors.Is(err, ErrUnrecordedObject) {
		t.Fatalf("expected ErrUnrecordedObject, got %v", err)
	}

	if err := s.RecordPendingObjects(ctx, "1:0", []PendingObject{
		{Key: newRef.DataKey, Bytes: newRef.DataBytes},
		{Key: newRef.IndexKey, Bytes: newRef.IndexBytes},
	}); err != nil {
		t.Fatal(err)
	}

	gen, err := s.CompactWindows(ctx, comp)
	if err != nil {
		t.Fatal(err)
	}
	if gen != 5 {
		t.Fatalf("generation = %d, want 5", gen)
	}

	// Replaying the exact same compaction is idempotent.
	replayedGen, err := s.CompactWindows(ctx, comp)
	if err != nil || replayedGen != gen {
		t.Fatalf("replay compaction: gen=%d err=%v", replayedGen, err)
	}

	// Replaying with stale ExpectedDigests (different replacement) fails with ErrConflict.
	badComp := comp
	badComp.Packs = []PackRef{{
		DataKey: "tenants/1:0/attempts/compact-other.pack", IndexKey: "tenants/1:0/attempts/compact-other.json",
		DataSHA256: strings.Repeat("e", 64), IndexSHA256: strings.Repeat("f", 64),
		DataBytes: 600, IndexBytes: 60,
	}}
	if _, err := s.CompactWindows(ctx, badComp); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for stale digests, got %v", err)
	}

	// Straddling Select queries starting inside [1h, 4h) must find the compacted span!
	for _, tc := range []struct {
		name       string
		start, end int64
		wantSpans  [][2]int64
	}{
		{"inside-middle", 2*hourMS + 1000, 3*hourMS - 1000, [][2]int64{{1 * hourMS, 4 * hourMS}}},
		{"straddle-end-into-uncompacted", 3*hourMS + 500, 4*hourMS + 500, [][2]int64{{1 * hourMS, 4 * hourMS}, {4 * hourMS, 5 * hourMS}}},
		{"only-uncompacted", 4 * hourMS, 5 * hourMS, [][2]int64{{4 * hourMS, 5 * hourMS}}},
		{"full-range", 1 * hourMS, 5 * hourMS, [][2]int64{{1 * hourMS, 4 * hourMS}, {4 * hourMS, 5 * hourMS}}},
		{"past-end", 5 * hourMS, 6 * hourMS, nil},
	} {
		plan, err := s.Select(ctx, Selection{Tenant: "1:0", Start: tc.start, End: tc.end})
		if err != nil {
			t.Fatalf("%s: Select: %v", tc.name, err)
		}
		if len(plan.Windows) != len(tc.wantSpans) {
			t.Fatalf("%s: got %d windows, want %d (%+v)", tc.name, len(plan.Windows), len(tc.wantSpans), plan.Windows)
		}
		for i, want := range tc.wantSpans {
			if plan.Windows[i].Start != want[0] || plan.Windows[i].End != want[1] {
				t.Fatalf("%s[%d]: got [%d,%d), want [%d,%d)", tc.name, i, plan.Windows[i].Start, plan.Windows[i].End, want[0], want[1])
			}
		}
	}

	// Superseded 3 packs (6 keys) must be in the ledger as retired and protected for MinRetiredObjectAge.
	counts, err := s.UnpublishedObjects(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if counts.Pending != 0 || counts.Retired != 6 {
		t.Fatalf("ledger after compaction: %+v", counts)
	}
	if claimed, err := s.ClaimUnpublishedObjects(ctx, time.Minute, 100); err != nil || len(claimed) != 0 {
		t.Fatalf("claimed superseded keys before MinRetiredObjectAge: %v %v", claimed, err)
	}
	now = now.Add(MinRetiredObjectAge)
	claimed, err := s.ClaimUnpublishedObjects(ctx, time.Minute, 100)
	if err != nil || len(claimed) != 6 {
		t.Fatalf("claim after MinRetiredObjectAge: len=%d err=%v", len(claimed), err)
	}
	if err := s.ForgetDeletedObjects(ctx, claimed); err != nil {
		t.Fatal(err)
	}

	// Capacity stream totals must reflect 4 logical windows and 2 packs (1 compacted + 1 uncompacted).
	capObs, err := s.Capacity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if capObs.Windows != 4 || capObs.Packs != 2 || capObs.CommittedDataBytes != 500+oldPacks[3].DataBytes || capObs.CommittedIndexBytes != 50+oldPacks[3].IndexBytes {
		t.Fatalf("capacity after compaction: %+v", capObs)
	}

	// Backup and restore must preserve compacted spans and pass all structural checks.
	backupDir := filepath.Join(t.TempDir(), "backup")
	if err := s.Backup(ctx, backupDir); err != nil {
		t.Fatal(err)
	}
	restored, err := RestoreSQLite(ctx, backupDir, filepath.Join(t.TempDir(), "restored"), "restored-compact")
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	rPlan, err := restored.Select(ctx, Selection{Tenant: "1:0", Start: 2 * hourMS, End: 5 * hourMS})
	if err != nil || len(rPlan.Windows) != 2 || rPlan.Windows[0].Start != 1*hourMS || rPlan.Windows[0].End != 4*hourMS {
		t.Fatalf("restored plan: %+v %v", rPlan, err)
	}

	// Cold retention must NOT retire [1h, 4h) while RetentionBoundary < 4h (e.g. boundary = 3h).
	// RetentionBoundary(now, retention, 1h) = floor((now - ret)/1h)*1h - 1h.
	// With now = 10h and ret = 6h: boundary = 4h - 1h = 3h < 4h -> nothing retired!
	s.now = func() time.Time { return time.UnixMilli(10 * hourMS) }
	if retired, err := s.RetireWindows(ctx, 6*time.Hour, 10); err != nil || retired != 0 {
		t.Fatalf("prematurely retired straddling compacted span: retired=%d err=%v", retired, err)
	}
	// With now = 11h and ret = 6h: boundary = 5h - 1h = 4h -> [1h, 4h) retires (3 base windows, 1 row < limit 2 -> more=false)!
	s.now = func() time.Time { return time.UnixMilli(11 * hourMS) }
	retired, more, err := s.RetireWindowBatch(ctx, 6*time.Hour, 2)
	if err != nil || retired != 3 || more {
		t.Fatalf("retire compacted span: retired=%d more=%v err=%v", retired, more, err)
	}
	afterRetire := sqliteStatus(t, s)
	if afterRetire.Coverage[0].Start != 4*hourMS || afterRetire.RetiredWindows != 3 {
		t.Fatalf("status after retiring compacted span: %+v", afterRetire)
	}
}

func TestSQLiteCompactEmptyWindowsAndMultiPackReduction(t *testing.T) {
	ctx := context.Background()
	c := hourContract()
	c.Tenants = []string{"1:0"}
	c.Sources = []Source{{ID: "hot", Fingerprint: strings.Repeat("1", 64)}}
	s := sqliteTestStore(t, c)

	// Publish 3 empty windows [1h, 2h), [2h, 3h), [3h, 4h) and 1 multi-pack window [4h, 5h) with 3 packs.
	var emptyDigests []string
	for i := int64(1); i <= 3; i++ {
		p := Publication{Tenant: "1:0", SourceID: "hot", Start: i * hourMS, End: (i + 1) * hourMS}
		if _, err := s.PublishWindow(ctx, uint64(i-1), p); err != nil {
			t.Fatal(err)
		}
		d, _ := PublicationDigest(c, p)
		emptyDigests = append(emptyDigests, d)
	}
	multi := hourPublication("1:0", "hot", 4, 3)
	recordPublication(t, s, multi)
	if _, err := s.PublishWindow(ctx, 3, multi); err != nil {
		t.Fatal(err)
	}
	multiDigest, _ := PublicationDigest(c, multi)

	// Compact the 3 empty windows into 1 empty span [1h, 4h) with zero packs.
	if _, err := s.CompactWindows(ctx, Compaction{
		Tenant: "1:0", SourceID: "hot", Start: 1 * hourMS, End: 4 * hourMS,
		ExpectedDigests: emptyDigests, Packs: nil,
	}); err != nil {
		t.Fatal(err)
	}

	// Compact the single 3-pack window [4h, 5h) into 1 pack.
	reduced := PackRef{
		DataKey: "tenants/1:0/attempts/reduced.pack", IndexKey: "tenants/1:0/attempts/reduced.json",
		DataSHA256: strings.Repeat("1", 64), IndexSHA256: strings.Repeat("2", 64),
		DataBytes: 120, IndexBytes: 20,
	}
	if err := s.RecordPendingObjects(ctx, "1:0", []PendingObject{{Key: reduced.DataKey, Bytes: 120}, {Key: reduced.IndexKey, Bytes: 20}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CompactWindows(ctx, Compaction{
		Tenant: "1:0", SourceID: "hot", Start: 4 * hourMS, End: 5 * hourMS,
		ExpectedDigests: []string{multiDigest}, Packs: []PackRef{reduced},
	}); err != nil {
		t.Fatal(err)
	}

	plan, err := s.Select(ctx, Selection{Tenant: "1:0", Start: 1 * hourMS, End: 5 * hourMS})
	if err != nil || len(plan.Windows) != 2 || len(plan.Windows[0].Packs) != 0 || len(plan.Windows[1].Packs) != 1 {
		t.Fatalf("unexpected plan after empty + single-window compaction: %+v %v", plan, err)
	}
}

func TestSQLiteUpgradeOfReleasedSchema3(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	old := filepath.Join(root, "old")
	createReleasedSQLite3(t, old, "released", hourContract())
	if s, err := OpenSQLite(ctx, old, "released"); err == nil || !strings.Contains(err.Error(), "catalog upgrade") {
		if s != nil {
			s.Close()
		}
		t.Fatalf("schema 3 opened without an upgrade: %v", err)
	}
	status, err := UpgradeSQLite(ctx, old, "released")
	if err != nil {
		t.Fatal(err)
	}
	if status.SchemaVersion != SQLiteSchemaVersion || status.Generation != 1 || status.Coverage[0].Start != hourMS || status.Coverage[0].End != 2*hourMS {
		t.Fatalf("upgraded status: %+v", status)
	}
	fresh, err := CreateSQLite(ctx, filepath.Join(root, "fresh"), "fresh", hourContract(), BlobLocator{Type: "s3", Bucket: "test"})
	if err != nil {
		t.Fatal(err)
	}
	fresh.Close()
	if got, want := sqliteShape(t, filepath.Join(old, SQLiteFile)), sqliteShape(t, filepath.Join(root, "fresh", SQLiteFile)); !reflect.DeepEqual(got, want) {
		t.Fatalf("upgraded schema differs from a fresh one:\nupgraded %v\nfresh    %v", got, want)
	}
}

func TestPostgresCompactWindowsAndSQLiteImport(t *testing.T) {
	ctx, dsn, _ := postgresTestDatabase(t)
	c := hourContract()
	c.Tenants = []string{"1:0"}
	c.Sources = []Source{{ID: "hot", Fingerprint: strings.Repeat("1", 64)}}
	p, err := CreatePostgres(ctx, dsn, "pg-compact", c, BlobLocator{Type: "s3", Bucket: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	var digests []string
	for i := int64(1); i <= 3; i++ {
		pub := hourPublication("1:0", "hot", i, 1)
		recordPublication(t, p, pub)
		if _, err := publishPostgresTest(ctx, p, uint64(i-1), pub); err != nil {
			t.Fatal(err)
		}
		d, _ := PublicationDigest(c, pub)
		digests = append(digests, d)
	}
	newRef := PackRef{
		DataKey: "tenants/1:0/attempts/pg-c1.pack", IndexKey: "tenants/1:0/attempts/pg-c1.json",
		DataSHA256: strings.Repeat("a", 64), IndexSHA256: strings.Repeat("b", 64),
		DataBytes: 300, IndexBytes: 30,
	}
	comp := Compaction{
		Tenant: "1:0", SourceID: "hot", Start: 1 * hourMS, End: 3 * hourMS,
		ExpectedDigests: digests[:2], Packs: []PackRef{newRef},
	}
	// Unfenced compaction is refused.
	if _, err := p.CompactWindows(ctx, comp); !errors.Is(err, ErrLeaseRequired) {
		t.Fatalf("expected ErrLeaseRequired, got %v", err)
	}
	if err := p.RecordPendingObjects(ctx, "1:0", []PendingObject{{Key: newRef.DataKey, Bytes: 300}, {Key: newRef.IndexKey, Bytes: 30}}); err != nil {
		t.Fatal(err)
	}
	lease, err := p.AcquireLease(ctx, "repository-test", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	stale := lease
	stale.Token++
	if _, err := p.Fenced(stale).(Compactor).CompactWindows(ctx, comp); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost for stale token, got %v", err)
	}
	fenced := p.Fenced(lease).(Compactor)
	if _, err := fenced.CompactWindows(ctx, comp); err != nil {
		t.Fatal(err)
	}
	plan, err := p.Select(ctx, Selection{Tenant: "1:0", Start: 2*hourMS + 100, End: 4 * hourMS})
	if err != nil || len(plan.Windows) != 2 || plan.Windows[0].Start != 1*hourMS || plan.Windows[0].End != 3*hourMS {
		t.Fatalf("pg compacted select: %+v %v", plan, err)
	}
	counts, err := p.UnpublishedObjects(ctx)
	if err != nil || counts.Retired != 4 || counts.Pending != 0 {
		t.Fatalf("pg ledger after compaction: %+v %v", counts, err)
	}

	// Verify SQLite-to-PostgreSQL migration preserves compacted multi-window spans.
	srcDir := filepath.Join(t.TempDir(), "sqlite-src")
	src, err := CreateSQLite(ctx, srcDir, "sqlite-src", c, BlobLocator{Type: "s3", Bucket: "test"})
	if err != nil {
		t.Fatal(err)
	}
	var sqDigests []string
	for i := int64(1); i <= 3; i++ {
		pub := hourPublication("1:0", "hot", i, 1)
		recordPublication(t, src, pub)
		if _, err := src.PublishWindow(ctx, uint64(i-1), pub); err != nil {
			t.Fatal(err)
		}
		d, _ := PublicationDigest(c, pub)
		sqDigests = append(sqDigests, d)
	}
	if err := src.RecordPendingObjects(ctx, "1:0", []PendingObject{{Key: newRef.DataKey, Bytes: 300}, {Key: newRef.IndexKey, Bytes: 30}}); err != nil {
		t.Fatal(err)
	}
	if _, err := src.CompactWindows(ctx, Compaction{
		Tenant: "1:0", SourceID: "hot", Start: 1 * hourMS, End: 3 * hourMS,
		ExpectedDigests: sqDigests[:2], Packs: []PackRef{newRef},
	}); err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	importCtx, importDSN, _ := postgresTestDatabase(t)
	created, err := ImportSQLiteToPostgres(importCtx, src, importDSN, "pg-imported")
	if err != nil {
		t.Fatalf("ImportSQLiteToPostgres compacted catalog: %v", err)
	}
	if err := created.Close(); err != nil {
		t.Fatal(err)
	}
	imported, err := OpenPostgres(importCtx, importDSN, "pg-imported")
	if err != nil {
		t.Fatal(err)
	}
	defer imported.Close()
	iPlan, err := imported.Select(importCtx, Selection{Tenant: "1:0", Start: 2*hourMS + 100, End: 4 * hourMS})
	if err != nil || len(iPlan.Windows) != 2 || iPlan.Windows[0].Start != 1*hourMS || iPlan.Windows[0].End != 3*hourMS {
		t.Fatalf("imported compacted select: %+v %v", iPlan, err)
	}
}

func TestPostgresCompactSettlesSupersededKeysAfterCommit(t *testing.T) {
	ctx, dsn, db := postgresTestDatabase(t)
	c := hourContract()
	c.Tenants = []string{"1:0"}
	c.Sources = []Source{{ID: "hot", Fingerprint: strings.Repeat("1", 64)}}
	p, err := CreatePostgres(ctx, dsn, "pg-compact-settle", c, BlobLocator{Type: "s3", Bucket: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	var digests []string
	for i := int64(1); i <= 2; i++ {
		pub := hourPublication("1:0", "hot", i, 1)
		recordPublication(t, p, pub)
		if _, err := publishPostgresTest(ctx, p, uint64(i-1), pub); err != nil {
			t.Fatal(err)
		}
		d, _ := PublicationDigest(c, pub)
		digests = append(digests, d)
	}
	newRef := PackRef{
		DataKey: "tenants/1:0/attempts/pg-settle.pack", IndexKey: "tenants/1:0/attempts/pg-settle.json",
		DataSHA256: strings.Repeat("a", 64), IndexSHA256: strings.Repeat("b", 64),
		DataBytes: 300, IndexBytes: 30,
	}
	if err := p.RecordPendingObjects(ctx, "1:0", []PendingObject{{Key: newRef.DataKey, Bytes: 300}, {Key: newRef.IndexKey, Bytes: 30}}); err != nil {
		t.Fatal(err)
	}
	lease, err := p.AcquireLease(ctx, "repository-test", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	fenced := p.Fenced(lease).(*fencedPostgres)
	comp := Compaction{
		Tenant: "1:0", SourceID: "hot", Start: 1 * hourMS, End: 3 * hourMS,
		ExpectedDigests: digests, Packs: []PackRef{newRef},
	}

	// Run compactWindowsTx directly (without post-commit settle) to verify
	// superseded keys commit with postgresUnsettledMS (ADR 0014).
	if _, settled, err := fenced.compactWindowsTx(ctx, comp, lease, checkCompactionMatch); err != nil || !settled {
		t.Fatalf("compactWindowsTx: settled=%v err=%v", settled, err)
	}
	var unsettled int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pending_objects WHERE state='retired' AND created_ms=$1`, postgresUnsettledMS).Scan(&unsettled); err != nil {
		t.Fatal(err)
	}
	if unsettled != 4 {
		t.Fatalf("unsettled retired keys after compactWindowsTx = %d, want 4", unsettled)
	}
	// ClaimUnpublishedObjects settles unsettled keys to now and does not claim them early.
	if claimed, err := p.ClaimUnpublishedObjects(ctx, time.Millisecond, 100); err != nil || len(claimed) != 0 {
		t.Fatalf("claimed unsettled compacted keys early: %v %v", claimed, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM pending_objects WHERE state='retired' AND created_ms=$1`, postgresUnsettledMS).Scan(&unsettled); err != nil {
		t.Fatal(err)
	}
	if unsettled != 0 {
		t.Fatalf("keys remained unsettled after ClaimUnpublishedObjects: %d", unsettled)
	}
}
