package catalog

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// backfillStore is what the backfill tests need of a catalog backend.
type backfillStore interface {
	Repository
	ObjectLedger
	UnpublishedObjects(context.Context) (UnpublishedObjectCounts, error)
}

func backfillRef(name string) PackRef {
	return PackRef{
		DataKey: "tenants/1:0/attempts/" + name + ".pack", IndexKey: "tenants/1:0/attempts/" + name + ".json",
		DataSHA256: strings.Repeat("c", 64), IndexSHA256: strings.Repeat("d", 64),
		DataBytes: 700, IndexBytes: 70,
	}
}

func recordBackfillRef(t *testing.T, ledger ObjectLedger, ref PackRef) {
	t.Helper()
	if err := ledger.RecordPendingObjects(context.Background(), "1:0", []PendingObject{{Key: ref.DataKey, Bytes: ref.DataBytes}, {Key: ref.IndexKey, Bytes: ref.IndexBytes}}); err != nil {
		t.Fatal(err)
	}
}

// checkBackfillWindow runs the backend-independent checks. publish commits a
// publication, and write is the handle that may replace windows.
func checkBackfillWindow(t *testing.T, ctx context.Context, c Contract, s backfillStore, write Repository, publish func(uint64, Publication) (uint64, error)) {
	t.Helper()
	var digests []string
	for i := int64(1); i <= 3; i++ {
		p := hourPublication("1:0", "hot", i, 1)
		recordPublication(t, s, p)
		if _, err := publish(uint64(i-1), p); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
		d, err := PublicationDigest(c, p)
		if err != nil {
			t.Fatal(err)
		}
		digests = append(digests, d)
	}
	before, err := s.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	backfiller := write.(Backfiller)
	ref := backfillRef("backfill-1")
	b := Backfill{Tenant: "1:0", SourceID: "hot", Start: 2 * hourMS, End: 3 * hourMS, ExpectedDigest: digests[1], Packs: []PackRef{ref}}

	// The new keys must be recorded before the replacement.
	if _, err := backfiller.BackfillWindow(ctx, b); !errors.Is(err, ErrUnrecordedObject) {
		t.Fatalf("expected ErrUnrecordedObject, got %v", err)
	}
	recordBackfillRef(t, s, ref)

	// A backfill never empties a window.
	empty := b
	empty.Packs = nil
	if _, err := backfiller.BackfillWindow(ctx, empty); err == nil || !strings.Contains(err.Error(), "holds no packs") {
		t.Fatalf("expected a refusal of an empty replacement, got %v", err)
	}

	// A stale digest, and a range that is not one stored window, conflict.
	stale := b
	stale.ExpectedDigest = digests[0]
	if _, err := backfiller.BackfillWindow(ctx, stale); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for a stale digest, got %v", err)
	}
	wide := b
	wide.Start = 1 * hourMS
	if _, err := backfiller.BackfillWindow(ctx, wide); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for two stored windows, got %v", err)
	}

	gen, err := backfiller.BackfillWindow(ctx, b)
	if err != nil || gen != before.Generation+1 {
		t.Fatalf("backfill: gen=%d err=%v", gen, err)
	}
	// A replay after a lost reply is idempotent.
	if replayed, err := backfiller.BackfillWindow(ctx, b); err != nil || replayed != gen {
		t.Fatalf("replayed backfill: gen=%d err=%v", replayed, err)
	}
	// Another replacement planned against the replaced window conflicts.
	other := b
	other.Packs = []PackRef{backfillRef("backfill-other")}
	recordBackfillRef(t, s, other.Packs[0])
	if _, err := backfiller.BackfillWindow(ctx, other); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for a replaced window, got %v", err)
	}

	after, err := s.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.Generation != gen || after.RetiredWindows != before.RetiredWindows || len(after.Coverage) != 1 || after.Coverage[0] != before.Coverage[0] {
		t.Fatalf("backfill changed coverage: before %+v after %+v", before, after)
	}
	plan, err := s.Select(ctx, Selection{Tenant: "1:0", Start: 1 * hourMS, End: 4 * hourMS})
	if err != nil || len(plan.Windows) != 3 {
		t.Fatalf("plan after backfill: %+v %v", plan, err)
	}
	if w := plan.Windows[1]; w.Start != 2*hourMS || w.End != 3*hourMS || len(w.Packs) != 1 || w.Packs[0] != ref || w.Generation != gen {
		t.Fatalf("backfilled window: %+v", w)
	}
	if plan.Windows[0].Packs[0].DataKey != hourPublication("1:0", "hot", 1, 1).Packs[0].DataKey || plan.Windows[2].Packs[0].DataKey != hourPublication("1:0", "hot", 3, 1).Packs[0].DataKey {
		t.Fatalf("backfill changed another window: %+v", plan.Windows)
	}
	// The superseded pack and index are retired; the unused attempt stays pending.
	counts, err := s.UnpublishedObjects(ctx)
	if err != nil || counts.Retired != 2 || counts.Pending != 2 {
		t.Fatalf("ledger after backfill: %+v %v", counts, err)
	}
}

func TestSQLiteBackfillWindow(t *testing.T) {
	ctx := context.Background()
	c := hourContract()
	c.Tenants = []string{"1:0"}
	c.Sources = []Source{{ID: "hot", Fingerprint: strings.Repeat("1", 64)}}
	s := sqliteTestStore(t, c)
	now := time.UnixMilli(10 * hourMS)
	s.now = func() time.Time { return now }
	checkBackfillWindow(t, ctx, c, s, s, func(gen uint64, p Publication) (uint64, error) { return s.PublishWindow(ctx, gen, p) })

	// The superseded keys are protected like those of a compaction.
	if claimed, err := s.ClaimUnpublishedObjects(ctx, time.Hour, 100); err != nil || len(claimed) != 0 {
		t.Fatalf("claimed superseded keys early: %v %v", claimed, err)
	}
	// Totals follow the replacement: three windows, the new pack's sizes.
	capacity, err := s.Capacity(ctx)
	if err != nil || capacity.Windows != 3 || capacity.Packs != 3 {
		t.Fatalf("capacity after backfill: %+v %v", capacity, err)
	}
	// A backfilled window retires like any other.
	s.now = func() time.Time { return time.UnixMilli(12 * hourMS) }
	if retired, err := s.RetireWindows(ctx, 6*time.Hour, 10); err != nil || retired != 3 {
		t.Fatalf("retire after backfill: retired=%d err=%v", retired, err)
	}
}

func TestPostgresBackfillWindow(t *testing.T) {
	ctx, dsn, _ := postgresTestDatabase(t)
	c := hourContract()
	c.Tenants = []string{"1:0"}
	c.Sources = []Source{{ID: "hot", Fingerprint: strings.Repeat("1", 64)}}
	p, err := CreatePostgres(ctx, dsn, "pg-backfill", c, BlobLocator{Type: "s3", Bucket: "test"})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	// An unfenced replacement is refused.
	if _, err := p.BackfillWindow(ctx, Backfill{}); !errors.Is(err, ErrLeaseRequired) {
		t.Fatalf("expected ErrLeaseRequired, got %v", err)
	}
	lease, err := p.AcquireLease(ctx, "backfill-test", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	fenced := p.Fenced(lease)
	checkBackfillWindow(t, ctx, c, p, fenced, func(gen uint64, pub Publication) (uint64, error) { return fenced.PublishWindow(ctx, gen, pub) })

	// A lost lease fences the replacement inside its transaction.
	stale := lease
	stale.Token++
	ref := backfillRef("backfill-stale")
	recordBackfillRef(t, p, ref)
	d, _ := PublicationDigest(c, hourPublication("1:0", "hot", 1, 1))
	if _, err := p.Fenced(stale).(Backfiller).BackfillWindow(ctx, Backfill{Tenant: "1:0", SourceID: "hot", Start: 1 * hourMS, End: 2 * hourMS, ExpectedDigest: d, Packs: []PackRef{ref}}); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost, got %v", err)
	}
}
