package catalog

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/objectstore"
)

// TestRetirementTraceCatalogClockJump replays the counterexample that
// specs/coldread.qnt finds for property PlanObjectsReadable in check
// coldread_clock_jump. ADR 0007 relies on retired keys waiting
// MinRetiredObjectAge on the catalog's clock while a query reads for at most
// the gateway's request cap on its own monotonic clock. When the catalog's
// clock steps ahead (an NTP step on the catalog host, or a gateway host that
// was suspended while the catalog kept time), a plan selected moments ago, in
// gateway time, references keys that garbage collection may already claim and
// delete. The query then fails on the missing object: an error, never an
// empty result. The test pins this behavior and its precondition; it does not
// assert that the query succeeds.
func TestRetirementTraceCatalogClockJump(t *testing.T) {
	for name, fixture := range map[string]func(*testing.T, Contract) ledgerFixture{"sqlite": sqliteLedgerFixtureFor, "postgres": postgresLedgerFixtureFor} {
		t.Run(name, func(t *testing.T) { testRetirementTraceCatalogClockJump(t, fixture(t, hourContract())) })
	}
}

func testRetirementTraceCatalogClockJump(t *testing.T, f ledgerFixture) {
	ctx := context.Background()
	blobs, err := objectstore.NewLocal(t.TempDir(), objectstore.DefaultMaxObjectBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer blobs.Close()
	// States 1-3: a window is uploaded and published.
	p := hourPublication("1:2", "a", 1, 1)
	for _, key := range publicationKeys(p) {
		if err := blobs.Put(ctx, key, []byte(key)); err != nil {
			t.Fatal(err)
		}
	}
	recordPublication(t, f.repo, p)
	if _, err := f.publish(0, p); err != nil {
		t.Fatal(err)
	}
	// States 4-5: a query begins and selects its plan.
	plan, err := f.repo.Select(ctx, Selection{Tenant: "1:2", Start: 0, End: 2 * hourMS})
	if err != nil || len(plan.Windows) != 1 || len(plan.Windows[0].Packs) != 1 {
		t.Fatalf("plan: %+v %v", plan, err)
	}
	planned := plan.Windows[0].Packs[0]
	// State 6: Cold retention retires the window the plan holds.
	if n, err := f.repo.RetireWindows(ctx, retentionEnding(f.now(), 2), 10); err != nil || n != 1 {
		t.Fatalf("retire: %d %v", n, err)
	}
	// Without a clock jump, no collector can claim the keys yet, whatever age
	// it asks for: the query has its whole request cap left.
	if keys, err := f.repo.ClaimUnpublishedObjects(ctx, time.Millisecond, 10); err != nil || len(keys) != 0 {
		t.Fatalf("retired keys claimed before MinRetiredObjectAge: %v %v", keys, err)
	}
	// States 7-9: the catalog's clock steps ahead; no gateway time passes.
	f.age(MinRetiredObjectAge)
	// State 10: the keys of the plan are claimed.
	keys, err := f.repo.ClaimUnpublishedObjects(ctx, MinRetiredObjectAge, 10)
	sort.Strings(keys)
	if err != nil || !reflect.DeepEqual(keys, publicationKeys(p)) {
		t.Fatalf("claim after the clock jump: %v %v", keys, err)
	}
	// State 11: the collector deletes their objects.
	for _, key := range keys {
		if err := blobs.Delete(ctx, key); err != nil {
			t.Fatal(err)
		}
	}
	// The query, still within its request cap, reads its plan: the read fails.
	if _, err := blobs.Get(ctx, planned.IndexKey); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("read of a deleted plan object: %v", err)
	}
	if _, err := blobs.GetRange(ctx, planned.DataKey, 0, 1); !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("range read of a deleted plan object: %v", err)
	}
}

// pendingRecordTime reads the ledger record time of key.
func pendingRecordTime(t *testing.T, f ledgerFixture, key string) int64 {
	t.Helper()
	query := `SELECT created_ms FROM pending_objects WHERE object_key=?`
	if p, ok := f.repo.(*Postgres); ok {
		query = `SELECT created_ms FROM ` + p.table("pending_objects") + ` WHERE object_key=$1`
	}
	var created int64
	if err := f.queryRow(query, key).Scan(&created); err != nil {
		t.Fatal(err)
	}
	return created
}

// specs/coldread.qnt, check coldread_record_before_commit: a retired key whose
// age starts inside the retirement transaction can be claimed as soon as a
// slow commit makes it visible, while queries that selected its window before
// the commit still read it. When RetireWindows returns, the age of every key
// it retired starts at a time after its commit.
func TestRetiredKeysAgeFromAfterTheCommit(t *testing.T) {
	for name, fixture := range map[string]func(*testing.T, Contract) ledgerFixture{"sqlite": sqliteLedgerFixtureFor, "postgres": postgresLedgerFixtureFor} {
		t.Run(name, func(t *testing.T) {
			f := fixture(t, hourContract())
			p := hourPublication("1:2", "a", 1, 1)
			recordPublication(t, f.repo, p)
			if _, err := f.publish(0, p); err != nil {
				t.Fatal(err)
			}
			before := f.now()
			if n, err := f.repo.RetireWindows(context.Background(), retentionEnding(f.now(), 2), 10); err != nil || n != 1 {
				t.Fatalf("retire: %d %v", n, err)
			}
			after := f.now()
			for _, key := range publicationKeys(p) {
				if got := pendingRecordTime(t, f, key); got < before || got > after {
					t.Fatalf("retired key %s ages from %d, outside the retirement [%d,%d]", key, got, before, after)
				}
			}
		})
	}
}

// The PostgreSQL retirement transaction writes unsettled keys; a retirement
// whose settle step never ran (its process failed after the commit) leaves
// them unclaimable until a claim settles them, and their minimum age then
// counts from that claim.
func TestPostgresRetirementSettlesKeysAfterItsCommit(t *testing.T) {
	ctx, _, db, s := postgresTestStore(t, hourContract())
	p := hourPublication("1:2", "a", 1, 1)
	recordPublication(t, s, p)
	if _, err := publishPostgresTest(ctx, s, 0, p); err != nil {
		t.Fatal(err)
	}
	ledger := s.table("pending_objects")
	// Inside the transaction, before its commit, the keys are unsettled.
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	var id int64
	if err := tx.QueryRowContext(ctx, `SELECT id FROM `+s.table("windows")).Scan(&id); err != nil {
		t.Fatal(err)
	}
	incarnation, err := s.incarnation(ctx, tx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.retireWindow(ctx, tx, id, incarnation); err != nil {
		t.Fatal(err)
	}
	var unsettled int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM `+ledger+` WHERE state=$1 AND created_ms=$2`, retiredState, postgresUnsettledMS).Scan(&unsettled); err != nil || unsettled != 2 {
		t.Fatalf("keys written by the retirement transaction: %d unsettled, %v", unsettled, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	// A committed retirement whose settle step did not run.
	if n, err := s.RetireWindows(ctx, retentionEnding(postgresClock(ctx, t, db), 2), 10); err != nil || n != 1 {
		t.Fatalf("retire: %d %v", n, err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE `+ledger+` SET created_ms=$1 WHERE state=$2`, postgresUnsettledMS, retiredState); err != nil {
		t.Fatal(err)
	}
	if keys, err := s.ClaimUnpublishedObjects(ctx, time.Millisecond, 10); err != nil || len(keys) != 0 {
		t.Fatalf("unsettled retired keys claimed: %v %v", keys, err)
	}
	now := postgresClock(ctx, t, db)
	for _, key := range publicationKeys(p) {
		var created int64
		if err := db.QueryRowContext(ctx, `SELECT created_ms FROM `+ledger+` WHERE object_key=$1`, key).Scan(&created); err != nil {
			t.Fatal(err)
		}
		if created > now || created < now-time.Minute.Milliseconds() {
			t.Fatalf("claim did not settle %s: %d, database clock %d", key, created, now)
		}
	}
	if _, err := db.ExecContext(ctx, `UPDATE `+ledger+` SET created_ms=created_ms-$1`, MinRetiredObjectAge.Milliseconds()); err != nil {
		t.Fatal(err)
	}
	keys, err := s.ClaimUnpublishedObjects(ctx, time.Millisecond, 10)
	sort.Strings(keys)
	if err != nil || !reflect.DeepEqual(keys, publicationKeys(p)) {
		t.Fatalf("settled keys not claimed after their minimum age: %v %v", keys, err)
	}
}

func postgresClock(ctx context.Context, t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var now int64
	if err := db.QueryRowContext(ctx, `SELECT `+postgresNowMS).Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}
