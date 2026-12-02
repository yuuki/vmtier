package catalog

import (
	"context"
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
