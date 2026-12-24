package cold

import (
	"strings"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
)

func TestAllowanceDelaysTheRequiredEndOnly(t *testing.T) {
	r := &Reader{Age: 10 * time.Second, Window: 10 * time.Second}
	at := func(ms int64) time.Time { return time.UnixMilli(ms) }
	for _, now := range []int64{25_000, 29_999, 30_000, 39_999} {
		if r.RequiredEnd(at(now)) != r.EligibleEnd(at(now)) {
			t.Fatalf("without an allowance the ends differ at %d", now)
		}
	}
	r.Allowance = 25 * time.Second
	for _, tc := range []struct{ now, eligible, required int64 }{
		{29_999, 10_000, 0},
		{30_000, 20_000, 0},
		{54_999, 40_000, 10_000},
		{55_000, 40_000, 20_000},
	} {
		if eligible, required := r.EligibleEnd(at(tc.now)), r.RequiredEnd(at(tc.now)); eligible != tc.eligible || required != tc.required {
			t.Fatalf("at %d: eligible %d required %d, want %d and %d", tc.now, eligible, required, tc.eligible, tc.required)
		}
	}
}

// Until the allowance has passed, a query of a window that is eligible but not
// published succeeds without Cold blocks, because Hot answers for it. The same
// query without the allowance is an error.
func TestQueryDoesWithoutAnUnpublishedWindowDuringTheAllowance(t *testing.T) {
	f := unpublishedFixture(t, time.Millisecond)
	if _, err := f.reader.Search(ctx, query()); err == nil || !strings.Contains(err.Error(), "unarchived required interval") {
		t.Fatalf("query without an allowance: %v", err)
	}
	f.reader.Allowance = longAge
	if blocks, err := f.reader.Search(ctx, query()); err != nil || len(blocks) != 0 {
		t.Fatalf("query during the allowance: %d blocks, %v", len(blocks), err)
	}
	if _, err := f.reader.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []time.Duration{-time.Second, time.Microsecond} {
		f.reader.Allowance = invalid
		if _, err := f.reader.Search(ctx, query()); err == nil || !strings.Contains(err.Error(), "invalid Cold reader configuration") {
			t.Fatalf("allowance %v: %v", invalid, err)
		}
	}
}

// The window [0,100) is published and later ones are required. A query that
// reaches the first missing millisecond is an error. One that ends before it, or
// starts behind the required end, is not.
func TestQueryBoundaryAtTheCoverageEnd(t *testing.T) {
	f := fixtureWithAge(t, time.Millisecond)
	future := time.Now().Add(time.Hour).UnixMilli()
	for _, tc := range []struct {
		from, to int64
		complete bool
	}{{0, 99, true}, {0, 100, false}, {100, 100, false}, {99, future, false}, {future, future + 1, true}} {
		_, err := f.reader.Search(ctx, storage.NewSearchQuery(1, 2, tc.from, tc.to, nil, 100))
		if tc.complete && err != nil || !tc.complete && (err == nil || !strings.Contains(err.Error(), "unarchived required interval")) {
			t.Fatalf("query [%d,%d]: %v", tc.from, tc.to, err)
		}
	}
}
