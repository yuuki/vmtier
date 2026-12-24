package cold

import (
	"strings"
	"testing"
	"time"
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
		if _, err := f.reader.Search(ctx, query()); err == nil {
			t.Fatalf("allowance %v accepted", invalid)
		}
	}
}
