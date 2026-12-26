package objectstore

import (
	"testing"
	"testing/synctest"
	"time"
)

// The budget admits the last of n more requests at the estimated time if nothing
// else delays it, and never before.
func TestEarliestRequestIsALowerBound(t *testing.T) {
	const property = "\n=== VERIFICATION FAILURE (budget) ===\nproperty: S-BUD-3 RefusedQueryCannotFinish\n"
	for _, c := range []struct {
		before int           // requests just before the estimate
		pause  time.Duration // between them and the estimate
		held   time.Duration // that each request keeps its permit
		exact  bool
	}{
		{0, 0, 0, true},
		{1, 0, 0, true},
		{1, 30 * time.Millisecond, 0, true},
		{3, time.Second, 0, true},
		{1, 0, 250 * time.Millisecond, false},
	} {
		synctest.Test(t, func(t *testing.T) {
			b := testBudget(t, 10, 1, 8)
			send := func() {
				release, err := b.acquire(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				time.Sleep(c.held)
				release()
			}
			for range c.before {
				send()
			}
			time.Sleep(c.pause)
			const requests = 5
			var want [requests]time.Time
			for i := range want {
				want[i] = b.earliest(i + 1)
			}
			for i, earliest := range want {
				release, err := b.acquire(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if now := time.Now(); now.Before(earliest) || c.exact && now.After(earliest) {
					t.Errorf("%s%+v: request %d at %v, estimated %v", property, c, i+1, now, earliest)
				}
				time.Sleep(c.held)
				release()
			}
		})
	}
	var none *requestBudget
	if !none.earliest(5).IsZero() || !testBudget(t, 10, 1, 8).earliest(0).IsZero() {
		t.Error("an estimate without a budget or a request")
	}
	if slow := testBudget(t, 1e-9, 1, 8); slow.earliest(1 << 30).Before(time.Now().Add(100 * 365 * 24 * time.Hour)) {
		t.Error("the estimate overflows")
	}
}
