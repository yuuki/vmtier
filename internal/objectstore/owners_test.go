package objectstore

import (
	"context"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

const (
	orderFailure = "\n=== VERIFICATION FAILURE (order) ===\nproperty: S-BUD-2 BudgetOrderAndPacing\n"
	waitFailure  = "\n=== VERIFICATION FAILURE (order) ===\nproperty: S-BUD-4 BudgetWaitIsBounded\n"
)

// budgetOrder queues one request for each name while the budget holds everything back,
// and returns the names in the order of their admission. The first letter of a name is
// its query; "-" is a request without a query. sent is what the queries sent before.
func budgetOrder(t *testing.T, names string, sent map[string]int64, prepare func(map[string]*RequestOwners, map[string]context.Context)) string {
	t.Helper()
	var order []string
	synctest.Test(t, func(t *testing.T) {
		b := testBudget(t, 10, 1, 64)
		hold, err := b.acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		queries, owners := map[string]context.Context{}, map[string]*RequestOwners{}
		for _, name := range strings.Fields(names) {
			q := name[:1]
			ctx := t.Context()
			if q != "-" {
				if queries[q] == nil {
					queries[q] = WithQuery(t.Context())
					queries[q].Value(queryKey{}).(*queryRequests).sent.Store(sent[q])
				}
				ctx, owners[name] = ShareRequests(queries[q])
			}
			go func() {
				release, err := b.acquire(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				order = append(order, name)
				release()
			}()
			synctest.Wait()
		}
		if prepare != nil {
			prepare(owners, queries)
		}
		hold()
		time.Sleep(time.Minute)
		if s := b.snapshot(); s.QueuedRequests != 0 || s.InFlightRequests != 0 {
			t.Errorf("budget at the end: %+v", s)
		}
	})
	return strings.Join(order, " ")
}

func TestBudgetAdmitsQueryWithFewestRequestsFirst(t *testing.T) {
	for _, c := range []struct {
		names, want string
		sent        map[string]int64
	}{
		// One query, and queries that are equal, keep the order of arrival.
		{"a1 a2 a3 a4 a5", "a1 a2 a3 a4 a5", nil},
		{"a1 b1 a2 b2", "a1 b1 a2 b2", nil},
		// A short query goes before the reads ahead of a long one.
		{"a1 a2 a3 b1 b2", "b1 b2 a1 a2 a3", map[string]int64{"a": 9}},
		// It loses its precedence when it has sent as many.
		{"a1 a2 b1 b2 b3", "b1 b2 a1 b3 a2", map[string]int64{"a": 2}},
	} {
		if got := budgetOrder(t, c.names, c.sent, nil); got != c.want {
			t.Errorf("%s%s after %v: admitted %s, want %s", orderFailure, c.names, c.sent, got, c.want)
		}
	}
}

func TestBudgetPassesOldestRequestThreeTimes(t *testing.T) {
	got := budgetOrder(t, "a1 a2 b1 b2 b3 b4 b5 b6 b7 b8", map[string]int64{"a": 100}, nil)
	if want := "b1 b2 b3 a1 b4 b5 b6 a2 b7 b8"; got != want {
		t.Errorf("%sadmitted %s, want %s", waitFailure, got, want)
	}
}

// A request of the archiver neither waits for queries that arrived later once it is the
// oldest, nor passes a query that arrived before it.
func TestBudgetKeepsTurnOfRequestWithoutQuery(t *testing.T) {
	for names, want := range map[string]string{
		"-1 -2 a1 b1": "-1 -2 b1 a1",
		"a1 -1 b1 b2": "b1 b2 a1 -1",
		"b1 -1 b2":    "b1 -1 b2",
	} {
		if got := budgetOrder(t, names, map[string]int64{"a": 9}, nil); got != want {
			t.Errorf("%s%s: admitted %s, want %s", orderFailure, names, got, want)
		}
	}
}

// A read ahead of a long query gets the place of a short query that begins to need it,
// also while it is in the queue.
func TestBudgetCountsQueryThatJoins(t *testing.T) {
	got := budgetOrder(t, "a1 a2 a3 b1", map[string]int64{"a": 9, "b": 1}, func(owners map[string]*RequestOwners, queries map[string]context.Context) {
		owners["a3"].Join(queries["b"])
		owners["a3"].Join(queries["b"])
	})
	if want := "a3 b1 a1 a2"; got != want {
		t.Errorf("%sadmitted %s, want %s", orderFailure, got, want)
	}
}

func TestRequestOwnersWithoutQuery(t *testing.T) {
	ctx, owners := ShareRequests(t.Context())
	if owners != nil || ctx != t.Context() {
		t.Fatal("a read without a query has owners")
	}
	owners.Join(WithQuery(t.Context())) // The caller need not know.
	_, owners = ShareRequests(WithQuery(t.Context()))
	owners.Join(t.Context())
	if len(owners.queries) != 1 {
		t.Fatal("a caller without a query became an owner")
	}
}

// Random requests of several queries, with cancellations: every one that is not
// canceled is admitted, in time, and never more than the bound of others before it.
func TestBudgetWaitIsBounded(t *testing.T) {
	for seed := range uint64(200) {
		synctest.Test(t, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 179))
			b := testBudget(t, 100, 1+rng.IntN(3), 64)
			queries := make([]context.Context, 1+rng.IntN(4))
			for i := range queries {
				queries[i] = WithQuery(t.Context())
			}
			var active atomic.Int64
			for range 60 {
				query := t.Context()
				if i := rng.IntN(len(queries) + 1); i < len(queries) {
					query = queries[i]
				}
				ctx, owners := ShareRequests(query)
				ctx, cancel := context.WithCancel(ctx)
				ahead := b.snapshot().QueuedRequests
				limit := ahead*(maxPasses+1) + maxPasses
				hold, giveUp := time.Duration(rng.IntN(30))*time.Millisecond, rng.IntN(5) == 0
				before := b.snapshot().Attempts
				active.Add(1)
				go func() {
					defer cancel()
					defer active.Add(-1)
					release, err := b.acquire(ctx)
					if err != nil {
						if ctx.Err() == nil {
							t.Errorf("seed %d: %v", seed, err)
						}
						return
					}
					if passed := int(b.snapshot().Attempts - before - 1); passed > limit {
						t.Errorf("%sseed %d: %d others before a request that found %d", waitFailure, seed, passed, ahead)
					}
					time.Sleep(hold)
					release()
				}()
				synctest.Wait()
				if giveUp {
					time.AfterFunc(time.Duration(rng.IntN(20))*time.Millisecond, cancel)
				}
				if rng.IntN(4) == 0 {
					owners.Join(queries[rng.IntN(len(queries))])
				}
				time.Sleep(time.Duration(rng.IntN(12)) * time.Millisecond)
				synctest.Wait()
			}
			time.Sleep(time.Minute)
			synctest.Wait()
			if s := b.snapshot(); active.Load() != 0 || s.QueuedRequests != 0 || s.InFlightRequests != 0 || len(b.queue) != 0 {
				t.Fatalf("%sseed %d: %d requests never ended: %+v", waitFailure, seed, active.Load(), s)
			}
		})
	}
}

// The context can end while the oldest waiter admits the request. The permit must not be
// lost then.
func TestBudgetAdmissionOfCanceledRequestKeepsPermit(t *testing.T) {
	for range 200 {
		b := testBudget(t, 100000, 1, 8)
		hold, err := b.acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{}, 4)
		for i := range 4 {
			c := t.Context()
			if i%2 == 1 {
				c = ctx
			}
			c, _ = ShareRequests(WithQuery(c))
			go func() {
				if release, err := b.acquire(c); err == nil {
					release()
				}
				done <- struct{}{}
			}()
		}
		waitBudgetQueue(t, b, 4)
		go cancel()
		hold()
		for range 4 {
			<-done
		}
		if s := b.snapshot(); s.InFlightRequests != 0 || s.QueuedRequests != 0 {
			t.Fatalf("leaked: %+v", s)
		}
	}
}
