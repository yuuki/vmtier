package objectstore

import (
	"context"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

const (
	permitFailure = "\n=== VERIFICATION FAILURE (order) ===\nproperty: S-BUD-1 BudgetCountsPermits\n"
	orderFailure  = "\n=== VERIFICATION FAILURE (order) ===\nproperty: S-BUD-2 BudgetOrderAndPacing\n"
	waitFailure   = "\n=== VERIFICATION FAILURE (order) ===\nproperty: S-BUD-4 BudgetWaitIsBounded\n"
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
		synctest.Wait()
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
			if s := b.snapshot(); s.InFlightRequests != 0 {
				t.Fatalf("%sseed %d: permits are lost: %+v", permitFailure, seed, s)
			} else if active.Load() != 0 || s.QueuedRequests != 0 || len(b.queue) != 0 {
				t.Fatalf("%sseed %d: %d requests never ended: %+v", waitFailure, seed, active.Load(), s)
			}

		})
	}
}

// lockedBudget queues requests while the caller holds the lock of the budget, so that a
// test decides what happens between two critical sections. It returns the budget with the
// lock held, two requests of query a, which has sent more, and one of query b.
func lockedBudget(t *testing.T, permits int) (b *requestBudget, cancel map[string]context.CancelFunc, order func() string) {
	t.Helper()
	b = testBudget(t, 10, permits, 64)
	first, err := b.acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	first()
	queries := map[byte]context.Context{'a': WithQuery(t.Context()), 'b': WithQuery(t.Context())}
	queries['a'].Value(queryKey{}).(*queryRequests).sent.Store(100)
	cancel = map[string]context.CancelFunc{}
	var mu sync.Mutex
	var admitted []string
	for _, name := range []string{"a1", "a2", "b1"} {
		ctx, stop := context.WithCancel(queries[name[0]])
		cancel[name] = stop
		ctx, _ = ShareRequests(ctx)
		go func() {
			release, err := b.acquire(ctx)
			if err != nil {
				return
			}
			mu.Lock()
			admitted = append(admitted, name)
			mu.Unlock()
			release()
		}()
		synctest.Wait()
	}
	b.mu.Lock()
	return b, cancel, func() string {
		mu.Lock()
		defer mu.Unlock()
		return strings.Join(admitted, " ")
	}
}

// expireInterval makes the next admission due for a caller that holds the lock.
func expireInterval(b *requestBudget) { b.next = time.Now() }

func checkNothingHeld(t *testing.T, b *requestBudget) {
	t.Helper()
	if s := b.snapshot(); s.InFlightRequests != 0 || s.QueuedRequests != 0 || len(b.queue) != 0 {
		t.Errorf("%sleft in the budget: %+v, %d queued", permitFailure, s, len(b.queue))
	}
}

// The context of a request ends just after the oldest one admitted it: the permit must
// come back.
func TestBudgetCancelAfterAdmissionKeepsPermit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, cancel, _ := lockedBudget(t, 1)
		// Every request has left its select and waits for the lock, so that it finds
		// both the admission and the end of its context.
		b.notifyLocked()
		expireInterval(b)
		b.admitDueLocked(b.queue[0])
		cancel["b1"]()
		b.mu.Unlock()
		time.Sleep(time.Minute)
		synctest.Wait()
		checkNothingHeld(t, b)
		for _, stop := range cancel {
			stop()
		}
	})
}

// The context of a request ended, but it did not leave the queue yet.
func TestBudgetSkipsCanceledRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b, cancel, order := lockedBudget(t, 1)
		expireInterval(b)
		cancel["b1"]()
		b.admitDueLocked(b.queue[0])
		b.mu.Unlock()
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := order(); got != "a1 a2" || b.snapshot().Attempts != 3 {
			t.Errorf("%sadmitted %q, %d attempts, want a1 a2 and 3", orderFailure, got, b.snapshot().Attempts)
		}
		checkNothingHeld(t, b)
		cancel["a1"]()
		cancel["a2"]()
	})
}

// Another request passes the oldest one while a second permit is free: the oldest one
// must go one interval later, and not when a permit is released.
func TestBudgetOldestWaitsForTimerAfterPass(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testBudget(t, 10, 2, 8)
		first, err := b.acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		first()
		start := time.Now()
		long, short := WithQuery(t.Context()), WithQuery(t.Context())
		long.Value(queryKey{}).(*queryRequests).sent.Store(9)
		waited := make(chan time.Duration, 1)
		for _, query := range []context.Context{long, short} {
			ctx, _ := ShareRequests(query)
			go func() {
				release, err := b.acquire(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				if query == long {
					waited <- time.Since(start)
				} else {
					time.Sleep(10 * time.Second)
				}
				release()
			}()
			synctest.Wait()
		}
		if got := <-waited; got != 200*time.Millisecond {
			t.Errorf("%sthe oldest request waited %v beside a free permit, want 200ms", orderFailure, got)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
	})
}

// The passes of an oldest request that is canceled do not count for the next one.
func TestBudgetPassesEndWithCanceledRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := testBudget(t, 10, 1, 64)
		hold, err := b.acquire(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		long, short := WithQuery(t.Context()), WithQuery(t.Context())
		long.Value(queryKey{}).(*queryRequests).sent.Store(100)
		var order []string
		start := func(name string, query context.Context) context.CancelFunc {
			ctx, cancel := context.WithCancel(query)
			ctx, _ = ShareRequests(ctx)
			go func() {
				if release, err := b.acquire(ctx); err == nil {
					order = append(order, name)
					release()
				}
			}()
			synctest.Wait()
			return cancel
		}
		oldest := start("a1", long)
		for _, name := range []string{"b1", "b2", "b3"} {
			defer start(name, short)()
		}
		hold()
		time.Sleep(350 * time.Millisecond) // b1, b2 and b3 pass a1, whose turn is at 400 ms.
		oldest()
		synctest.Wait()
		defer start("a2", long)()
		defer start("b4", short)()
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := strings.Join(order, " "); got != "b1 b2 b3 b4 a2" {
			t.Errorf("%sadmitted %s, want b1 b2 b3 b4 a2", orderFailure, got)
		}
	})
}

// A read that two queries wait for counts for both.
func TestBudgetCountsSharedReadForEveryQuery(t *testing.T) {
	got := budgetOrder(t, "a1 c1 c2 b1 b2", map[string]int64{"a": 9, "b": 3, "c": 2}, func(owners map[string]*RequestOwners, queries map[string]context.Context) {
		owners["c1"].Join(queries["b"])
	})
	// c1 leaves both queries with 3 and 4: b counts 4 now, and c 3.
	if want := "c1 c2 b1 a1 b2"; got != want {
		t.Errorf("%sadmitted %s, want %s", orderFailure, got, want)
	}
	got = budgetOrder(t, "a1 b1 c1", map[string]int64{"a": 9, "b": 1, "c": 2}, func(owners map[string]*RequestOwners, queries map[string]context.Context) {
		owners["a1"].Join(queries["b"])
		owners["a1"].Join(queries["c"])
	})
	// a1 has the place of b. Then b and c have sent 2 and 3 requests.
	if want := "a1 b1 c1"; got != want {
		t.Errorf("%sadmitted %s, want %s", orderFailure, got, want)
	}
}

// Queries join a read while the budget admits its requests.
func TestRequestOwnersJoinDuringAdmission(t *testing.T) {
	ctx, owners := ShareRequests(WithQuery(t.Context()))
	b := testBudget(t, 1000000, 4, 8)
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 200 {
			release, err := b.acquire(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			release()
		}
	})
	for range 200 {
		owners.Join(WithQuery(t.Context()))
	}
	wg.Wait()
}

// referenceBudget is the rule of ADR 0042 without the queue, the goroutines and the
// counters of the budget.
type referenceBudget struct {
	next    time.Time
	waiting []*referenceRequest
	sent    []int
}

type referenceRequest struct {
	id      int
	queries map[int]bool
	passed  int
}

func (b *referenceBudget) fewest(r *referenceRequest) int {
	least := 1 << 30
	for q := range r.queries {
		least = min(least, b.sent[q])
	}
	return least
}

func (b *referenceBudget) admit(i int, interval time.Duration) int {
	r := b.waiting[i]
	b.waiting = slices.Delete(b.waiting, i, i+1)
	for q := range r.queries {
		b.sent[q]++
	}
	b.next = time.Now().Add(interval)
	return r.id
}

// due returns the request that is admitted now, or -1.
func (b *referenceBudget) due(interval time.Duration) int {
	if len(b.waiting) == 0 || time.Now().Before(b.next) {
		return -1
	}
	oldest := b.waiting[0]
	if len(oldest.queries) == 0 || oldest.passed == 3 {
		return b.admit(0, interval)
	}
	best := slices.MinFunc(b.waiting, func(x, y *referenceRequest) int { // the first of equal ones
		return b.fewest(x) - b.fewest(y)
	})
	if best != oldest {
		oldest.passed++
	}
	return b.admit(slices.Index(b.waiting, best), interval)
}

// Random arrivals, joins and cancellations, one at a time: the budget admits what the
// rule says, when it says so.
func TestBudgetFollowsTheRule(t *testing.T) {
	const interval = 10 * time.Millisecond
	var passes, canceled int
	for seed := range uint64(300) {
		synctest.Test(t, func(t *testing.T) {
			rng := rand.New(rand.NewPCG(seed, 42))
			b := testBudget(t, 100, 64, 64)
			ref := &referenceBudget{sent: make([]int, 1+rng.IntN(4))}
			queries := make([]context.Context, len(ref.sent))
			for i := range queries {
				queries[i] = WithQuery(t.Context())
				ref.sent[i] = rng.IntN(12)
				queries[i].Value(queryKey{}).(*queryRequests).sent.Store(int64(ref.sent[i]))
			}
			admitted := make(chan int, 1024)
			owners, cancels := map[int]*RequestOwners{}, map[int]context.CancelFunc{}
			check := func(want int, event string) {
				synctest.Wait()
				got := -1
				select {
				case got = <-admitted:
				default:
				}
				if got != want || len(admitted) != 0 {
					t.Fatalf("%sseed %d, %s: admitted %d, want %d", orderFailure, seed, event, got, want)
				}
			}
			for id := range 400 {
				time.Sleep(time.Millisecond)
				oldest := -1
				if len(ref.waiting) > 0 {
					oldest = ref.waiting[0].id
				}
				want := ref.due(interval)
				if want >= 0 && want != oldest {
					passes++
				}
				check(want, "pacing")
				switch n := rng.IntN(12); {
				case n < 2 && len(ref.waiting) < 60: // more than the rate admits
					request := &referenceRequest{id: id, queries: map[int]bool{}}
					query := t.Context()
					if q := rng.IntN(len(queries) + 1); q < len(queries) {
						query, request.queries[q] = queries[q], true
					}
					ctx, cancel := context.WithCancel(query)
					ctx, owners[id] = ShareRequests(ctx)
					cancels[id] = cancel
					go func() {
						if release, err := b.acquire(ctx); err == nil {
							admitted <- id
							release()
						}
					}()
					ref.waiting = append(ref.waiting, request)
					want := -1
					if len(ref.waiting) == 1 {
						want = ref.due(interval)
					}
					check(want, "arrival")
				case n == 2 && len(ref.waiting) > 0:
					request, q := ref.waiting[rng.IntN(len(ref.waiting))], rng.IntN(len(queries))
					owners[request.id].Join(queries[q])
					if len(request.queries) > 0 {
						request.queries[q] = true
					}
					check(-1, "join")
				case n == 3 && len(ref.waiting) > 0:
					i := rng.IntN(len(ref.waiting))
					cancels[ref.waiting[i].id]()
					ref.waiting = slices.Delete(ref.waiting, i, i+1)
					canceled++
					check(-1, "cancellation")
				}
			}
			for _, cancel := range cancels {
				cancel()
			}
			synctest.Wait()
			checkNothingHeld(t, b)
		})
	}
	if passes < 1000 || canceled < 1000 {
		t.Errorf("only %d passes and %d cancellations", passes, canceled)
	}
}
