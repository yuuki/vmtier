package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"sync"
	"time"
)

var ErrRequestQueueFull = errors.New("S3 request queue is full")

// BudgetSnapshot counts HTTP attempts, including SDK retries, rather than logical
// BlobStore calls. Waiting and cancellation are accounted for before transmission.
type BudgetSnapshot struct {
	Attempts         uint64 `json:"attempts"`
	WaitedRequests   uint64 `json:"waited_requests"`
	WaitNanoseconds  uint64 `json:"wait_nanoseconds"`
	RejectedRequests uint64 `json:"rejected_requests"`
	CanceledRequests uint64 `json:"canceled_requests"`
	InFlightRequests int    `json:"in_flight_requests"`
	QueuedRequests   int    `json:"queued_requests"`
}

// requestBudget paces one shared S3 client's requests without accumulating burst
// credit. Waiters form a bounded queue. The oldest one waits for the pacing and then
// admits the one whose turn it is, so only it needs a timer; releases and
// cancellations wake the queue without a permanent background goroutine.
type requestBudget struct {
	mu          sync.Mutex
	interval    time.Duration
	maxInFlight int
	maxQueued   int
	next        time.Time
	queue       []*budgetWaiter // in the order of arrival
	changed     chan struct{}
	stats       BudgetSnapshot
}

// maxPasses is how many others the budget can admit before the oldest waiter.
// It bounds the wait of a query with many requests: a request that finds k others in
// the queue goes after at most 4k + 3 others.
const maxPasses = 3

type budgetWaiter struct {
	queuedAt time.Time
	owners   *RequestOwners // nil for a request without a query
	canceled <-chan struct{}
	passed   int // how many others were admitted while this was the oldest waiter
	// admitted gets the release when the oldest waiter admits this one.
	admitted chan func()
}

// ended reports whether the context of the request has ended.
func (w *budgetWaiter) ended() bool {
	select {
	case <-w.canceled:
		return true
	default:
		return false
	}
}

func newRequestBudget(rate float64, concurrent, queued int) (*requestBudget, error) {
	if rate == 0 && concurrent == 0 && queued == 0 {
		return nil, nil
	}
	if math.IsNaN(rate) || math.IsInf(rate, 0) || rate <= 0 || rate > 1000000 || concurrent < 1 || concurrent > 10000 || queued < 1 || queued > 100000 {
		return nil, fmt.Errorf("S3 budget requires a finite positive rate <= 1000000, concurrency in [1,10000], and queue in [1,100000]")
	}
	spacing := math.Ceil(float64(time.Second) / rate)
	if spacing >= float64(math.MaxInt64) {
		return nil, errors.New("S3 request rate is too small")
	}
	return &requestBudget{interval: time.Duration(spacing), maxInFlight: concurrent, maxQueued: queued, changed: make(chan struct{})}, nil
}

func (b *requestBudget) snapshot() BudgetSnapshot {
	if b == nil {
		return BudgetSnapshot{}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stats
}

// RequestBudget is a store whose requests share a budget.
type RequestBudget interface {
	// MaxConcurrentRequests is the most requests in flight, or 0 without a budget.
	MaxConcurrentRequests() int
	// MaxQueuedRequests is the most requests that wait for the budget, or 0 without one.
	MaxQueuedRequests() int
	// EarliestRequest is a lower bound of the time when the budget admits the last
	// of n more requests, or the zero time without a budget.
	EarliestRequest(n int) time.Time
}

// earliest returns the time before which the budget cannot admit the last of n more
// attempts. Attempts of others, retries and requests in flight only delay it.
func (b *requestBudget) earliest(n int) time.Time {
	if b == nil || n <= 0 {
		return time.Time{}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	first := time.Now()
	if first.Before(b.next) {
		first = b.next
	}
	if int64(n-1) > math.MaxInt64/int64(b.interval) {
		return first.Add(math.MaxInt64)
	}
	return first.Add(time.Duration(n-1) * b.interval)
}

func (b *requestBudget) notifyLocked() {
	close(b.changed)
	b.changed = make(chan struct{})
}

func (b *requestBudget) admitLocked(now time.Time, owners *RequestOwners) func() {
	owners.count()
	b.stats.Attempts++
	b.stats.InFlightRequests++
	b.next = now.Add(b.interval)
	var once sync.Once
	return func() {
		once.Do(func() {
			b.mu.Lock()
			b.stats.InFlightRequests--
			b.notifyLocked()
			b.mu.Unlock()
		})
	}
}

func (b *requestBudget) acquire(ctx context.Context) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	owners, _ := ctx.Value(ownersKey{}).(*RequestOwners)
	b.mu.Lock()
	now := time.Now()
	if len(b.queue) == 0 && b.stats.InFlightRequests < b.maxInFlight && !now.Before(b.next) {
		release := b.admitLocked(now, owners)
		b.mu.Unlock()
		return release, nil
	}
	if len(b.queue) >= b.maxQueued {
		b.stats.RejectedRequests++
		b.mu.Unlock()
		return nil, ErrRequestQueueFull
	}
	waiter := &budgetWaiter{queuedAt: now, owners: owners, canceled: ctx.Done(), admitted: make(chan func(), 1)}
	b.queue = append(b.queue, waiter)
	b.stats.WaitedRequests++
	b.stats.QueuedRequests++
	for {
		select {
		case release := <-waiter.admitted:
			// It holds a permit, also if the context has ended.
			b.mu.Unlock()
			return release, nil
		default:
		}
		if err := ctx.Err(); err != nil {
			b.cancelWaiterLocked(waiter)
			b.mu.Unlock()
			return nil, err
		}
		wait := b.admitDueLocked(waiter)
		changed := b.changed
		b.mu.Unlock()
		if release := waitBudgetTurn(ctx, waiter, changed, wait); release != nil {
			return release, nil
		}
		b.mu.Lock()
	}
}

func (b *requestBudget) cancelWaiterLocked(waiter *budgetWaiter) {
	for i, item := range b.queue {
		if item == waiter {
			copy(b.queue[i:], b.queue[i+1:])
			b.queue[len(b.queue)-1] = nil
			b.queue = b.queue[:len(b.queue)-1]
			break
		}
	}
	b.stats.QueuedRequests--
	b.stats.CanceledRequests++
	b.stats.WaitNanoseconds += uint64(time.Since(waiter.queuedAt))
	b.notifyLocked()
}

// turnLocked returns the place in the queue of the waiter that gets the next admission:
// the one of the query that has sent the fewest requests, and the older one of two equal
// ones. The oldest waiter keeps its turn if it belongs to no query, such as a request of
// the archiver, or if maxPasses others passed it. A canceled request leaves the queue
// itself, and gets no admission until then.
func (b *requestBudget) turnLocked() int {
	if b.queue[0].owners == nil || b.queue[0].passed >= maxPasses {
		return 0
	}
	turn, fewest := 0, b.queue[0].owners.fewest()
	for i, waiter := range b.queue[1:] {
		if waiter.owners == nil || waiter.ended() {
			continue
		}
		if sent := waiter.owners.fewest(); sent < fewest {
			turn, fewest = i+1, sent
		}
	}
	return turn
}

// admitDueLocked makes the admission that is due if waiter is the oldest one. It returns
// how long this waiter must wait for the pacing, or 0 if a notification wakes it.
func (b *requestBudget) admitDueLocked(waiter *budgetWaiter) time.Duration {
	if b.queue[0] != waiter || b.stats.InFlightRequests >= b.maxInFlight {
		return 0
	}
	now := time.Now()
	if now.Before(b.next) {
		return b.next.Sub(now)
	}
	turn := b.turnLocked()
	next := b.queue[turn]
	b.queue = slices.Delete(b.queue, turn, turn+1)
	b.stats.QueuedRequests--
	b.stats.WaitNanoseconds += uint64(now.Sub(next.queuedAt))
	next.admitted <- b.admitLocked(now, next.owners)
	if turn == 0 {
		b.notifyLocked()
		return 0
	}
	waiter.passed++
	if b.stats.InFlightRequests >= b.maxInFlight {
		return 0
	}
	return b.interval
}

// waitBudgetTurn returns the release if waiter was admitted, or nil when it must look at
// the queue again.
func waitBudgetTurn(ctx context.Context, waiter *budgetWaiter, changed <-chan struct{}, wait time.Duration) func() {
	var due <-chan time.Time
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		due = timer.C
	}
	select {
	case release := <-waiter.admitted:
		return release
	case <-ctx.Done():
	case <-changed:
	case <-due:
	}
	return nil
}

type budgetTransport struct {
	base   http.RoundTripper
	budget *requestBudget
}

func (t budgetTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	release, err := t.budget.acquire(r.Context())
	if err != nil {
		// RoundTripper owns request-body closure even when admission fails.
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, err
	}
	resp, err := t.base.RoundTrip(r)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		release()
		return resp, err
	}
	if resp == nil || resp.Body == nil {
		release()
		return resp, nil
	}
	resp.Body = &budgetBody{ReadCloser: resp.Body, release: release}
	return resp, nil
}

// A permit covers the complete response-body lifetime, including slow readers
// and error responses. EOF alone does not release it: callers must close bodies.
type budgetBody struct {
	io.ReadCloser
	release func()
	once    sync.Once
	err     error
}

func (b *budgetBody) Close() error {
	b.once.Do(func() {
		b.err = b.ReadCloser.Close()
		b.release()
	})
	return b.err
}
