package objectstore

import (
	"context"
	"math"
	"slices"
	"sync"
	"sync/atomic"
)

type queryKey struct{}
type ownersKey struct{}

// queryRequests counts the requests that the budget admitted for reads of one query.
type queryRequests struct{ sent atomic.Int64 }

// WithQuery returns a context for the reads of one query. The request budget admits
// the requests of the query that has sent the fewest first (ADR 0042).
func WithQuery(ctx context.Context) context.Context {
	return context.WithValue(ctx, queryKey{}, &queryRequests{})
}

// RequestOwners are the queries that need one read. A nil value has none.
type RequestOwners struct {
	mu      sync.Mutex
	queries []*queryRequests
}

// ShareRequests returns a context for a read that several queries can wait for. It
// belongs to the query of ctx until others join. Without a query, the owners are nil.
func ShareRequests(ctx context.Context) (context.Context, *RequestOwners) {
	q, _ := ctx.Value(queryKey{}).(*queryRequests)
	if q == nil {
		return ctx, nil
	}
	o := &RequestOwners{queries: []*queryRequests{q}}
	return context.WithValue(ctx, ownersKey{}, o), o
}

// Join adds the query of ctx. It stays an owner when it stops waiting, which can only
// give the read an earlier turn than it needs.
func (o *RequestOwners) Join(ctx context.Context) {
	q, _ := ctx.Value(queryKey{}).(*queryRequests)
	if o == nil || q == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if !slices.Contains(o.queries, q) {
		o.queries = append(o.queries, q)
	}
}

// fewest returns the requests that the owner with the fewest has sent.
func (o *RequestOwners) fewest() int64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	least := int64(math.MaxInt64)
	for _, q := range o.queries {
		least = min(least, q.sent.Load())
	}
	return least
}

// count records an admitted request for every owner. If it counted for one of them only,
// a read that two long queries share would keep the turn of a short one.
func (o *RequestOwners) count() {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	for _, q := range o.queries {
		q.sent.Add(1)
	}
}
