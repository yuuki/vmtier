package indexdisk

import (
	"context"
	"sync"
	"time"
)

// Waiters belongs to exactly one shared index flight. Each calling Search
// owns its budget, which is updated only when that caller leaves the flight.
type Waiters struct {
	mu         sync.Mutex
	changed    chan struct{}
	members    map[*waiter]struct{}
	start, end time.Time
}

type waiter struct {
	ctx    context.Context
	joined time.Time
	budget time.Duration
}

func (g *Waiters) Join(ctx context.Context, remaining *time.Duration) func() {
	g.mu.Lock()
	if g.members == nil {
		g.members = make(map[*waiter]struct{})
		g.changed = make(chan struct{}, 1)
	}
	w := &waiter{ctx, time.Now(), *remaining}
	g.members[w] = struct{}{}
	g.notify()
	g.mu.Unlock()
	return func() {
		g.mu.Lock()
		defer g.mu.Unlock()
		delete(g.members, w)
		g.notify()
		if g.start.IsZero() {
			return
		}
		end := g.end
		if end.IsZero() {
			end = time.Now()
		}
		*remaining = max(0, w.budget-max(0, end.Sub(later(g.start, w.joined))))
	}
}

// End returns when the disk wait of the flight ended, or now if it goes on.
func (g *Waiters) End() time.Time {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.end.IsZero() {
		return time.Now()
	}
	return g.end
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
func (g *Waiters) notify() {
	select {
	case g.changed <- struct{}{}:
	default:
	}
}

func (g *Waiters) deadline(limit time.Time) (time.Time, bool) {
	live := false
	for w := range g.members {
		if w.ctx.Err() != nil {
			continue
		}
		live = true
		expiry := later(g.start, w.joined).Add(w.budget)
		if expiry.Before(limit) {
			limit = expiry
		}
	}
	return limit, live
}

type result struct {
	data []byte
	err  error
}

// Probe hands off at most once. A detached read keeps its pin, job and
// buffer until the syscall returns. Its result cannot populate RAM.
func (m *Manager) Probe(ctx context.Context, k Key, g *Waiters) []byte {
	data := m.probe(ctx, k, g)
	if data == nil {
		// A waiter can observe cancellation just before leaving the flight.
		// Let the final departure cancel the shared context or a new live
		// waiter join before the caller starts a source request.
		g.awaitLive(ctx)
	}
	return data
}

func (g *Waiters) awaitLive(ctx context.Context) {
	for ctx.Err() == nil {
		g.mu.Lock()
		_, live := g.deadline(time.Time{})
		g.mu.Unlock()
		if live {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-g.changed:
		}
	}
}

func (m *Manager) probe(ctx context.Context, k Key, g *Waiters) []byte {
	g.mu.Lock()
	g.start = time.Now()
	limit := g.start.Add(time.Duration(m.cfg.ReadTimeoutMS) * time.Millisecond)
	deadline, live := g.deadline(limit)
	if !live || !deadline.After(g.start) || ctx.Err() != nil {
		g.end = g.start
		g.mu.Unlock()
		m.mu.Lock()
		m.stats.Bypasses++
		if live {
			m.stats.Exhausted++
		}
		m.mu.Unlock()
		return nil
	}
	j := m.admit(k, false)
	if j == nil {
		g.end = g.start
		g.mu.Unlock()
		return nil
	}
	g.mu.Unlock()
	return j.wait(ctx, g, limit)
}

func (j *job) deliver(ch chan<- result, done <-chan struct{}) {
	defer j.release()
	data, err := j.read()
	select {
	case ch <- result{data, err}:
		// Keep the reservation until the leader accepts or discards the bytes.
		<-done
	case <-done:
	}
}

func (j *job) wait(ctx context.Context, g *Waiters, limit time.Time) []byte {
	done := make(chan struct{})
	defer close(done)
	ch := make(chan result)
	go j.deliver(ch, done)
	timer := time.NewTimer(time.Until(limit))
	defer timer.Stop()
	var r result
	completed := false
	for {
		g.mu.Lock()
		deadline, live := g.deadline(limit)
		now := time.Now()
		canceled := !live || ctx.Err() != nil || j.m.ctx.Err() != nil
		expired := !now.Before(deadline)
		if canceled || expired || completed {
			g.end = now
			g.mu.Unlock()
			return j.complete(r, now.Sub(g.start), canceled, expired, deadline.Equal(limit))
		}
		g.mu.Unlock()
		timer.Reset(time.Until(deadline))
		select {
		case <-timer.C:
		case <-ctx.Done():
		case <-j.m.ctx.Done():
		case <-g.changed:
		case r = <-ch:
			completed = true
		}
	}
}

func (j *job) complete(r result, elapsed time.Duration, canceled, expired, probeExpired bool) []byte {
	timeout := !canceled && expired && probeExpired
	j.m.mu.Lock()
	j.m.stats.Wait += elapsed
	if expired && !timeout && !canceled {
		j.m.stats.Exhausted++
	}
	j.m.mu.Unlock()
	hit := !canceled && !expired && r.err == nil && r.data != nil
	j.finish(hit, timeout, r.err)
	if hit {
		return r.data
	}
	return nil
}
