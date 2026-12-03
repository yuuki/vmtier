package cold

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// These tests replay counterexamples that specs/sharedread.qnt finds in
// variants of the shared read. A caller's context is wrapped so that its Done
// method, which sharedRead calls only when it enters a select, runs a hook at
// that moment, before the select picks a case. That makes each interleaving
// certain instead of likely.

type selectHook struct {
	context.Context
	once sync.Once
	at   func()
}

func (c *selectHook) Done() <-chan struct{} {
	c.once.Do(c.at)
	return c.Context.Done()
}

// abandonRead starts a shared read of key whose only caller then gives up. The
// read stays in flight, abandoned, until drain is closed.
func abandonRead(t *testing.T, r *Reader, key string) (abandoned *sharedRead, drain chan struct{}) {
	t.Helper()
	first, cancelFirst := context.WithCancel(ctx)
	started, drain := make(chan struct{}), make(chan struct{})
	firstErr := make(chan error, 1)
	go func() {
		_, err := r.sharedRead(first, key, func(readCtx context.Context) ([]byte, error) {
			close(started)
			<-readCtx.Done()
			<-drain
			return nil, readCtx.Err()
		})
		firstErr <- err
	}()
	<-started
	cancelFirst()
	if err := <-firstErr; !errors.Is(err, context.Canceled) {
		t.Fatalf("first caller: %v", err)
	}
	r.cache.mu.Lock()
	abandoned = r.cache.flights[key]
	waiters := -1
	if abandoned != nil {
		waiters = abandoned.waiters
	}
	r.cache.mu.Unlock()
	if waiters != 0 {
		t.Fatalf("abandoned read has %d waiters", waiters)
	}
	return abandoned, drain
}

// Check sharedread_join_abandoned, property NoSpuriousCancellation: a live
// caller that finds an abandoned read must wait for it to drain and start its
// own, never join it and inherit its cancellation.
func TestSharedReadTraceAbandonedFlightIsNotJoined(t *testing.T) {
	r := &Reader{}
	abandoned, drain := abandonRead(t, r, "same")
	live, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	var joined atomic.Bool
	entered := make(chan struct{})
	second := &selectHook{Context: live, at: func() {
		defer close(entered)
		r.cache.mu.Lock()
		defer r.cache.mu.Unlock()
		if r.cache.flights["same"] != abandoned || abandoned.waiters != 0 {
			joined.Store(true)
		}
	}}
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		data, err := r.sharedRead(second, "same", func(context.Context) ([]byte, error) { return []byte("fresh"), nil })
		done <- result{data, err}
	}()
	// The hook runs when the second caller enters a select; only then may the
	// abandoned read drain.
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("second caller never waited")
	}
	close(drain)
	var got result
	select {
	case got = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("second caller did not return")
	}
	if joined.Load() {
		t.Fatal("a live caller joined an abandoned read")
	}
	if got.err != nil || string(got.data) != "fresh" {
		t.Fatalf("live caller after an abandoned read: %q %v", got.data, got.err)
	}
}

// Check sharedread_ctx_checked_once, property NoReadForCanceledCaller: a
// caller whose context ends while it waits for an abandoned read must not
// start a new read when the abandoned one drains. Both select cases are made
// ready before the select chooses, and Go picks one at random, so the
// scenario repeats until a regression would have been seen with near
// certainty (a probability of 2^-32 of missing it).
func TestSharedReadTraceCanceledWaiterStartsNoRead(t *testing.T) {
	for i := 0; i < 32; i++ {
		r := &Reader{}
		abandoned, drain := abandonRead(t, r, "same")
		waiting, cancelWaiting := context.WithCancel(ctx)
		second := &selectHook{Context: waiting, at: func() {
			cancelWaiting()
			close(drain)
			<-abandoned.done
		}}
		var started atomic.Bool
		_, err := r.sharedRead(second, "same", func(context.Context) ([]byte, error) {
			started.Store(true)
			return []byte("unwanted"), nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("round %d: canceled caller returned %v", i, err)
		}
		awaitCondition(t, func() bool { return r.CacheStats().Inflight == 0 })
		if started.Load() {
			t.Fatalf("round %d: a canceled caller started a backend read", i)
		}
	}
}
