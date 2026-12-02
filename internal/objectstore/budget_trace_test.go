package objectstore

import (
	"context"
	"testing"
	"time"
)

// These tests replay counterexamples that specs/s3budget.qnt finds when a
// notifyLocked call is removed (checks s3budget_no_notify_on_cancel and
// s3budget_no_notify_on_admit, property NoLostWakeup). In both, a permit is
// free while the queue head is blocked on b.changed without a pacing timer;
// only the notification wakes it. The implementation must admit it without
// any other release.

// pacedQueue admits and releases one request, so that pacing holds the next
// admission back, then queues head and second behind it: head with a pacing
// timer, second blocked on b.changed only.
func pacedQueue(t *testing.T, b *requestBudget, head context.Context) (headDone <-chan error, headRelease <-chan func(), second <-chan func()) {
	t.Helper()
	release, err := b.acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	release()
	headErr, headOK := make(chan error, 1), make(chan func(), 1)
	go func() {
		r, err := b.acquire(head)
		if err != nil {
			headErr <- err
			return
		}
		headOK <- r
	}()
	waitBudgetQueue(t, b, 1)
	next := make(chan func(), 1)
	go func() {
		r, err := b.acquire(context.Background())
		if err != nil {
			t.Error(err)
			return
		}
		next <- r
	}()
	waitBudgetQueue(t, b, 2)
	return headErr, headOK, next
}

func awaitAdmission(t *testing.T, admitted <-chan func(), what string) func() {
	t.Helper()
	select {
	case release := <-admitted:
		return release
	case <-time.After(5 * time.Second):
		t.Fatalf("%s was never admitted although a permit was free", what)
		return nil
	}
}

// The paced head gives up; the next waiter becomes the head with a free
// permit and must start its own pacing timer.
func TestBudgetTraceCanceledHeadWakesNextWaiter(t *testing.T) {
	b := testBudget(t, 1, 2, 2) // one second of pacing, two permits
	head, cancelHead := context.WithCancel(context.Background())
	defer cancelHead()
	headErr, headOK, second := pacedQueue(t, b, head)
	cancelHead()
	select {
	case err := <-headErr:
		if err == nil {
			t.Fatal("canceled head returned no error")
		}
	case release := <-headOK:
		release()
		t.Fatal("precondition lost: the head was admitted before its cancellation (machine too slow for the pacing interval)")
	case <-time.After(3 * time.Second):
		t.Fatal("canceled head did not return")
	}
	release := awaitAdmission(t, second, "the waiter behind a canceled head")
	release()
	if s := b.snapshot(); s.InFlightRequests != 0 || s.QueuedRequests != 0 || s.CanceledRequests != 1 {
		t.Fatalf("budget after the trace: %+v", s)
	}
}

// The paced head is admitted and keeps its permit; the second permit is free,
// so the next waiter must be admitted one interval later, without a release.
func TestBudgetTraceQueuedAdmissionWakesNextWaiter(t *testing.T) {
	b := testBudget(t, 1, 2, 2) // one second of pacing, two permits
	_, headOK, second := pacedQueue(t, b, context.Background())
	headRelease := awaitAdmission(t, headOK, "the paced head")
	defer headRelease()
	release := awaitAdmission(t, second, "the waiter behind an admitted head")
	if s := b.snapshot(); s.InFlightRequests != 2 || s.QueuedRequests != 0 {
		t.Fatalf("budget after the trace: %+v", s)
	}
	release()
}
