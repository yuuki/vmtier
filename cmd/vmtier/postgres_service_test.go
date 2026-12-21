package main

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
)

type drainingArchiveWorker struct {
	started chan struct{}
	drained atomic.Bool
}

func (w *drainingArchiveWorker) RunPass(ctx context.Context, _ time.Time) (*archive.Result, error) {
	close(w.started)
	<-ctx.Done()
	w.drained.Store(true)
	return nil, ctx.Err()
}

type testLeaseCoordinator struct {
	worker             *drainingArchiveWorker
	renewals, releases atomic.Int64
	releasedEarly      atomic.Bool
	renewError         error
}

func (l *testLeaseCoordinator) AcquireLease(context.Context, string, time.Duration) (catalog.Lease, error) {
	return catalog.Lease{}, catalog.ErrLeaseHeld
}

func (l *testLeaseCoordinator) RenewLease(_ context.Context, lease catalog.Lease, _ time.Duration) (catalog.Lease, error) {
	l.renewals.Add(1)
	return lease, l.renewError
}

func (l *testLeaseCoordinator) ReleaseLease(context.Context, catalog.Lease) error {
	if !l.worker.drained.Load() {
		l.releasedEarly.Store(true)
	}
	l.releases.Add(1)
	return nil
}

func (l *testLeaseCoordinator) Fenced(catalog.Lease) catalog.Repository { return nil }

func TestArchiveLeaseFailureAndShutdownDrainBeforeRelease(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		name := "ambiguous renewal"
		if shutdown {
			name = "shutdown"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			worker := &drainingArchiveWorker{started: make(chan struct{})}
			leases := &testLeaseCoordinator{worker: worker, renewError: errors.New("renewal response lost")}
			var stats serviceStats
			done := make(chan struct{})
			ttl := 30 * time.Millisecond
			if shutdown {
				ttl = time.Hour
			}
			go func() {
				defer close(done)
				runArchiveLeadership(ctx, leases, func(catalog.Repository) archivePassRunner { return worker }, catalog.Lease{Owner: "test", Token: 1}, time.Hour, ttl, &stats)
			}()
			select {
			case <-worker.started:
			case <-time.After(time.Second):
				t.Fatal("archive work did not start")
			}
			if shutdown {
				cancel()
			}
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("lease loss did not cancel archive work")
			}
			if !worker.drained.Load() || leases.releasedEarly.Load() || leases.releases.Load() != 1 || stats.leader.Load() {
				t.Fatal("ownership released before drain or leadership retained")
			}
			if !shutdown && leases.renewals.Load() != 1 {
				t.Fatal("ambiguous renewal did not end this leadership session")
			}
			// A failed renewal counts once; a shutdown is not a failure.
			want := uint64(1)
			if shutdown {
				want = 0
			}
			if got := stats.leaseRenewalFailures.Load(); got != want {
				t.Fatalf("lease renewal failures=%d want %d", got, want)
			}
			if got := stats.leaseLosses.Load(); got != 0 {
				t.Fatalf("a renewal failure or shutdown counted as a lease loss: %d", got)
			}
		})
	}
}

type acquireErrorCoordinator struct {
	testLeaseCoordinator
	cancel   context.CancelFunc
	err      error
	acquires atomic.Int64
}

func (l *acquireErrorCoordinator) AcquireLease(context.Context, string, time.Duration) (catalog.Lease, error) {
	// The third attempt ends during shutdown, which is not counted.
	if l.acquires.Add(1) == 3 {
		l.cancel()
	}
	return catalog.Lease{}, l.err
}

// An acquisition that fails because another process holds the lease is
// ordinary; any other failure counts as an acquisition error.
func TestArchiveLeaseAcquireErrorsExcludeAnotherHolder(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want uint64
	}{{catalog.ErrLeaseHeld, 0}, {errors.New("database unavailable"), 2}} {
		ctx, cancel := context.WithCancel(context.Background())
		leases := &acquireErrorCoordinator{cancel: cancel, err: tc.err}
		var stats serviceStats
		runPostgresArchiveLoop(ctx, leases, func(catalog.Repository) archivePassRunner { return nil }, time.Hour, 3*time.Millisecond, &stats)
		cancel()
		if got := stats.leaseAcquireErrors.Load(); got != tc.want || stats.leaseAcquisitions.Load() != 0 {
			t.Fatalf("%v: acquire errors=%d want %d, acquisitions=%d", tc.err, got, tc.want, stats.leaseAcquisitions.Load())
		}
	}
}

type leaseLostWorker struct{}

func (leaseLostWorker) RunPass(context.Context, time.Time) (*archive.Result, error) {
	return nil, catalog.ErrLeaseLost
}

// A pass that finds the lease lost ends the leadership and counts as a lease
// loss, not as a renewal failure.
func TestArchiveLeaseLossInAPassIsCounted(t *testing.T) {
	leases := &testLeaseCoordinator{worker: &drainingArchiveWorker{}}
	leases.worker.drained.Store(true)
	var stats serviceStats
	runArchiveLeadership(context.Background(), leases, func(catalog.Repository) archivePassRunner { return leaseLostWorker{} }, catalog.Lease{Owner: "test", Token: 1}, time.Hour, time.Hour, &stats)
	if stats.leaseLosses.Load() != 1 || stats.leaseRenewalFailures.Load() != 0 || stats.leader.Load() || leases.releases.Load() != 1 {
		t.Fatalf("losses=%d renewal failures=%d leader=%v releases=%d", stats.leaseLosses.Load(), stats.leaseRenewalFailures.Load(), stats.leader.Load(), leases.releases.Load())
	}
}
