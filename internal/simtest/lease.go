package simtest

import (
	"context"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
)

// LeaseStore is the archiver lease of a catalog (catalog.Postgres).
type LeaseStore interface {
	AcquireLease(ctx context.Context, owner string, ttl time.Duration) (catalog.Lease, error)
	RenewLease(ctx context.Context, lease catalog.Lease, ttl time.Duration) (catalog.Lease, error)
	ReleaseLease(ctx context.Context, lease catalog.Lease) error
}

// Leases is a task's view of the archiver lease. Every method is one call
// that the test grants: it took effect, it did not, or it took effect and
// the reply was lost.
type Leases struct {
	sim  *Sim
	task string
	real LeaseStore
}

// Leases returns the view of real for the task.
func (s *Sim) Leases(task string, real LeaseStore) *Leases {
	return &Leases{sim: s, task: task, real: real}
}

func (l *Leases) AcquireLease(ctx context.Context, owner string, ttl time.Duration) (catalog.Lease, error) {
	return call(l.sim, ctx, l.task, &Op{Name: "AcquireLease", Arg: owner}, func() (catalog.Lease, error) { return l.real.AcquireLease(ctx, owner, ttl) })
}

func (l *Leases) RenewLease(ctx context.Context, lease catalog.Lease, ttl time.Duration) (catalog.Lease, error) {
	return call(l.sim, ctx, l.task, &Op{Name: "RenewLease", Arg: lease}, func() (catalog.Lease, error) { return l.real.RenewLease(ctx, lease, ttl) })
}

func (l *Leases) ReleaseLease(ctx context.Context, lease catalog.Lease) error {
	return do(l.sim, ctx, l.task, &Op{Name: "ReleaseLease", Arg: lease}, func() error { return l.real.ReleaseLease(ctx, lease) })
}
