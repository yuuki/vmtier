package simtest

import (
	"context"
	"errors"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
)

// Catalog is a task's view of the catalog. Every method is one call that the
// test grants; a real transaction is never interrupted in the middle, so the
// outcomes are the ones a client of a transactional database can see: it
// committed, it did not, or it committed and the reply was lost.
type Catalog struct {
	sim  *Sim
	task string
	real catalog.Repository
}

var (
	_ catalog.Repository    = (*Catalog)(nil)
	_ catalog.BatchRetainer = (*Catalog)(nil)
	_ catalog.Compactor     = (*Catalog)(nil)
	_ catalog.Backfiller    = (*Catalog)(nil)
)

// Catalog returns the view of real for the task. Close on the view does
// nothing: the test owns real.
func (s *Sim) Catalog(task string, real catalog.Repository) *Catalog {
	return &Catalog{sim: s, task: task, real: real}
}

func (c *Catalog) Status(ctx context.Context) (catalog.Status, error) {
	return call(c.sim, ctx, c.task, &Op{Name: "Status"}, func() (catalog.Status, error) { return c.real.Status(ctx) })
}

func (c *Catalog) PublishWindow(ctx context.Context, expected uint64, p catalog.Publication) (uint64, error) {
	op := &Op{Name: "PublishWindow", Arg: p}
	for _, ref := range p.Packs {
		op.Keys = append(op.Keys, ref.DataKey, ref.IndexKey)
	}
	return call(c.sim, ctx, c.task, op, func() (uint64, error) { return c.real.PublishWindow(ctx, expected, p) })
}

func (c *Catalog) Select(ctx context.Context, sel catalog.Selection) (catalog.QueryPlan, error) {
	return call(c.sim, ctx, c.task, &Op{Name: "Select", Arg: sel}, func() (catalog.QueryPlan, error) { return c.real.Select(ctx, sel) })
}

func (c *Catalog) RecordPendingObjects(ctx context.Context, tenant string, objects []catalog.PendingObject) error {
	op := &Op{Name: "RecordPendingObjects"}
	for _, object := range objects {
		op.Keys = append(op.Keys, object.Key)
	}
	return do(c.sim, ctx, c.task, op, func() error { return c.real.RecordPendingObjects(ctx, tenant, objects) })
}

func (c *Catalog) ClaimUnpublishedObjects(ctx context.Context, minAge time.Duration, limit int) ([]string, error) {
	return call(c.sim, ctx, c.task, &Op{Name: "ClaimUnpublishedObjects", Arg: minAge}, func() ([]string, error) {
		return c.real.ClaimUnpublishedObjects(ctx, minAge, limit)
	})
}

// ClaimUnpublishedObjectsWithUploads is the claim that the collector makes;
// the log names it ClaimUnpublishedObjects, as the other claim.
func (c *Catalog) ClaimUnpublishedObjectsWithUploads(ctx context.Context, minAge time.Duration, limit int) ([]catalog.ClaimedObject, error) {
	op := &Op{Name: "ClaimUnpublishedObjects", Arg: minAge}
	claimed, err := call(c.sim, ctx, c.task, op, func() ([]catalog.ClaimedObject, error) {
		claimed, err := c.real.ClaimUnpublishedObjectsWithUploads(ctx, minAge, limit)
		for _, item := range claimed {
			op.Returned = append(op.Returned, item.Key)
		}
		return claimed, err
	})
	return claimed, err
}

func (c *Catalog) DeferClaimedObjects(ctx context.Context, keys []string) error {
	return do(c.sim, ctx, c.task, &Op{Name: "DeferClaimedObjects", Keys: append([]string(nil), keys...)}, func() error { return c.real.DeferClaimedObjects(ctx, keys) })
}

func (c *Catalog) ForgetDeletedObjects(ctx context.Context, keys []string) error {
	return do(c.sim, ctx, c.task, &Op{Name: "ForgetDeletedObjects", Keys: append([]string(nil), keys...)}, func() error { return c.real.ForgetDeletedObjects(ctx, keys) })
}

func (c *Catalog) UnpublishedObjects(ctx context.Context) (catalog.UnpublishedObjectCounts, error) {
	return call(c.sim, ctx, c.task, &Op{Name: "UnpublishedObjects"}, func() (catalog.UnpublishedObjectCounts, error) { return c.real.UnpublishedObjects(ctx) })
}

func (c *Catalog) RecordMultipartUpload(ctx context.Context, key, uploadID string) error {
	return do(c.sim, ctx, c.task, &Op{Name: "RecordMultipartUpload", Keys: []string{key}}, func() error { return c.real.RecordMultipartUpload(ctx, key, uploadID) })
}

func (c *Catalog) RetireWindows(ctx context.Context, retention time.Duration, limit int) (int, error) {
	return call(c.sim, ctx, c.task, &Op{Name: "RetireWindows", Arg: retention}, func() (int, error) { return c.real.RetireWindows(ctx, retention, limit) })
}

type retired struct {
	n    int
	more bool
}

func (c *Catalog) RetireWindowBatch(ctx context.Context, retention time.Duration, limit int) (int, bool, error) {
	out, err := call(c.sim, ctx, c.task, &Op{Name: "RetireWindows", Arg: retention}, func() (retired, error) {
		if batch, ok := c.real.(catalog.BatchRetainer); ok {
			n, more, err := batch.RetireWindowBatch(ctx, retention, limit)
			return retired{n, more}, err
		}
		n, err := c.real.RetireWindows(ctx, retention, limit)
		return retired{n, n >= limit}, err
	})
	return out.n, out.more, err
}

// CompactWindows is the replacement transaction of a compaction. Its keys are
// the keys of the new packs.
func (c *Catalog) CompactWindows(ctx context.Context, comp catalog.Compaction) (uint64, error) {
	op := &Op{Name: "CompactWindows", Arg: comp}
	for _, ref := range comp.Packs {
		op.Keys = append(op.Keys, ref.DataKey, ref.IndexKey)
	}
	return call(c.sim, ctx, c.task, op, func() (uint64, error) {
		real, ok := c.real.(catalog.Compactor)
		if !ok {
			return 0, errors.New("simtest: the catalog does not support compaction")
		}
		return real.CompactWindows(ctx, comp)
	})
}

// BackfillWindow is the replacement transaction of a backfill.
func (c *Catalog) BackfillWindow(ctx context.Context, b catalog.Backfill) (uint64, error) {
	op := &Op{Name: "BackfillWindow", Arg: b}
	for _, ref := range b.Packs {
		op.Keys = append(op.Keys, ref.DataKey, ref.IndexKey)
	}
	return call(c.sim, ctx, c.task, op, func() (uint64, error) {
		real, ok := c.real.(catalog.Backfiller)
		if !ok {
			return 0, errors.New("simtest: the catalog does not support backfill")
		}
		return real.BackfillWindow(ctx, b)
	})
}

// Close does nothing: the test owns the catalog behind the view.
func (c *Catalog) Close() error { return nil }

// IsInjected reports whether err is an error that the simulation made up,
// rather than one that the code under test or its real dependencies returned.
func IsInjected(err error) bool {
	return errors.Is(err, ErrInjected) || errors.Is(err, ErrLostReply) || errors.Is(err, ErrCrashed)
}
