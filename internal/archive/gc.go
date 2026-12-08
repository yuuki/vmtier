package archive

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
)

// Collector deletes the objects of archive attempts that never published and,
// with Cold retention, of windows retired from the catalog. It deletes only
// keys that the catalog recorded and then claimed: never a published object,
// never an object uploaded before the ledger existed, and never a pending key
// of another catalog sharing the bucket (see ADR 0006 for PostgreSQL copies).
// Its requests go through the same blob store, and so the same S3 budget, as
// the archiver and the read gateway.
type Collector struct {
	Store   objectstore.Deleter
	Aborter objectstore.MultipartAborter
	Catalog catalog.ObjectLedger
	// MinAge is how long a key stays pending before it may be claimed. It only
	// keeps the collector from discarding attempts that are still running.
	// Retired keys also wait at least catalog.MinRetiredObjectAge.
	MinAge time.Duration
	// Batch bounds the keys of one claim and the windows of one retirement;
	// MaxBatches bounds the claims and retirements of a pass.
	Batch, MaxBatches int
	// Retention, when positive, retires the windows older than Retention by
	// the catalog's clock (catalog.RetentionBoundary) before collecting.
	Retention time.Duration
	Retire    catalog.Retainer
}

// CollectResult counts one pass. Claimed includes keys claimed by an earlier
// pass whose deletion did not finish. Aborted counts recorded multipart uploads
// aborted during the pass. More reports that the pass stopped at its bounds
// with work left, so the caller should run another soon.
type CollectResult struct {
	Retired int  `json:"retired"`
	Claimed int  `json:"claimed"`
	Aborted int  `json:"aborted,omitempty"`
	Deleted int  `json:"deleted"`
	More    bool `json:"more"`
}

const (
	defaultCollectBatch      = 256
	defaultCollectMaxBatches = 16
	defaultRetireBatch       = 64
)

// RunPass retires, then claims, aborts any recorded multipart uploads, deletes
// and forgets keys batch by batch until none are left or MaxBatches ran. A key
// whose abort or deletion fails stays claimed and is deferred behind the other
// claimed keys, so it can never be published and cannot block the rest; the
// pass reports the failure. A batch in which every deletion fails ends the
// pass, since the store is then failing as a whole.
func (c *Collector) RunPass(ctx context.Context) (CollectResult, error) {
	var out CollectResult
	batch, batches, err := c.bounds()
	if err != nil {
		return out, err
	}
	if c.Retention > 0 {
		retired, more, err := c.retire(ctx, batches)
		out.Retired, out.More = retired, more
		if err != nil {
			return out, err
		}
	}
	pass := deletePass{failedBefore: map[string]bool{}}
	for i := range batches {
		claimed, err := c.claimBatch(ctx, batch)
		if err != nil {
			return out, pass.fail("claim unpublished objects", err)
		}
		out.Claimed += len(claimed)
		deleted, failed, aborted := c.deleteClaimed(ctx, claimed, &pass)
		out.Aborted += aborted
		// Forget what was deleted, so that the next pass retries only the
		// rest; a failed forget only repeats deletions.
		if err := c.Catalog.ForgetDeletedObjects(ctx, deleted); err != nil {
			return out, pass.fail("forget deleted objects", err)
		}
		out.Deleted += len(deleted)
		if err := c.Catalog.DeferClaimedObjects(ctx, failed); err != nil {
			return out, pass.fail("defer undeleted objects", err)
		}
		if ctx.Err() != nil || len(claimed) < batch || (len(deleted) == 0 && len(failed) > 0) {
			return out, errors.Join(pass.failures...)
		}
		if i == batches-1 {
			out.More = true
		}
	}
	return out, errors.Join(pass.failures...)
}

func (c *Collector) claimBatch(ctx context.Context, limit int) ([]catalog.ClaimedObject, error) {
	if mp, ok := c.Catalog.(catalog.MultipartLedger); ok {
		return mp.ClaimUnpublishedObjectsWithUploads(ctx, c.MinAge, limit)
	}
	keys, err := c.Catalog.ClaimUnpublishedObjects(ctx, c.MinAge, limit)
	if err != nil {
		return nil, err
	}
	out := make([]catalog.ClaimedObject, len(keys))
	for i, key := range keys {
		out[i] = catalog.ClaimedObject{Key: key}
	}
	return out, nil
}

func (c *Collector) multipartAborter() objectstore.MultipartAborter {
	if c.Aborter != nil {
		return c.Aborter
	}
	aborter, _ := c.Store.(objectstore.MultipartAborter)
	return aborter
}

// bounds returns the keys of one claim and the claims of one pass.
func (c *Collector) bounds() (int, int, error) {
	if c.Store == nil || c.Catalog == nil {
		return 0, 0, errors.New("collector requires a catalog and a blob store that can delete")
	}
	batch, batches := c.Batch, c.MaxBatches
	if batch == 0 {
		batch = defaultCollectBatch
	}
	if batches == 0 {
		batches = defaultCollectMaxBatches
	}
	if batch < 1 || batch > catalog.MaxClaimedObjects || batches < 1 {
		return 0, 0, errors.New("invalid collector batch bounds")
	}
	return batch, batches, nil
}

// maxReportedDeleteFailures bounds the errors one pass reports.
const maxReportedDeleteFailures = 8

// deletePass holds what one pass learned across its batches: the errors to
// report and the keys whose deletion already failed.
type deletePass struct {
	failures     []error
	failedBefore map[string]bool
}

// fail joins a catalog error that ends the pass to the errors seen before it.
func (p *deletePass) fail(step string, err error) error {
	return errors.Join(append(p.failures, fmt.Errorf("%s: %w", step, err))...)
}

func (p *deletePass) recordFailure(key string, err error) {
	p.failedBefore[key] = true
	if len(p.failures) < maxReportedDeleteFailures {
		p.failures = append(p.failures, err)
	}
}

// deleteClaimed aborts any recorded multipart upload and deletes the object of
// each claimed key, returning the keys it deleted, those that failed, and how
// many multipart uploads were aborted. It stops early when ctx ends; the keys
// it did not reach stay claimed for the next pass.
func (c *Collector) deleteClaimed(ctx context.Context, claimed []catalog.ClaimedObject, p *deletePass) (deleted, failed []string, aborted int) {
	deleted = make([]string, 0, len(claimed))
	aborter := c.multipartAborter()
	for _, item := range claimed {
		if err := ctx.Err(); err != nil {
			p.failures = append(p.failures, err)
			break
		}
		// A key that failed earlier in this pass waits for the next one.
		if p.failedBefore[item.Key] {
			failed = append(failed, item.Key)
			continue
		}
		if item.UploadID != "" {
			if aborter == nil {
				failed = append(failed, item.Key)
				p.recordFailure(item.Key, fmt.Errorf("abort multipart upload %s: blob store cannot abort multipart uploads", item.Key))
				continue
			}
			abortedNow, err := aborter.AbortMultipartUpload(ctx, item.Key, item.UploadID)
			if err != nil {
				failed = append(failed, item.Key)
				p.recordFailure(item.Key, fmt.Errorf("abort multipart upload %s: %w", item.Key, err))
				continue
			}
			if abortedNow {
				aborted++
			}
		}
		if err := c.Store.Delete(ctx, item.Key); err != nil {
			failed = append(failed, item.Key)
			p.recordFailure(item.Key, fmt.Errorf("delete unpublished object %s: %w", item.Key, err))
			continue
		}
		deleted = append(deleted, item.Key)
	}
	return deleted, failed, aborted
}

// retire retires windows below the retention boundary in bounded
// transactions, and reports whether the bound left windows to retire.
func (c *Collector) retire(ctx context.Context, batches int) (int, bool, error) {
	if c.Retire == nil {
		return 0, false, errors.New("Cold retention requires a catalog that retires windows")
	}
	batchRetainer, hasBatch := c.Retire.(catalog.BatchRetainer)
	retired := 0
	for range batches {
		var n int
		var more bool
		var err error
		if hasBatch {
			n, more, err = batchRetainer.RetireWindowBatch(ctx, c.Retention, defaultRetireBatch)
		} else {
			n, err = c.Retire.RetireWindows(ctx, c.Retention, defaultRetireBatch)
			more = n >= defaultRetireBatch
		}
		retired += n
		if err != nil {
			return retired, false, fmt.Errorf("retire windows older than %s: %w", c.Retention, err)
		}
		if !more {
			return retired, false, nil
		}
	}
	return retired, true, nil
}
