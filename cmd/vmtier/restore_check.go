package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/objectstore"
)

// maxReportedMissingRanges bounds the ranges that a failed check names.
const maxReportedMissingRanges = 20

// missingRange is a run of adjacent windows of one stream that reference a
// missing object.
type missingRange struct {
	tenant, source string
	start, end     int64
}

func (r missingRange) String() string {
	return fmt.Sprintf("tenant %s source %s [%d,%d)", r.tenant, r.source, r.start, r.end)
}

// objectCheck counts what one existence check found.
type objectCheck struct {
	objects, missing, expiredWindows int
	ranges                           []missingRange
}

// err reports the missing objects, or nil when every object exists.
func (o *objectCheck) err() error {
	if o.missing == 0 {
		return nil
	}
	shown := o.ranges[:min(len(o.ranges), maxReportedMissingRanges)]
	names := make([]string, len(shown))
	for i, r := range shown {
		names[i] = r.String()
	}
	list := strings.Join(names, ", ")
	if more := len(o.ranges) - len(shown); more > 0 {
		list += fmt.Sprintf(" and %d more ranges", more)
	}
	return fmt.Errorf("%d of %d objects that the backup references do not exist, so queries would fail over %s; restore a newer backup: %w", o.missing, o.objects, list, objectstore.ErrNotFound)
}

// add records a window with a missing object. Windows of a stream arrive in
// time order, so an adjacent one extends the last range.
func (o *objectCheck) add(w catalog.Window) {
	if n := len(o.ranges); n > 0 {
		last := &o.ranges[n-1]
		if last.tenant == w.Tenant && last.source == w.SourceID && last.end == w.Start {
			last.end = w.End
			return
		}
	}
	o.ranges = append(o.ranges, missingRange{w.Tenant, w.SourceID, w.Start, w.End})
}

// checkRestoredObjects requires every object that a catalog about to be
// restored references to exist. It reads one byte of each and so does not
// verify contents, which verify does. Windows that c's Cold retention retires
// in the first collection pass are skipped: their objects may be gone by
// design. An answer other than "not found" stops the check, because it does
// not tell whether the object exists.
func checkRestoredObjects(ctx context.Context, c *config.Config, db catalog.Repository, now time.Time) error {
	blobs, err := c.OpenBlobs()
	if err != nil {
		return err
	}
	if closer, ok := blobs.(interface{ Close() error }); ok {
		defer closer.Close()
	}
	state, err := db.Status(ctx)
	if err != nil {
		return err
	}
	expired := state.Contract.CoverageStart
	if retention := c.ColdRetentionPeriod(); retention > 0 {
		expired = catalog.RetentionBoundary(now.UnixMilli(), retention.Milliseconds(), state.Contract.WindowMS)
	}
	var out objectCheck
	for _, stream := range state.Coverage {
		err := eachStreamWindow(ctx, db, state, stream, func(w catalog.Window) error {
			if w.End <= expired {
				out.expiredWindows++
				return nil
			}
			return out.checkWindow(ctx, blobs, w)
		})
		if err != nil {
			return err
		}
	}
	if err := out.err(); err != nil {
		return err
	}
	slog.Info("every referenced object exists", "objects", out.objects, "windows_past_cold_retention", out.expiredWindows)
	return nil
}

func (o *objectCheck) checkWindow(ctx context.Context, blobs objectstore.BlobStore, w catalog.Window) error {
	before := o.missing
	for _, ref := range w.Packs {
		for _, key := range []string{ref.IndexKey, ref.DataKey} {
			o.objects++
			_, err := blobs.GetRange(ctx, key, 0, 1)
			if errors.Is(err, objectstore.ErrNotFound) {
				o.missing++
				continue
			}
			if err != nil {
				return fmt.Errorf("check object %s: %w", key, err)
			}
		}
	}
	if o.missing > before {
		o.add(w)
	}
	return nil
}
