package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/objectstore"
)

// checkProgressObjects is how many checked objects pass between two progress
// reports of a long check.
const checkProgressObjects = 5000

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
	advice := "restore a newer backup, or omit -check-objects to accept the loss"
	if o.missing == o.objects {
		advice = "none of the checked objects was found, so check first that the store is available and holds this catalog's objects; otherwise " + advice
	}
	return fmt.Errorf("%d of %d checked objects that the backup references do not exist, so queries would fail over %s; %s: %w", o.missing, o.objects, list, advice, objectstore.ErrNotFound)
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
// in the first collection passes are skipped: their objects may be gone by
// design. An answer other than "not found" stops the check, because it does
// not tell whether the object exists; the error keeps what was found before.
func checkRestoredObjects(ctx context.Context, c *config.Config, db catalog.Repository, now time.Time) error {
	if c.Store.Type == "local" {
		// Opening a local store creates its directory. An absent one, such as
		// an unmounted disk, does not tell that the objects are gone.
		if _, err := os.Stat(c.Store.Path); err != nil { // #nosec G703 -- operator-configured store directory
			return fmt.Errorf("check the local store: %w", err)
		}
	}
	blobs, err := c.OpenBlobs()
	if err != nil {
		return err
	}
	if closer, ok := blobs.(interface{ Close() error }); ok {
		defer closer.Close()
	}
	readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	state, err := db.Status(readCtx)
	cancel()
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
			return errors.Join(fmt.Errorf("the object check is incomplete: %w", err), out.err())
		}
	}
	if err := out.err(); err != nil {
		return err
	}
	slog.Info("no checked object is missing", "objects", out.objects, "windows_past_cold_retention", out.expiredWindows)
	return nil
}

func (o *objectCheck) checkWindow(ctx context.Context, blobs objectstore.BlobStore, w catalog.Window) error {
	before := o.missing
	defer func() {
		if o.missing > before {
			o.add(w)
		}
	}()
	for _, ref := range w.Packs {
		if err := o.checkObject(ctx, blobs, ref.IndexKey, ref.IndexBytes); err != nil {
			return err
		}
		if err := o.checkObject(ctx, blobs, ref.DataKey, ref.DataBytes); err != nil {
			return err
		}
	}
	return nil
}

func (o *objectCheck) checkObject(ctx context.Context, blobs objectstore.BlobStore, key string, size int64) error {
	var err error
	if size == 0 {
		// A window imported from a JSON v2 catalog can reference an empty data
		// pack, and an empty object has no byte to request.
		_, err = objectstore.GetAtMost(ctx, blobs, key, 0)
	} else {
		_, err = blobs.GetRange(ctx, key, 0, 1)
	}
	missing := errors.Is(err, objectstore.ErrNotFound)
	if err != nil && !missing {
		return fmt.Errorf("check object %s: %w", key, err)
	}
	o.objects++
	if missing {
		o.missing++
	}
	if o.objects%checkProgressObjects == 0 {
		slog.Info("checking referenced objects", "objects", o.objects, "missing", o.missing)
	}
	return nil
}
