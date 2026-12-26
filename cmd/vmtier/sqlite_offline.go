package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

func runSQLiteOffline(ctx context.Context, operation string, c *config.Config) error {
	if operation != "inspect" && operation != "verify" {
		return errors.New("SQLite archive and gateway share one owner; use vmtier serve -config FILE")
	}
	db, err := openConfiguredSQLite(ctx, c)
	if err != nil {
		return err
	}
	defer db.Close()
	if operation == "inspect" {
		return printCatalogStatus(ctx, db)
	}
	return verifyRepository(ctx, c, db)
}

// PostgreSQL metadata inspection is online. A verification pass fixes its
// coverage prefix at the initial snapshot; later publications are not included.
func runPostgresMaintenance(ctx context.Context, operation string, c *config.Config) error {
	if operation != "inspect" && operation != "verify" {
		return errors.New("PostgreSQL archiving requires fenced ownership; use vmtier serve -config FILE")
	}
	db, err := openConfiguredRepository(ctx, c)
	if err != nil {
		return err
	}
	defer db.Close()
	if operation == "inspect" {
		readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		return printCatalogStatus(readCtx, db)
	}
	return verifyRepository(ctx, c, db)
}

func verifyRepository(ctx context.Context, c *config.Config, db catalog.Repository) error {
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
	if state.Generation == 0 {
		return errors.New("no committed catalog windows to verify")
	}
	// Verify each stream's initially observed [start, end) range one span at a
	// time so compacted multi-window spans are verified once and spans
	// compacted concurrently on PostgreSQL are still verified.
	for _, stream := range state.Coverage {
		if err := verifyStreamWindows(ctx, db, blobs, state, stream); err != nil {
			return err
		}
	}
	return json.NewEncoder(os.Stdout).Encode(state)
}

func verifyStreamWindows(ctx context.Context, db catalog.Repository, blobs objectstore.BlobStore, state catalog.Status, stream catalog.StreamCoverage) error {
	return eachStreamWindow(ctx, db, state, stream, func(window catalog.Window) error {
		for _, ref := range window.Packs {
			if err := verifyCatalogPack(ctx, blobs, window, ref); err != nil {
				return fmt.Errorf("verify tenant %s source %s window %d: %w", stream.Tenant, window.SourceID, window.Start, err)
			}
		}
		return nil
	})
}

// eachStreamWindow calls visit for every stored window of the stream's
// observed range in time order, outside any catalog transaction.
func eachStreamWindow(ctx context.Context, db catalog.Repository, state catalog.Status, stream catalog.StreamCoverage, visit func(catalog.Window) error) error {
	for start := max(stream.Start, state.Contract.CoverageStart); start < stream.End; {
		end := start + state.Contract.WindowMS
		if end <= start {
			return errors.New("window interval overflows")
		}
		readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		plan, err := db.Select(readCtx, catalog.Selection{Tenant: stream.Tenant, SourceID: stream.SourceID, Start: start, End: end})
		cancel()
		if err != nil {
			return err
		}
		next := end
		for _, window := range plan.Windows {
			if err := visit(window); err != nil {
				return err
			}
			if window.End > next {
				next = window.End
			}
		}
		start = next
	}
	return nil
}

func verifyCatalogPack(ctx context.Context, blobs objectstore.BlobStore, window catalog.Window, ref catalog.PackRef) error {
	b, err := objectstore.GetAtMost(ctx, blobs, ref.IndexKey, ref.IndexBytes)
	if err != nil {
		return err
	}
	if int64(len(b)) != ref.IndexBytes || pack.Sum(b) != ref.IndexSHA256 {
		return errors.New("index size/checksum mismatch")
	}
	idx, err := pack.ParseIndex(b, pack.Limits{})
	if err != nil {
		return err
	}
	if idx.Tenant.String() != window.Tenant || idx.Start != window.Start || idx.End != window.End || idx.Size != ref.DataBytes || idx.SHA256 != ref.DataSHA256 || !ref.Names.Agree(idx.Series) {
		return errors.New("index disagrees with catalog descriptor")
	}
	return verifyPackData(ctx, blobs, ref.DataKey, idx)
}
