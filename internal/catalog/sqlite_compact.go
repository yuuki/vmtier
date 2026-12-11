package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
)

var _ Compactor = (*SQLite)(nil)
var _ Backfiller = (*SQLite)(nil)

// CompactWindows atomically replaces contiguous stored windows in [c.Start,
// c.End) with a single compacted span referencing c.Packs. New pack keys must
// be pending in the object ledger and are consumed; superseded pack keys move
// to the ledger as retired for deferred deletion after MinRetiredObjectAge.
func (s *SQLite) CompactWindows(ctx context.Context, c Compaction) (uint64, error) {
	return s.replaceWindows(ctx, c, checkCompactionMatch)
}

// BackfillWindow atomically replaces the stored window [b.Start, b.End) with
// b.Packs. It consumes the new pending keys and retires the superseded ones
// exactly as CompactWindows does.
func (s *SQLite) BackfillWindow(ctx context.Context, b Backfill) (uint64, error) {
	return s.replaceWindows(ctx, b.compaction(), checkBackfillMatch)
}

func (s *SQLite) replaceWindows(ctx context.Context, c Compaction, match replacementMatch) (uint64, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	state, err := readSQLiteStatus(ctx, tx, s.id)
	if err != nil {
		return 0, err
	}
	pub, newDigest, err := validateCompaction(state.Contract, c)
	if err != nil {
		return 0, err
	}
	existing, err := scanCompactedSourceWindows(ctx, tx,
		`SELECT id,start_ms,end_ms,pack_count,digest FROM windows WHERE tenant=? AND source_id=? AND start_ms>=? AND start_ms<? ORDER BY start_ms LIMIT ?`,
		c.Tenant, c.SourceID, c.Start, c.End, MaxCompactedWindows+1)
	if err != nil {
		return 0, err
	}
	replayed, err := match(existing, c, newDigest)
	if err != nil {
		return 0, err
	}
	if replayed {
		return state.Generation, tx.Commit()
	}
	if state.Generation == math.MaxInt64 {
		return 0, errors.New("catalog generation exhausted")
	}
	now := s.now().UnixMilli()
	if now < 0 {
		return 0, errors.New("catalog clock is before the Unix epoch")
	}
	next := state.Generation + 1
	if err = s.applyCompaction(ctx, tx, existing, pub, next, newDigest, now); err != nil {
		return 0, err
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return next, nil
}

func (s *SQLite) applyCompaction(ctx context.Context, tx *sql.Tx, existing []compactedSourceWindow, pub Publication, next uint64, digest string, now int64) error {
	for _, ref := range pub.Packs {
		for _, key := range []string{ref.DataKey, ref.IndexKey} {
			if err := useSQLiteObjectKey(ctx, tx, key); err != nil {
				return err
			}
		}
	}
	var removed streamTotals
	for _, w := range existing {
		totals, err := s.retireWindow(ctx, tx, w.id, now)
		if err != nil {
			return err
		}
		removed.add(totals)
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO windows(tenant,source_id,start_ms,end_ms,generation,pack_count,digest) VALUES(?,?,?,?,?,?,?)`,
		pub.Tenant, pub.SourceID, pub.Start, pub.End, next, len(pub.Packs), digest)
	if err != nil {
		return err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return err
	}
	for ordinal, ref := range pub.Packs {
		if _, err = tx.ExecContext(ctx, `INSERT INTO packs VALUES(?,?,?,?,?,?,?,?)`,
			id, ordinal, ref.DataKey, ref.IndexKey, ref.DataSHA256, ref.IndexSHA256, ref.DataBytes, ref.IndexBytes); err != nil {
			return err
		}
	}
	added := publicationTotals(pub.Packs)
	if _, err = tx.ExecContext(ctx, `UPDATE coverage SET committed_packs=committed_packs+?, committed_data_bytes=committed_data_bytes+?, committed_index_bytes=committed_index_bytes+? WHERE tenant=? AND source_id=?`,
		added.packs-removed.packs, added.dataBytes-removed.dataBytes, added.indexBytes-removed.indexBytes, pub.Tenant, pub.SourceID); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE catalog_state SET generation=? WHERE singleton=1`, next)
	if err != nil {
		return fmt.Errorf("advance catalog generation for compaction: %w", err)
	}
	return nil
}
