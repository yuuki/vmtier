package catalog

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
)

var _ Compactor = (*Postgres)(nil)
var _ Compactor = (*fencedPostgres)(nil)
var _ Backfiller = (*Postgres)(nil)
var _ Backfiller = (*fencedPostgres)(nil)

// CompactWindows refuses unfenced writes. Use Fenced with a live archiver
// lease, matching PublishWindow.
func (p *Postgres) CompactWindows(ctx context.Context, c Compaction) (uint64, error) {
	return 0, ErrLeaseRequired
}

func (p *fencedPostgres) CompactWindows(ctx context.Context, c Compaction) (uint64, error) {
	return p.Postgres.compactWindows(ctx, c, p.lease, checkCompactionMatch)
}

// BackfillWindow refuses unfenced writes. Use Fenced with a live archiver
// lease, matching PublishWindow.
func (p *Postgres) BackfillWindow(ctx context.Context, b Backfill) (uint64, error) {
	return 0, ErrLeaseRequired
}

// BackfillWindow atomically replaces the stored window [b.Start, b.End) with
// b.Packs under the catalog state lock and the archiver lease, exactly as
// CompactWindows replaces a span.
func (p *fencedPostgres) BackfillWindow(ctx context.Context, b Backfill) (uint64, error) {
	return p.Postgres.compactWindows(ctx, b.compaction(), p.lease, checkBackfillMatch)
}

// compactWindows atomically replaces contiguous stored windows in [c.Start,
// c.End) under the catalog state lock and archiver lease. Superseded pack keys
// enter the object ledger as unsettled retired keys and are settled in a
// separate transaction after commit (ADR 0014), so concurrent REPEATABLE READ
// readers finish before garbage collection can delete them.
func (p *Postgres) compactWindows(ctx context.Context, c Compaction, lease Lease, match replacementMatch) (uint64, error) {
	next, committed, err := p.compactWindowsTx(ctx, c, lease, match)
	if err != nil || !committed {
		return next, err
	}
	if err = p.settleAfterRetirement(ctx); err != nil {
		return next, fmt.Errorf("settle compacted retired objects: %w", err)
	}
	return next, nil
}

func (p *Postgres) compactWindowsTx(ctx context.Context, c Compaction, lease Lease, match replacementMatch) (uint64, bool, error) {
	tx, err := p.beginWriteTx(ctx)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()
	state, err := p.readStatus(ctx, tx, true)
	if err != nil {
		return 0, false, err
	}
	if err = p.validateLease(ctx, tx, lease); err != nil {
		return 0, false, err
	}
	pub, newDigest, err := validateCompaction(state.Contract, c)
	if err != nil {
		return 0, false, err
	}
	existing, err := scanCompactedSourceWindows(ctx, tx,
		`SELECT id,start_ms,end_ms,pack_count,digest FROM `+p.table("windows")+` WHERE tenant=$1 AND source_id=$2 AND start_ms>=$3 AND start_ms<$4 ORDER BY start_ms LIMIT $5`,
		c.Tenant, c.SourceID, c.Start, c.End, MaxCompactedWindows+1)
	if err != nil {
		return 0, false, err
	}
	replayed, err := match(existing, c, newDigest)
	if err != nil {
		return 0, false, err
	}
	if replayed {
		if err = p.validateLease(ctx, tx, lease); err != nil {
			return 0, false, err
		}
		return state.Generation, false, tx.Commit()
	}
	if state.Generation == math.MaxInt64 {
		return 0, false, errors.New("catalog generation exhausted")
	}
	incarnation, err := p.incarnation(ctx, tx)
	if err != nil {
		return 0, false, err
	}
	if err = p.consumePending(ctx, tx, pub); err != nil {
		return 0, false, err
	}
	next := state.Generation + 1
	if err = p.applyCompaction(ctx, tx, existing, pub, next, newDigest, incarnation); err != nil {
		return 0, false, err
	}
	if err = p.validateLease(ctx, tx, lease); err != nil {
		return 0, false, err
	}
	if err = tx.Commit(); err != nil {
		return 0, false, err
	}
	return next, true, nil
}

func (p *Postgres) applyCompaction(ctx context.Context, tx *sql.Tx, existing []compactedSourceWindow, pub Publication, next uint64, digest, incarnation string) error {
	var removed streamTotals
	for _, w := range existing {
		totals, err := p.retireWindow(ctx, tx, w.id, incarnation)
		if err != nil {
			return err
		}
		removed.add(totals)
	}
	var windowID int64
	if err := tx.QueryRowContext(ctx, `INSERT INTO `+p.table("windows")+`(tenant,source_id,start_ms,end_ms,generation,pack_count,digest) VALUES($1,$2,$3,$4,$5,$6,$7) RETURNING id`,
		pub.Tenant, pub.SourceID, pub.Start, pub.End, next, len(pub.Packs), digest).Scan(&windowID); err != nil {
		return err
	}
	for ordinal, ref := range pub.Packs {
		for _, key := range []string{ref.DataKey, ref.IndexKey} {
			if err := p.reserveObjectKey(ctx, tx, key, windowID); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO `+p.table("packs")+` VALUES($1,$2,$3,$4,$5,$6,$7,$8)`,
			windowID, ordinal, ref.DataKey, ref.IndexKey, ref.DataSHA256, ref.IndexSHA256, ref.DataBytes, ref.IndexBytes); err != nil {
			return err
		}
	}
	added := publicationTotals(pub.Packs)
	if _, err := tx.ExecContext(ctx, `UPDATE `+p.table("coverage")+` SET committed_packs=committed_packs+$3, committed_data_bytes=committed_data_bytes+$4, committed_index_bytes=committed_index_bytes+$5 WHERE tenant=$1 AND source_id=$2`,
		pub.Tenant, pub.SourceID, added.packs-removed.packs, added.dataBytes-removed.dataBytes, added.indexBytes-removed.indexBytes); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE `+p.table("catalog_state")+` SET generation=$1 WHERE singleton=1`, next)
	return err
}
