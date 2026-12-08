package catalog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lib/pq"
	"github.com/yuuki/vmtier/internal/objectstore"
)

var (
	_ ObjectLedger    = (*Postgres)(nil)
	_ MultipartLedger = (*Postgres)(nil)
)

// postgresNowMS is the database clock in Unix milliseconds. Every client of a
// shared catalog ages pending keys by this one clock.
const postgresNowMS = `(extract(epoch FROM clock_timestamp()) * 1000)::bigint`

// postgresUnsettledMS (9999-12-31T23:59:59.999Z) is the record time of a
// retired key whose age has not started. A retirement transaction writes it:
// the windows it removes stay visible to queries until it commits, which can
// be long after any time the transaction could read. settleRetiredObjects
// replaces it with the database clock in a later transaction, so garbage
// collection ages a retired key only from a time at which no query can still
// select its window.
const postgresUnsettledMS int64 = 253402300799999

// settleRetiredObjects starts the age of every committed retired key that is
// unsettled, or dated ahead of the database clock, at the database clock.
func (p *Postgres) settleRetiredObjects(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `UPDATE `+p.table("pending_objects")+` SET created_ms=`+postgresNowMS+` WHERE state=$1 AND created_ms > `+postgresNowMS, retiredState)
	return err
}

// postgresIncarnation identifies the database lineage a ledger record was
// written in: the cluster's system identifier, the current WAL timeline, and
// the database and schema OIDs. A point-in-time recovery or standby promotion
// starts a new timeline, and a dump restored elsewhere gets other OIDs or
// another system identifier. A catalog claims only pending keys of its own
// incarnation, so a restored or copied catalog sharing the bucket never deletes
// the objects of an attempt that the original may still have published.
const postgresIncarnation = `SELECT s.system_identifier::text || '/' || substr(pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_lsn()), 1, 8) || '/' ||
 (SELECT d.oid::text FROM pg_catalog.pg_database d WHERE d.datname = pg_catalog.current_database()) || '/' ||
 (SELECT n.oid::text FROM pg_catalog.pg_namespace n WHERE n.nspname = $1)
 FROM pg_catalog.pg_control_system() s`

// incarnation reads the current database incarnation in tx.
func (p *Postgres) incarnation(ctx context.Context, tx *sql.Tx) (string, error) {
	var out sql.NullString
	if err := tx.QueryRowContext(ctx, postgresIncarnation, p.schemaName).Scan(&out); err != nil {
		return "", fmt.Errorf("identify the PostgreSQL catalog incarnation (needs pg_control_system and pg_walfile_name): %w", err)
	}
	if !out.Valid || out.String == "" || len(out.String) > 256 {
		return "", errors.New("cannot identify the PostgreSQL catalog incarnation")
	}
	return out.String, nil
}

// RecordPendingObjects records keys and object sizes before their upload. It
// needs no lease: recording grants nothing, and publication still checks the
// lease.
func (p *Postgres) RecordPendingObjects(ctx context.Context, tenant string, objects []PendingObject) error {
	tx, err := p.beginWriteTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	state, err := p.readStatus(ctx, tx, false)
	if err != nil {
		return err
	}
	if err = validatePendingObjects(state.Contract, tenant, objects); err != nil {
		return err
	}
	incarnation, err := p.incarnation(ctx, tx)
	if err != nil {
		return err
	}
	for _, object := range objects {
		var published bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM `+p.table("object_keys")+` WHERE object_key=$1)`, object.Key).Scan(&published); err != nil {
			return err
		}
		if published {
			return fmt.Errorf("%w: object key is already recorded", ErrInvalidPublication)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO `+p.table("pending_objects")+`(object_key,created_ms,state,incarnation,object_bytes) VALUES($1,`+postgresNowMS+`,$2,$3,$4)`, object.Key, pendingState, incarnation, object.Bytes); err != nil {
			var pgErr *pq.Error
			if errors.As(err, &pgErr) && pgErr.Code == "23505" {
				return fmt.Errorf("%w: object key is already recorded", ErrInvalidPublication)
			}
			return err
		}
	}
	return tx.Commit()
}

// RecordMultipartUpload attaches uploadID to a pending key of the current
// database incarnation before any part is uploaded, failing with
// ErrUnrecordedObject if the key is not pending or already has an upload ID.
func (p *Postgres) RecordMultipartUpload(ctx context.Context, key, uploadID string) error {
	if !validObjectKey(key, "tenants/") {
		return fmt.Errorf("%w: invalid object key", ErrInvalidPublication)
	}
	if err := objectstore.ValidUploadID(uploadID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPublication, err)
	}
	tx, err := p.beginWriteTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Ledger writers read catalog_state before pending_objects (see upgradeFrom).
	state, err := p.readStatus(ctx, tx, false)
	if err != nil {
		return err
	}
	if err = checkClaimedKey(state.Contract, key); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPublication, err)
	}
	incarnation, err := p.incarnation(ctx, tx)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `UPDATE `+p.table("pending_objects")+` SET upload_id=$1 WHERE object_key=$2 AND state=$3 AND incarnation=$4 AND upload_id IS NULL`, uploadID, key, pendingState, incarnation)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrUnrecordedObject
	}
	return tx.Commit()
}

// ClaimUnpublishedObjects claims old pending keys. Rows that a concurrent
// publication has locked are skipped; a publication that waits for a claimed
// row finds it no longer pending and fails.
func (p *Postgres) ClaimUnpublishedObjects(ctx context.Context, minAge time.Duration, limit int) ([]string, error) {
	claimed, err := p.ClaimUnpublishedObjectsWithUploads(ctx, minAge, limit)
	if err != nil {
		return nil, err
	}
	keys := make([]string, len(claimed))
	for i, item := range claimed {
		keys[i] = item.Key
	}
	return keys, nil
}

// ClaimUnpublishedObjectsWithUploads claims old pending keys and returns each
// key with any recorded multipart upload ID.
func (p *Postgres) ClaimUnpublishedObjectsWithUploads(ctx context.Context, minAge time.Duration, limit int) ([]ClaimedObject, error) {
	if err := validateClaim(minAge, limit); err != nil {
		return nil, err
	}
	tx, err := p.beginWriteTx(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	state, err := p.readStatus(ctx, tx, false)
	if err != nil {
		return nil, err
	}
	incarnation, err := p.incarnation(ctx, tx)
	if err != nil {
		return nil, err
	}
	// Start the age of retired keys whose retirement committed but was not
	// settled (the retiring process failed after its commit). They become
	// claimable only after their minimum age from now.
	if err = p.settleRetiredObjects(ctx, tx); err != nil {
		return nil, err
	}
	// Claimed keys order by their last claim or deferral, unclaimed keys by
	// their record time: a key whose deletion keeps failing moves behind the
	// keys recorded before its last attempt and cannot starve them. Pending
	// keys of another database incarnation are never claimed.
	claimed, err := scanClaimedObjects(ctx, tx, `WITH old AS (
 SELECT object_key FROM `+p.table("pending_objects")+`
 WHERE state=$4 OR (state=$1 AND incarnation=$5 AND created_ms <= `+postgresNowMS+` - $2) OR (state=$6 AND created_ms <= `+postgresNowMS+` - $7)
 ORDER BY created_ms, object_key LIMIT $3 FOR UPDATE SKIP LOCKED)
UPDATE `+p.table("pending_objects")+` AS ledger
 SET state=$4, created_ms=CASE WHEN ledger.state=$4 THEN ledger.created_ms ELSE `+postgresNowMS+` END
 FROM old WHERE ledger.object_key = old.object_key RETURNING ledger.object_key, ledger.upload_id`,
		pendingState, minAge.Milliseconds(), limit, deletingState, incarnation, retiredState, retiredAge(minAge).Milliseconds())
	if err != nil {
		return nil, err
	}
	if err = p.verifyClaimedObjects(ctx, tx, state.Contract, claimed); err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return claimed, nil
}

func (p *Postgres) verifyClaimedObjects(ctx context.Context, tx *sql.Tx, contract Contract, claimed []ClaimedObject) error {
	for _, item := range claimed {
		if err := checkClaimedKey(contract, item.Key); err != nil {
			return err
		}
		if item.UploadID != "" {
			if err := objectstore.ValidUploadID(item.UploadID); err != nil {
				return errors.New("catalog object ledger holds an invalid multipart upload ID")
			}
		}
		// Publication consumes pending records, so a published key here means
		// a damaged ledger. Refuse to direct any deletion at a published object.
		var published bool
		if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM `+p.table("object_keys")+` WHERE object_key=$1)`, item.Key).Scan(&published); err != nil {
			return err
		}
		if published {
			return errors.New("catalog object ledger claims a published object key")
		}
	}
	return nil
}

// ForgetDeletedObjects removes claimed records after their objects are deleted.
func (p *Postgres) ForgetDeletedObjects(ctx context.Context, keys []string) error {
	keys, err := validateForget(keys)
	if err != nil || len(keys) == 0 {
		return err
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = p.readStatus(ctx, tx, false); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `DELETE FROM `+p.table("pending_objects")+` WHERE object_key = ANY($1) AND state=$2`, pq.Array(keys), deletingState); err != nil {
		return err
	}
	return tx.Commit()
}

// DeferClaimedObjects moves claimed keys behind the others.
func (p *Postgres) DeferClaimedObjects(ctx context.Context, keys []string) error {
	keys, err := validateForget(keys)
	if err != nil || len(keys) == 0 {
		return err
	}
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = p.readStatus(ctx, tx, false); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE `+p.table("pending_objects")+` SET created_ms=greatest(created_ms, `+postgresNowMS+`) WHERE object_key = ANY($1) AND state=$2`, pq.Array(keys), deletingState); err != nil {
		return err
	}
	return tx.Commit()
}

// UnpublishedObjects counts the ledger's records in each state and sums their
// recorded sizes.
func (p *Postgres) UnpublishedObjects(ctx context.Context) (UnpublishedObjectCounts, error) {
	var out UnpublishedObjectCounts
	tx, err := p.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if _, err = p.readStatus(ctx, tx, false); err != nil {
		return out, err
	}
	incarnation, err := p.incarnation(ctx, tx)
	if err != nil {
		return out, err
	}
	// sum(bigint) is numeric; the bounded sizes and key counts keep every sum
	// far below the int64 range.
	if err = tx.QueryRowContext(ctx, `WITH ledger AS (
 SELECT CASE WHEN state=$2 AND incarnation<>$1 THEN 'foreign' ELSE state END AS state, object_bytes FROM `+p.table("pending_objects")+`)
SELECT count(*) FILTER (WHERE state=$2), count(*) FILTER (WHERE state=$3), count(*) FILTER (WHERE state=$4), count(*) FILTER (WHERE state='foreign'),
 coalesce(sum(object_bytes) FILTER (WHERE state=$2),0)::bigint, coalesce(sum(object_bytes) FILTER (WHERE state=$3),0)::bigint,
 coalesce(sum(object_bytes) FILTER (WHERE state=$4),0)::bigint, coalesce(sum(object_bytes) FILTER (WHERE state='foreign'),0)::bigint,
 count(*) FILTER (WHERE state=$2 AND object_bytes IS NULL), count(*) FILTER (WHERE state=$3 AND object_bytes IS NULL),
 count(*) FILTER (WHERE state=$4 AND object_bytes IS NULL), count(*) FILTER (WHERE state='foreign' AND object_bytes IS NULL)
 FROM ledger`, incarnation, pendingState, retiredState, deletingState).Scan(&out.Pending, &out.Retired, &out.Deleting, &out.Foreign,
		&out.Bytes.Pending, &out.Bytes.Retired, &out.Bytes.Deleting, &out.Bytes.Foreign,
		&out.Unsized.Pending, &out.Unsized.Retired, &out.Unsized.Deleting, &out.Unsized.Foreign); err != nil {
		return UnpublishedObjectCounts{}, err
	}
	return out, tx.Commit()
}

var (
	_ Retainer      = (*Postgres)(nil)
	_ BatchRetainer = (*Postgres)(nil)
)

// RetireWindows removes the oldest windows below the retention boundary of
// the database clock in one transaction. It takes the catalog state row lock
// first, as publication and lease changes do, so it is serialized with them.
// It needs no lease: it never publishes, and repeating it after another
// process retired the same windows is a no-op. The retired keys' age starts
// after the commit (postgresUnsettledMS), not at a time inside the
// transaction, when queries could still select the windows.
func (p *Postgres) RetireWindows(ctx context.Context, retention time.Duration, limit int) (int, error) {
	n, _, err := p.RetireWindowBatch(ctx, retention, limit)
	return n, err
}

// RetireWindowBatch retires up to limit window rows and returns the count of
// retired base contract windows plus whether the row limit was hit.
func (p *Postgres) RetireWindowBatch(ctx context.Context, retention time.Duration, limit int) (int, bool, error) {
	if err := validateRetirement(retention, limit); err != nil {
		return 0, false, err
	}
	retired, more, err := p.retireWindowsTx(ctx, retention, limit)
	if err != nil || retired == 0 {
		return retired, more, err
	}
	// The windows left the catalog at the commit: start their keys' age in a
	// transaction after it. If this fails, the keys stay unsettled, and the
	// next claim settles them before it ages them.
	if err = p.settleAfterRetirement(ctx); err != nil {
		return retired, more, fmt.Errorf("settle retired objects: %w", err)
	}
	return retired, more, nil
}

func (p *Postgres) retireWindowsTx(ctx context.Context, retention time.Duration, limit int) (int, bool, error) {
	tx, err := p.beginWriteTx(ctx)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()
	state, err := p.readStatus(ctx, tx, true)
	if err != nil {
		return 0, false, err
	}
	var now int64
	if err = tx.QueryRowContext(ctx, `SELECT `+postgresNowMS).Scan(&now); err != nil {
		return 0, false, err
	}
	before, ok := retirementBound(state.Contract, now, retention)
	if !ok {
		return 0, false, nil
	}
	windows, err := p.retiredWindows(ctx, tx, before, limit)
	if err != nil {
		return 0, false, err
	}
	starts, err := streamRetirements(state.Coverage, windows)
	if err != nil {
		return 0, false, err
	}
	incarnation, err := p.incarnation(ctx, tx)
	if err != nil {
		return 0, false, err
	}
	if err = p.applyRetirements(ctx, tx, windows, starts, incarnation); err != nil {
		return 0, false, err
	}
	if len(windows) == 0 {
		return 0, false, nil
	}
	retiredBase := retiredBaseWindowCount(state.Contract, windows)
	if _, err = tx.ExecContext(ctx, `UPDATE `+p.table("catalog_state")+` SET retired_windows=retired_windows+$1 WHERE singleton=1`, retiredBase); err != nil {
		return 0, false, err
	}
	if err = tx.Commit(); err != nil {
		return 0, false, err
	}
	return int(retiredBase), len(windows) == limit, nil
}

func (p *Postgres) applyRetirements(ctx context.Context, tx *sql.Tx, windows []retiredWindow, starts map[string]int64, incarnation string) error {
	removed := make(map[string]streamTotals, len(starts))
	for _, w := range windows {
		totals, err := p.retireWindow(ctx, tx, w.id, incarnation)
		if err != nil {
			return err
		}
		key := w.tenant + "\x00" + w.sourceID
		sum := removed[key]
		sum.add(totals)
		removed[key] = sum
	}
	for key, start := range starts {
		tenant, source, _ := strings.Cut(key, "\x00")
		r := removed[key]
		if _, err := tx.ExecContext(ctx, `UPDATE `+p.table("coverage")+` SET start_ms=$1, committed_packs=committed_packs-$4, committed_data_bytes=committed_data_bytes-$5, committed_index_bytes=committed_index_bytes-$6 WHERE tenant=$2 AND source_id=$3`,
			start, tenant, source, r.packs, r.dataBytes, r.indexBytes); err != nil {
			return err
		}
	}
	return nil
}

// settleAfterRetirement settles retired keys in their own transaction.
func (p *Postgres) settleAfterRetirement(ctx context.Context) error {
	tx, err := p.beginWriteTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Ledger writers read the catalog state first (see upgradeFrom).
	if _, err = p.readStatus(ctx, tx, false); err != nil {
		return err
	}
	if err = p.settleRetiredObjects(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// retiredWindows reads up to limit windows that end at or before before,
// oldest end first, through the end-time index. Within any stream spans are
// contiguous and non-overlapping, so end order equals start order.
func (p *Postgres) retiredWindows(ctx context.Context, tx *sql.Tx, before int64, limit int) ([]retiredWindow, error) {
	return scanRetiredWindows(ctx, tx, `SELECT id,tenant,source_id,start_ms,end_ms FROM `+p.table("windows")+` WHERE end_ms<=$1 ORDER BY end_ms,start_ms,tenant,source_id LIMIT $2`, before, limit)
}

// retireWindow moves a window's object keys, with the sizes of their pack
// descriptors, to the ledger as unsettled retired keys, removes the window
// with its packs and key reservations, and returns its totals.
func (p *Postgres) retireWindow(ctx context.Context, tx *sql.Tx, id int64, incarnation string) (streamTotals, error) {
	var totals streamTotals
	if err := tx.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(data_bytes),0)::bigint,coalesce(sum(index_bytes),0)::bigint FROM `+p.table("packs")+` WHERE window_id=$1`, id).Scan(&totals.packs, &totals.dataBytes, &totals.indexBytes); err != nil {
		return totals, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO `+p.table("pending_objects")+`(object_key,created_ms,state,incarnation,object_bytes)
 SELECT k.object_key, $4, $2, ($3)::text, coalesce(d.data_bytes, i.index_bytes) FROM `+p.table("object_keys")+` k
 LEFT JOIN `+p.table("packs")+` d ON d.data_key=k.object_key LEFT JOIN `+p.table("packs")+` i ON i.index_key=k.object_key
 WHERE k.window_id=$1`, id, retiredState, incarnation, postgresUnsettledMS); err != nil {
		return totals, fmt.Errorf("record retired objects: %w", err)
	}
	for _, table := range []string{"packs", "object_keys"} {
		if _, err := tx.ExecContext(ctx, `DELETE FROM `+p.table(table)+` WHERE window_id=$1`, id); err != nil {
			return totals, err
		}
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM `+p.table("windows")+` WHERE id=$1`, id)
	return totals, err
}

var _ StreamAdder = (*Postgres)(nil)

// AddStreams adds the streams of new tenants or sources in one transaction
// under the catalog state row lock, which orders it with publications. It
// needs no lease: a running archiver with the earlier configuration keeps
// archiving the streams it knows, whose contract the new one covers.
func (p *Postgres) AddStreams(ctx context.Context, next Contract) ([]StreamCoverage, error) {
	tx, err := p.beginWriteTx(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	state, err := p.readStatus(ctx, tx, true)
	if err != nil {
		return nil, err
	}
	var now int64
	if err = tx.QueryRowContext(ctx, `SELECT `+postgresNowMS).Scan(&now); err != nil {
		return nil, err
	}
	added, err := newStreams(state.Contract, next, streamOrigin(state.Contract, now))
	if err != nil {
		return nil, err
	}
	for _, stream := range added {
		if _, err = tx.ExecContext(ctx, `INSERT INTO `+p.table("coverage")+`(tenant,source_id,end_ms,start_ms) VALUES($1,$2,$3,$4)`, stream.Tenant, stream.SourceID, stream.End, stream.Start); err != nil {
			return nil, err
		}
	}
	encoded, err := json.Marshal(canonicalContract(next))
	if err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE `+p.table("catalog_state")+` SET contract_json=$1 WHERE singleton=1`, string(encoded)); err != nil {
		return nil, err
	}
	if _, err = p.readStatus(ctx, tx, false); err != nil {
		return nil, err
	}
	return added, tx.Commit()
}
