package catalog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/yuuki/vmtier/internal/objectstore"
)

var (
	_ ObjectLedger    = (*SQLite)(nil)
	_ MultipartLedger = (*SQLite)(nil)
)

// RecordPendingObjects records keys and object sizes before their upload in a
// short transaction.
func (s *SQLite) RecordPendingObjects(ctx context.Context, tenant string, objects []PendingObject) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	state, err := s.readStatus(ctx, tx)
	if err != nil {
		return err
	}
	if err = validatePendingObjects(state.Contract, tenant, objects); err != nil {
		return err
	}
	created := s.now().UnixMilli()
	if created < 0 {
		return errors.New("catalog clock is before the Unix epoch")
	}
	for _, object := range objects {
		var known bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM packs WHERE data_key=? OR index_key=?) OR EXISTS(SELECT 1 FROM pending_objects WHERE object_key=?)`, object.Key, object.Key, object.Key).Scan(&known); err != nil {
			return err
		}
		if known {
			return fmt.Errorf("%w: object key is already recorded", ErrInvalidPublication)
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO pending_objects(object_key,created_ms,state,object_bytes) VALUES(?,?,?,?)`, object.Key, created, pendingState, object.Bytes); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// RecordMultipartUpload attaches uploadID to a pending key before any part is
// uploaded, failing with ErrUnrecordedObject if the key is not pending or
// already has an upload ID.
func (s *SQLite) RecordMultipartUpload(ctx context.Context, key, uploadID string) error {
	if !validObjectKey(key, "tenants/") {
		return fmt.Errorf("%w: invalid object key", ErrInvalidPublication)
	}
	if err := objectstore.ValidUploadID(uploadID); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPublication, err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	state, err := s.readStatus(ctx, tx)
	if err != nil {
		return err
	}
	if err = checkClaimedKey(state.Contract, key); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPublication, err)
	}
	res, err := tx.ExecContext(ctx, `UPDATE pending_objects SET upload_id=? WHERE object_key=? AND state=? AND upload_id IS NULL`, uploadID, key, pendingState)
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

// ClaimUnpublishedObjects claims old pending keys in one transaction. The
// single connection serializes it with publication.
func (s *SQLite) ClaimUnpublishedObjects(ctx context.Context, minAge time.Duration, limit int) ([]string, error) {
	claimed, err := s.ClaimUnpublishedObjectsWithUploads(ctx, minAge, limit)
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
func (s *SQLite) ClaimUnpublishedObjectsWithUploads(ctx context.Context, minAge time.Duration, limit int) ([]ClaimedObject, error) {
	if err := validateClaim(minAge, limit); err != nil {
		return nil, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	state, err := readSQLiteStatus(ctx, tx, s.id)
	if err != nil {
		return nil, err
	}
	now := s.now().UnixMilli()
	if now < 0 {
		return nil, errors.New("catalog clock is before the Unix epoch")
	}
	// Claimed keys order by their last claim or deferral, unclaimed keys by
	// their record time: a key whose deletion keeps failing moves behind the
	// keys recorded before its last attempt and cannot starve them.
	claimed, err := scanClaimedObjects(ctx, tx, `SELECT object_key, state, upload_id FROM pending_objects WHERE state=? OR (state=? AND created_ms<=?) OR (state=? AND created_ms<=?) ORDER BY created_ms,object_key LIMIT ?`,
		deletingState, pendingState, now-minAge.Milliseconds(), retiredState, now-retiredAge(minAge).Milliseconds(), limit)
	if err != nil {
		return nil, err
	}
	for _, item := range claimed {
		if _, err = tx.ExecContext(ctx, `UPDATE pending_objects SET state=?, created_ms=? WHERE object_key=? AND state IN (?,?)`, deletingState, now, item.Key, pendingState, retiredState); err != nil {
			return nil, err
		}
	}
	for _, item := range claimed {
		if err = checkClaimedKey(state.Contract, item.Key); err != nil {
			return nil, err
		}
		// Publication consumes pending records, so a published key here means
		// a damaged ledger. Refuse to direct any deletion at a published object.
		var published bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM packs WHERE data_key=? OR index_key=?)`, item.Key, item.Key).Scan(&published); err != nil {
			return nil, err
		}
		if published {
			return nil, errors.New("catalog object ledger claims a published object key")
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return claimed, nil
}

func scanClaimedObjects(ctx context.Context, tx *sql.Tx, query string, args ...any) ([]ClaimedObject, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ClaimedObject
	for rows.Next() {
		var key, state string
		var uploadID sql.NullString
		if err = rows.Scan(&key, &state, &uploadID); err != nil {
			return nil, err
		}
		if !validLedgerUploadID(state, uploadID) {
			return nil, errors.New("catalog object ledger holds an invalid multipart upload ID")
		}
		out = append(out, ClaimedObject{Key: key, UploadID: uploadID.String})
	}
	return out, rows.Err()
}

// ForgetDeletedObjects removes claimed records after their objects are deleted.
func (s *SQLite) ForgetDeletedObjects(ctx context.Context, keys []string) error {
	keys, err := validateForget(keys)
	if err != nil || len(keys) == 0 {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = readSQLiteStatus(ctx, tx, s.id); err != nil {
		return err
	}
	for _, key := range keys {
		if _, err = tx.ExecContext(ctx, `DELETE FROM pending_objects WHERE object_key=? AND state=?`, key, deletingState); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// DeferClaimedObjects moves claimed keys behind the others.
func (s *SQLite) DeferClaimedObjects(ctx context.Context, keys []string) error {
	keys, err := validateForget(keys)
	if err != nil || len(keys) == 0 {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = readSQLiteStatus(ctx, tx, s.id); err != nil {
		return err
	}
	now := s.now().UnixMilli()
	for _, key := range keys {
		if _, err = tx.ExecContext(ctx, `UPDATE pending_objects SET created_ms=max(created_ms,?) WHERE object_key=? AND state=?`, now, key, deletingState); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// UnpublishedObjects counts the ledger's records in each state and sums their
// recorded sizes.
func (s *SQLite) UnpublishedObjects(ctx context.Context) (UnpublishedObjectCounts, error) {
	var out UnpublishedObjectCounts
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	if _, err = readSQLiteStatus(ctx, tx, s.id); err != nil {
		return out, err
	}
	if err = tx.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE state='pending'), count(*) FILTER (WHERE state='retired'), count(*) FILTER (WHERE state='deleting'),
 coalesce(sum(object_bytes) FILTER (WHERE state='pending'),0), coalesce(sum(object_bytes) FILTER (WHERE state='retired'),0), coalesce(sum(object_bytes) FILTER (WHERE state='deleting'),0),
 count(*) FILTER (WHERE state='pending' AND object_bytes IS NULL), count(*) FILTER (WHERE state='retired' AND object_bytes IS NULL), count(*) FILTER (WHERE state='deleting' AND object_bytes IS NULL)
 FROM pending_objects`).Scan(&out.Pending, &out.Retired, &out.Deleting, &out.Bytes.Pending, &out.Bytes.Retired, &out.Bytes.Deleting, &out.Unsized.Pending, &out.Unsized.Retired, &out.Unsized.Deleting); err != nil {
		return UnpublishedObjectCounts{}, err
	}
	return out, tx.Commit()
}

// UpgradeSQLite explicitly upgrades an offline schema 1, 2, 3 or 4 catalog to
// schema 5 and returns the upgraded status. Schema 2 added the object ledger
// and the retention columns; schema 3 added the ledger's object sizes (which
// keys recorded earlier do not get) and the stream totals; schema 4 added the
// windows_end index for multi-window compaction and retention; schema 5 adds
// the ledger's multipart upload_id column. It holds the directory lock
// throughout, so a live service refuses it; take a backup first. A file that
// fails SQLite's integrity check is refused before anything is written.
// Repeating a completed upgrade verifies the current state and recomputes the
// stream totals.
func UpgradeSQLite(ctx context.Context, dir, id string) (Status, error) {
	return upgradeSQLite(ctx, dir, id, 0)
}

// upgradeSQLite is UpgradeSQLite; a nonzero from requires the stored schema
// to be from, as a restore requires it to be the one its metadata records.
func upgradeSQLite(ctx context.Context, dir, id string, from int) (Status, error) {
	s, err := openSQLiteFile(ctx, dir, id)
	if err != nil {
		return Status{}, err
	}
	defer s.Close()
	if err = s.quickCheck(ctx); err != nil {
		return Status{}, err
	}
	if err = s.upgrade(ctx, from); err != nil {
		return Status{}, err
	}
	status, err := s.Status(ctx)
	if err != nil {
		return Status{}, err
	}
	return status, s.Close()
}

// upgrade applies the changes from schema 1, 2, 3 or 4 in one transaction. A
// nonzero from requires the stored schema to be from.
func (s *SQLite) upgrade(ctx context.Context, from int) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version int
	if err = tx.QueryRowContext(ctx, `SELECT schema_version FROM catalog_state WHERE singleton=1`).Scan(&version); err != nil {
		return fmt.Errorf("read initialized SQLite catalog: %w", err)
	}
	if from != 0 && version != from {
		return fmt.Errorf("stored catalog schema %d differs from the expected schema %d", version, from)
	}
	switch {
	case version == SQLiteSchemaVersion:
		// A current catalog keeps its state; only its derived stream totals
		// are recomputed, which repairs any drift.
		if _, err = readSQLiteStatus(ctx, tx, s.id); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, streamTotalsBackfillSQL("coverage", "windows", "packs")); err != nil {
			return err
		}
		return tx.Commit()
	case version > SQLiteSchemaVersion:
		return schemaVersionError(version, SQLiteSchemaVersion)
	case version < 1:
		return errors.New("unsupported SQLite catalog upgrade source schema")
	}
	old, err := readSQLiteStatusVersion(ctx, tx, s.id, version)
	if err != nil {
		return err
	}
	if err = s.upgradeFrom(ctx, tx, version, old.Contract.CoverageStart); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE catalog_state SET schema_version=? WHERE singleton=1`, SQLiteSchemaVersion); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *SQLite) upgradeFrom(ctx context.Context, tx *sql.Tx, version int, coverageStart int64) error {
	if version == 1 {
		// The ledger is created with its schema 5 columns and indexes.
		if _, err := tx.ExecContext(ctx, sqlitePendingSchema+sqliteRetentionUpgrade); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE coverage SET start_ms=?`, coverageStart); err != nil {
			return err
		}
	} else {
		if version == 2 {
			if _, err := tx.ExecContext(ctx, sqliteObjectBytesUpgrade); err != nil {
				return err
			}
		}
		if version < 5 {
			if _, err := tx.ExecContext(ctx, sqliteUploadIDUpgrade); err != nil {
				return err
			}
		}
		if version < 4 {
			if _, err := tx.ExecContext(ctx, sqliteCompactionUpgrade); err != nil {
				return err
			}
		}
	}
	if version < 3 {
		if _, err := tx.ExecContext(ctx, sqliteStreamTotalsUpgrade); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, sqliteNameRangeUpgrade); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, streamTotalsBackfillSQL("coverage", "windows", "packs"))
	return err
}

var (
	_ Retainer      = (*SQLite)(nil)
	_ BatchRetainer = (*SQLite)(nil)
)

// RetireWindows removes the oldest windows below the retention boundary of
// the catalog's clock in one transaction.
func (s *SQLite) RetireWindows(ctx context.Context, retention time.Duration, limit int) (int, error) {
	n, _, err := s.RetireWindowBatch(ctx, retention, limit)
	return n, err
}

// RetireWindowBatch retires up to limit window rows and returns the count of
// retired base contract windows plus whether the row limit was hit.
func (s *SQLite) RetireWindowBatch(ctx context.Context, retention time.Duration, limit int) (int, bool, error) {
	if err := validateRetirement(retention, limit); err != nil {
		return 0, false, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, false, err
	}
	defer tx.Rollback()
	state, err := readSQLiteStatus(ctx, tx, s.id)
	if err != nil {
		return 0, false, err
	}
	now := s.now().UnixMilli()
	before, ok := retirementBound(state.Contract, now, retention)
	if !ok {
		return 0, false, nil
	}
	windows, err := sqliteRetiredWindows(ctx, tx, before, limit)
	if err != nil {
		return 0, false, err
	}
	starts, err := streamRetirements(state.Coverage, windows)
	if err != nil {
		return 0, false, err
	}
	removed := make(map[string]streamTotals, len(starts))
	for _, w := range windows {
		totals, err := s.retireWindow(ctx, tx, w.id, now)
		if err != nil {
			return 0, false, err
		}
		key := w.tenant + "\x00" + w.sourceID
		sum := removed[key]
		sum.add(totals)
		removed[key] = sum
	}
	for key, start := range starts {
		tenant, source, _ := strings.Cut(key, "\x00")
		r := removed[key]
		if _, err = tx.ExecContext(ctx, `UPDATE coverage SET start_ms=?, committed_packs=committed_packs-?, committed_data_bytes=committed_data_bytes-?, committed_index_bytes=committed_index_bytes-? WHERE tenant=? AND source_id=?`,
			start, r.packs, r.dataBytes, r.indexBytes, tenant, source); err != nil {
			return 0, false, err
		}
	}
	if len(windows) == 0 {
		return 0, false, nil
	}
	retiredBase := retiredBaseWindowCount(state.Contract, windows)
	if _, err = tx.ExecContext(ctx, `UPDATE catalog_state SET retired_windows=retired_windows+? WHERE singleton=1`, retiredBase); err != nil {
		return 0, false, err
	}
	if err = tx.Commit(); err != nil {
		return 0, false, err
	}
	return int(retiredBase), len(windows) == limit, nil
}

// sqliteRetiredWindows reads up to limit windows that end at or before before,
// oldest end first, through the end-time index. Within any stream spans are
// contiguous and non-overlapping, so end order equals start order.
func sqliteRetiredWindows(ctx context.Context, tx *sql.Tx, before int64, limit int) ([]retiredWindow, error) {
	return scanRetiredWindows(ctx, tx, `SELECT id,tenant,source_id,start_ms,end_ms FROM windows WHERE end_ms<=? ORDER BY end_ms,start_ms,tenant,source_id LIMIT ?`, before, limit)
}

// retireWindow moves a window's object keys, with the sizes of their pack
// descriptors, to the ledger, removes the window and returns its totals.
func (s *SQLite) retireWindow(ctx context.Context, tx *sql.Tx, id, created int64) (streamTotals, error) {
	var totals streamTotals
	if err := tx.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(data_bytes),0),coalesce(sum(index_bytes),0) FROM packs WHERE window_id=?`, id).Scan(&totals.packs, &totals.dataBytes, &totals.indexBytes); err != nil {
		return totals, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO pending_objects(object_key,created_ms,state,object_bytes)
 SELECT data_key,?,?,data_bytes FROM packs WHERE window_id=? UNION ALL SELECT index_key,?,?,index_bytes FROM packs WHERE window_id=?`, created, retiredState, id, created, retiredState, id); err != nil {
		return totals, fmt.Errorf("record retired objects: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM packs WHERE window_id=?`, id); err != nil {
		return totals, err
	}
	_, err := tx.ExecContext(ctx, `DELETE FROM windows WHERE id=?`, id)
	return totals, err
}

var _ StreamAdder = (*SQLite)(nil)

// AddStreams adds the streams of new tenants or sources in one transaction.
func (s *SQLite) AddStreams(ctx context.Context, next Contract) ([]StreamCoverage, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	state, err := readSQLiteStatus(ctx, tx, s.id)
	if err != nil {
		return nil, err
	}
	added, err := newStreams(state.Contract, next, streamOrigin(state.Contract, s.now().UnixMilli()))
	if err != nil {
		return nil, err
	}
	for _, stream := range added {
		if _, err = tx.ExecContext(ctx, `INSERT INTO coverage(tenant,source_id,end_ms,start_ms) VALUES(?,?,?,?)`, stream.Tenant, stream.SourceID, stream.End, stream.Start); err != nil {
			return nil, err
		}
	}
	encoded, err := json.Marshal(canonicalContract(next))
	if err != nil {
		return nil, err
	}
	if _, err = tx.ExecContext(ctx, `UPDATE catalog_state SET contract_json=? WHERE singleton=1`, string(encoded)); err != nil {
		return nil, err
	}
	if _, err = readSQLiteStatus(ctx, tx, s.id); err != nil {
		return nil, err
	}
	return added, tx.Commit()
}
