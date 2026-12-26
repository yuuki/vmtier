package catalog

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/yuuki/vmtier/internal/pack"
)

// SQLite owns one local catalog for its lifetime.
type SQLite struct {
	history  bool
	db       *sql.DB
	dir      string
	id       string
	lockFile *os.File
	close    sync.Once
	closeErr error
	// now is the clock of the object ledger; tests may replace it.
	now func() time.Time
}

const sqliteSchema = `
CREATE TABLE catalog_state (
 singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
 schema_version INTEGER NOT NULL,
 catalog_id TEXT NOT NULL,
 vm_version TEXT NOT NULL,
 generation INTEGER NOT NULL CHECK (generation >= 0),
 contract_json TEXT NOT NULL,
 blob_json TEXT NOT NULL,
 retired_windows INTEGER NOT NULL DEFAULT 0 CHECK (retired_windows >= 0 AND retired_windows <= generation)
);
CREATE TABLE coverage (
 tenant TEXT NOT NULL,
 source_id TEXT NOT NULL,
 end_ms INTEGER NOT NULL CHECK (end_ms >= 0),
 start_ms INTEGER NOT NULL DEFAULT 0 CHECK (start_ms >= 0 AND start_ms <= end_ms),
 committed_packs INTEGER NOT NULL DEFAULT 0,
 committed_data_bytes INTEGER NOT NULL DEFAULT 0,
 committed_index_bytes INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY (tenant, source_id)
) WITHOUT ROWID;
CREATE TABLE windows (
 id INTEGER PRIMARY KEY,
 tenant TEXT NOT NULL,
 source_id TEXT NOT NULL,
 start_ms INTEGER NOT NULL CHECK (start_ms >= 0),
 end_ms INTEGER NOT NULL CHECK (end_ms > start_ms),
 generation INTEGER NOT NULL UNIQUE CHECK (generation > 0),
 pack_count INTEGER NOT NULL CHECK (pack_count >= 0 AND pack_count <= 1024),
 digest TEXT NOT NULL,
 UNIQUE (tenant, source_id, start_ms),
 FOREIGN KEY (tenant, source_id) REFERENCES coverage (tenant, source_id)
);
CREATE TABLE packs (
 window_id INTEGER NOT NULL REFERENCES windows(id),
 ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
 data_key TEXT NOT NULL UNIQUE,
 index_key TEXT NOT NULL UNIQUE,
 data_sha256 TEXT NOT NULL,
 index_sha256 TEXT NOT NULL,
 data_bytes INTEGER NOT NULL CHECK (data_bytes >= 0 AND data_bytes <= 67108864),
 index_bytes INTEGER NOT NULL CHECK (index_bytes > 0 AND index_bytes <= 16777216),
 ` + sqliteMinNameColumn + `,
 ` + sqliteMaxNameColumn + `,
 PRIMARY KEY (window_id, ordinal)
) WITHOUT ROWID;
` + sqlitePendingSchema

// sqlitePendingSchema is the object ledger added by schema 2, with the object
// sizes of schema 3, the end-time index of schema 4, and the multipart upload
// ID of schema 5. A NULL size is a key recorded before schema 3; a NULL upload
// ID is a single-PUT upload or a key recorded before schema 5.
const sqlitePendingSchema = `
CREATE TABLE pending_objects (
 object_key TEXT PRIMARY KEY CHECK (length(object_key) BETWEEN 1 AND 1024),
 created_ms INTEGER NOT NULL CHECK (created_ms >= 0),
 state TEXT NOT NULL CHECK (state IN ('pending', 'retired', 'deleting')),
 ` + sqliteObjectBytesColumn + `,
 ` + sqliteUploadIDColumn + `
) WITHOUT ROWID;
CREATE INDEX pending_objects_age ON pending_objects (state, created_ms);
CREATE INDEX windows_start ON windows (start_ms);
` + sqliteCompactionUpgrade

// sqliteCompactionUpgrade adds the end-time index of schema 4 so Cold
// retention retires multi-window compacted spans without scanning all windows.
const sqliteCompactionUpgrade = `CREATE INDEX windows_end ON windows (end_ms, start_ms, tenant, source_id);`

// sqliteObjectBytesColumn records the size of a ledger key's object, bounded
// like a pack descriptor.
const sqliteObjectBytesColumn = `object_bytes INTEGER CHECK (object_bytes IS NULL OR (object_bytes >= 0 AND object_bytes <= 67108864))`

// sqliteUploadIDColumn records the S3 multipart upload ID of an in-flight or
// abandoned multipart upload, so garbage collection can abort it after a crash.
const sqliteUploadIDColumn = `upload_id TEXT CHECK (upload_id IS NULL OR (state <> 'retired' AND octet_length(upload_id) BETWEEN 1 AND 1024))`

// sqliteObjectBytesUpgrade adds the object sizes of schema 3 to a schema 2
// ledger; existing keys keep no size.
const sqliteObjectBytesUpgrade = `ALTER TABLE pending_objects ADD COLUMN ` + sqliteObjectBytesColumn + `;`

// sqliteUploadIDUpgrade adds the multipart upload ID column of schema 5 to an
// earlier ledger; existing keys keep no upload ID.
const sqliteUploadIDUpgrade = `ALTER TABLE pending_objects ADD COLUMN ` + sqliteUploadIDColumn + `;`

// The columns of schema 6 hold the range of the metric names of a pack. NULL means
// that it is not recorded, as for every pack before schema 6.
const (
	sqliteMinNameColumn = `min_name BLOB CHECK (min_name IS NULL OR (typeof(min_name) = 'blob' AND length(min_name) <= 256))`
	sqliteMaxNameColumn = `max_name BLOB CHECK ((max_name IS NULL) = (min_name IS NULL) AND (max_name IS NULL OR (typeof(max_name) = 'blob' AND length(max_name) <= 256 AND max_name >= min_name)))`
)

// sqliteNameRangeUpgrade adds the name ranges of schema 6; existing packs keep none.
const sqliteNameRangeUpgrade = `
ALTER TABLE packs ADD COLUMN ` + sqliteMinNameColumn + `;
ALTER TABLE packs ADD COLUMN ` + sqliteMaxNameColumn + `;
`

// sqliteStreamTotalsUpgrade adds the stream totals of schema 3 to the
// coverage of an older schema; the upgrade then fills them from the packs.
const sqliteStreamTotalsUpgrade = `
ALTER TABLE coverage ADD COLUMN committed_packs INTEGER NOT NULL DEFAULT 0;
ALTER TABLE coverage ADD COLUMN committed_data_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE coverage ADD COLUMN committed_index_bytes INTEGER NOT NULL DEFAULT 0;
`

// sqliteRetentionUpgrade adds the retention columns of schema 2 to a schema 1
// catalog: every stream starts at the coverage origin and nothing is retired.
const sqliteRetentionUpgrade = `
ALTER TABLE catalog_state ADD COLUMN retired_windows INTEGER NOT NULL DEFAULT 0 CHECK (retired_windows >= 0 AND retired_windows <= generation);
ALTER TABLE coverage ADD COLUMN start_ms INTEGER NOT NULL DEFAULT 0 CHECK (start_ms >= 0 AND start_ms <= end_ms);
`

// CreateSQLite explicitly binds a new catalog contract. Existing state is never
// overwritten, including after a failed earlier initialization.
func CreateSQLite(ctx context.Context, dir, id string, c Contract, blob BlobLocator) (_ *SQLite, err error) {
	dir, c, blob, err = prepareCreateSQLite(ctx, dir, id, c, blob)
	if err != nil {
		return nil, err
	}
	s, err := lockSQLite(dir, id)
	if err != nil {
		return nil, err
	}
	created := false
	defer func() {
		if err != nil {
			if created {
				if s.db != nil {
					_ = s.db.Close()
				}
				// Only remove files belonging to this failed initialization.
				// Keep ownership until cleanup finishes.
				for _, suffix := range []string{"", "-wal", "-shm"} {
					_ = os.Remove(filepath.Join(dir, SQLiteFile+suffix))
				}
			}
			_ = s.Close()
		}
	}()
	f, err := os.OpenFile(filepath.Join(dir, SQLiteFile), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("create SQLite catalog (existing state is not overwritten): %w", err)
	}
	created = true
	if err = f.Close(); err != nil {
		return nil, err
	}
	if err = s.connect(ctx); err != nil {
		return nil, err
	}
	if err = s.initSchema(ctx, id, c, blob); err != nil {
		return nil, err
	}
	if err = syncSQLiteDirectory(dir); err != nil {
		return nil, err
	}
	if err = syncSQLiteDirectory(filepath.Dir(dir)); err != nil {
		return nil, err
	}
	return s, nil
}

func prepareCreateSQLite(ctx context.Context, dir, id string, c Contract, blob BlobLocator) (string, Contract, BlobLocator, error) {
	if err := ctx.Err(); err != nil {
		return "", c, blob, err
	}
	if !validID(id) {
		return "", c, blob, errors.New("invalid catalog ID")
	}
	if err := validateContract(c); err != nil {
		return "", c, blob, err
	}
	c = canonicalContract(c)
	var err error
	if blob, err = NormalizeBlobLocator(blob); err != nil {
		return "", c, blob, err
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		return "", c, blob, err
	}
	if blob.Type == "local" && filepath.Clean(dir) == blob.Path {
		return "", c, blob, errors.New("catalog and blob directories must be distinct")
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return "", c, blob, err
	}
	return dir, c, blob, nil
}

func (s *SQLite) initSchema(ctx context.Context, id string, c Contract, blob BlobLocator) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, sqliteSchema); err != nil {
		return err
	}
	cb, _ := json.Marshal(c)
	bb, _ := json.Marshal(blob)
	if _, err = tx.ExecContext(ctx, `INSERT INTO catalog_state(singleton,schema_version,catalog_id,vm_version,generation,contract_json,blob_json,retired_windows) VALUES(1,?,?,?,?,?,?,0)`, SQLiteSchemaVersion, id, pack.VMVersion, 0, string(cb), string(bb)); err != nil {
		return err
	}
	for _, tenant := range c.Tenants {
		for _, source := range c.Sources {
			if _, err = tx.ExecContext(ctx, `INSERT INTO coverage(tenant,source_id,end_ms,start_ms) VALUES(?,?,?,?)`, tenant, source.ID, c.CoverageStart, c.CoverageStart); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

// OpenSQLite opens an existing, explicitly initialized authority. The database
// connection uses mode=rw, never SQLite's implicit create-on-open behavior.
func OpenSQLite(ctx context.Context, dir, id string) (_ *SQLite, err error) {
	return openCheckedSQLite(ctx, dir, id, false)
}

func openCheckedSQLite(ctx context.Context, dir, id string, importing bool) (_ *SQLite, err error) {
	s, err := openSQLiteFile(ctx, dir, id)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = s.Close()
		}
	}()
	s.history = importing
	if _, err = s.Status(ctx); err != nil {
		return nil, err
	}
	if err = s.quickCheck(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// openSQLiteFile locks and connects to an existing catalog file without
// reading its state, which may still have an older schema.
func openSQLiteFile(ctx context.Context, dir, id string) (_ *SQLite, err error) {
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if !validID(id) {
		return nil, errors.New("invalid catalog ID")
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	info, err := os.Lstat(filepath.Join(dir, SQLiteFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotInitialized
	}
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return nil, errors.New("invalid or uninitialized SQLite catalog file")
	}
	s, err := lockSQLite(dir, id)
	if err != nil {
		return nil, err
	}
	if err = s.connect(ctx); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

func (s *SQLite) quickCheck(ctx context.Context) error {
	var check string
	if err := s.db.QueryRowContext(ctx, `PRAGMA quick_check`).Scan(&check); err != nil {
		return err
	}
	if check != "ok" {
		return errors.New("SQLite catalog integrity check failed")
	}
	return nil
}

func lockSQLite(dir, id string) (*SQLite, error) {
	f, err := os.OpenFile(filepath.Join(dir, ".catalog.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("catalog state directory is already in use: %w", err)
	}
	return &SQLite{dir: dir, id: id, lockFile: f, now: time.Now}, nil
}

func (s *SQLite) connect(ctx context.Context) error {
	u := &url.URL{Scheme: "file", Path: filepath.Join(s.dir, SQLiteFile)}
	q := url.Values{"mode": {"rw"}, "_journal_mode": {"WAL"}, "_synchronous": {"FULL"}, "_foreign_keys": {"on"}, "_busy_timeout": {"5000"}}
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlite3", u.String())
	if err != nil {
		return err
	}
	// Metadata transactions are short. A single connection serializes the one
	// writer and bounds connection memory without holding locks during S3 I/O.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	s.db = db
	return db.PingContext(ctx)
}

func (s *SQLite) Close() error {
	s.close.Do(func() {
		if s.db != nil {
			s.closeErr = s.db.Close()
		}
		if s.lockFile != nil {
			unlockErr := syscall.Flock(int(s.lockFile.Fd()), syscall.LOCK_UN)
			closeErr := s.lockFile.Close()
			s.closeErr = errors.Join(s.closeErr, unlockErr, closeErr)
		}
	})
	return s.closeErr
}

func syncSQLiteDirectory(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

type sqliteQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func readSQLiteStatus(ctx context.Context, q sqliteQueryer, expectedID string) (SQLiteStatus, error) {
	return readSQLiteStatusVersion(ctx, q, expectedID, SQLiteSchemaVersion)
}

// readSQLiteStatusVersion reads the catalog state of an exact schema version.
func readSQLiteStatusVersion(ctx context.Context, q sqliteQueryer, expectedID string, version int) (SQLiteStatus, error) {
	return readSQLiteStatusMode(ctx, q, expectedID, version, false)
}
func (s *SQLite) readStatus(ctx context.Context, q sqliteQueryer) (SQLiteStatus, error) {
	return readSQLiteStatusMode(ctx, q, s.id, SQLiteSchemaVersion, s.history)
}
func readSQLiteStatusMode(ctx context.Context, q sqliteQueryer, expectedID string, version int, importing bool) (SQLiteStatus, error) {
	var out SQLiteStatus
	var generation, retired int64
	var cb, bb []byte
	// Schema 1 has no retention columns: nothing is retired and every stream
	// starts at the coverage origin.
	retiredColumn, startColumn := "retired_windows", "start_ms"
	if version == 1 {
		retiredColumn, startColumn = "0", "-1"
	}
	// Check the version first: another schema may lack the columns read below.
	var stored int
	if err := q.QueryRowContext(ctx, `SELECT schema_version FROM catalog_state WHERE singleton=1`).Scan(&stored); err != nil {
		return out, fmt.Errorf("read initialized SQLite catalog: %w", err)
	}
	if err := checkHistoryVersion(stored, version, importing); err != nil {
		return out, err
	}
	err := q.QueryRowContext(ctx, `SELECT schema_version,catalog_id,vm_version,generation,contract_json,blob_json,`+retiredColumn+` FROM catalog_state WHERE singleton=1 AND length(contract_json)<=1048576 AND length(blob_json)<=16384`).Scan(&out.SchemaVersion, &out.ID, &out.VMVersion, &generation, &cb, &bb, &retired)
	if err != nil {
		return out, fmt.Errorf("read initialized SQLite catalog: %w", err)
	}
	if err = populateStatusMetadata(&out, expectedID, stored, generation, retired, cb, bb, "explicit offline catalog upgrade or migration required"); err != nil {
		return out, err
	}
	rows, err := q.QueryContext(ctx, `SELECT tenant,source_id,end_ms,`+startColumn+` FROM coverage ORDER BY tenant,source_id`)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	out.Coverage, err = scanCoverageRows(rows, out.Contract, version != 1)
	return out, err
}

func (s *SQLite) Status(ctx context.Context) (SQLiteStatus, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return SQLiteStatus{}, err
	}
	defer tx.Rollback()
	out, err := s.readStatus(ctx, tx)
	if err != nil {
		return out, err
	}
	return out, tx.Commit()
}

// PublishWindow commits a complete stream window. No object-store operation is
// performed here; callers must finish source and upload verification first.
// Every referenced key must have been recorded with RecordPendingObjects and
// not claimed by garbage collection; publication consumes those records.
func (s *SQLite) PublishWindow(ctx context.Context, expected uint64, p Publication) (uint64, error) {
	if expected > math.MaxInt64 {
		return 0, errors.New("expected generation exceeds SQLite integer range")
	}
	p.Packs = append([]PackRef{}, p.Packs...)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	state, err := s.readStatus(ctx, tx)
	if err != nil {
		return 0, err
	}
	digest, err := validatePublication(state.Contract, p)
	if err != nil {
		return 0, err
	}
	replayed, err := checkSQLitePublished(ctx, tx, p, digest)
	if err != nil {
		return 0, err
	}
	if replayed {
		return state.Generation, tx.Commit()
	}
	if err = checkSQLitePublishPreconditions(ctx, tx, state, expected, p); err != nil {
		return 0, err
	}
	next := state.Generation + 1
	if err = writeSQLitePublication(ctx, tx, p, next, digest); err != nil {
		return 0, err
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return next, nil
}

func checkSQLitePublished(ctx context.Context, tx *sql.Tx, p Publication, digest string) (bool, error) {
	var oldDigest string
	err := tx.QueryRowContext(ctx, `SELECT digest FROM windows WHERE tenant=? AND source_id=? AND start_ms=?`, p.Tenant, p.SourceID, p.Start).Scan(&oldDigest)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if oldDigest != digest {
		return false, fmt.Errorf("%w: committed window differs", ErrInvalidPublication)
	}
	return true, nil
}

func checkSQLitePublishPreconditions(ctx context.Context, tx *sql.Tx, state Status, expected uint64, p Publication) error {
	if state.Generation != expected {
		return ErrConflict
	}
	if state.Generation == math.MaxInt64 {
		return errors.New("catalog generation exhausted")
	}
	var end int64
	if err := tx.QueryRowContext(ctx, `SELECT end_ms FROM coverage WHERE tenant=? AND source_id=?`, p.Tenant, p.SourceID).Scan(&end); err != nil {
		return err
	}
	if end != p.Start {
		return fmt.Errorf("%w: window must start at stream coverage end %d", ErrInvalidPublication, end)
	}
	return nil
}

const sqliteInsertPack = `INSERT INTO packs(window_id,ordinal,` + packColumns + `) VALUES(?,?,?,?,?,?,?,?,?,?)`

func writeSQLitePublication(ctx context.Context, tx *sql.Tx, p Publication, next uint64, digest string) error {
	for _, ref := range p.Packs {
		for _, key := range []string{ref.DataKey, ref.IndexKey} {
			if err := useSQLiteObjectKey(ctx, tx, key); err != nil {
				return err
			}
		}
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO windows(tenant,source_id,start_ms,end_ms,generation,pack_count,digest) VALUES(?,?,?,?,?,?,?)`, p.Tenant, p.SourceID, p.Start, p.End, next, len(p.Packs), digest)
	if err != nil {
		return err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return err
	}
	for i, ref := range p.Packs {
		if _, err = tx.ExecContext(ctx, sqliteInsertPack, append([]any{id, i}, ref.columns()...)...); err != nil {
			return err
		}
	}
	added := publicationTotals(p.Packs)
	if _, err = tx.ExecContext(ctx, `UPDATE coverage SET end_ms=?, committed_packs=committed_packs+?, committed_data_bytes=committed_data_bytes+?, committed_index_bytes=committed_index_bytes+? WHERE tenant=? AND source_id=?`,
		p.End, added.packs, added.dataBytes, added.indexBytes, p.Tenant, p.SourceID); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE catalog_state SET generation=? WHERE singleton=1`, next)
	return err
}

// useSQLiteObjectKey refuses a key that a published pack references and
// consumes its pending record, which must exist unclaimed.
func useSQLiteObjectKey(ctx context.Context, tx *sql.Tx, key string) error {
	var used bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM packs WHERE data_key=? OR index_key=?)`, key, key).Scan(&used); err != nil {
		return err
	}
	if used {
		return fmt.Errorf("%w: published object key cannot be reused", ErrInvalidPublication)
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM pending_objects WHERE object_key=? AND state=?`, key, pendingState)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return fmt.Errorf("%w: %w", ErrInvalidPublication, ErrUnrecordedObject)
	}
	return nil
}

func (s *SQLite) Select(ctx context.Context, sel Selection) (QueryPlan, error) {
	var out QueryPlan
	var err error
	if sel, err = normalizeSelection(sel); err != nil {
		return out, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return out, err
	}
	defer tx.Rollback()
	state, err := readSQLiteStatus(ctx, tx, s.id)
	if err != nil {
		return out, err
	}
	plan := newPlanReader(tx, sel, state)
	out, err = plan.build(ctx, s.selectWindows, s.selectPacks, true)
	if err != nil {
		return out, err
	}
	return out, tx.Commit()
}

// sqliteWindowQuery selects the stored windows of a tenant (?1) that overlap
// [?2, ?3+1), of the sources in the JSON list ?4, if the coverage of the source
// reaches into the selection. Because the spans of a stream do not overlap, at
// most one that starts at or before ?2 can reach into it; one index seek for each
// stream finds its start without a scan of earlier history. SQLite keeps the order
// of a CROSS JOIN: it reads the coverage and then seeks the windows of each stream.
const sqliteWindowQuery = `SELECT w.id,w.source_id,w.start_ms,w.end_ms,w.generation,w.pack_count,w.digest
 FROM coverage c CROSS JOIN windows w
 WHERE c.tenant=?1 AND c.end_ms>?2 AND c.source_id IN (SELECT value FROM json_each(?4))
 AND w.tenant=c.tenant AND w.source_id=c.source_id AND w.start_ms<=?3 AND w.end_ms>?2
 AND w.start_ms>=COALESCE((SELECT MAX(p.start_ms) FROM windows p WHERE p.tenant=c.tenant AND p.source_id=c.source_id AND p.start_ms<=?2),?2)
 LIMIT ?5`

func (s *SQLite) selectWindows(ctx context.Context, plan *planReader, selStart, upper int64) (*sql.Rows, error) {
	sources, err := json.Marshal(plan.sourceIDs())
	if err != nil {
		return nil, err
	}
	return plan.tx.QueryContext(ctx, sqliteWindowQuery, plan.sel.Tenant, selStart, upper, string(sources), plan.windowLimit())
}

const sqlitePackQuery = `SELECT window_id,ordinal,` + packColumns + ` FROM packs WHERE window_id IN (SELECT value FROM json_each(?1)) ORDER BY window_id,ordinal LIMIT ?2`

// selectPacks reads the pack references of the selected windows. It reads one row
// more than they have, so that a surplus one is detected.
func (s *SQLite) selectPacks(ctx context.Context, plan *planReader) (*sql.Rows, error) {
	ids, err := json.Marshal(plan.windowIDs())
	if err != nil {
		return nil, err
	}
	return plan.tx.QueryContext(ctx, sqlitePackQuery, string(ids), plan.packCount+1)
}
