package archive

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/simtest"
)

// The tests in this file and in lifecycle_mbt_test.go, lifecycle_dst_test.go
// run the archiver, the collector, Cold retention, the compactor and the
// backfiller of this package against a real SQLite catalog and a real
// directory store (or an S3 endpoint in memory, or a real PostgreSQL catalog
// with the archiver lease), one call at a time, in the vocabulary of
// spec/lean/Lifecycle. docs/verification.md describes them.

// Property identifiers of specs/properties.json. A failure names the
// property that it violates.
const (
	propPublishedObjectsDurable      = "S-OBJ-1 PublishedObjectsDurable"
	propPublishedKeysUnrecorded      = "S-OBJ-2 PublishedKeysUnrecorded"
	propStoredObjectsAccounted       = "S-OBJ-3 StoredObjectsAccounted"
	propMonotoneFencing              = "S-LEASE-1 MonotoneFencing"
	propTokensUnique                 = "S-LEASE-2 TokensUnique"
	propCommitsUnderLease            = "S-LEASE-3 CommitsUnderLease"
	propLeaseExclusive               = "S-LEASE-4 LeaseExclusive"
	propMultipartUploadsAccounted    = "S-OBJ-5 MultipartUploadsAccounted"
	propCollectedUploadsLeaveNothing = "S-OBJ-6 CollectedUploadsLeaveNothing"
	propCollectorSparesPublished     = "S-GC-1 CollectorSparesPublished"
	propCoverageContiguous           = "S-COV-1 CoverageContiguous"
	propGenerationCounts             = "S-COV-2 GenerationCounts"
	propWindowsAppendOnly            = "S-COV-3 WindowsAppendOnly"
	propReplacementsKeepSamples      = "S-COV-4 ReplacementsKeepSamples"
	propLifecycleRefinement          = "R-LIFE-1 LifecycleRefinement"
	propWindowsArePublished          = "L-ARCH-1 EligibleWindowsArePublished"
	propOrphansAreCollected          = "L-GC-1 OrphansAreCollected"
	propReplacementsComplete         = "L-REPL-1 ReplacementsComplete"
)

// lifecycleQuantum is the virtual time between two steps. It exceeds
// catalog.MinRetiredObjectAge, so that a retired key is old enough for a
// claim one step after its retirement: spec/lean/Lifecycle has no clock, and
// specs/coldread.qnt checks the timing of retired keys.
const lifecycleQuantum = 15 * time.Minute

// lifecycleWindowTimeout is the deadline of one archive attempt. No sequence
// of steps reaches it; only a simulated timeout, which moves the clock past
// it, does.
const lifecycleWindowTimeout = 1000 * time.Hour

// lifecycleSpanTimeout is the compactor's deadline for one span, and the time
// that the failed Selects of one search may take. No sequence of steps reaches
// it either. It is shorter than lifecycleWindowTimeout, so that a step with the
// outcome slow can pass it and end no attempt of another process.
const lifecycleSpanTimeout = 200 * time.Hour

// outcomeSlow is the outcome of a compSelect that failed after the failed
// Selects of its search had taken lifecycleSpanTimeout: the search ends
// (spec/lean/Lifecycle/Model.lean, compSelect).
const outcomeSlow = "slow"

// violation is a failed check of one property.
type violation struct {
	property string
	detail   string
}

func (v *violation) Error() string { return v.property + ": " + v.detail }

func violates(property, format string, args ...any) *violation {
	return &violation{property: property, detail: fmt.Sprintf(format, args...)}
}

// lifecycleState is the abstract state of spec/lean/Lifecycle, as far as a
// test can observe it in the code: the catalog, the ledger, the store, and
// the call that each process waits to make.
type lifecycleState struct {
	Generation int `json:"generation"`
	Coverage   int `json:"coverage"`
	Start      int `json:"start"`
	// Windows are the published windows and compacted spans, oldest first.
	Windows []lifecycleWindow `json:"windows"`
	// Objects maps a stored key to Good or Bad; absent keys are left out.
	Objects map[string]string `json:"objects"`
	// Ledger maps a recorded key to Pending, Retired or Deleting.
	Ledger map[string]string `json:"ledger"`
	// Order groups the recorded keys by their record time, oldest first.
	Order [][]int `json:"order"`
	// Arch maps an archiver to its program counter.
	Arch map[string]string `json:"arch"`
	Gc   lifecycleGc       `json:"gc"`
	// Comp and Bf are the compactor and the backfiller.
	Comp lifecycleRep `json:"comp"`
	Bf   lifecycleRep `json:"bf"`
	// Resume maps a process to the base window at which the next pass of its
	// compactor starts to search. A position that makes no difference is the
	// start, and is left out. The key is 0 on a catalog without a lease.
	Resume map[string]int `json:"resume,omitempty"`
	// Late lists the base windows for which the source holds a late sample.
	Late []int `json:"late"`
	// Mpu maps a key to the parts of its open multipart upload; a key
	// without one is left out. Uploads lists the keys whose ledger record
	// holds an upload ID.
	Mpu     map[string]int `json:"mpu,omitempty"`
	Uploads []int          `json:"uploads,omitempty"`
	// Lease is the lease row of a PostgreSQL catalog, and Held the token
	// that each archiver process holds (0 without one). Both are left out
	// on a catalog without a lease.
	Lease *lifecycleLease `json:"lease,omitempty"`
	Held  map[string]int  `json:"held,omitempty"`
}

// lifecycleLease is the lease row: the archiver that owns it (0: none), the
// last token handed out, and whether the database's clock is before its
// expiry.
type lifecycleLease struct {
	Owner int  `json:"owner"`
	Token int  `json:"token"`
	Live  bool `json:"live"`
}

// lifecycleWindow is a published window or span of the base windows
// [Lo, Hi). Att is the attempt that uploaded its objects. Fill lists the
// base windows whose late sample its pack holds.
type lifecycleWindow struct {
	Lo   int   `json:"lo"`
	Hi   int   `json:"hi"`
	Att  int   `json:"att"`
	Fill []int `json:"fill"`
}

// lifecycleRep is a compactor or a backfiller. Next is the key of the
// source object that it reads next.
type lifecycleRep struct {
	Pc   string `json:"pc"`
	Next int    `json:"next,omitempty"`
}

// lifecycleGc is the collector. Next is the key of its next deletion.
// Deleted and Failed are the keys it will forget and defer; the code shows
// them only in the arguments of those calls, so they are compared only then.
type lifecycleGc struct {
	Pc      string `json:"pc"`
	Next    int    `json:"next,omitempty"`
	Deleted []int  `json:"deleted,omitempty"`
	Failed  []int  `json:"failed,omitempty"`
}

// counterReader makes attempt keys sort in the order of their creation, as
// the keys of the model do. The collector's order of deletions depends on
// the order of the key names.
type counterReader struct{ n uint64 }

func (r *counterReader) Read(p []byte) (int, error) {
	r.n++
	for i := range p {
		p[i] = 0
	}
	if len(p) >= 8 {
		binary.BigEndian.PutUint64(p[:8], r.n)
	} else {
		p[len(p)-1] = byte(r.n)
	}
	return len(p), nil
}

// inProcessSource serves the fixture source without a network connection, so
// that an export neither waits on a socket nor leaves the virtual clock.
type inProcessSource struct {
	t       *testing.T
	handler http.Handler
}

func (s inProcessSource) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	// The guards that every request to the source carries.
	q := req.URL.Query()
	if q.Get("deny_partial_response") != "1" {
		s.t.Errorf("the request %s lacks the partial response guard", req.URL.Path)
	}
	if !strings.HasSuffix(req.URL.Path, "/export/native") && q.Get("nocache") != "1" {
		s.t.Errorf("the request %s lacks the oracle cache guard", req.URL.Path)
	}
	rec := httptest.NewRecorder()
	s.handler.ServeHTTP(rec, req)
	return rec.Result(), nil
}

// lifecycleWorld is one simulated deployment: a SQLite catalog, a directory
// store, a source, and the processes that the steps start.
type lifecycleWorld struct {
	t       *testing.T
	sim     *simtest.Sim
	cfg     Config
	repo    catalog.Repository
	blobs   *objectstore.Local
	blobDir string
	ledger  *sql.DB
	// The constants of the model that the configuration follows.
	windows, batch int
	// target is the compaction window in base windows.
	target    int
	source    *mutableSource
	archivers map[int]*Archiver
	// compactors holds the compactor of each process, which keeps its search
	// position from pass to pass as the one of `vmtier serve` does: until the
	// process stops, or releases the lease that the compactor was made for.
	// The key is 0 on a catalog without a lease.
	compactors map[int]*Compactor
	// selectFrom is the time from which the compactor's pending Select counts,
	// selectFailed the time that the failed ones of the pass took, and
	// searchFailed whether one failed: the pass then reports an error although
	// it can go on and commit.
	selectFrom   time.Time
	selectFailed time.Duration
	searchFailed bool
	// attempt is the model's attempt number of each archiver's pass, and
	// attempts the number of passes that loaded the catalog.
	attempt  map[int]int
	attempts int
	modelKey map[string]int
	implKey  map[int]string
	// intended is the SHA-256 of the bytes handed to each PUT.
	intended map[string]string
	// recorded holds every key the ledger ever held; strays the uploads that
	// landed after their key was claimed.
	recorded map[string]bool
	strays   map[string]bool
	steps    []simtest.TraceStep
	// taskAttempt is the attempt of the pack that a compactor or a backfiller
	// stages in its pass, and own the keys of that pack.
	taskAttempt map[string]int
	own         map[string]map[string]bool
	// replacing maps the attempt of a compaction or a backfill to its task,
	// and replaced holds those that were ever published.
	replacing map[int]string
	replaced  map[int]bool
	// late holds the base windows that gained a late sample in the source.
	late map[int]bool
	// attemptWindow is the base window that each archiver's pass archives.
	attemptWindow map[int]int
	// archiverCount is the number of archivers that the run may start.
	archiverCount int
	// lateUpload is the key of the pending PUT when its record is already
	// claimed or forgotten.
	lateUpload string
	// The published windows and the samples that Cold held at the previous
	// check, for the properties about steps.
	prev *publishedContent
	// s3 is the store of a world with multipart uploads: an S3 endpoint in
	// memory, which every process reaches through its own real client
	// (objectstore.S3). blobs is nil then.
	s3      *simtest.S3
	clients map[string]*objectstore.S3
	// parts holds the bytes of the parts that each open upload was sent, in
	// the order of the requests: what its completion is meant to store.
	parts map[string][]byte
	// fillers is the number of series with long labels that make the index
	// of every pack large enough for a multipart upload.
	fillers int
	// packs caches the samples of the packs that readPack has read, by the
	// checksums of their bytes.
	packs map[[2]string][]coldSample
	// sums caches the checksums of the objects of the S3 endpoint (sum).
	sums map[string]storedSum
	// pg is the catalog of a world with the archiver lease: a PostgreSQL
	// catalog in a schema of its own. admin is a connection of the test to
	// that schema, for the lease row and the database's clock.
	pg     *catalog.Postgres
	admin  *sql.DB
	schema string
	// leases holds the lease that each archiver process got back from an
	// acquisition and has not given up, and passLease the token of the lease
	// that the pass of each task runs under.
	leases    map[int]catalog.Lease
	passLease map[string]int
	// draining holds the processes whose renewal failed: such a process
	// starts no pass, keeps its lease and releases it when its passes have
	// ended (runArchiveLeadership).
	draining map[int]bool
	// passProcess is the archiver process whose lease the pass of a task
	// runs under.
	passProcess map[string]int
	// drainedReleases counts the releases of a live lease by a process
	// that drained.
	drainedReleases int
	// passOwner is the archiver process whose lease the compactor's pass
	// runs under.
	passOwner int
	// The newest token of a commit, and the owner of every token that an
	// acquisition returned, for S-LEASE-1 and S-LEASE-2.
	maxToken   int
	tokenOwner map[uint64]string
	generation uint64
}

// The stores and catalogs of a world.
const (
	worldDirectory = "directory" // SQLite catalog, directory store
	worldS3        = "s3"        // SQLite catalog, S3 endpoint with multipart uploads
	worldPostgres  = "postgres"  // PostgreSQL catalog with the archiver lease, directory store
)

// lifecyclePostgresDSN names the disposable PostgreSQL database of the
// worlds with a lease. `make verify` and `make test-dst` start a temporary
// server when it is not set (scripts/with_postgres.py).
const lifecyclePostgresDSN = "VMTIER_TEST_POSTGRES_DSN"

// lifecycleLeaseTTL is the lease's time to live on the database's real
// clock. No test runs that long: a lease expires only when a step says so.
const lifecycleLeaseTTL = time.Hour

// lifecycleLeaseSlack is the real time that may pass between a lease call
// and the test's read of the expiry.
const lifecycleLeaseSlack = 5 * time.Minute

var lifecycleSchemas int

func leaseTask(a int) string { return "lease-" + strconv.Itoa(a) }

// leaseOwner is the owner name of an archiver process.
func leaseOwner(a int) string { return "archiver-" + strconv.Itoa(a) }

func archiverTask(a int) string { return "archiver-" + strconv.Itoa(a) }

const (
	collectorTask  = "collector"
	retireTask     = "retention"
	compactorTask  = "compactor"
	backfillerTask = "backfiller"
	lifecycleSpec  = "spec/lean/Lifecycle"
	// lifecycleTarget is the compaction window of the tests, in base windows.
	lifecycleTarget = 2
	// The fixture's series, and the offset of a late sample in its window.
	lifecycleJob        = "a"
	lifecycleLateOffset = 20
)

// replacerPrefix is the prefix of the model's steps of a task that replaces
// windows.
var replacerPrefix = map[string]string{compactorTask: "comp", backfillerTask: "bf"}

// The multipart world: the index of every pack is larger than the smallest
// multipart threshold that the client accepts (5 MiB) and smaller than two
// parts, so that every index upload is a multipart upload of two parts, as
// in spec/lean/Lifecycle. The payload stays a single PUT.
const (
	// lifecycleFillers series with a label of lifecycleFillerLabel bytes
	// give an index of about 6 MB.
	lifecycleFillers     = 44
	lifecycleFillerLabel = 60000
	lifecyclePartBytes   = objectstore.MinMultipartPartBytes
	lifecycleS3Hosts     = "s3.simtest.invalid"
	// lifecycleS3Timeout is the client's deadline of one request. No
	// sequence of steps reaches it.
	lifecycleS3Timeout = 2 * lifecycleWindowTimeout
)

// fillerJob is the name of the i-th series with a long label. The label is
// not compressible, so that the index keeps its size in any encoding.
func fillerJob(i int) string {
	var b strings.Builder
	fmt.Fprintf(&b, "filler-%03d-", i)
	for n := 0; b.Len() < lifecycleFillerLabel; n++ {
		sum := sha256.Sum256([]byte(fmt.Sprintf("%d/%d", i, n)))
		b.WriteString(hex.EncodeToString(sum[:]))
	}
	return b.String()
}

// newLifecycleWorld makes the world of a run. With the kind worldS3, the
// store is an S3 endpoint in memory, and every process has a real S3 client;
// with worldPostgres, the catalog is a real PostgreSQL catalog with the
// archiver lease. It must run inside a synctest bubble.
func newLifecycleWorld(t *testing.T, windows, batch int, kind string) *lifecycleWorld {
	t.Helper()
	multipart := kind == worldS3
	previous := rand.Reader
	rand.Reader = &counterReader{}
	t.Cleanup(func() { rand.Reader = previous })

	source := &mutableSource{series: map[string]map[int64]int64{}}
	cfg := baseConfig("http://source.invalid")
	cfg.HTTPClient = &http.Client{Transport: inProcessSource{t, source.handler()}}
	// Every window of the model is old enough to archive and to retire from
	// the first step, and Hot retention never expires a window.
	now := time.Now()
	cfg.CoverageStart = now.Truncate(time.Hour).Add(-time.Duration(windows+3) * time.Hour).UnixMilli()
	cfg.Retention = 2000000 * time.Hour
	// Three samples in every base window.
	for i := range windows {
		start := cfg.CoverageStart + int64(i)*cfg.Window.Milliseconds()
		source.set(lifecycleJob, start, 1)
		source.set(lifecycleJob, start+10, 2)
		source.set(lifecycleJob, start+cfg.Window.Milliseconds()-1, 3)
		// One sample of every filler series in every base window.
		for f := 0; multipart && f < lifecycleFillers; f++ {
			source.set(fillerJob(f), start+1, 1)
		}
	}

	root := t.TempDir()
	blobDir, catalogDir := filepath.Join(root, "blobs"), filepath.Join(root, "catalog")
	var blobs *objectstore.Local
	if !multipart {
		var err error
		if blobs, err = objectstore.NewLocal(blobDir, 64<<20); err != nil {
			t.Fatal(err)
		}
	}
	var repo catalog.Repository
	var ledger *sql.DB
	var pg *catalog.Postgres
	var schema string
	if kind == worldPostgres {
		pg, ledger, schema = newLifecyclePostgres(t, cfg, blobDir)
		repo = pg
	} else {
		sqlite, err := catalog.CreateSQLite(context.Background(), catalogDir, "lifecycle-test", archiveContract(cfg), catalog.BlobLocator{Type: "local", Path: blobDir})
		if err != nil {
			t.Fatal(err)
		}
		repo = sqlite
		// A second, read-only connection reads the ledger, which the catalog's
		// interface reports only as counts.
		u := url.URL{Scheme: "file", Path: filepath.Join(catalogDir, catalog.SQLiteFile), RawQuery: "mode=ro&_busy_timeout=5000"}
		if ledger, err = sql.Open("sqlite3", u.String()); err != nil {
			t.Fatal(err)
		}
		ledger.SetMaxOpenConns(1)
	}
	w := &lifecycleWorld{
		t: t, sim: simtest.New(), cfg: cfg, repo: repo, blobs: blobs, blobDir: blobDir, ledger: ledger,
		windows: windows, batch: batch, target: lifecycleTarget, source: source,
		archivers: map[int]*Archiver{}, compactors: map[int]*Compactor{}, attempt: map[int]int{},
		modelKey: map[string]int{}, implKey: map[int]string{}, intended: map[string]string{},
		recorded: map[string]bool{}, strays: map[string]bool{},
		taskAttempt: map[string]int{}, own: map[string]map[string]bool{},
		replacing: map[int]string{}, replaced: map[int]bool{}, late: map[int]bool{}, attemptWindow: map[int]int{},
		parts: map[string][]byte{}, packs: map[[2]string][]coldSample{}, sums: map[string]storedSum{},
		pg: pg, schema: schema, leases: map[int]catalog.Lease{}, passLease: map[string]int{}, draining: map[int]bool{}, passProcess: map[string]int{}, tokenOwner: map[uint64]string{},
	}
	if pg != nil {
		w.admin = ledger
	}
	if multipart {
		w.s3, w.clients, w.fillers = w.sim.S3(), map[string]*objectstore.S3{}, lifecycleFillers
		t.Setenv("AWS_ACCESS_KEY_ID", "simtest")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "simtest")
	}
	return w
}

// newLifecyclePostgres creates a PostgreSQL catalog in a new schema of the
// test database and returns it with a connection of the test to the schema.
// The test is skipped without a database.
func newLifecyclePostgres(t *testing.T, cfg Config, blobDir string) (*catalog.Postgres, *sql.DB, string) {
	t.Helper()
	dsn := os.Getenv(lifecyclePostgresDSN)
	if dsn == "" {
		t.Skip("set " + lifecyclePostgresDSN + " to a disposable PostgreSQL database (make verify and make test-dst start one)")
	}
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal(lifecyclePostgresDSN + " must be a postgres:// URL")
	}
	ctx := context.Background()
	lifecycleSchemas++
	schema := fmt.Sprintf("vmtier_sim_%d_%d", os.Getpid(), lifecycleSchemas)
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	admin, err := sql.Open("postgres", u.String())
	if err != nil {
		t.Fatal(err)
	}
	admin.SetMaxOpenConns(1)
	// Also when the setup fails: an open handle keeps a goroutine that the
	// bubble of the test would wait for.
	t.Cleanup(func() { _ = admin.Close() })
	if _, err := admin.ExecContext(ctx, "DROP SCHEMA IF EXISTS "+schema+" CASCADE; CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create the schema of the test in PostgreSQL: %v", err)
	}
	pg, err := catalog.CreatePostgres(ctx, u.String(), "lifecycle-test", archiveContract(cfg), catalog.BlobLocator{Type: "local", Path: blobDir})
	if err != nil {
		t.Fatal(err)
	}
	return pg, admin, schema
}

// catalogOf returns the view of the catalog for a task. With the lease it
// carries the lease of archiver process a (Postgres.Fenced), which is what a
// leader gives its archive work. Only a process that holds a lease starts a
// pass (startArchiver, startCompactor).
func (w *lifecycleWorld) catalogOf(task string, a int) *simtest.Catalog {
	if w.pg == nil {
		return w.sim.Catalog(task, w.repo)
	}
	lease, held := w.leases[a]
	w.passLease[task], w.passProcess[task] = int(lease.Token), a
	if task == compactorTask {
		w.passOwner = a
	}
	if !held {
		w.t.Fatalf("%s starts a pass, and archiver %d holds no lease", task, a)
	}
	return w.sim.Catalog(task, w.pg.Fenced(lease))
}

// drained reports whether no pass of archiver process a is in flight: its
// own, or the compactor's under its lease.
func (w *lifecycleWorld) drained(a int) bool {
	return !w.sim.Running(archiverTask(a)) && !(w.sim.Running(compactorTask) && w.passOwner == a)
}

// leaseRow reads the lease row and whether it is live on the database's clock.
func (w *lifecycleWorld) leaseRow() *lifecycleLease {
	var owner string
	var token int
	var live bool
	if err := w.admin.QueryRowContext(context.Background(), `SELECT owner, token, expires_at > clock_timestamp() FROM archive_lease WHERE singleton = 1`).Scan(&owner, &token, &live); err != nil {
		w.t.Fatal(err)
	}
	out := &lifecycleLease{Token: token, Live: live && owner != ""}
	for a := 1; a <= max(w.archiverCount, 2); a++ {
		if owner == leaseOwner(a) {
			out.Owner = a
		}
	}
	if owner != "" && out.Owner == 0 {
		w.t.Fatalf("the lease has the owner %q, which is no archiver of this test", owner)
	}
	return out
}

// leaseExpiry reads the expiry of the lease row and the time that is left
// until it on the database's clock.
func (w *lifecycleWorld) leaseExpiry() (time.Time, time.Duration) {
	var expires time.Time
	var left float64
	if err := w.admin.QueryRowContext(context.Background(), `SELECT expires_at, extract(epoch FROM expires_at - clock_timestamp()) FROM archive_lease WHERE singleton = 1`).Scan(&expires, &left); err != nil {
		w.t.Fatal(err)
	}
	return expires, time.Duration(left * float64(time.Second))
}

// leaseReference compares one lease call that met no injected fault with
// what the model's step gives: the error, the row afterwards, and the time
// to live, which the model does not have. A granted or renewed lease lives
// for the time asked; the retry of a live owner does not extend it.
func (w *lifecycleWorld) leaseReference(step simtest.TraceStep, err error, held, got catalog.Lease, before, after lifecycleLease, expiredBefore time.Time) *violation {
	a := step.Who
	expires, left := w.leaseExpiry()
	fresh := left > lifecycleLeaseTTL-lifecycleLeaseSlack && left <= lifecycleLeaseTTL
	switch step.Name {
	case "leaseAcquire":
		refused := before.Live && before.Owner != a
		switch {
		case refused && (!errors.Is(err, catalog.ErrLeaseHeld) || after != before):
			return violates(propLifecycleRefinement, "leaseAcquire of archiver %d against the live lease %+v returned %v and left %+v", a, before, err, after)
		case refused:
		case err != nil:
			return violates(propLifecycleRefinement, "leaseAcquire of archiver %d against %+v failed: %v", a, before, err)
		case before.Live && (after != before || int(got.Token) != before.Token || !expires.Equal(expiredBefore)):
			return violates(propLifecycleRefinement, "leaseAcquire of archiver %d, which held %+v, returned %+v and left %+v with the expiry %s (before: %s)", a, before, got, after, expires, expiredBefore)
		case !before.Live && (after != lifecycleLease{Owner: a, Token: before.Token + 1, Live: true} || int(got.Token) != after.Token || !fresh):
			return violates(propLifecycleRefinement, "leaseAcquire of archiver %d against %+v returned %+v and left %+v with %s to live", a, before, got, after, left)
		}
	case "leaseRenew":
		valid := before.Live && before.Owner == a && before.Token == int(held.Token)
		switch {
		case !valid && (!errors.Is(err, catalog.ErrLeaseLost) || after != before):
			return violates(propLifecycleRefinement, "leaseRenew of archiver %d with the token %d against %+v returned %v and left %+v", a, held.Token, before, err, after)
		case valid && (err != nil || after != before || got.Token != held.Token || !fresh || !expires.After(expiredBefore)):
			return violates(propLifecycleRefinement, "leaseRenew of archiver %d with the token %d returned %+v, %v and left %+v with %s to live", a, held.Token, got, err, after, left)
		}
	case "leaseRelease":
		mine := before.Token == int(held.Token) && (before.Owner == a || before.Owner == 0)
		switch {
		case !mine && (!errors.Is(err, catalog.ErrLeaseLost) || after != before):
			return violates(propLifecycleRefinement, "leaseRelease of archiver %d with the token %d against %+v returned %v and left %+v", a, held.Token, before, err, after)
		case mine && (err != nil || after != lifecycleLease{Token: before.Token}):
			return violates(propLifecycleRefinement, "leaseRelease of archiver %d with the token %d against %+v returned %v and left %+v", a, held.Token, before, err, after)
		}
	}
	return nil
}

// leaseStep makes the one call of a lease step as a task of its own.
func (w *lifecycleWorld) leaseStep(step simtest.TraceStep, outcome simtest.Outcome) *violation {
	a, task := step.Who, leaseTask(step.Who)
	if w.pg == nil {
		return violates(propLifecycleRefinement, "step %s: this catalog has no lease", step)
	}
	leases := w.sim.Leases(task, w.pg)
	held, holds := w.leases[a]
	var got catalog.Lease
	before := w.leaseRow()
	expiredBefore, _ := w.leaseExpiry()
	// A process acquires and releases only when its archive work has
	// drained (runArchiveLeadership).
	if step.Name != "leaseRenew" && !w.drained(a) {
		return violates(propLifecycleRefinement, "%s: a pass of archiver %d is in flight", step.Name, a)
	}
	switch step.Name {
	case "leaseAcquire":
		if holds {
			return violates(propLifecycleRefinement, "leaseAcquire: archiver %d holds the token %d already", a, held.Token)
		}
		w.sim.Go(task, func() (err error) {
			got, err = leases.AcquireLease(context.Background(), leaseOwner(a), lifecycleLeaseTTL)
			return err
		})
	case "leaseRenew", "leaseRelease":
		if !holds {
			return violates(propLifecycleRefinement, "%s: archiver %d holds no token", step.Name, a)
		}
		if step.Name == "leaseRenew" && w.draining[a] {
			return violates(propLifecycleRefinement, "leaseRenew: archiver %d drains after a failed renewal", a)
		}
		w.sim.Go(task, func() (err error) {
			if step.Name == "leaseRenew" {
				got, err = leases.RenewLease(context.Background(), held, lifecycleLeaseTTL)
				return err
			}
			return leases.ReleaseLease(context.Background(), held)
		})
	}
	op := w.sim.Step(task, outcome)
	if w.sim.Running(task) {
		return violates(propLifecycleRefinement, "step %s: the lease call did not return", step)
	}
	after := w.leaseRow()
	// S-LEASE-2, on the row: also the token of an acquisition whose reply
	// was lost belongs to one owner.
	if after.Owner != 0 {
		if owner, seen := w.tokenOwner[uint64(after.Token)]; seen && owner != leaseOwner(after.Owner) {
			return violates(propTokensUnique, "the token %d is in the row for %s and was handed to %s", after.Token, leaseOwner(after.Owner), owner)
		}
		w.tokenOwner[uint64(after.Token)] = leaseOwner(after.Owner)
	}
	// S-LEASE-4: a live lease ends only by its owner's release (the expiry
	// is a step of its own), and a lease that ended becomes live only with
	// a newer token.
	released := *after == lifecycleLease{Token: before.Token} && before.Owner == a
	if before.Live && *after != *before && !released {
		return violates(propLeaseExclusive, "%s of archiver %d changed the live lease %+v to %+v", step.Name, a, *before, *after)
	}
	if !before.Live && after.Live && after.Token <= before.Token {
		return violates(propLeaseExclusive, "%s of archiver %d made the ended lease %+v live as %+v", step.Name, a, *before, *after)
	}
	if outcome == simtest.OK {
		if v := w.leaseReference(step, op.Err, held, got, *before, *after, expiredBefore); v != nil {
			return v
		}
	}
	switch {
	case step.Name == "leaseRelease":
		// A process that drained after a failed renewal gave up a lease
		// that was still its own.
		if w.draining[a] && before.Live && before.Owner == a && !after.Live {
			w.drainedReleases++
		}
		delete(w.leases, a)
		delete(w.draining, a)
		// The next lease gets a compactor of its own (archiveWorkers).
		delete(w.compactors, a)
	case op.Err != nil && step.Name == "leaseRenew":
		// After a refused or failed renewal, or one whose reply was lost,
		// the process drains: it keeps its lease until it releases it.
		w.draining[a] = true
	case op.Err != nil:
		// A refused or failed acquisition gives no token.
		delete(w.leases, a)
	default:
		if got.Owner != leaseOwner(a) || got.Token == 0 {
			return violates(propTokensUnique, "%s returned the lease %+v to archiver %d", step.Name, got, a)
		}
		// S-LEASE-2: a token belongs to one owner.
		if owner, seen := w.tokenOwner[got.Token]; seen && owner != got.Owner {
			return violates(propTokensUnique, "the token %d was handed to %s and to %s", got.Token, owner, got.Owner)
		}
		w.tokenOwner[got.Token] = got.Owner
		w.leases[a] = got
	}
	return nil
}

// expireLease moves the expiry of the lease into the past of the
// database's clock: the moment at which the clock passes it.
func (w *lifecycleWorld) expireLease() *violation {
	res, err := w.admin.ExecContext(context.Background(), `UPDATE archive_lease SET expires_at = clock_timestamp() - interval '1 second' WHERE owner <> '' AND expires_at > clock_timestamp()`)
	if err != nil {
		w.t.Fatal(err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return violates(propLifecycleRefinement, "leaseExpire: the lease is not live")
	}
	return nil
}

// simS3Router sends the requests for the hosts of an S3 endpoint of a
// simulation to that endpoint. objectstore.NewS3 takes http.DefaultTransport
// as the transport of its client, so store() puts the router in its place
// while it makes a client.
type simS3Router struct{ s3 *simtest.S3 }

func (r simS3Router) RoundTrip(req *http.Request) (*http.Response, error) {
	return r.s3.RoundTrip(req)
}

// simStore is what a process needs of its store.
type simStore interface {
	objectstore.BlobStore
	objectstore.Deleter
}

// store returns the store of a task: the wrapper of the directory store, or
// the task's real S3 client, whose every request is one call of the task.
// The client makes one attempt for each request, so that a request is one
// step, and uses a multipart upload from the smallest threshold that it
// accepts.
func (w *lifecycleWorld) store(task string) simStore {
	if w.s3 == nil {
		return w.sim.Store(task, w.blobs)
	}
	if client := w.clients[task]; client != nil {
		return client
	}
	previous := http.DefaultTransport
	http.DefaultTransport = simS3Router{w.s3}
	defer func() { http.DefaultTransport = previous }()
	client, err := objectstore.NewS3(objectstore.S3Config{
		Endpoint: w.s3.Endpoint(task, lifecycleS3Hosts), Bucket: w.s3.Bucket(), Prefix: w.s3.Prefix(), MaxObjectBytes: 64 << 20,
		MultipartThresholdBytes: lifecyclePartBytes, MultipartPartBytes: lifecyclePartBytes,
		MaxAttempts: 1, Timeout: lifecycleS3Timeout,
	})
	if err != nil {
		w.t.Fatal(err)
	}
	w.clients[task] = client
	return client
}

// sum returns the SHA-256 of the bytes that the store holds for key. The S3
// endpoint keeps an object in one slice until a request replaces it, so the
// checksum of that slice is computed once: an index of the multipart world
// has 6 MB, and every check reads every object.
func (w *lifecycleWorld) sum(key string, data []byte) string {
	if w.s3 == nil || len(data) == 0 {
		return pack.Sum(data)
	}
	if known, ok := w.sums[key]; ok && len(known.data) == len(data) && &known.data[0] == &data[0] {
		return known.sum
	}
	// The entry keeps the slice, so that no other one takes its address.
	w.sums[key] = storedSum{data, pack.Sum(data)}
	return w.sums[key].sum
}

type storedSum struct {
	data []byte
	sum  string
}

// storedKeys returns the keys of the stored objects, sorted.
func (w *lifecycleWorld) storedKeys() []string {
	if w.s3 != nil {
		return w.s3.Keys()
	}
	return storedObjects(w.t, w.blobDir)
}

// storedBytes returns the bytes of a stored object as the store holds them,
// without a call of a process.
func (w *lifecycleWorld) storedBytes(key string) ([]byte, error) {
	if w.s3 != nil {
		data, ok := w.s3.Object(key)
		if !ok {
			return nil, objectstore.ErrNotFound
		}
		return data, nil
	}
	return os.ReadFile(filepath.Join(w.blobDir, filepath.FromSlash(key)))
}

// close stops every process and releases the catalog and the store. It
// must run before the bubble ends.
func (w *lifecycleWorld) close() {
	for a := range w.archivers {
		w.sim.Crash(archiverTask(a))
	}
	w.sim.Crash(collectorTask)
	w.sim.Crash(retireTask)
	w.sim.Crash(compactorTask)
	w.sim.Crash(backfillerTask)
	if client := w.cfg.HTTPClient; client != nil {
		client.CloseIdleConnections()
	}
	for a := 1; a <= max(w.archiverCount, 2); a++ {
		w.sim.Crash(leaseTask(a))
	}
	if w.pg != nil {
		if _, err := w.admin.ExecContext(context.Background(), "DROP SCHEMA IF EXISTS "+w.schema+" CASCADE"); err != nil {
			w.t.Errorf("remove the schema of the test: %v", err)
		}
	}
	w.ledger.Close()
	w.repo.Close()
	if w.blobs != nil {
		w.blobs.Close()
	}
}

func (w *lifecycleWorld) windowMS() int64 { return w.cfg.Window.Milliseconds() }

// ---------------------------------------------------------------------------
// Steps

// stepNameOf maps the call a process waits to make to the step of the model.
func (w *lifecycleWorld) stepNameOf(op *simtest.Op) string {
	if op == nil {
		return ""
	}
	payload := len(op.Keys) == 1 && strings.HasSuffix(op.Keys[0], ".pack")
	if prefix := replacerPrefix[op.Task]; prefix != "" {
		switch {
		case op.Name == "Status":
			return prefix + "Load"
		case op.Name == "Select":
			return prefix + "Select"
		case op.Name == "RecordPendingObjects":
			return prefix + "Record"
		case op.Name == "Put" && payload:
			return prefix + "PutData"
		case op.Name == "Put":
			return prefix + "PutIndex"
		// A read of a stored source object, or the read back of an upload.
		case op.Name == "Get" && !w.own[op.Task][op.Keys[0]]:
			return prefix + "Get"
		case op.Name == "Get" && payload:
			return prefix + "GetData"
		case op.Name == "Get":
			return prefix + "GetIndex"
		case op.Name == "CompactWindows" && op.Task == compactorTask, op.Name == "BackfillWindow" && op.Task == backfillerTask:
			return prefix + "Commit"
		}
		if suffix := multipartSteps[op.Name]; suffix != "" {
			return prefix + suffix
		}
		return op.Name
	}
	if name := map[string]string{"AcquireLease": "leaseAcquire", "RenewLease": "leaseRenew", "ReleaseLease": "leaseRelease"}[op.Name]; name != "" {
		return name
	}
	if suffix := multipartSteps[op.Name]; suffix != "" {
		if op.Task == collectorTask {
			return "gcAbort"
		}
		return "arch" + suffix
	}
	switch op.Name {
	case "Status":
		return "archLoad"
	case "RecordPendingObjects":
		return "archRecord"
	case "Put":
		if payload {
			return "archPutData"
		}
		return "archPutIndex"
	case "Get":
		if payload {
			return "archGetData"
		}
		return "archGetIndex"
	case "PublishWindow":
		return "archPublish"
	case "ClaimUnpublishedObjects":
		return "gcClaim"
	case "Delete":
		return "gcDelete"
	case "ForgetDeletedObjects":
		return "gcForget"
	case "DeferClaimedObjects":
		return "gcDefer"
	case "RetireWindows":
		return "retire"
	}
	return op.Name
}

// multipartSteps maps a request of a multipart upload, and the catalog's
// record of its upload ID, to the suffix of its step in the model.
var multipartSteps = map[string]string{
	"CreateMultipartUpload": "MpCreate", "RecordMultipartUpload": "MpRecord", "UploadPart": "MpPart",
	"CompleteMultipartUpload": "MpComplete", "AbortMultipartUpload": "MpAbort",
}

// multipartPc is the state of the upload as its process knows it before the
// request, in the model: the suffix of the program counter. The first part
// follows the record, the second the first.
func multipartPc(op *simtest.Op) string {
	switch op.Name {
	case "RecordMultipartUpload":
		return "/MCreated"
	case "UploadPart":
		if part, _ := op.Arg.(simtest.S3Part); part.Number > 1 {
			return "/MPart1"
		}
		return "/MRecorded"
	case "CompleteMultipartUpload":
		return "/MParts"
	case "AbortMultipartUpload":
		return "/MFailed"
	}
	return ""
}

// pcOf maps the call an archiver waits to make to the model's program
// counter: the state after the previous step. During a multipart upload of
// the index the counter stays at APutData, and the state of the upload
// follows it ("APutData/MCreated").
var archPcOf = map[string]string{
	"archRecord": "ALoaded", "archPutData": "ARecorded", "archPutIndex": "APutData",
	"archGetData": "APutIndex", "archGetIndex": "AGotData", "archPublish": "AGotIndex",
	"archMpCreate": "APutData", "archMpRecord": "APutData", "archMpPart": "APutData", "archMpComplete": "APutData", "archMpAbort": "APutData",
}

var gcPcOf = map[string]string{"gcDelete": "GDeleting", "gcAbort": "GDeleting", "gcForget": "GForget", "gcDefer": "GDefer"}

// repPcOf maps the call a compactor or a backfiller waits to make, without
// the prefix of its step, to the model's program counter.
var repPcOf = map[string]string{
	"Select": "RLoaded", "Get": "RSelected", "Record": "RStaged", "PutData": "RRecorded", "PutIndex": "RPutData",
	"GetData": "RPutIndex", "GetIndex": "RGotData", "Commit": "RGotIndex",
	"MpCreate": "RPutData", "MpRecord": "RPutData", "MpPart": "RPutData", "MpComplete": "RPutData", "MpAbort": "RPutData",
}

var replacerSteps = map[string]string{}

func init() {
	for task, prefix := range replacerPrefix {
		for suffix := range repPcOf {
			replacerSteps[prefix+suffix] = task
		}
	}
}

// apply takes one step of the model in the code. It returns a violation of
// R-LIFE-1 when the code cannot take the step: the process that the step
// names is not at that call.
func (w *lifecycleWorld) apply(step simtest.TraceStep) *violation {
	w.sim.Advance(lifecycleQuantum)
	outcome := simtest.Outcome(step.Outcome)
	if outcome == "" {
		outcome = simtest.OK
	}
	var v *violation
	switch step.Name {
	case "archLoad":
		v = w.startArchiver(step.Who)
		if v == nil {
			v = w.stepTask(archiverTask(step.Who), step.Name, outcome)
		}
	case "archRecord", "archPutData", "archPutIndex", "archGetData", "archGetIndex", "archPublish",
		"archMpCreate", "archMpRecord", "archMpPart", "archMpComplete", "archMpAbort":
		v = w.stepTask(archiverTask(step.Who), step.Name, outcome)
	case "archCrash":
		if !w.sim.Running(archiverTask(step.Who)) {
			return violates(propLifecycleRefinement, "step %s: the archiver is not running", step)
		}
		w.sim.Crash(archiverTask(step.Who))
		delete(w.archivers, step.Who)
	case "retire":
		v = w.startRetirement()
		if v == nil {
			v = w.stepTask(retireTask, step.Name, outcome)
		}
	case "gcClaim":
		v = w.startCollector(step.Upto)
		if v == nil {
			v = w.stepTask(collectorTask, step.Name, outcome)
		}
	case "gcDelete", "gcAbort", "gcForget", "gcDefer":
		v = w.stepTask(collectorTask, step.Name, outcome)
	case "gcCrash":
		if !w.sim.Running(collectorTask) {
			return violates(propLifecycleRefinement, "step %s: the collector is not running", step)
		}
		w.sim.Crash(collectorTask)
	case "leaseAcquire", "leaseRenew", "leaseRelease":
		v = w.leaseStep(step, outcome)
	case "leaseExpire":
		v = w.expireLease()
	case "compLoad":
		v = w.startCompactor(step.Who)
		if v == nil {
			v = w.stepTask(compactorTask, step.Name, outcome)
		}
	case "bfLoad":
		v = w.startBackfiller(step.Lo, step.Hi)
		if v == nil {
			v = w.stepTask(backfillerTask, step.Name, outcome)
		}
	case "compCrash", "bfCrash":
		task := compactorTask
		if step.Name == "bfCrash" {
			task = backfillerTask
		}
		// The compactor's process can also stop between two passes.
		if !w.sim.Running(task) && (task != compactorTask || w.compactors[0] == nil) {
			return violates(propLifecycleRefinement, "step %s: the %s is not running", step, task)
		}
		w.sim.Crash(task)
		if task == compactorTask {
			delete(w.compactors, 0)
		}
	case "compSelect":
		if step.Outcome == outcomeSlow {
			w.sim.Advance(lifecycleSpanTimeout)
			outcome = simtest.Fail
		}
		v = w.stepTask(compactorTask, step.Name, outcome)
	case "lateWrite":
		v = w.lateWrite(step.Lo)
	default:
		task, ok := replacerSteps[step.Name]
		if !ok {
			// A call of the code that the model has no step for.
			return violates(propLifecycleRefinement, "the model has no step %q", step.Name)
		}
		v = w.stepTask(task, step.Name, outcome)
	}
	if v != nil {
		return v
	}
	w.steps = append(w.steps, step)
	return nil
}

func (w *lifecycleWorld) startArchiver(a int) *violation {
	name := archiverTask(a)
	if w.sim.Running(name) {
		return violates(propLifecycleRefinement, "archLoad: archiver %d still runs its previous pass and waits at %s", a, w.stepNameOf(w.sim.Pending(name)))
	}
	arch := w.archivers[a]
	if _, held := w.leases[a]; w.pg != nil && (!held || w.draining[a]) {
		return violates(propLifecycleRefinement, "archLoad: archiver %d holds no lease, or drains", a)
	}
	if arch == nil || w.pg != nil {
		// A new process: it keeps nothing of the one that crashed. With the
		// lease, every pass gets the view of the catalog for the lease that
		// its process holds now.
		arch = &Archiver{Store: w.store(name), Catalog: w.catalogOf(name, a), Config: w.cfg, WindowTimeout: lifecycleWindowTimeout}
		w.archivers[a] = arch
	}
	// The pass takes the next attempt number when it has read the catalog.
	w.attempt[a] = 0
	w.sim.Go(name, func() error {
		_, err := arch.RunPass(context.Background(), time.Now())
		return err
	})
	return nil
}

// startCompactor starts a compaction pass of at most one span, with the
// compactor that the process keeps. Every window is old enough to compact.
func (w *lifecycleWorld) startCompactor(who int) *violation {
	if _, held := w.leases[who]; w.pg != nil && (!held || w.draining[who]) {
		return violates(propLifecycleRefinement, "compLoad: archiver %d holds no lease for the pass, or drains", who)
	}
	if w.sim.Running(compactorTask) {
		return violates(propLifecycleRefinement, "compLoad: the compactor still runs its previous pass and waits at %s", w.stepNameOf(w.sim.Pending(compactorTask)))
	}
	w.taskAttempt[compactorTask], w.own[compactorTask] = 0, map[string]bool{}
	// The view of the catalog carries the lease, which stays the same as long
	// as the compactor does.
	view := w.catalogOf(compactorTask, who)
	compactor := w.compactors[who]
	if compactor == nil {
		compactor = &Compactor{
			Store: w.store(compactorTask), Catalog: view,
			TargetWindow: time.Duration(w.target) * w.cfg.Window, MaxSpans: 1, SpanTimeout: lifecycleSpanTimeout,
			PackLimits: w.cfg.PackLimits, IndexEncoding: w.cfg.IndexEncoding,
		}
		w.compactors[who] = compactor
	}
	w.selectFailed, w.searchFailed = 0, false
	w.sim.Go(compactorTask, func() error {
		_, err := compactor.RunPass(context.Background())
		return err
	})
	return nil
}

// startBackfiller starts a backfill of the base windows [lo, hi).
func (w *lifecycleWorld) startBackfiller(lo, hi int) *violation {
	if w.sim.Running(backfillerTask) {
		return violates(propLifecycleRefinement, "bfLoad: the backfiller still runs its previous run and waits at %s", w.stepNameOf(w.sim.Pending(backfillerTask)))
	}
	w.taskAttempt[backfillerTask], w.own[backfillerTask] = 0, map[string]bool{}
	backfiller := &Backfiller{
		Store: w.store(backfillerTask), Catalog: w.sim.Catalog(backfillerTask, w.repo), Config: w.cfg,
		Tenant: w.cfg.Tenants[0], SourceID: w.cfg.Sources[0].ID,
		Start: w.cfg.CoverageStart + int64(lo)*w.windowMS(), End: w.cfg.CoverageStart + int64(hi)*w.windowMS(),
		WindowTimeout: lifecycleWindowTimeout,
	}
	w.sim.Go(backfillerTask, func() error {
		_, err := backfiller.Run(context.Background())
		return err
	})
	return nil
}

// lateWrite gives the source a sample for base window i, as an administrator
// who writes to Hot after the window was published.
func (w *lifecycleWorld) lateWrite(i int) *violation {
	if w.late[i] {
		return violates(propLifecycleRefinement, "lateWrite: base window %d has its late sample already", i)
	}
	if w.attempted(i) {
		return violates(propLifecycleRefinement, "lateWrite: an archiver's attempt for base window %d is in flight", i)
	}
	w.late[i] = true
	w.source.set(lifecycleJob, w.lateTimestamp(i), 9)
	return nil
}

// attempted reports whether an archiver's pass for base window i is in
// flight. The model allows no late write then (lateWrite in
// spec/lean/Lifecycle).
func (w *lifecycleWorld) attempted(i int) bool {
	for a, window := range w.attemptWindow {
		if window == i && w.sim.Pending(archiverTask(a)) != nil {
			return true
		}
	}
	return false
}

func (w *lifecycleWorld) lateTimestamp(i int) int64 {
	return w.cfg.CoverageStart + int64(i)*w.windowMS() + lifecycleLateOffset
}

// startCollector starts a pass whose claim takes the pending and retired
// keys recorded up to the record time of the model key upto.
func (w *lifecycleWorld) startCollector(upto int) *violation {
	if w.sim.Running(collectorTask) {
		return violates(propLifecycleRefinement, "gcClaim: the collector still runs its previous pass and waits at %s", w.stepNameOf(w.sim.Pending(collectorTask)))
	}
	minAge := 100000 * time.Hour
	if upto != 0 {
		created, ok := w.recordTimes()[w.implKey[upto]]
		if !ok {
			return violates(propLifecycleRefinement, "gcClaim: key %d has no ledger record to take the record time of", upto)
		}
		minAge = time.Duration(time.Now().UnixMilli()-created) * time.Millisecond
	}
	collector := &Collector{Store: w.store(collectorTask), Catalog: w.sim.Catalog(collectorTask, w.repo), MinAge: minAge, Batch: w.batch, MaxBatches: 1}
	w.sim.Go(collectorTask, func() error {
		_, err := collector.RunPass(context.Background())
		return err
	})
	return nil
}

// startRetirement starts Cold retention of exactly the oldest window.
func (w *lifecycleWorld) startRetirement() *violation {
	status, err := w.repo.Status(context.Background())
	if err != nil {
		w.t.Fatal(err)
	}
	stream := status.Coverage[0]
	_, plan := w.plan()
	if stream.Start >= stream.End || len(plan.Windows) == 0 {
		return violates(propLifecycleRefinement, "retire: no window is published")
	}
	// The boundary lands on the end of the oldest window or span
	// (catalog.RetentionBoundary).
	half := w.windowMS() / 2
	width := plan.Windows[0].End - plan.Windows[0].Start
	retention := time.Duration(time.Now().UnixMilli()-stream.Start-width-w.windowMS()-half) * time.Millisecond
	repo := w.sim.Catalog(retireTask, w.repo)
	w.sim.Go(retireTask, func() error {
		// The call returns the base windows of the one window or span.
		n, err := repo.RetireWindows(context.Background(), retention, 1)
		if want := int(width / w.windowMS()); err == nil && n != want {
			err = fmt.Errorf("retired %d base windows, want the %d of the oldest window", n, want)
		}
		return err
	})
	return nil
}

// timeOut moves the clock past the deadline of every attempt in flight. An
// archiver that waits at a call never makes it: the call returns the
// deadline's error without effect and the pass ends, which is the step of
// the model that fails this call. It returns those steps.
func (w *lifecycleWorld) timeOut() ([]simtest.TraceStep, *violation) {
	type waiting struct {
		a    int
		task string
		step string
	}
	var inFlight []waiting
	for a := range w.archivers {
		if pending := w.sim.Pending(archiverTask(a)); pending != nil {
			inFlight = append(inFlight, waiting{a, archiverTask(a), w.stepNameOf(pending)})
		}
	}
	sort.Slice(inFlight, func(i, j int) bool { return inFlight[i].a < inFlight[j].a })
	// A compactor and a backfiller have a deadline for their work on one
	// span, not for the reads of the catalog that come before it.
	for _, task := range []string{compactorTask, backfillerTask} {
		if pending := w.sim.Pending(task); pending != nil && pending.Name != "Status" && pending.Name != "Select" {
			inFlight = append(inFlight, waiting{0, task, w.stepNameOf(pending)})
		}
	}
	w.sim.Advance(lifecycleWindowTimeout + time.Hour)
	var steps []simtest.TraceStep
	for _, x := range inFlight {
		// The abort of a multipart upload does not end with the attempt's
		// deadline (simtest.S3): a call that the deadline failed is followed
		// by the client's abort, and an abort that waited is still waiting.
		// The simulated timeout fails the abort too: the upload stays, for
		// the collector.
		if !strings.HasSuffix(x.step, "MpAbort") {
			steps = append(steps, simtest.TraceStep{Name: x.step, Who: x.a, Outcome: string(simtest.Fail)})
		}
		pending := w.sim.Pending(x.task)
		if pending != nil && pending.Name == "AbortMultipartUpload" {
			abort := w.stepNameOf(pending)
			w.sim.Step(x.task, simtest.Fail)
			steps = append(steps, simtest.TraceStep{Name: abort, Who: x.a, Outcome: string(simtest.Fail)})
		} else if strings.Contains(x.step, "Mp") && !strings.HasSuffix(x.step, "MpCreate") {
			// The client knows the upload ID: it must try to abort the
			// upload although the deadline of its attempt has passed.
			return nil, violates(propLifecycleRefinement, "%s made no abort of its multipart upload after the deadline of its attempt failed %s", x.task, x.step)
		}
		if w.sim.Running(x.task) {
			return nil, violates(propLifecycleRefinement, "%s still waits at %s after its attempt's deadline passed", x.task, w.stepNameOf(w.sim.Pending(x.task)))
		}
	}
	w.steps = append(w.steps, steps...)
	return steps, nil
}

// stepTask lets the task make the call that the step names.
func (w *lifecycleWorld) stepTask(task, step string, outcome simtest.Outcome) *violation {
	pending := w.sim.Pending(task)
	if pending == nil {
		err, _ := w.sim.Result(task)
		return violates(propLifecycleRefinement, "step %s: %s is not running (its last pass returned: %v)", step, task, err)
	}
	if got := w.stepNameOf(pending); got != step {
		return violates(propLifecycleRefinement, "step %s: %s waits at %s (%s) instead", step, task, got, pending)
	}
	if v := w.beforeCall(task, pending); v != nil {
		return v
	}
	op := w.sim.Step(task, outcome)
	if step == "compSelect" && op.Err != nil {
		w.searchFailed = true
		w.selectFailed += time.Since(w.selectFrom)
	}
	if step == "compLoad" || step == "compSelect" {
		w.selectFrom = time.Now()
	}
	// The ledger holds the keys only when the call took effect: when it
	// succeeded, or when only its reply was lost.
	if op.Name == "RecordPendingObjects" && (op.Err == nil || errors.Is(op.Err, simtest.ErrLostReply)) {
		for _, key := range op.Keys {
			w.recorded[key] = true
		}
	}
	if op.Name == "Put" && w.lateUpload != "" {
		if outcome != simtest.Fail && op.Outcome != "timeout" {
			w.strays[w.lateUpload] = true
		}
		w.lateUpload = ""
	}
	// A completion stores the object when the endpoint accepted it.
	if op.Name == "CompleteMultipartUpload" && w.lateUpload != "" {
		if op.Err == nil || errors.Is(op.Err, simtest.ErrLostReply) {
			w.strays[w.lateUpload] = true
		}
		w.lateUpload = ""
	}
	// S-LEASE-1: a commit (a publication or a compaction that advanced the
	// generation) must not come after one with a newer token.
	if w.pg != nil && (op.Name == "PublishWindow" || op.Name == "CompactWindows") {
		status, err := w.repo.Status(context.Background())
		if err != nil {
			w.t.Fatal(err)
		}
		if status.Generation > w.generation {
			token := w.passLease[task]
			if token < w.maxToken {
				return violates(propMonotoneFencing, "%s committed with the token %d after a commit with the token %d", task, token, w.maxToken)
			}
			// S-LEASE-3: the commit happened while the row was live and
			// named the process and the token of the pass. No call ran
			// between the commit and this read of the row.
			if row := w.leaseRow(); !row.Live || row.Owner != w.passProcess[task] || row.Token != token {
				return violates(propCommitsUnderLease, "%s of archiver %d committed with the token %d while the lease was %+v", task, w.passProcess[task], token, *row)
			}
			w.maxToken = token
		}
		w.generation = status.Generation
	}
	// A pass ends with its commit, and it reports the error of the commit, and
	// the one of a Select that failed before it.
	if strings.HasSuffix(step, "Commit") && replacerPrefix[task] != "" {
		err, done := w.sim.Result(task)
		if !done {
			return violates(propLifecycleRefinement, "step %s: %s still waits at %s after its commit", step, task, w.stepNameOf(w.sim.Pending(task)))
		}
		failed := op.Err != nil || (task == compactorTask && w.searchFailed)
		if failed != (err != nil) {
			return violates(propLifecycleRefinement, "step %s: the commit returned %v (a Select of the pass failed: %t), the pass returned %v",
				step, op.Err, task == compactorTask && w.searchFailed, err)
		}
	}
	// The retirement must have retired exactly the oldest window.
	if step == "retire" && op.Err == nil {
		if err, done := w.sim.Result(task); !done || err != nil {
			return violates(propLifecycleRefinement, "retire: %v (returned: %t)", err, done)
		}
	}
	if step == "archLoad" && op.Err == nil {
		a, _ := strconv.Atoi(strings.TrimPrefix(task, "archiver-"))
		w.attempts++
		w.attempt[a] = w.attempts
		// The window of the pass is the first that the catalog lacks now.
		w.attemptWindow[a] = w.published().coverage
	}
	// A compactor or a backfiller takes its attempt when it has read its
	// sources and is about to record the keys of the new pack: the code has
	// then drawn the nonce of the keys.
	if replacerPrefix[task] != "" && w.taskAttempt[task] == 0 {
		if next := w.sim.Pending(task); next != nil && next.Name == "RecordPendingObjects" {
			w.attempts++
			w.taskAttempt[task] = w.attempts
			w.replacing[w.attempts] = task
		}
	}
	if op.Err != nil && !simtest.IsInjected(op.Err) && step == "retire" {
		return violates(propLifecycleRefinement, "retire: %v", op.Err)
	}
	return nil
}

// beforeCall binds the keys of a new attempt to the model's keys, records
// what a PUT is meant to store, and checks S-GC-1 on a deletion.
func (w *lifecycleWorld) beforeCall(task string, op *simtest.Op) *violation {
	switch op.Name {
	case "RecordPendingObjects", "Put":
		att := w.taskAttempt[task]
		if replacerPrefix[task] == "" {
			a, _ := strconv.Atoi(strings.TrimPrefix(task, "archiver-"))
			att = w.attempt[a]
		}
		for _, key := range op.Keys {
			w.bind(key, att)
			if replacerPrefix[task] != "" {
				w.own[task][key] = true
			}
		}
	}
	if multipartSteps[op.Name] != "" && op.Task != collectorTask {
		// The index of the attempt: its keys were bound at the record.
		if replacerPrefix[task] != "" {
			w.own[task][op.Keys[0]] = true
		}
	}
	switch op.Name {
	case "CreateMultipartUpload":
		delete(w.parts, op.Keys[0])
	case "UploadPart":
		key := op.Keys[0]
		w.parts[key] = append(w.parts[key], op.Arg.(simtest.S3Part).Data...)
	case "Put", "CompleteMultipartUpload":
		key := op.Keys[0]
		intended := w.parts[key]
		if op.Name == "Put" {
			intended = op.Arg.([]byte)
		}
		sum := sha256.Sum256(intended)
		w.intended[key] = hex.EncodeToString(sum[:])
		// An upload that lands after its key was claimed is a stray.
		// It counts when the upload takes effect (stepTask).
		w.lateUpload = ""
		if state, ok := w.ledgerStates()[key]; (ok && state == "Deleting") || (!ok && w.recorded[key]) {
			w.lateUpload = key
		}
	case "Delete":
		if published := w.publishedKeys(); published[op.Keys[0]] {
			return violates(propCollectorSparesPublished, "the collector is about to delete %s (key %d), which a published window references", op.Keys[0], w.modelKey[op.Keys[0]])
		}
	}
	return nil
}

// bind gives an object key of attempt att its model key: 2att-1 for the
// index and 2att for the payload.
func (w *lifecycleWorld) bind(key string, att int) {
	if _, ok := w.modelKey[key]; ok {
		return
	}
	k := 2*att - 1
	if strings.HasSuffix(key, ".pack") {
		k = 2 * att
	}
	if other, taken := w.implKey[k]; taken {
		w.t.Fatalf("attempt %d has two keys for model key %d: %s and %s", att, k, other, key)
	}
	w.modelKey[key], w.implKey[k] = k, key
}

// ---------------------------------------------------------------------------
// Observation: the abstraction function

type ledgerRow struct {
	state   string
	created int64
	// upload is the recorded multipart upload ID, or "".
	upload string
}

func (w *lifecycleWorld) ledgerRows() map[string]ledgerRow {
	rows, err := w.ledger.QueryContext(context.Background(), `SELECT object_key, state, created_ms, COALESCE(upload_id, '') FROM pending_objects`)
	if err != nil {
		w.t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]ledgerRow{}
	for rows.Next() {
		var key, state, upload string
		var created int64
		if err := rows.Scan(&key, &state, &created, &upload); err != nil {
			w.t.Fatal(err)
		}
		out[key] = ledgerRow{strings.ToUpper(state[:1]) + state[1:], created, upload}
	}
	if err := rows.Err(); err != nil {
		w.t.Fatal(err)
	}
	return out
}

func (w *lifecycleWorld) ledgerStates() map[string]string {
	out := map[string]string{}
	for key, row := range w.ledgerRows() {
		out[key] = row.state
	}
	return out
}

func (w *lifecycleWorld) recordTimes() map[string]int64 {
	out := map[string]int64{}
	for key, row := range w.ledgerRows() {
		out[key] = row.created
	}
	return out
}

// plan selects every published window from the catalog.
func (w *lifecycleWorld) plan() (catalog.Status, catalog.QueryPlan) {
	status, plan, refused := w.storedPlan()
	if refused != nil {
		w.t.Fatal(refused)
	}
	return status, plan
}

// storedPlan is plan for a catalog that may be damaged. Select refuses a
// range that lacks a stored window, and the refusal names no property. So
// storedPlan then selects each stored window alone and also returns the
// refusal: the checks see what the catalog holds, and checkSnapshot fails on
// the refusal if no property explains it.
func (w *lifecycleWorld) storedPlan() (status catalog.Status, plan catalog.QueryPlan, refused error) {
	ctx := context.Background()
	status, err := w.repo.Status(ctx)
	if err != nil {
		w.t.Fatal(err)
	}
	if len(status.Coverage) != 1 {
		w.t.Fatalf("the catalog has %d streams, want 1", len(status.Coverage))
	}
	end := w.cfg.CoverageStart + int64(w.windows+8)*w.windowMS()
	plan, refused = w.repo.Select(ctx, catalog.Selection{Tenant: w.cfg.Tenants[0], Start: w.cfg.CoverageStart, End: end})
	if refused == nil {
		return status, plan, nil
	}
	plan = catalog.QueryPlan{}
	for _, bounds := range w.storedBounds() {
		one, err := w.repo.Select(ctx, catalog.Selection{Tenant: w.cfg.Tenants[0], Start: bounds[0], End: bounds[1]})
		if err != nil {
			w.t.Fatalf("%v; the stored window [%d,%d) alone: %v", refused, bounds[0], bounds[1], err)
		}
		for _, window := range one.Windows {
			// Overlapping rows select each other.
			if window.Start == bounds[0] && window.End == bounds[1] {
				plan.Windows = append(plan.Windows, window)
			}
		}
	}
	return status, plan, refused
}

// storedBounds reads the bounds of the window rows, in time order.
func (w *lifecycleWorld) storedBounds() [][2]int64 {
	rows, err := w.ledger.QueryContext(context.Background(), `SELECT start_ms, end_ms FROM windows ORDER BY start_ms`)
	if err != nil {
		w.t.Fatal(err)
	}
	defer rows.Close()
	var out [][2]int64
	for rows.Next() {
		var bounds [2]int64
		if err := rows.Scan(&bounds[0], &bounds[1]); err != nil {
			w.t.Fatal(err)
		}
		out = append(out, bounds)
	}
	if err := rows.Err(); err != nil {
		w.t.Fatal(err)
	}
	return out
}

func (w *lifecycleWorld) publishedKeys() map[string]bool {
	_, plan := w.plan()
	out := map[string]bool{}
	for _, window := range plan.Windows {
		for _, ref := range window.Packs {
			out[ref.DataKey], out[ref.IndexKey] = true, true
		}
	}
	return out
}

// publishedWindow is a published window as the catalog and the store show
// it. samples are the samples in its pack, in time order; they are nil when
// problem says why the pack cannot be read.
type publishedWindow struct {
	lifecycleWindow
	window  catalog.Window
	samples []coldSample
	problem *violation
}

// coldSample is one stored sample: its series, its timestamp and its value.
type coldSample struct {
	series string
	// job is the series' job label, which names it in the source.
	job   string
	ts    int64
	value float64
}

// publishedContent is what Cold serves: the retained range and its windows.
type publishedContent struct {
	status          catalog.Status
	start, coverage int
	windows         []publishedWindow
	// refused is the error of a selection of the whole range, or nil.
	refused error
}

// published reads the published windows and the samples of their packs.
func (w *lifecycleWorld) published() *publishedContent {
	status, plan, refused := w.storedPlan()
	stream := status.Coverage[0]
	ms := w.windowMS()
	out := &publishedContent{status: status, refused: refused,
		start: int((stream.Start - w.cfg.CoverageStart) / ms), coverage: int((stream.End - w.cfg.CoverageStart) / ms)}
	for _, window := range plan.Windows {
		lo := int((window.Start - w.cfg.CoverageStart) / ms)
		if len(window.Packs) != 1 {
			w.t.Fatalf("window %d has %d packs; the fixture has one", lo, len(window.Packs))
		}
		pw := publishedWindow{window: window, lifecycleWindow: lifecycleWindow{
			Lo: lo, Hi: int((window.End - w.cfg.CoverageStart) / ms), Att: w.modelKey[window.Packs[0].DataKey] / 2, Fill: []int{}}}
		pw.samples, pw.problem = w.readPack(context.Background(), window, window.Packs[0])
		for _, sample := range pw.samples {
			if i := int((sample.ts - w.cfg.CoverageStart) / ms); sample.ts == w.lateTimestamp(i) {
				pw.Fill = append(pw.Fill, i)
			}
		}
		out.windows = append(out.windows, pw)
	}
	return out
}

// A lifecycleSnapshot holds the reads shared by the invariant checks and
// the trace of one step. The simulated processes are stopped at their calls
// while both use it. Take a new snapshot after every step.
type lifecycleSnapshot struct {
	content *publishedContent
	rows    map[string]ledgerRow
	keys    []string
}

func (w *lifecycleWorld) snapshot() lifecycleSnapshot {
	return lifecycleSnapshot{content: w.published(), rows: w.ledgerRows(), keys: w.storedKeys()}
}

// observe maps the catalog, the ledger, the store and the waiting calls to
// the abstract state of the model.
func (w *lifecycleWorld) observe() lifecycleState {
	return w.observeSnapshot(w.snapshot())
}

func (w *lifecycleWorld) observeSnapshot(s lifecycleSnapshot) lifecycleState {
	content := s.content
	st := lifecycleState{
		Generation: int(content.status.Generation),
		Coverage:   content.coverage,
		Start:      content.start,
		Windows:    []lifecycleWindow{}, Objects: map[string]string{}, Ledger: map[string]string{}, Arch: map[string]string{},
		Order: [][]int{}, Late: []int{},
	}
	for _, window := range content.windows {
		st.Windows = append(st.Windows, window.lifecycleWindow)
	}
	for i := range w.late {
		st.Late = append(st.Late, i)
	}
	sort.Ints(st.Late)
	st.Comp, st.Bf = w.observeReplacer(compactorTask), w.observeReplacer(backfillerTask)
	for who, compactor := range w.compactors {
		if p := w.searchPosition(compactor, content.start); p != 0 {
			if st.Resume == nil {
				st.Resume = map[string]int{}
			}
			st.Resume[strconv.Itoa(who)] = p
		}
	}
	for _, key := range s.keys {
		k, ok := w.modelKey[key]
		if !ok {
			w.t.Fatalf("the store holds %s, which no attempt of this test uploaded", key)
		}
		data, err := w.storedBytes(key)
		if err != nil {
			w.t.Fatal(err)
		}
		st.Objects[strconv.Itoa(k)] = "Bad"
		if w.sum(key, data) == w.intended[key] {
			st.Objects[strconv.Itoa(k)] = "Good"
		}
	}
	byTime := map[int64][]int{}
	for key, row := range s.rows {
		k, ok := w.modelKey[key]
		if !ok {
			w.t.Fatalf("the ledger holds %s, which no attempt of this test recorded", key)
		}
		st.Ledger[strconv.Itoa(k)] = row.state
		byTime[row.created] = append(byTime[row.created], k)
		if row.upload != "" {
			st.Uploads = append(st.Uploads, k)
		}
	}
	sort.Ints(st.Uploads)
	if w.pg != nil {
		// The PostgreSQL ledger takes the record time of every key from the
		// database's clock at its own statement: the two keys of one attempt
		// can differ by a millisecond, and two attempts can share one. The
		// order of the record times decides only what a claim takes, and a
		// world with the lease has no collector, so it is not observed (the loop below).
		st.Lease, st.Held = w.leaseRow(), map[string]int{}
		for a := 1; a <= max(w.archiverCount, 2); a++ {
			st.Held[strconv.Itoa(a)] = int(w.leases[a].Token)
		}
	}
	if w.s3 != nil {
		for _, upload := range w.s3.Uploads() {
			k, ok := w.modelKey[upload.Key]
			if !ok {
				w.t.Fatalf("the store holds an upload for %s, which no attempt of this test recorded", upload.Key)
			}
			if st.Mpu == nil {
				st.Mpu = map[string]int{}
			}
			if _, twice := st.Mpu[strconv.Itoa(k)]; twice {
				w.t.Fatalf("the store holds two uploads for %s (key %d)", upload.Key, k)
			}
			st.Mpu[strconv.Itoa(k)] = upload.Parts
		}
	}
	times := make([]int64, 0, len(byTime))
	for created := range byTime {
		times = append(times, created)
	}
	sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
	for _, created := range times {
		sort.Ints(byTime[created])
		if w.pg == nil {
			st.Order = append(st.Order, byTime[created])
		}
	}
	// Every archiver of the run, also one that has not started a pass.
	for a := 1; a <= max(w.archiverCount, 1); a++ {
		st.Arch[strconv.Itoa(a)] = "AIdle"
	}
	for a := range w.attempt {
		st.Arch[strconv.Itoa(a)] = "AIdle"
		if pending := w.sim.Pending(archiverTask(a)); pending != nil {
			st.Arch[strconv.Itoa(a)] = archPcOf[w.stepNameOf(pending)] + multipartPc(pending)
		}
	}
	st.Gc.Pc = "GIdle"
	if pending := w.sim.Pending(collectorTask); pending != nil {
		st.Gc.Pc = gcPcOf[w.stepNameOf(pending)]
		keys := make([]int, 0, len(pending.Keys))
		for _, key := range pending.Keys {
			keys = append(keys, w.modelKey[key])
		}
		sort.Ints(keys)
		switch st.Gc.Pc {
		case "GDeleting":
			st.Gc.Next = keys[0]
		case "GForget":
			st.Gc.Deleted = keys
		case "GDefer":
			st.Gc.Failed = keys
		}
	}
	return st
}

// observeReplacer maps the call that a compactor or a backfiller waits to
// make to its program counter in the model.
func (w *lifecycleWorld) observeReplacer(task string) lifecycleRep {
	pending := w.sim.Pending(task)
	if pending == nil {
		return lifecycleRep{Pc: "RIdle"}
	}
	rep := lifecycleRep{Pc: repPcOf[strings.TrimPrefix(w.stepNameOf(pending), replacerPrefix[task])] + multipartPc(pending)}
	if rep.Pc == "RSelected" {
		rep.Next = w.modelKey[pending.Keys[0]]
	}
	return rep
}

// searchPosition is the base window at which the next pass of a compactor
// starts to search, or 0 when that makes no difference: at or before the
// retained start, or behind the last bucket that the run can complete
// (compLoad in spec/lean/Lifecycle/Model.lean).
func (w *lifecycleWorld) searchPosition(c *Compactor, start int) int {
	c.mu.Lock()
	resume := c.resume
	c.mu.Unlock()
	if resume.sourceID == "" || resume.ms < w.cfg.CoverageStart {
		return 0
	}
	p := int((resume.ms - w.cfg.CoverageStart) / w.windowMS())
	if p <= start || p >= w.windows/w.target*w.target {
		return 0
	}
	return p
}

// diffStates compares the state of the model with the observed one and
// returns the first difference, or "".
func diffStates(model, code lifecycleState) string {
	type field struct {
		name string
		a, b any
	}
	fields := []field{
		{"generation", model.Generation, code.Generation},
		{"coverage", model.Coverage, code.Coverage},
		{"start", model.Start, code.Start},
		{"windows", model.Windows, code.Windows},
		{"objects", model.Objects, code.Objects},
		{"ledger", model.Ledger, code.Ledger},
		{"order", orderOf(model, code), code.Order},
		{"gc.pc", model.Gc.Pc, code.Gc.Pc},
		{"comp", model.Comp, code.Comp},
		{"bf", model.Bf, code.Bf},
		{"resume", nonNil(model.Resume), nonNil(code.Resume)},
		{"late", model.Late, code.Late},
		{"uploads", sortedInts(model.Uploads), sortedInts(code.Uploads)},
		{"mpu", nonNil(model.Mpu), nonNil(code.Mpu)},
		{"lease", model.Lease, code.Lease},
		{"held", model.Held, code.Held},
	}
	// An archiver that never ran is idle in the model and unknown to the test.
	for a, pc := range model.Arch {
		got, ok := code.Arch[a]
		if !ok {
			got = "AIdle"
		}
		fields = append(fields, field{"arch." + a, pc, got})
	}
	switch code.Gc.Pc {
	case "GDeleting":
		fields = append(fields, field{"gc.next", model.Gc.Next, code.Gc.Next})
	case "GForget":
		fields = append(fields, field{"gc.deleted", sortedInts(model.Gc.Deleted), sortedInts(code.Gc.Deleted)})
	case "GDefer":
		fields = append(fields, field{"gc.failed", sortedInts(model.Gc.Failed), sortedInts(code.Gc.Failed)})
	}
	for _, f := range fields {
		if !reflect.DeepEqual(f.a, f.b) {
			return fmt.Sprintf("%s: the model has %v, the code has %v", f.name, f.a, f.b)
		}
	}
	return ""
}

// orderOf is the order of the record times that the code is compared with:
// the model's, or none on a catalog with the lease, where the code observes
// none (see observe).
func orderOf(model, code lifecycleState) [][]int {
	if code.Lease != nil {
		return [][]int{}
	}
	return model.Order
}

// nonNil is the map without a difference between an empty and a missing one.
func nonNil(in map[string]int) map[string]int {
	if in == nil {
		return map[string]int{}
	}
	return in
}

func sortedInts(in []int) []int {
	out := append([]int{}, in...)
	sort.Ints(out)
	return out
}

// ---------------------------------------------------------------------------
// Invariants, checked on the code's own state without the model

// checkInvariants checks the safety properties of the life cycle on the
// catalog, the ledger and the store, and the properties about steps against
// what the previous check saw.
func (w *lifecycleWorld) checkInvariants() *violation {
	return w.checkSnapshot(w.snapshot())
}

func (w *lifecycleWorld) checkSnapshot(s lifecycleSnapshot) *violation {
	content := s.content
	stream := content.status.Coverage[0]
	ms := w.windowMS()

	// S-COV-3: every window of the previous check is still published, was
	// retired, or was replaced as a compaction or a backfill may.
	prev := w.prev
	w.prev = content
	if prev != nil {
		if v := w.checkAppendOnly(prev, content); v != nil {
			return v
		}
	}

	// S-COV-1: the published windows partition [start, end) of the stream.
	if stream.Start > stream.End || (stream.Start-w.cfg.CoverageStart)%ms != 0 || (stream.End-w.cfg.CoverageStart)%ms != 0 {
		return violates(propCoverageContiguous, "coverage [%d,%d) is not an aligned range", stream.Start, stream.End)
	}
	next := stream.Start
	for _, pw := range content.windows {
		window := pw.window
		if window.Start != next || window.End <= window.Start || (window.End-window.Start)%ms != 0 {
			return violates(propCoverageContiguous, "window [%d,%d) does not continue the coverage at %d", window.Start, window.End, next)
		}
		next = window.End
	}
	if next != stream.End {
		return violates(propCoverageContiguous, "published windows end at %d, coverage at %d", next, stream.End)
	}
	if content.refused != nil {
		w.t.Fatalf("the stored windows partition the coverage, but the catalog refuses to select them: %v", content.refused)
	}
	// A compacted span lies in one bucket of the compaction window, as the
	// span that the model's compSelect takes.
	for _, pw := range content.windows {
		if pw.Hi-pw.Lo > 1 && pw.Lo/w.target != (pw.Hi-1)/w.target {
			return violates(propLifecycleRefinement, "the span [%d,%d) crosses a bucket of %d base windows; a compaction merges the windows of one aligned bucket", pw.Lo, pw.Hi, w.target)
		}
	}
	// S-COV-2: every publication adds one base window and one generation,
	// and every replacement that was ever published one generation. The
	// replacements are counted from the windows, not from the generation.
	for _, pw := range content.windows {
		if w.replacing[pw.Att] != "" {
			w.replaced[pw.Att] = true
		}
	}
	if want := uint64(content.coverage + len(w.replaced)); content.status.Generation != want {
		return violates(propGenerationCounts, "generation %d after %d publications and %d replacements", content.status.Generation, content.coverage, len(w.replaced))
	}

	rows := s.rows
	published := map[string]bool{}
	for _, pw := range content.windows {
		// S-OBJ-1: every referenced object exists, holds the bytes whose
		// checksum the catalog recorded, and decodes.
		if pw.problem != nil {
			return pw.problem
		}
		ref := pw.window.Packs[0]
		for _, key := range []string{ref.DataKey, ref.IndexKey} {
			published[key] = true
			// S-OBJ-2: no ledger record names a published key.
			if row, ok := rows[key]; ok {
				return violates(propPublishedKeysUnrecorded, "published key %s (key %d) has the ledger record %s", key, w.modelKey[key], row.state)
			}
		}
	}
	// S-OBJ-3, at the step that removes a window: the keys of a window that
	// left the catalog since the previous check, by a retirement or a
	// replacement, are recorded as retired. One call lies between two checks,
	// so no claim can have taken them yet.
	if prev != nil {
		for _, x := range prev.windows {
			ref := x.window.Packs[0]
			if published[ref.DataKey] {
				continue
			}
			for _, key := range []string{ref.DataKey, ref.IndexKey} {
				if row, ok := rows[key]; !ok || row.state != "Retired" {
					return violates(propStoredObjectsAccounted, "key %s (key %d) of the window [%d,%d), which left the catalog, has the ledger record %q (present: %t), not a retired one", key, w.modelKey[key], x.Lo, x.Hi, row.state, ok)
				}
			}
		}
	}
	// S-COV-4: every sample that Cold held at the previous check, in a base
	// window that is still retained, is still held.
	if prev != nil {
		if v := w.checkSamplesKept(prev, content); v != nil {
			return v
		}
	}
	// S-OBJ-1, the content: a pack holds the three samples of each of its
	// base windows and nothing but those and late samples, each with the
	// value that the source has for it.
	for _, pw := range content.windows {
		if base, want := len(pw.samples)-len(pw.Fill), (3+w.fillers)*(pw.Hi-pw.Lo); base != want {
			return violates(propPublishedObjectsDurable, "window [%d,%d): the pack holds %d samples of the fixture, its %d base windows have %d",
				pw.window.Start, pw.window.End, base, pw.Hi-pw.Lo, want)
		}
		// The crash tests have another source, whose values are not at hand.
		for _, sample := range pw.samples {
			if w.source == nil {
				break
			}
			if want, ok := w.source.value(sample.job, sample.ts); !ok || float64(want) != sample.value {
				return violates(propPublishedObjectsDurable, "window [%d,%d): the pack holds the value %v at %d, the source has %d (present: %t)",
					pw.window.Start, pw.window.End, sample.value, sample.ts, want, ok)
			}
		}
	}
	// S-OBJ-3: every stored object is published, recorded, or a stray.
	for _, key := range s.keys {
		if _, recorded := rows[key]; !published[key] && !recorded && !w.strays[key] {
			return violates(propStoredObjectsAccounted, "stored object %s (key %d) is neither published nor recorded in the ledger", key, w.modelKey[key])
		}
	}
	// S-OBJ-6: the collector leaves no object of an upload that it
	// collected. On the S3 endpoint every index is a multipart upload, and
	// the collector aborts an upload before it deletes the object, so no
	// completion can store an index after its key was forgotten: a stored
	// index is published or has a ledger record. (A payload is one PUT,
	// which can land late: the strays of S-OBJ-3.)
	if w.s3 != nil {
		for _, key := range s.keys {
			if _, recorded := rows[key]; !strings.HasSuffix(key, ".pack") && !published[key] && !recorded {
				return violates(propCollectedUploadsLeaveNothing, "the index %s (key %d) is stored, and its key is neither published nor recorded: the collector forgot the key and the object of its upload is left", key, w.modelKey[key])
			}
		}
	}
	// S-OBJ-5: an open multipart upload that holds parts is one that the
	// collector will abort: the ledger record of its key holds its upload ID.
	if w.s3 != nil {
		for _, upload := range w.s3.Uploads() {
			if row, recorded := rows[upload.Key]; upload.Parts > 0 && (!recorded || row.upload != upload.ID) {
				return violates(propMultipartUploadsAccounted, "the open multipart upload %s of %s (key %d) holds %d parts, and the ledger record of the key (present: %t) holds the upload ID %q",
					upload.ID, upload.Key, w.modelKey[upload.Key], upload.Parts, recorded, row.upload)
			}
		}
	}
	return nil
}

// checkAppendOnly is the step predicate of WindowsAppendOnly in
// spec/lean/Lifecycle/Properties.lean, on the windows of two checks. A wider
// span must come from a compaction and a window of the same bounds from a
// backfill.
func (w *lifecycleWorld) checkAppendOnly(prev, now *publishedContent) *violation {
	if now.start < prev.start {
		return violates(propWindowsAppendOnly, "the retained start moved back from window %d to %d", prev.start, now.start)
	}
	for _, x := range prev.windows {
		kept := x.Hi <= now.start
		for _, y := range now.windows {
			switch {
			case y.Lo == x.Lo && y.Hi == x.Hi && y.Att == x.Att:
				kept = true
			case y.Lo == x.Lo && y.Hi == x.Hi:
				kept = kept || w.replacing[y.Att] == backfillerTask
			case y.Lo <= x.Lo && x.Hi <= y.Hi:
				kept = kept || w.replacing[y.Att] == compactorTask
			}
		}
		if !kept {
			return violates(propWindowsAppendOnly, "the published window [%d,%d) of attempt %d left the catalog, and it was neither retired nor replaced by a compacted span that covers it or by a backfilled window of its bounds; the catalog now holds %s",
				x.Lo, x.Hi, x.Att, mustJSON(now.abstract()))
		}
	}
	return nil
}

// checkSamplesKept is ReplacementsKeepSamples of spec/lean/Lifecycle, for every sample
// and not only the late ones: its series, its timestamp and its value.
func (w *lifecycleWorld) checkSamplesKept(prev, now *publishedContent) *violation {
	held := map[coldSample]bool{}
	for _, y := range now.windows {
		for _, sample := range y.samples {
			held[sample] = true
		}
	}
	for _, x := range prev.windows {
		for _, sample := range x.samples {
			if i := int((sample.ts - w.cfg.CoverageStart) / w.windowMS()); i >= now.start && !held[sample] {
				return violates(propReplacementsKeepSamples, "the sample of series %s at %d with the value %v of base window %d, which the window [%d,%d) of attempt %d held, is no longer in Cold with that value; the catalog now holds %s",
					sample.series, sample.ts, sample.value, i, x.Lo, x.Hi, x.Att, mustJSON(now.abstract()))
			}
		}
	}
	return nil
}

func (c *publishedContent) abstract() []lifecycleWindow {
	out := []lifecycleWindow{}
	for _, pw := range c.windows {
		out = append(out, pw.lifecycleWindow)
	}
	return out
}

// readPack reads a published pack as a reader does and returns its samples.
func (w *lifecycleWorld) readPack(ctx context.Context, window catalog.Window, ref catalog.PackRef) ([]coldSample, *violation) {
	fail := func(format string, args ...any) ([]coldSample, *violation) {
		return nil, violates(propPublishedObjectsDurable, "window [%d,%d): "+format, append([]any{window.Start, window.End}, args...)...)
	}
	encoded, err := w.storedBytes(ref.IndexKey)
	if err != nil {
		return fail("index %s (key %d): %v", ref.IndexKey, w.modelKey[ref.IndexKey], err)
	}
	if w.sum(ref.IndexKey, encoded) != ref.IndexSHA256 || int64(len(encoded)) != ref.IndexBytes {
		return fail("index %s (key %d) does not hold the published bytes", ref.IndexKey, w.modelKey[ref.IndexKey])
	}
	data, err := w.storedBytes(ref.DataKey)
	if err != nil {
		return fail("payload %s (key %d): %v", ref.DataKey, w.modelKey[ref.DataKey], err)
	}
	if w.sum(ref.DataKey, data) != ref.DataSHA256 || int64(len(data)) != ref.DataBytes {
		return fail("payload %s (key %d) does not hold the published bytes", ref.DataKey, w.modelKey[ref.DataKey])
	}
	// The objects hold the published bytes, so a pack that was decoded for
	// these bounds decodes to the same samples.
	cached := [2]string{fmt.Sprintf("%s/%d/%d", ref.IndexSHA256, window.Start, window.End), ref.DataSHA256}
	if samples, ok := w.packs[cached]; ok {
		return samples, nil
	}
	idx, err := pack.ParseIndex(encoded, w.cfg.PackLimits)
	if err != nil {
		return fail("index %s does not parse: %v", ref.IndexKey, err)
	}
	if idx.Start != window.Start || idx.End != window.End {
		return fail("index %s has the bounds [%d,%d)", ref.IndexKey, idx.Start, idx.End)
	}
	samples := []coldSample{}
	for si, series := range idx.Series {
		name, err := pack.CanonicalSeriesKey(series.Labels)
		if err != nil {
			return fail("series %d of %s: %v", si, ref.IndexKey, err)
		}
		for bi, block := range series.Blocks {
			if _, err := pack.LoadBlock(idx, si, bi, data[block.Offset:block.Offset+block.Length]); err != nil {
				return fail("block %d/%d of %s does not load: %v", si, bi, ref.DataKey, err)
			}
			rows, err := pack.ExtractBlockSamples(idx, si, bi, data[block.Offset:block.Offset+block.Length])
			if err != nil {
				return fail("block %d/%d of %s does not decode: %v", si, bi, ref.DataKey, err)
			}
			for _, row := range rows {
				if row.Timestamp < window.Start || row.Timestamp >= window.End {
					return fail("%s holds a sample at %d, outside the window", ref.DataKey, row.Timestamp)
				}
				samples = append(samples, coldSample{string(name), series.Labels["job"], row.Timestamp, row.Float64()})
			}
		}
	}
	sort.Slice(samples, func(i, j int) bool {
		if samples[i].ts != samples[j].ts {
			return samples[i].ts < samples[j].ts
		}
		return samples[i].series < samples[j].series
	})
	w.packs[cached] = samples
	return samples, nil
}

// ---------------------------------------------------------------------------
// Reports

// failureReport describes a failed run so that it can be reproduced.
type failureReport struct {
	Kind      string
	Property  string
	Detail    string
	Seed      string
	Trace     string
	Step      int
	StepText  string
	Expected  any
	Observed  any
	Reproduce string
}

func (w *lifecycleWorld) report(r failureReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "\n=== VERIFICATION FAILURE (%s) ===\n", r.Kind)
	fmt.Fprintf(&b, "property:  %s\n", r.Property)
	fmt.Fprintf(&b, "detail:    %s\n", r.Detail)
	fmt.Fprintf(&b, "seed:      %s\n", r.Seed)
	fmt.Fprintf(&b, "trace:     %s\n", r.Trace)
	fmt.Fprintf(&b, "step:      %d: %s\n", r.Step, r.StepText)
	if r.Expected != nil {
		fmt.Fprintf(&b, "expected abstract state (model): %s\n", mustJSON(r.Expected))
	}
	fmt.Fprintf(&b, "observed abstract state (code):  %s\n", mustJSON(r.Observed))
	b.WriteString("steps taken:\n")
	for i, step := range w.steps {
		fmt.Fprintf(&b, "  %2d %s\n", i+1, step)
	}
	b.WriteString("calls of the code, in order:\n")
	for _, op := range w.sim.Log() {
		fmt.Fprintf(&b, "  %s\n", w.describe(op))
	}
	fmt.Fprintf(&b, "reproduce: %s\n", r.Reproduce)
	return b.String()
}

// describe prints a call with the model's key numbers.
func (w *lifecycleWorld) describe(op simtest.Op) string {
	keys := func(in []string) string {
		out := make([]string, len(in))
		for i, key := range in {
			out[i] = strconv.Itoa(w.modelKey[key])
		}
		return "[" + strings.Join(out, " ") + "]"
	}
	s := op.Task + " " + op.Name
	if len(op.Keys) > 0 {
		s += " keys=" + keys(op.Keys)
	}
	if op.Name == "ClaimUnpublishedObjects" {
		s += " returned=" + keys(op.Returned)
	}
	if op.Outcome != "" {
		s += " -> " + string(op.Outcome)
	}
	if op.Error != "" {
		s += " (" + op.Error + ")"
	}
	return s
}

func mustJSON(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		return err.Error()
	}
	return string(data)
}

// saveFailure writes the steps of a failed run as a trace, into the directory
// that VMTIER_VERIFY_ARTIFACTS names. Replaying it with VMTIER_MBT_TRACES on
// the same code shows the failure again. The steps are the ones that the
// failing code took, so the corrected code may not be able to take them: to
// keep a simulation failure as a regression, keep its seed
// (lifecycleRegressionSeeds); a failed model trace can be kept as it is.
func (w *lifecycleWorld) saveFailure(kind, seed, main, note string, refused *simtest.TraceStep) string {
	dir := os.Getenv("VMTIER_VERIFY_ARTIFACTS")
	if dir == "" {
		return "(set VMTIER_VERIFY_ARTIFACTS to a directory to keep the failing trace)"
	}
	name := fmt.Sprintf("%s-%s.json", kind, strings.NewReplacer("/", "-", " ", "-", ":", "-").Replace(seed))
	path := filepath.Join(dir, name)
	trace := &simtest.Trace{Spec: lifecycleSpec, Main: main, Source: kind, Seed: seed, Note: note,
		Params: map[string]int{"NUM_WINDOWS": w.windows, "BATCH": w.batch, "TARGET": w.target}, Steps: append([]simtest.TraceStep(nil), w.steps...)}
	// A step that the code could not take is part of the failure.
	if refused != nil {
		trace.Steps = append(trace.Steps, *refused)
	}
	// The last step is the one that failed: the code refused it, or a
	// property failed after it, before its state was recorded. It carries
	// the state that the test observes now, so that a check of the kept
	// trace against another model (scripts/specular.py check) sees the
	// state that failed.
	if n := len(trace.Steps); n > 0 && len(trace.Steps[n-1].State) == 0 {
		if state, err := json.Marshal(w.observe()); err == nil {
			trace.Steps[n-1].State = state
		}
	}
	if err := simtest.WriteTrace(path, trace); err != nil {
		return "(could not keep the failing trace: " + err.Error() + ")"
	}
	return path
}
