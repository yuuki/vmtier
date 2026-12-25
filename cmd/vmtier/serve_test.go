package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/cold/indexdisk"
	"github.com/yuuki/vmtier/internal/gateway"
)

func TestServeRequiresInitializedPinnedSQLite(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, true)
	ctx := context.Background()
	c.Catalog.Path = filepath.Join(root, "sqlite")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := runServe(ctx, &c, "invalid", "invalid"); !errors.Is(err, catalog.ErrNotInitialized) {
		t.Fatalf("missing authority not rejected before external work: %v", err)
	}
	blob, err := c.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreateSQLite(ctx, c.Catalog.Path, c.Catalog.ID, c.ArchiveContract(), blob)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	changed := c
	changed.ArchiveAge = "4h"
	if err := changed.Validate(); err != nil {
		t.Fatal(err)
	}
	if err := runServe(ctx, &changed, "invalid", "invalid"); err == nil || !strings.Contains(err.Error(), "contract") {
		t.Fatalf("contract drift accepted: %v", err)
	}
	changed = c
	changed.Store.Bucket = "different-bucket"
	if err := runServe(ctx, &changed, "invalid", "invalid"); err == nil || !strings.Contains(err.Error(), "blob locator") {
		t.Fatalf("locator drift accepted: %v", err)
	}
	for _, op := range []string{"archive", "gateway"} {
		if err := runSQLiteOffline(ctx, op, &c); err == nil || !strings.Contains(err.Error(), "use vmtier serve") {
			t.Fatalf("independent SQLite worker accepted: %v", err)
		}
	}
}

type testPassRunner struct{ calls atomic.Int64 }

func (r *testPassRunner) RunPass(ctx context.Context, now time.Time) (*archive.Result, error) {
	if r.calls.Add(1) == 1 {
		return &archive.Result{CommittedWindows: 1, Samples: 2, Bytes: 10, SourceSamples: 5, StoredSamples: 2, NormalizedWindows: 1}, nil
	}
	// A failed window still reports that its normalized form was abandoned.
	return &archive.Result{NormalizationFallbacks: 1}, errors.New("source unavailable")
}

func TestArchiveLoopDrainsProgressAndCancelsIdleWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	runner := &testPassRunner{}
	var stats serviceStats
	done := make(chan struct{})
	go func() { defer close(done); runArchiveLoop(ctx, runner, time.Hour, &stats) }()
	deadline := time.Now().Add(2 * time.Second)
	for stats.failures.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("shutdown waited for scheduler interval")
	}
	if runner.calls.Load() != 2 || stats.windows.Load() != 1 || stats.samples.Load() != 2 || stats.failures.Load() != 1 {
		t.Fatal("progress did not drain immediately before bounded failure wait")
	}
	if stats.sourceSamples.Load() != 5 || stats.storedSamples.Load() != 2 || stats.normalizedWindows.Load() != 1 || stats.normalizationFallbacks.Load() != 1 {
		t.Fatal("normalization counters differ from the pass results")
	}
	var metrics strings.Builder
	writeArchiveMetrics(&metrics, &stats)
	for _, want := range []string{"vmtier_archive_samples_total 2\n", "vmtier_archive_source_samples_total 5\n", "vmtier_archive_stored_samples_total 2\n", "vmtier_archive_normalized_windows_total 1\n", "vmtier_archive_normalization_fallbacks_total 1\n", "vmtier_archive_series_groups_total 0\n"} {
		if !strings.Contains(metrics.String(), want) {
			t.Fatalf("missing %q in %s", want, metrics.String())
		}
	}
}

type leaseLostPassRunner struct{ calls atomic.Int64 }

func (r *leaseLostPassRunner) RunPass(ctx context.Context, now time.Time) (*archive.Result, error) {
	r.calls.Add(1)
	return &archive.Result{CommittedWindows: 2, Samples: 7, Bytes: 30, SourceSamples: 9, StoredSamples: 7, NormalizedWindows: 1, NormalizationFallbacks: 1, SeriesGroups: 6}, errors.Join(errors.New("stream failed"), catalog.ErrLeaseLost)
}

// A pass can commit windows for some streams before it loses the lease on a
// later one. The process stays alive as a standby, so its counters must hold
// those windows.
func TestArchiveLoopCountsWindowsCommittedBeforeLeaseLoss(t *testing.T) {
	runner := &leaseLostPassRunner{}
	var stats serviceStats
	before := time.Now().Unix()
	done := make(chan struct{})
	go func() { defer close(done); runArchiveLoop(context.Background(), runner, time.Hour, &stats) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("archive loop kept running after the lease was lost")
	}
	if calls := runner.calls.Load(); calls != 1 {
		t.Fatalf("passes after the lease was lost: %d calls", calls)
	}
	if stats.passes.Load() != 1 || stats.failures.Load() != 1 {
		t.Fatalf("passes=%d failures=%d, want 1 and 1", stats.passes.Load(), stats.failures.Load())
	}
	if stats.windows.Load() != 2 || stats.samples.Load() != 7 || stats.bytes.Load() != 30 {
		t.Fatalf("committed windows not counted: windows=%d samples=%d bytes=%d", stats.windows.Load(), stats.samples.Load(), stats.bytes.Load())
	}
	if stats.sourceSamples.Load() != 9 || stats.storedSamples.Load() != 7 || stats.normalizedWindows.Load() != 1 || stats.normalizationFallbacks.Load() != 1 || stats.seriesGroups.Load() != 6 {
		t.Fatalf("normalization not counted: source=%d stored=%d normalized=%d fallbacks=%d", stats.sourceSamples.Load(), stats.storedSamples.Load(), stats.normalizedWindows.Load(), stats.normalizationFallbacks.Load())
	}
	if stats.lastCommit.Load() < before {
		t.Fatalf("last commit time not recorded: %d", stats.lastCommit.Load())
	}
}

func TestServeShutdownReleasesCatalogOwnership(t *testing.T) {
	testServeShutdown(t, nil)
}

func TestServeDiskCacheOwnership(t *testing.T) {
	// vmselect registers process-global metrics once per server.
	if os.Getenv("VMTIER_TEST_CACHE_SERVER") != "1" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestServeDiskCacheOwnership$")
		cmd.Env = append(os.Environ(), "VMTIER_TEST_CACHE_SERVER=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	dir := filepath.Join(t.TempDir(), "indexes")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	d := &indexdisk.Config{Dir: dir, MaxBytes: 1 << 20, MaxEntries: 8, MaxIO: 2, MaxFills: 1, MaxBufferBytes: 32 << 20, ReadTimeoutMS: 50, QueryWaitMS: 100, Eviction: "lru"}
	testServeShutdown(t, d)
	s, err := indexdisk.Open(t.Context(), d.Dir, d.MaxBytes, d.MaxEntries)
	if err != nil {
		t.Fatalf("shutdown retained disk cache lock: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

func checkActiveDiskCache(t *testing.T, client *http.Client, address string, d *indexdisk.Config) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + address + "/metrics")
		if err == nil {
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err == nil && resp.StatusCode == http.StatusOK && strings.Contains(string(body), "vmtier_disk_cache_active 1\n") {
				checkExposition(t, string(body))
				if second, err := indexdisk.Open(t.Context(), d.Dir, d.MaxBytes, d.MaxEntries); err == nil {
					second.Close()
					t.Fatal("service did not own disk cache")
				}
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("disk cache never became active")
}

func testServeShutdown(t *testing.T, d *indexdisk.Config) {
	t.Helper()
	root := t.TempDir()
	c, _ := sqliteCLIConfig(t, root, false)
	c.Catalog.Type, c.Catalog.Path = "sqlite", filepath.Join(root, "sqlite")
	c.DiskCache = d
	// No windows are eligible yet, so this lifecycle test needs no VM process.
	c.CoverageStart = time.Now().Add(time.Hour).Truncate(time.Hour).UnixMilli()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	blob, err := c.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreateSQLite(context.Background(), c.Catalog.Path, c.Catalog.ID, c.ArchiveContract(), blob)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runServe(ctx, &c, "127.0.0.1:0", address) }()
	client := &http.Client{Timeout: 100 * time.Millisecond}
	started := false
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		response, err := client.Get("http://" + address + "/health")
		if err == nil {
			response.Body.Close()
			started = response.StatusCode == http.StatusOK
			if started {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !started {
		cancel()
		t.Fatalf("service never became healthy: %v", <-done)
	}
	if d != nil {
		checkActiveDiskCache(t, client, address, d)
		client.CloseIdleConnections()
	}
	if second, err := catalog.OpenSQLite(context.Background(), c.Catalog.Path, c.Catalog.ID); err == nil {
		second.Close()
		t.Fatal("service did not own catalog")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("service shutdown did not finish")
	}
	reopened, err := catalog.OpenSQLite(context.Background(), c.Catalog.Path, c.Catalog.ID)
	if err != nil {
		t.Fatalf("shutdown retained catalog lock: %v", err)
	}
	reopened.Close()
}

// The load balancer check must not follow archive lag: every gateway of a
// catalog shares it, so a check that did would remove them all together.
func TestServingCheckIgnoresArchiveLag(t *testing.T) {
	ctx := context.Background()
	c, _ := sqliteCLIConfig(t, t.TempDir(), false)
	c.Catalog.Type, c.Catalog.Path = "sqlite", filepath.Join(t.TempDir(), "catalog")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	blob, err := c.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreateSQLite(ctx, c.Catalog.Path, c.Catalog.ID, c.ArchiveContract(), blob)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := c.OpenBlobs()
	if err != nil {
		t.Fatal(err)
	}
	if closer, ok := store.(interface{ Close() error }); ok {
		defer closer.Close()
	}
	reader, err := c.RepositoryReader(store, db)
	if err != nil {
		t.Fatal(err)
	}
	var stats serviceStats
	mux := serveMux(context.Background(), &c, reader, gateway.New(metricsLimitBackend{}, gateway.Limits{}), store, &stats)
	var body string
	status := func(path string) int {
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		body = strings.TrimSpace(recorder.Body.String())
		return recorder.Code
	}
	// Nothing is published, so coverage is far behind the required end.
	if got := status("/ready"); got != http.StatusServiceUnavailable || !strings.Contains(body, "archive coverage for 1:2") {
		t.Fatalf("/ready with missing coverage: status %d, body %q", got, body)
	}
	if got := status("/serving"); got != http.StatusOK {
		t.Fatalf("/serving with missing coverage: status %d", got)
	}
	if got := status("/metrics"); got != http.StatusOK || !strings.Contains(body, "\nvmtier_ready 0") || !strings.Contains(body, "\nvmtier_publication_allowance_seconds 0.000\n") {
		t.Fatalf("metrics with missing coverage: status %d\n%s", got, body)
	}
	// The publication allowance makes the process ready while Hot answers for
	// the missing windows, and must not hide the lag from monitoring.
	allowance := reader.Allowance
	// The minute keeps the required end away from the boundary of a window, so
	// that it is the same at each reading of the clock below.
	reader.Allowance = time.Since(time.UnixMilli(c.CoverageStart)).Truncate(time.Millisecond) - time.Minute
	if got := status("/ready"); got != http.StatusOK {
		t.Fatalf("/ready during the allowance: status %d, body %q", got, body)
	}
	if got := status("/metrics"); got != http.StatusOK || !strings.Contains(body, "\nvmtier_ready 1") || strings.Contains(body, "\nvmtier_publication_allowance_seconds 0.000\n") || !strings.Contains(body, "\nvmtier_required_end_ms "+strconv.FormatInt(reader.RequiredEnd(time.Now()), 10)+"\n") {
		t.Fatalf("metrics during the allowance: status %d\n%s", got, body)
	}
	for _, zero := range []string{`vmtier_archive_lag_seconds{tenant="1:2"} 0.000`, `vmtier_stream_archive_lag_seconds{tenant="1:2",source="hot"} 0.000`} {
		if strings.Contains(body, zero) || !strings.Contains(body, strings.TrimSuffix(zero, "0.000")) {
			t.Fatalf("the allowance hides the archive lag:\n%s", body)
		}
	}
	reader.Allowance = allowance
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	// A catalog error can name the database; the answer never repeats it.
	for _, path := range []string{"/serving", "/ready"} {
		if got := status(path); got != http.StatusServiceUnavailable || body != catalogCheckFailed {
			t.Fatalf("%s without a catalog: status %d, body %q", path, got, body)
		}
	}
}

// Requests that arrive while a check runs share it, so unauthenticated HTTP
// requests cannot hold more than one catalog connection per endpoint.
func TestSharedCheckRunsOneCatalogCheckAtATime(t *testing.T) {
	var check sharedCheck
	var runs atomic.Int64
	started, release := make(chan struct{}), make(chan struct{})
	slow := func(context.Context) (string, error) {
		if runs.Add(1) == 1 {
			close(started)
		}
		<-release
		return catalogCheckFailed, errors.New("dial tcp db.internal:5432: refused")
	}
	const callers = 16
	results := make(chan string, callers)
	call := func() {
		body, err := check.run(context.Background(), slow)
		if err == nil {
			body = "no error"
		}
		results <- body
	}
	go call()
	<-started
	// A caller that gives up leaves the shared check running.
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := check.run(gone, slow); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled caller: %v", err)
	}
	for range callers {
		if _, err := check.run(gone, slow); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled caller: %v", err)
		}
	}
	if got := runs.Load(); got != 1 {
		t.Fatalf("a caller started check %d while another ran", got)
	}
	for range callers - 1 {
		go call()
	}
	close(release)
	for range callers {
		if body := <-results; body != catalogCheckFailed {
			t.Fatalf("shared answer %q", body)
		}
	}
}

// A shared check ends with the service and a panic inside it is an error of
// the check, not of the process.
func TestSharedCheckEndsWithServiceAndRecoversPanics(t *testing.T) {
	base, stop := context.WithCancel(context.Background())
	var running sync.WaitGroup
	check := sharedCheck{base: base, running: &running}
	entered := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		_, err := check.run(context.Background(), func(ctx context.Context) (string, error) {
			close(entered)
			<-ctx.Done()
			return catalogCheckFailed, ctx.Err()
		})
		result <- err
	}()
	<-entered
	stop()
	running.Wait()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("check after the service ended: %v", err)
	}
	body, err := (&sharedCheck{}).run(context.Background(), func(context.Context) (string, error) { panic("boom") })
	if err == nil || body != catalogCheckFailed || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("panicking check: %q, %v", body, err)
	}
}

type stalledWriter struct {
	header  http.Header
	stalled chan struct{}
	release chan struct{}
}

func (w *stalledWriter) Header() http.Header { return w.header }
func (w *stalledWriter) WriteHeader(int)     {}
func (w *stalledWriter) Write(b []byte) (int, error) {
	select {
	case <-w.stalled:
	default:
		close(w.stalled)
	}
	<-w.release
	return len(b), nil
}

// A client that does not read its /metrics answer holds no scrape turn: the
// next scrape is answered while the first answer is still being written.
func TestStalledScrapeDoesNotBlockOtherScrapes(t *testing.T) {
	c, _ := sqliteCLIConfig(t, t.TempDir(), false)
	c.Catalog.Type, c.Catalog.Path = "sqlite", filepath.Join(t.TempDir(), "catalog")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	blob, err := c.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreateSQLite(context.Background(), c.Catalog.Path, c.Catalog.ID, c.ArchiveContract(), blob)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := c.OpenBlobs()
	if err != nil {
		t.Fatal(err)
	}
	if closer, ok := store.(interface{ Close() error }); ok {
		defer closer.Close()
	}
	reader, err := c.RepositoryReader(store, db)
	if err != nil {
		t.Fatal(err)
	}
	var stats serviceStats
	mux := serveMux(context.Background(), &c, reader, gateway.New(metricsLimitBackend{}, gateway.Limits{}), store, &stats)
	stalled := &stalledWriter{header: http.Header{}, stalled: make(chan struct{}), release: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		mux.ServeHTTP(stalled, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	}()
	<-stalled.stalled
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), "vmtier_ready") {
		t.Fatalf("scrape behind a stalled client: status %d", recorder.Code)
	}
	close(stalled.release)
	<-done
}
