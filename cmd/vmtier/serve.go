package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/cold"
	"github.com/yuuki/vmtier/internal/cold/indexdisk"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/gateway"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/telemetry"
)

func runServeCommand(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	file := fs.String("config", "", "SQLite or PostgreSQL service configuration")
	listen := fs.String("listen", "127.0.0.1:8489", "trusted vmselect RPC listener")
	httpAddr := fs.String("http", "127.0.0.1:8490", "health and metrics listener")
	if err := parseFlags(fs, args[1:]); err != nil {
		return err
	}
	if fs.NArg() != 0 || *file == "" {
		return errors.New("serve requires -config FILE and no positional arguments")
	}
	c, err := config.Read(*file)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return runServe(ctx, c, *listen, *httpAddr)
}

func openConfiguredSQLite(ctx context.Context, c *config.Config) (*catalog.SQLite, error) {
	if c.Catalog.Type != "sqlite" {
		return nil, errors.New("serve requires catalog.type=sqlite and explicitly initialized state")
	}
	db, err := catalog.OpenSQLite(ctx, c.Catalog.Path, c.Catalog.ID)
	if err != nil {
		return nil, err
	}
	if err = validateConfiguredRepository(ctx, c, db); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func openConfiguredRepository(ctx context.Context, c *config.Config) (catalog.Repository, error) {
	if c.Catalog.Type == "sqlite" {
		return openConfiguredSQLite(ctx, c)
	}
	if c.Catalog.Type != "postgres" {
		return nil, errors.New("serve requires catalog.type=sqlite or postgres and explicitly initialized state")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	dsn, err := c.PostgresDSN()
	if err != nil {
		return nil, err
	}
	db, err := catalog.OpenPostgres(ctx, dsn, c.Catalog.ID)
	if err != nil {
		return nil, err
	}
	if err = validateConfiguredRepository(ctx, c, db); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func validateConfiguredRepository(ctx context.Context, c *config.Config, db catalog.Repository) error {
	status, err := db.Status(ctx)
	if err != nil {
		return err
	}
	return validateConfiguredStatus(c, status)
}

// validateConfiguredStatus compares the fixed fields of a configuration with
// a stored catalog status.
func validateConfiguredStatus(c *config.Config, status catalog.Status) error {
	// A SQLite catalog has one owner, so its configuration must list every
	// stream; a PostgreSQL replica may still run the configuration from before
	// streams were added (ADR 0008).
	covered := catalog.EqualContract(status.Contract, c.ArchiveContract())
	if c.Catalog.Type == "postgres" {
		covered = catalog.ContractCovers(status.Contract, c.ArchiveContract())
	}
	if !covered {
		return errors.New("catalog contract differs from service configuration")
	}
	blob, err := c.BlobLocator()
	if err == nil && blob != status.Blob {
		err = errors.New("catalog blob locator differs from service configuration")
	}
	return err
}

// The process owns one catalog and one BlobStore instance. Archive, queries, and
// their SDK retries therefore share the same S3 request budget.
func runServe(parent context.Context, c *config.Config, rpcAddr, httpAddr string) error {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	// Read the OTLP headers and TLS files first: a missing secret stops the
	// start before the catalog is opened.
	export, err := configuredOTLPExport(c)
	if err != nil {
		return err
	}
	db, err := openConfiguredRepository(ctx, c)
	if err != nil {
		return err
	}
	defer db.Close()
	blobs, err := c.OpenBlobs()
	if err != nil {
		return err
	}
	if closer, ok := blobs.(interface{ Close() error }); ok {
		defer closer.Close()
	}
	reader, err := c.RepositoryReader(blobs, db)
	if err != nil {
		return err
	}
	if c.DiskCache != nil {
		reader.Disk, err = indexdisk.Start(ctx, *c.DiskCache)
		if err != nil {
			return err
		}
		defer reader.Disk.Close()
	}
	// Deferred calls run in reverse order: the last OTLP export runs after the
	// archive worker and both listeners have stopped, so that it holds the
	// final counters and delays no client, and before the catalog closes.
	stopExport := func() {}
	defer func() { cancel(); stopExport() }()
	api := gateway.NewWithContext(ctx, serviceBackend{ctx, reader}, c.GatewayLimits())
	rpc, err := newRPCServer(rpcAddr, api)
	if err != nil {
		return err
	}
	defer func() { cancel(); rpc.MustStop() }()
	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", httpAddr)
	if err != nil {
		return err
	}
	stats := newServiceStats()
	stats.windowFailures.init(c)
	mux := serveMux(ctx, c, reader, api, blobs, stats)
	// No endpoint reads a request body. The shared checks end with ctx; wait
	// for them before the deferred catalog close releases the SQLite lock.
	defer func() { cancel(); mux.Wait() }()
	web := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 64 << 10, BaseContext: func(net.Listener) context.Context { return ctx }}
	defer func() {
		cancel()
		shutdown, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if err := web.Shutdown(shutdown); err != nil {
			web.Close()
		}
	}()
	webDone := make(chan error, 1)
	go func() { webDone <- web.Serve(ln) }()
	newArchiver, err := archiveWorkers(c, blobs, stats)
	if err != nil {
		return err
	}
	stopExport = export.start(ctx, mux.renderMetrics, &stats.otlp)
	archiveDone := startServiceArchiver(ctx, db, newArchiver, c, stats)
	defer func() { cancel(); <-archiveDone }()
	slog.Info("service started", "catalog_type", c.Catalog.Type, "catalog_id", c.Catalog.ID, "rpc", rpcAddr, "http", ln.Addr().String())
	select {
	case <-ctx.Done():
		return nil
	case err := <-webDone:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

func startServiceArchiver(ctx context.Context, db catalog.Repository, newArchiver func(catalog.Repository) archivePassRunner, c *config.Config, stats *serviceStats) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		if pg, ok := db.(*catalog.Postgres); ok {
			runPostgresArchiveLoop(ctx, pg, newArchiver, c.ArchiveInterval(), c.ArchiveLeaseTTL(), stats)
		} else {
			stats.leader.Store(true)
			defer stats.leader.Store(false)
			runArchiveLoop(ctx, newArchiver(db), c.ArchiveInterval(), stats)
		}
	}()
	return done
}

// archiveWorkers returns the constructor of the archive worker that one
// repository view runs: the archiver, followed by optional window compaction
// and garbage collection. PostgreSQL builds a worker for each lease acquisition.
func archiveWorkers(c *config.Config, blobs objectstore.BlobStore, stats *serviceStats) (func(catalog.Repository) archivePassRunner, error) {
	gcInterval, gcMinAge := c.OrphanGC()
	deleter, canDelete := blobs.(objectstore.Deleter)
	if gcInterval > 0 && !canDelete {
		return nil, errors.New("service.orphan_gc_interval requires a blob store that can delete objects")
	}
	compInterval, compWindow, compMinAge := c.Compaction()
	stats.orphanGC.enabled.Store(gcInterval > 0)
	stats.orphanGC.retention.Store(int64(c.ColdRetentionPeriod()))
	stats.compaction.enabled.Store(compInterval > 0)
	stats.compaction.targetWindow.Store(int64(compWindow))
	return func(repo catalog.Repository) archivePassRunner {
		cfg := c.Archive(0, 0)
		cfg.Memory = &stats.archiveMemory
		var runner archivePassRunner = &archive.Archiver{Store: blobs, Catalog: repo, Config: cfg, RetryInterval: c.ArchiveInterval(), WindowTimeout: c.ArchiveTimeout(), OnWindowFailure: stats.windowFailures.record, OnWindowCommitted: stats.observeWindow}
		if compInterval > 0 {
			compactor := &archive.Compactor{
				Store:         blobs,
				Catalog:       repo,
				TargetWindow:  compWindow,
				MinAge:        compMinAge,
				PackLimits:    cfg.PackLimits,
				IndexEncoding: cfg.IndexEncoding,
				SpanTimeout:   c.ArchiveTimeout(),
				Memory:        &stats.archiveMemory,
			}
			runner = &compactingWorker{nextWorker: runner, compactor: compactor, interval: compInterval, stats: &stats.compaction}
		}
		if gcInterval == 0 {
			return runner
		}
		collector := &archive.Collector{Store: deleter, Catalog: repo, MinAge: gcMinAge, Retention: c.ColdRetentionPeriod(), Retire: repo}
		return &collectingWorker{archiver: runner, collector: collector, interval: gcInterval, stats: &stats.orphanGC}
	}, nil
}

type serviceBackend struct {
	ctx    context.Context
	reader *cold.Reader
}

func (b serviceBackend) Search(ctx context.Context, q *storage.SearchQuery) ([]storage.MetricBlock, error) {
	child, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(b.ctx, cancel)
	defer stop()
	defer cancel()
	return b.reader.Search(child, q)
}

type serviceStats struct {
	windowFailures                            windowFailureMetrics
	archiveMemory                             archive.MemoryStats
	orphanGC                                  orphanGCStats
	compaction                                compactionStats
	passes, failures, windows, samples, bytes atomic.Uint64
	// sourceSamples counts the exported physical rows of committed windows
	// and storedSamples the rows that their packs hold; normalizedWindows
	// counts the committed windows in the normalized form, and
	// normalizationFallbacks the windows that could not take it.
	sourceSamples, storedSamples              atomic.Uint64
	normalizedWindows, normalizationFallbacks atomic.Uint64
	lastCommit                                atomic.Int64
	leader                                    atomic.Bool
	// lastSuccess is the Unix time of the last pass without an error.
	lastSuccess atomic.Int64
	// passDuration observes each pass of the worker, with the compaction and
	// garbage collection that it runs; windowDuration each published window.
	passDuration, windowDuration *telemetry.Histogram
	// The PostgreSQL archive lease: acquisitions, renewals that failed,
	// passes that found the lease lost, and acquisitions that failed for a
	// reason other than another holder.
	leaseAcquisitions, leaseRenewalFailures, leaseLosses, leaseAcquireErrors atomic.Uint64
	// otlp counts the OTLP exports of this process.
	otlp otlpStats
}

func newServiceStats() *serviceStats {
	return &serviceStats{passDuration: telemetry.NewHistogram(telemetry.ArchiveBuckets), windowDuration: telemetry.NewHistogram(telemetry.ArchiveBuckets)}
}

type archivePassRunner interface {
	RunPass(context.Context, time.Time) (*archive.Result, error)
}

func runArchiveLoop(ctx context.Context, worker archivePassRunner, interval time.Duration, stats *serviceStats) {
	for ctx.Err() == nil {
		started := time.Now()
		result, err := worker.RunPass(ctx, started)
		stats.passes.Add(1)
		if ctx.Err() == nil {
			stats.passDuration.ObserveSince(started)
			if err == nil {
				stats.lastSuccess.Store(time.Now().Unix())
			}
		}
		// A pass can commit windows for some streams and then lose the lease
		// on a later one, so the loop counts the result before it stops.
		leaseLost := false
		if err != nil && ctx.Err() == nil {
			stats.failures.Add(1)
			slog.Error("archive pass failed", "error", err)
			leaseLost = errors.Is(err, catalog.ErrLeaseLost)
		}
		if result != nil {
			stats.normalizationFallbacks.Add(uint64(result.NormalizationFallbacks))
		}
		if result != nil && result.CommittedWindows > 0 {
			stats.windows.Add(uint64(result.CommittedWindows))
			stats.samples.Add(result.Samples)
			stats.sourceSamples.Add(result.SourceSamples)
			stats.storedSamples.Add(result.StoredSamples)
			stats.normalizedWindows.Add(uint64(result.NormalizedWindows))
			stats.bytes.Add(uint64(result.Bytes))
			stats.lastCommit.Store(time.Now().Unix())
			if !leaseLost {
				continue
			}
		}
		if leaseLost {
			return
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (s *serviceStats) observeWindow(_, _ string, elapsed time.Duration) {
	s.windowDuration.Observe(elapsed.Seconds())
}

// httpCheckTimeout bounds the catalog work of one HTTP check or scrape.
const httpCheckTimeout = 5 * time.Second

// catalogCheckFailed is the whole answer of a failed catalog check. The error
// can name the database host or user, so it goes to the service log only.
const catalogCheckFailed = "catalog check failed; see the service log"

// sharedCheck runs one catalog check at a time for an HTTP endpoint and gives
// its result to every request that arrives while it runs. The HTTP listener
// has no authentication: without this, each request would hold one of the
// catalog connections that queries need. A request can therefore receive the
// result of a check that started up to httpCheckTimeout before it.
type sharedCheck struct {
	// base ends with the service, and so do the checks; a nil base never ends.
	base context.Context
	// running counts the checks in flight, for the shutdown to wait for.
	running *sync.WaitGroup
	mu      sync.Mutex
	flight  *checkFlight
	logged  atomic.Int64
}

type checkFlight struct {
	done chan struct{}
	body string
	err  error
}

// run returns the public answer and the error of check. The check does not
// end with the request that started it, because other requests share it; it
// ends with the service. A panic of the check becomes its error: the check
// runs outside the handler, where net/http would not recover it.
func (s *sharedCheck) run(ctx context.Context, check func(context.Context) (string, error)) (string, error) {
	s.mu.Lock()
	flight := s.flight
	if flight == nil {
		flight = &checkFlight{done: make(chan struct{})}
		s.flight = flight
		base := s.base
		if base == nil {
			base = context.Background()
		}
		checkCtx, cancel := context.WithTimeout(base, httpCheckTimeout)
		if s.running != nil {
			s.running.Add(1)
		}
		go func() {
			defer func() {
				if p := recover(); p != nil {
					flight.body, flight.err = catalogCheckFailed, fmt.Errorf("HTTP check panicked: %v", p)
				}
				cancel()
				s.mu.Lock()
				s.flight = nil
				s.mu.Unlock()
				close(flight.done)
				if s.running != nil {
					s.running.Done()
				}
			}()
			flight.body, flight.err = check(checkCtx)
		}()
	}
	s.mu.Unlock()
	select {
	case <-flight.done:
		return flight.body, flight.err
	case <-ctx.Done():
		return catalogCheckFailed, ctx.Err()
	}
}

// serve answers "ok", or 503 with the public answer of a failed check. It logs
// a withheld error at most once every 10 seconds, so a failing check cannot
// fill the log.
func (s *sharedCheck) serve(w http.ResponseWriter, r *http.Request, name string, check func(context.Context) (string, error)) {
	body, err := s.run(r.Context(), check)
	if err == nil {
		fmt.Fprintln(w, "ok")
		return
	}
	// Missing coverage is ordinary and has its own answer and metrics; only a
	// failure whose cause the answer withholds is logged.
	now := time.Now().UnixNano()
	if last := s.logged.Load(); body == catalogCheckFailed && r.Context().Err() == nil && now-last >= int64(10*time.Second) && s.logged.CompareAndSwap(last, now) {
		slog.Warn("HTTP check failed", "endpoint", name, "error", err)
	}
	http.Error(w, body, http.StatusServiceUnavailable)
}

// serviceMux is the handler of the HTTP listener. Wait returns when no shared
// catalog check runs any more; call it after the service context ended and
// before the catalog closes.
type serviceMux struct {
	*http.ServeMux
	checks sync.WaitGroup
	// scrape is the turn of the metric renders: one /metrics scrape or OTLP
	// export at a time reads the catalog; the others wait for their turn.
	scrape chan struct{}
	write  func(context.Context, io.Writer)
}

// errScrapeBusy means that the scrape turn stayed taken for httpCheckTimeout.
var errScrapeBusy = errors.New("another scrape is in progress")

// renderMetrics waits up to httpCheckTimeout for the scrape turn, then writes
// the sample lines of one scrape, with catalog reads bounded by
// httpCheckTimeout. /metrics and the OTLP export both render with it, so they
// write the same metrics.
func (m *serviceMux) renderMetrics(ctx context.Context) ([]byte, error) {
	wait, stopWait := context.WithTimeout(ctx, httpCheckTimeout)
	defer stopWait()
	select {
	case m.scrape <- struct{}{}:
	case <-wait.Done():
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errScrapeBusy
	}
	defer func() { <-m.scrape }()
	render, cancel := context.WithTimeout(ctx, httpCheckTimeout)
	defer cancel()
	var out bytes.Buffer
	m.write(render, &out)
	return out.Bytes(), nil
}

func (m *serviceMux) Wait() { m.checks.Wait() }

func serveMux(ctx context.Context, c *config.Config, reader *cold.Reader, api *gateway.API, blobs objectstore.BlobStore, stats *serviceStats) *serviceMux {
	mux := &serviceMux{ServeMux: http.NewServeMux(), scrape: make(chan struct{}, 1)}
	mux.write = func(ctx context.Context, w io.Writer) {
		writeServiceMetrics(ctx, w, c, reader, api, blobs, stats)
	}
	serving := sharedCheck{base: ctx, running: &mux.checks}
	ready := sharedCheck{base: ctx, running: &mux.checks}
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) { fmt.Fprintln(w, "ok") })
	// /serving is the load balancer check: this process passes the catalog
	// check that every query runs. It leaves archive lag to /ready, because
	// all gateways of a catalog share their coverage: a check that followed it
	// would remove them together, and fail the queries outside the lag too.
	mux.HandleFunc("/serving", func(w http.ResponseWriter, r *http.Request) {
		serving.serve(w, r, "/serving", func(ctx context.Context) (string, error) {
			_, err := reader.CatalogStatus(ctx)
			return catalogCheckFailed, err
		})
	})
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		ready.serve(w, r, "/ready", func(ctx context.Context) (string, error) {
			coverage, err := reader.Ready(ctx)
			if err != nil && coverage != nil {
				// Missing coverage: the message holds only the tenant and
				// the window bounds that /metrics also reports.
				return err.Error(), err
			}
			return catalogCheckFailed, err
		})
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		// Render under the turn, answer after it: a client that reads its
		// answer slowly, or not at all, must not keep the other scrapes waiting.
		out, err := mux.renderMetrics(r.Context())
		if err != nil {
			http.Error(w, errScrapeBusy.Error(), http.StatusServiceUnavailable)
			return
		}
		var body bytes.Buffer
		if err := exposeMetrics(&body, out); err != nil {
			http.Error(w, "metrics rendering failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write(body.Bytes())
	})
	return mux
}

// writeArchiveMetrics writes the counters of the archive passes of this
// process. The source and stored sample counters show how many exported rows
// the committed windows had and how many rows their packs hold.
func writeArchiveMetrics(w io.Writer, stats *serviceStats) {
	fmt.Fprintf(w, "vmtier_archive_passes_total %d\nvmtier_archive_failed_passes_total %d\nvmtier_archive_committed_windows_total %d\nvmtier_archive_samples_total %d\nvmtier_archive_bytes_total %d\nvmtier_archive_last_commit_timestamp_seconds %d\n", stats.passes.Load(), stats.failures.Load(), stats.windows.Load(), stats.samples.Load(), stats.bytes.Load(), stats.lastCommit.Load())
	fmt.Fprintf(w, "vmtier_archive_last_success_timestamp_seconds %d\n", stats.lastSuccess.Load())
	stats.passDuration.Write(w, "vmtier_archive_pass_duration_seconds", "")
	stats.windowDuration.Write(w, "vmtier_archive_window_duration_seconds", "")
	fmt.Fprintf(w, "vmtier_archive_source_samples_total %d\nvmtier_archive_stored_samples_total %d\nvmtier_archive_normalized_windows_total %d\nvmtier_archive_normalization_fallbacks_total %d\n", stats.sourceSamples.Load(), stats.storedSamples.Load(), stats.normalizedWindows.Load(), stats.normalizationFallbacks.Load())
}

// writeServiceMetrics writes every metric of one scrape.
func writeServiceMetrics(ctx context.Context, w io.Writer, c *config.Config, reader *cold.Reader, api *gateway.API, blobs objectstore.BlobStore, stats *serviceStats) {
	writeCoreQueryMetrics(w, reader, api)
	writeArchiveMetrics(w, stats)
	leader := 0
	if stats.leader.Load() {
		leader = 1
	}
	fmt.Fprintf(w, "vmtier_archive_leader %d\n", leader)
	fmt.Fprintf(w, "vmtier_archive_lease_acquisitions_total %d\nvmtier_archive_lease_renewal_failures_total %d\nvmtier_archive_lease_acquire_errors_total %d\nvmtier_archive_lease_losses_total %d\n", stats.leaseAcquisitions.Load(), stats.leaseRenewalFailures.Load(), stats.leaseAcquireErrors.Load(), stats.leaseLosses.Load())
	writeObjectStoreMetrics(w, blobs)
	writeCapacityMetrics(ctx, w, reader, api, stats)
	writeOTLPMetrics(w, &stats.otlp)
	writeCatalogMetrics(ctx, w, c, reader)
}

// writeObjectStoreMetrics writes the I/O counters and the S3 budget counters
// of the object stores that keep them.
func writeObjectStoreMetrics(w io.Writer, blobs objectstore.BlobStore) {
	if ioStats, ok := blobs.(interface{ Stats() objectstore.Snapshot }); ok {
		s := ioStats.Stats()
		fmt.Fprintf(w, "vmtier_object_get_requests_total %d\nvmtier_object_range_requests_total %d\nvmtier_object_download_bytes_total %d\nvmtier_object_put_requests_total %d\nvmtier_object_delete_requests_total %d\nvmtier_object_multipart_create_requests_total %d\nvmtier_object_multipart_part_requests_total %d\nvmtier_object_multipart_complete_requests_total %d\nvmtier_object_multipart_abort_requests_total %d\n",
			s.Gets, s.RangeGets, s.DownloadedBytes, s.Puts, s.Deletes, s.MultipartCreates, s.MultipartParts, s.MultipartCompletes, s.MultipartAborts)
		fmt.Fprintf(w, "vmtier_object_upload_bytes_total %d\n", s.UploadedBytes)
	}
	if responses, ok := blobs.(interface {
		ResponseStats() objectstore.ResponseSnapshot
	}); ok {
		s := responses.ResponseStats()
		for i, class := range objectstore.ResponseClasses {
			fmt.Fprintf(w, "vmtier_s3_responses_total{class=%q} %d\n", class, s.Responses[i])
		}
		fmt.Fprintf(w, "vmtier_s3_throttled_responses_total %d\n", s.Throttled)
	}
	if budget, ok := blobs.(interface {
		BudgetStats() objectstore.BudgetSnapshot
	}); ok {
		s := budget.BudgetStats()
		fmt.Fprintf(w, "vmtier_s3_attempts_total %d\nvmtier_s3_waited_requests_total %d\nvmtier_s3_wait_seconds_total %.9f\nvmtier_s3_rejected_requests_total %d\nvmtier_s3_canceled_requests_total %d\nvmtier_s3_in_flight_requests %d\nvmtier_s3_queued_requests %d\n", s.Attempts, s.WaitedRequests, float64(s.WaitNanoseconds)/1e9, s.RejectedRequests, s.CanceledRequests, s.InFlightRequests, s.QueuedRequests)
	}
}

// writeCatalogMetrics writes the coverage of each stream and of each tenant,
// then vmtier_ready: 1 when the catalog answers and no tenant has archive lag.
func writeCatalogMetrics(ctx context.Context, w io.Writer, c *config.Config, reader *cold.Reader) {
	state, err := reader.CatalogStatus(ctx)
	if err != nil {
		fmt.Fprintf(w, "vmtier_ready %d\n", 0)
		return
	}
	ready := 1
	coverage := make(map[string]int64)
	for _, stream := range state.Coverage {
		if end, ok := coverage[stream.Tenant]; !ok || stream.End < end {
			coverage[stream.Tenant] = stream.End
		}
		lag := float64(reader.RequiredEnd(time.Now())-stream.End) / 1000
		if lag < 0 {
			lag = 0
		}
		fmt.Fprintf(w, "vmtier_stream_coverage_end_ms{tenant=%q,source=%q} %d\nvmtier_stream_archive_lag_seconds{tenant=%q,source=%q} %.3f\nvmtier_stream_retention_headroom_seconds{tenant=%q,source=%q} %.3f\n", stream.Tenant, stream.SourceID, stream.End, stream.Tenant, stream.SourceID, lag, stream.Tenant, stream.SourceID, float64(stream.End+c.Retention().Milliseconds()-time.Now().UnixMilli())/1000)
	}
	fmt.Fprintf(w, "vmtier_catalog_retired_windows %d\n", state.RetiredWindows)
	for _, stream := range state.Coverage {
		fmt.Fprintf(w, "vmtier_stream_coverage_start_ms{tenant=%q,source=%q} %d\n", stream.Tenant, stream.SourceID, stream.Start)
	}
	for tenant, end := range coverage {
		lag := float64(reader.RequiredEnd(time.Now())-end) / 1000
		if lag > 0 {
			ready = 0
		} else {
			lag = 0
		}
		fmt.Fprintf(w, "vmtier_coverage_end_ms{tenant=%q} %d\nvmtier_archive_lag_seconds{tenant=%q} %.3f\nvmtier_retention_headroom_seconds{tenant=%q} %.3f\n", tenant, end, tenant, lag, tenant, float64(end+c.Retention().Milliseconds()-time.Now().UnixMilli())/1000)
	}
	fmt.Fprintf(w, "vmtier_catalog_generation %d\n", state.Generation)
	fmt.Fprintf(w, "vmtier_ready %d\n", ready)
}
