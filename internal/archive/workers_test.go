package archive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

// workerReport starts the report of a violated property of specs/workers.qnt,
// for scripts/mutate.py. The name of the property follows.
const workerReport = "\n=== VERIFICATION FAILURE (workers) ===\nproperty: "

// watchedSource passes requests to a source and watches the exports.
type watchedSource struct {
	next http.RoundTripper
	// before runs before an export of a tenant. Its error is the answer.
	before func(ctx context.Context, tenant string) error
	mu     sync.Mutex
	active map[string]int
	most   int
	twice  bool
}

func (s *watchedSource) RoundTrip(r *http.Request) (*http.Response, error) {
	if !strings.HasSuffix(r.URL.Path, "/export/native") {
		return s.next.RoundTrip(r)
	}
	tenant := strings.Split(r.URL.Path, "/")[2]
	s.mu.Lock()
	s.active[tenant]++
	s.twice = s.twice || s.active[tenant] > 1
	s.most = max(s.most, len(s.active))
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if s.active[tenant]--; s.active[tenant] == 0 {
			delete(s.active, tenant)
		}
		s.mu.Unlock()
	}()
	if s.before != nil {
		if err := s.before(r.Context(), tenant); err != nil {
			return nil, err
		}
	}
	return s.next.RoundTrip(r)
}

// requireOneAttemptPerStream fails if a stream had two exports at the same time,
// or if an export still runs after the pass, so that the next one could start
// another.
func (s *watchedSource) requireOneAttemptPerStream(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.twice || len(s.active) != 0 {
		t.Fatalf("%sS-WORK-4 OneAttemptPerStream\na stream had two exports: %v, exports that run after the pass: %d", workerReport, s.twice, len(s.active))
	}
}

// together returns a function that blocks until n callers have arrived, so that
// n attempts have started before one of them ends.
func together(n int) func(context.Context, string) error {
	var mu sync.Mutex
	arrived := 0
	all := make(chan struct{})
	return func(ctx context.Context, _ string) error {
		mu.Lock()
		if arrived++; arrived == n {
			close(all)
		}
		mu.Unlock()
		select {
		case <-all:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// watchedCatalog watches the publications of a pass and injects faults.
type watchedCatalog struct {
	catalog.Repository
	// publish replaces a publication if it is set. commit runs the real one.
	publish func(p catalog.Publication, commit func() (uint64, error)) (uint64, error)
	status  func() error
	// record runs before the keys of a window are recorded.
	record func(tenant string) error
	// pause gives another publication the time to overlap.
	pause time.Duration
	// noDeadline is true if a publication had no deadline.
	noDeadline bool
	mu         sync.Mutex
	active     int
	overlap    bool
	// foreign is true if another process changed the catalog since the last
	// time that the archiver read it.
	foreign bool
	wasted  []string
}

func (c *watchedCatalog) Status(ctx context.Context) (catalog.Status, error) {
	if c.status != nil {
		if err := c.status(); err != nil {
			return catalog.Status{}, err
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.foreign = false
	return c.Repository.Status(ctx)
}

func (c *watchedCatalog) RecordPendingObjects(ctx context.Context, tenant string, objects []catalog.PendingObject) error {
	if c.record != nil {
		if err := c.record(tenant); err != nil {
			return err
		}
	}
	return c.Repository.RecordPendingObjects(ctx, tenant, objects)
}

func (c *watchedCatalog) PublishWindow(ctx context.Context, generation uint64, p catalog.Publication) (uint64, error) {
	c.mu.Lock()
	c.active++
	c.overlap = c.overlap || c.active > 1
	if _, ok := ctx.Deadline(); !ok {
		c.noDeadline = true
	}
	c.mu.Unlock()
	time.Sleep(c.pause)
	commit := func() (uint64, error) {
		c.mu.Lock()
		defer c.mu.Unlock()
		next, err := c.Repository.PublishWindow(ctx, generation, p)
		if errors.Is(err, catalog.ErrConflict) && !c.foreign {
			c.wasted = append(c.wasted, p.Tenant)
		}
		return next, err
	}
	defer func() {
		c.mu.Lock()
		c.active--
		c.mu.Unlock()
	}()
	if c.publish != nil {
		return c.publish(p, commit)
	}
	return commit()
}

// requireNothingWasted fails if finished work was refused although no other
// process had changed the catalog, or if two publications overlapped.
func (c *watchedCatalog) requireNothingWasted(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.wasted) != 0 || c.overlap {
		t.Fatalf("%sS-WORK-1 FinishedWorkIsNotWasted\nrefused windows of the tenants %v, overlapping publications: %v", workerReport, c.wasted, c.overlap)
	}
}

func workerArchiver(t *testing.T, workers, tenants int) (*Archiver, *watchedSource, *watchedCatalog) {
	t.Helper()
	fixture := &sqliteSource{exports: map[string]int{}}
	server := httptest.NewServer(fixture.handler(t))
	t.Cleanup(server.Close)
	source := &watchedSource{next: http.DefaultTransport, active: map[string]int{}}
	cfg := baseConfig(server.URL)
	cfg.HTTPClient = &http.Client{Transport: source}
	cfg.Tenants = nil
	for i := range tenants {
		cfg.Tenants = append(cfg.Tenants, fmt.Sprintf("%d:0", i+1))
	}
	a, _ := newSQLiteArchiver(t, cfg)
	repo := &watchedCatalog{Repository: a.Catalog}
	a.Catalog, a.Workers = repo, workers
	return a, source, repo
}

func requireArchived(t *testing.T, a *Archiver, now time.Time) {
	t.Helper()
	status, err := a.Catalog.Status(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range status.Coverage {
		if s.End != now.Add(-a.Config.Age).UnixMilli() {
			t.Fatalf("stream was not archived: %+v", s)
		}
	}
}

func TestWorkersArchiveStreamsAtTheSameTime(t *testing.T) {
	a, source, repo := workerArchiver(t, 3, 7)
	source.before = together(3)
	repo.pause = 30 * time.Millisecond
	memory := &MemoryStats{}
	a.Config.Memory = memory
	committed := 0
	a.OnWindowCommitted = func(string, string, time.Duration) { committed++ }
	for range 2 {
		result, err := a.RunPass(t.Context(), testNow)
		repo.requireNothingWasted(t)
		if err != nil || result.CommittedWindows != 7 || result.Samples != 21 {
			t.Fatalf("%+v: %v", result, err)
		}
	}
	source.requireOneAttemptPerStream(t)
	if repo.noDeadline {
		t.Fatal("a publication is not bounded by the timeout of its window")
	}
	if m := memory.Snapshot(); m.VerifierBytes != 0 || m.PackBytes != 0 || m.NormalizerBytes != 0 || m.VerifierPeakBytes == 0 || m.PackPeakBytes == 0 {
		t.Fatalf("memory after the pass: %+v", m)
	}
	if source.most != 3 || committed != 14 {
		t.Fatalf("%d exports at the same time, %d windows observed", source.most, committed)
	}
	requireArchived(t, a, testNow)
	if n := pendingObjects(t, repo.Repository); n != 0 {
		t.Fatalf("%d keys are left in the ledger", n)
	}
}

// The attempt of the second stream started before the reply of the first was
// lost, so only a reload before its publication can save its work (issue #120).
func TestLostReplyDoesNotWasteTheWorkOfOtherWorkers(t *testing.T) {
	a, source, repo := workerArchiver(t, 4, 4)
	source.before = together(4)
	lost := errors.New("response lost")
	first := true
	repo.publish = func(_ catalog.Publication, commit func() (uint64, error)) (uint64, error) {
		next, err := commit()
		if err == nil && first {
			first = false
			return 0, lost
		}
		return next, err
	}
	result, err := a.RunPass(t.Context(), oneWindowNow)
	repo.requireNothingWasted(t)
	if !errors.Is(err, lost) || errors.Is(err, catalog.ErrConflict) || result.CommittedWindows != 3 {
		t.Fatalf("%+v: %v", result, err)
	}
	requireArchived(t, a, oneWindowNow)
}

// Another process can publish the window of a stream while a worker builds it.
func TestWorkerDropsAWindowThatAnotherProcessPublished(t *testing.T) {
	a, source, repo := workerArchiver(t, 2, 2)
	source.before = together(2)
	refused := errors.New("refused once")
	other := repo.Repository
	first := ""
	repo.publish = func(p catalog.Publication, commit func() (uint64, error)) (uint64, error) {
		if first == "" {
			first = p.Tenant
			status, err := other.Status(t.Context())
			if err != nil {
				t.Error(err)
			}
			for _, s := range status.Coverage {
				if s.Tenant == p.Tenant {
					continue
				}
				if _, err := other.PublishWindow(t.Context(), status.Generation, catalog.Publication{Tenant: s.Tenant, SourceID: s.SourceID, Start: p.Start, End: p.End}); err != nil {
					t.Error(err)
				}
			}
			return 0, refused
		}
		return commit()
	}
	result, err := a.RunPass(t.Context(), oneWindowNow)
	if !errors.Is(err, refused) || !strings.Contains(err.Error(), "another process moved the coverage") || result.CommittedWindows != 0 {
		t.Fatalf("%+v: %v", result, err)
	}
	repo.requireNothingWasted(t)
}

func TestWorkerChecksRetentionAfterItsTurn(t *testing.T) {
	a, source, repo := workerArchiver(t, 2, 2)
	source.before = together(2)
	// The oldest window leaves the safety margin 2s after testNow.
	a.Config.Retention = 4*time.Hour + 2*time.Second
	expired := time.Now().Add(2100 * time.Millisecond)
	repo.publish = func(_ catalog.Publication, commit func() (uint64, error)) (uint64, error) {
		next, err := commit()
		time.Sleep(time.Until(expired))
		return next, err
	}
	result, err := a.RunPass(t.Context(), testNow)
	if result.CommittedWindows > 1 {
		t.Fatalf("%sS-WORK-2 PublishedWithinRetention\na window that expired while it waited was published", workerReport)
	}
	if err == nil || result.CommittedWindows != 1 {
		t.Fatalf("%+v: %v", result, err)
	}
}

func TestLeaseLossStopsEveryWorker(t *testing.T) {
	a, source, repo := workerArchiver(t, 3, 9)
	started := together(3)
	source.before = func(ctx context.Context, tenant string) error {
		if err := started(ctx, tenant); err != nil || tenant == "1:0" {
			return err
		}
		// The other attempts end only when they are canceled.
		<-ctx.Done()
		return ctx.Err()
	}
	repo.publish = func(catalog.Publication, func() (uint64, error)) (uint64, error) {
		return 0, fmt.Errorf("publish: %w", catalog.ErrLeaseLost)
	}
	a.WindowTimeout = 10 * time.Second
	failures := 0
	a.OnWindowFailure = func(string, string, error) { failures++ }
	result, err := a.RunPass(t.Context(), oneWindowNow)
	if failures > 3 {
		t.Fatalf("%sS-WORK-3 NoStartAfterLeaseLoss\n%d attempts of 3 workers", workerReport, failures)
	}
	if !errors.Is(err, catalog.ErrLeaseLost) || !errors.Is(err, context.Canceled) || result.CommittedWindows != 0 || failures != 3 {
		t.Fatalf("%+v, %d failures: %v", result, failures, err)
	}
	source.requireOneAttemptPerStream(t)
}

// The ledger can find the lease lost before a window is finished.
func TestLeaseLossWhileAWindowIsBuilt(t *testing.T) {
	a, source, repo := workerArchiver(t, 2, 9)
	source.before = together(2)
	var mu sync.Mutex
	records := 0
	repo.record = func(string) error {
		mu.Lock()
		defer mu.Unlock()
		records++
		return fmt.Errorf("record: %w", catalog.ErrLeaseLost)
	}
	_, err := a.RunPass(t.Context(), oneWindowNow)
	if records > 2 {
		t.Fatalf("%sS-WORK-3 NoStartAfterLeaseLoss\n%d attempts of 2 workers", workerReport, records)
	}
	if !errors.Is(err, catalog.ErrLeaseLost) {
		t.Fatal(err)
	}
}

// The lease loss is reported also if the pass had already ended for another
// reason, after many failures.
func TestLeaseLossAfterTheEndOfAPass(t *testing.T) {
	a, source, repo := workerArchiver(t, 3, 30)
	ended := make(chan struct{})
	var mu sync.Mutex
	failed := 0
	repo.status = func() error {
		mu.Lock()
		defer mu.Unlock()
		if failed < 14 {
			return nil
		}
		select {
		case <-ended:
		default:
			close(ended)
		}
		return errors.New("catalog unavailable")
	}
	source.before = func(ctx context.Context, tenant string) error {
		if tenant == "10:0" {
			select {
			case <-ended:
			case <-ctx.Done():
			}
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		failed++
		return io.ErrUnexpectedEOF
	}
	repo.record = func(string) error { return catalog.ErrLeaseLost }
	if _, err := a.RunPass(t.Context(), oneWindowNow); !errors.Is(err, catalog.ErrLeaseLost) {
		t.Fatal(err)
	}
	select {
	case <-ended:
	default:
		t.Fatal("the pass did not end before the lease was lost")
	}
}

// A short outage of the catalog does not discard finished windows.
func TestFinishedWindowsSurviveAFailedReload(t *testing.T) {
	a, source, repo := workerArchiver(t, 4, 4)
	source.before = together(4)
	refused := errors.New("refused")
	first, outage := true, 0
	repo.publish = func(_ catalog.Publication, commit func() (uint64, error)) (uint64, error) {
		if first {
			first, outage = false, 3
			return 0, refused
		}
		return commit()
	}
	repo.status = func() error {
		if outage > 0 {
			outage--
			return errors.New("catalog unavailable")
		}
		return nil
	}
	result, err := a.RunPass(t.Context(), oneWindowNow)
	if !errors.Is(err, refused) || strings.Contains(err.Error(), "unavailable") || result.CommittedWindows != 3 || outage != 0 {
		t.Fatalf("%+v: %v", result, err)
	}
}

// lockedTransport serializes the requests of a source that is not safe for
// concurrent use.
type lockedTransport struct {
	mu   sync.Mutex
	next http.RoundTripper
}

func (l *lockedTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.next.RoundTrip(r)
}

// A slow catalog is not a source that does not answer.
func TestWaitForPublicationIsNotAStalledSource(t *testing.T) {
	series := &groupSource{series: namedSeries("a", "b", "c", "d", "e", "f"), samples: 10}
	var tree *seriesgroup.Node
	for _, name := range []string{"e", "d", "c", "b", "a"} {
		tree = &seriesgroup.Node{Label: "__name__", Prefixes: []string{name}, Without: tree}
	}
	cfg := shardedConfig(t, series, tree)
	cfg.HTTPClient = &http.Client{Transport: &lockedTransport{next: series}}
	a, _ := newSQLiteArchiver(t, cfg)
	a.Workers, a.WindowTimeout = 6, 2*time.Second
	repo := &watchedCatalog{Repository: a.Catalog}
	repo.publish = func(_ catalog.Publication, commit func() (uint64, error)) (uint64, error) {
		next, err := commit()
		time.Sleep(2100 * time.Millisecond)
		return next, err
	}
	a.Catalog = repo
	result, err := a.RunPass(t.Context(), time.UnixMilli(groupEnd).Add(cfg.Age))
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "waited for its publication") || result.CommittedWindows != 1 {
		t.Fatalf("%+v: %v", result, err)
	}
	if len(a.stalled) != 0 {
		t.Fatalf("shards count as stalled: %v", a.stalled)
	}
}

// The error that tells that the lease is lost survives many other failures.
func TestLeaseLossAmongManyFailures(t *testing.T) {
	a, source, repo := workerArchiver(t, 4, 40)
	source.before = func(_ context.Context, tenant string) error {
		if tenant != "9:0" {
			return io.ErrUnexpectedEOF
		}
		return nil
	}
	repo.publish = func(catalog.Publication, func() (uint64, error)) (uint64, error) { return 0, catalog.ErrLeaseLost }
	if _, err := a.RunPass(t.Context(), oneWindowNow); !errors.Is(err, catalog.ErrLeaseLost) {
		t.Fatal(err)
	}
}

func TestCanceledPassWaitsForItsWorkers(t *testing.T) {
	a, source, _ := workerArchiver(t, 3, 5)
	ctx, cancel := context.WithCancel(t.Context())
	started := together(3)
	source.before = func(attempt context.Context, tenant string) error {
		if err := started(attempt, tenant); err != nil {
			return err
		}
		cancel()
		<-attempt.Done()
		if tenant != "1:0" {
			// A worker can take some time to end.
			time.Sleep(100 * time.Millisecond)
		}
		return attempt.Err()
	}
	result, err := a.RunPass(ctx, oneWindowNow)
	source.requireOneAttemptPerStream(t)
	if !errors.Is(err, context.Canceled) || result.CommittedWindows != 0 {
		t.Fatalf("%+v: %v", result, err)
	}
}

// Workers with random faults, lost replies and commits of another process waste
// no finished work, never take a stream twice and publish everything in the end.
func TestWorkersWithRandomFaults(t *testing.T) {
	for seed := range uint64(40) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 5))
			var mu sync.Mutex
			faults := true
			chance := func(n int) bool {
				mu.Lock()
				defer mu.Unlock()
				return faults && rng.IntN(n) == 0
			}
			a, source, repo := workerArchiver(t, 1+rng.IntN(5), 6)
			// Another process owns the last stream.
			foreign := a.Config.Tenants[5]
			a.Config.Tenants = a.Config.Tenants[:5]
			a.RetryInterval = time.Nanosecond
			source.before = func(context.Context, string) error {
				if chance(6) {
					return io.ErrUnexpectedEOF
				}
				return nil
			}
			repo.status = func() error {
				if chance(8) {
					return errors.New("catalog unavailable")
				}
				return nil
			}
			end := a.Config.CoverageStart
			commitForeign := func() {
				repo.mu.Lock()
				defer repo.mu.Unlock()
				status, err := repo.Repository.Status(t.Context())
				if err != nil {
					t.Error(err)
					return
				}
				w := a.Config.Window.Milliseconds()
				if _, err := repo.Repository.PublishWindow(t.Context(), status.Generation, catalog.Publication{Tenant: foreign, SourceID: "hot-a", Start: end, End: end + w}); err != nil {
					t.Error(err)
				}
				end += w
				repo.foreign = true
			}
			repo.publish = func(_ catalog.Publication, commit func() (uint64, error)) (uint64, error) {
				if chance(6) {
					return 0, errors.New("refused")
				}
				if chance(8) {
					commitForeign()
				}
				next, err := commit()
				if err == nil && chance(4) {
					return 0, errors.New("response lost")
				}
				return next, err
			}
			for pass := range 12 {
				if pass == 8 {
					mu.Lock()
					faults = false
					mu.Unlock()
				}
				if _, err := a.RunPass(t.Context(), testNow.Add(time.Duration(pass)*time.Second)); err != nil && pass > 8 {
					t.Fatal(err)
				}
			}
			repo.requireNothingWasted(t)
			source.requireOneAttemptPerStream(t)
			status, err := repo.Status(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range status.Coverage {
				if s.Tenant != foreign && s.End != testNow.Add(-a.Config.Age).UnixMilli() {
					t.Fatalf("stream was not archived: %+v", s)
				}
			}
		})
	}
}

func TestMemoryOfWorkersAddsUp(t *testing.T) {
	var service MemoryStats
	first, second := service.worker(), service.worker()
	first.setPack(10)
	first.setWaiting(5)
	second.setPack(20)
	second.setVerifier(7)
	first.setVerifier(3)
	first.setNormalizer(4)
	second.setNormalizer(6)
	first.setPack(0)
	want := MemorySnapshot{VerifierBytes: 10, VerifierPeakBytes: 10, PackBytes: 25, PackPeakBytes: 35, NormalizerBytes: 10, NormalizerPeakBytes: 10}
	if got := service.Snapshot(); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for _, m := range []*MemoryStats{first, second} {
		m.setPack(0)
		m.setWaiting(0)
		m.setVerifier(0)
		m.setNormalizer(0)
	}
	// The compactor uses the statistics of the service.
	service.setPack(40)
	service.setPack(0)
	want = MemorySnapshot{VerifierPeakBytes: 10, PackPeakBytes: 40, NormalizerPeakBytes: 10}
	if got := service.Snapshot(); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	var none *MemoryStats
	none.worker().setPack(1)
}
