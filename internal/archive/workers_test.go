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
	mu      sync.Mutex
	active  int
	overlap bool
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

func (c *watchedCatalog) PublishWindow(ctx context.Context, generation uint64, p catalog.Publication) (uint64, error) {
	c.mu.Lock()
	c.active++
	c.overlap = c.overlap || c.active > 1
	c.mu.Unlock()
	// Give another publication the time to overlap.
	time.Sleep(time.Millisecond)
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
	committed := 0
	a.OnWindowCommitted = func(string, string, time.Duration) { committed++ }
	for range 2 {
		result, err := a.RunPass(t.Context(), testNow)
		if err != nil || result.CommittedWindows != 7 || result.Samples != 21 {
			t.Fatalf("%+v: %v", result, err)
		}
	}
	repo.requireNothingWasted(t)
	source.requireOneAttemptPerStream(t)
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
	// The oldest window leaves the safety margin 700ms after testNow.
	a.Config.Retention = 4*time.Hour + 700*time.Millisecond
	repo.publish = func(_ catalog.Publication, commit func() (uint64, error)) (uint64, error) {
		next, err := commit()
		time.Sleep(800 * time.Millisecond)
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
	a.WindowTimeout = 5 * time.Second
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
