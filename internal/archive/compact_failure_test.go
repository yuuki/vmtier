package archive_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

// failingCompactRepo fails the commits that fail chooses, before they reach
// the catalog, and records every commit that the compactor asks for.
type failingCompactRepo struct {
	*catalog.SQLite
	fail    func(catalog.Compaction) error
	commits []string
	// failSelect fails the selections that it chooses; selects counts all.
	failSelect func(catalog.Selection) error
	selects    int
}

func (r *failingCompactRepo) Select(ctx context.Context, sel catalog.Selection) (catalog.QueryPlan, error) {
	r.selects++
	if r.failSelect != nil {
		if err := r.failSelect(sel); err != nil {
			return catalog.QueryPlan{}, err
		}
	}
	return r.SQLite.Select(ctx, sel)
}

func (r *failingCompactRepo) CompactWindows(ctx context.Context, comp catalog.Compaction) (uint64, error) {
	r.commits = append(r.commits, fmt.Sprintf("%s@%d", comp.Tenant, comp.Start))
	if r.fail != nil {
		if err := r.fail(comp); err != nil {
			return 0, err
		}
	}
	return r.SQLite.CompactWindows(ctx, comp)
}

// compactFailureFixture holds published hourly windows that a compactor with
// a target of two hours merges in pairs.
type compactFailureFixture struct {
	db     *catalog.SQLite
	store  *countingStore
	origin int64
}

const compactFailureHourMS = int64(time.Hour / time.Millisecond)

// newCompactFailureFixture publishes buckets[i] pairs of hourly windows, with
// one sample in each window, for tenant i+1:0.
func newCompactFailureFixture(t *testing.T, buckets ...int) *compactFailureFixture {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	origin := (1700000000000 / compactFailureHourMS) * compactFailureHourMS
	contract := catalog.Contract{
		CoverageStart: origin, WindowMS: compactFailureHourMS, DedupMS: 1,
		AgeMS: 2 * compactFailureHourMS, LatenessMS: compactFailureHourMS,
		Sources: []catalog.Source{{ID: "hot", Fingerprint: strings.Repeat("e", 64)}},
	}
	for i := range buckets {
		contract.Tenants = append(contract.Tenants, fmt.Sprintf("%d:0", i+1))
	}
	blobDir := filepath.Join(root, "blobs")
	local, err := objectstore.NewLocal(blobDir, 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	f := &compactFailureFixture{store: &countingStore{Local: local}, origin: origin}
	f.db, err = catalog.CreateSQLite(ctx, filepath.Join(root, "catalog"), "compact-failure", contract, catalog.BlobLocator{Type: "local", Path: blobDir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.db.Close() })
	labels := map[string]string{"__name__": "m"}
	var gen uint64
	for i, n := range buckets {
		tenant := pack.Tenant{AccountID: uint32(i + 1)}
		name := pack.MetricName(tenant, labels).MarshalNoAccountIDProjectID(nil)
		for h := range int64(2 * n) {
			start := origin + h*compactFailureHourMS
			gen = publishSyntheticWindow(t, ctx, f.db, f.store, tenant, "hot", gen, start, start+compactFailureHourMS, []pack.CompactedSeries{
				{Labels: labels, NativeName: name, Samples: []pack.DecimalSample{pack.DecimalSampleFromFloat(start+1000, float64(h))}},
			})
		}
	}
	return f
}

func (f *compactFailureFixture) windows(t *testing.T, tenant string) []catalog.Window {
	t.Helper()
	plan, err := f.db.Select(context.Background(), catalog.Selection{Tenant: tenant, SourceID: "hot", Start: f.origin, End: f.origin + 1000*compactFailureHourMS})
	if err != nil {
		t.Fatal(err)
	}
	return plan.Windows
}

// removeObject deletes the payload object of one published window and returns
// a function that puts it back.
func (f *compactFailureFixture) removeObject(t *testing.T, tenant string, window int) (restore func()) {
	t.Helper()
	ctx := context.Background()
	key := f.windows(t, tenant)[window].Packs[0].DataKey
	data, err := f.store.Get(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.store.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	return func() {
		t.Helper()
		if err := f.store.Put(ctx, key, data); err != nil {
			t.Fatal(err)
		}
	}
}

func (f *compactFailureFixture) compactor(repo catalog.Repository, maxSpans int) *archive.Compactor {
	return &archive.Compactor{Store: f.store, Catalog: repo, TargetWindow: 2 * time.Hour, MaxSpans: maxSpans}
}

// Issue 141: one span that fails every time must not stop the compaction of
// the later spans of its stream or of another tenant.
func TestCompactorContinuesAfterFailedCandidate(t *testing.T) {
	ctx := context.Background()
	f := newCompactFailureFixture(t, 2, 1)
	f.removeObject(t, "1:0", 0)
	comp := f.compactor(f.db, 0)

	res, err := comp.RunPass(ctx)
	if !errors.Is(err, objectstore.ErrNotFound) {
		t.Fatalf("err=%v, want the error of the failed span", err)
	}
	if !strings.Contains(err.Error(), "tenant 1:0 source hot") {
		t.Fatalf("the error does not name the failed span: %v", err)
	}
	if res.Spans != 2 || res.ReplacedWindows != 4 || res.More {
		t.Fatalf("result: %+v, want the 2 healthy spans", res)
	}
	if got := len(f.windows(t, "1:0")); got != 3 {
		t.Fatalf("tenant 1:0 has %d windows, want the failed pair and one span", got)
	}
	if got := len(f.windows(t, "2:0")); got != 1 {
		t.Fatalf("tenant 2:0 has %d windows, want one span", got)
	}

	// The failure stays visible in every later pass.
	for range 2 {
		if res, err = comp.RunPass(ctx); !errors.Is(err, objectstore.ErrNotFound) || res.Spans != 0 {
			t.Fatalf("later pass: %+v %v, want the same error", res, err)
		}
	}
}

// A pass reports the error of every failed candidate, not only the first.
func TestCompactorJoinsCandidateErrors(t *testing.T) {
	f := newCompactFailureFixture(t, 1, 1, 1)
	errFirst, errThird := errors.New("first"), errors.New("third")
	repo := &failingCompactRepo{SQLite: f.db, fail: func(c catalog.Compaction) error {
		return map[string]error{"1:0": errFirst, "3:0": errThird}[c.Tenant]
	}}
	res, err := f.compactor(repo, 0).RunPass(context.Background())
	if !errors.Is(err, errFirst) || !errors.Is(err, errThird) || res.Spans != 1 {
		t.Fatalf("result %+v, err=%v, want both errors and one span", res, err)
	}
}

// With at least MaxSpans spans that fail every time, later passes must reach
// the spans behind them, and still retry the failed ones.
func TestCompactorPassesMaxSpansFailingCandidates(t *testing.T) {
	const maxSpans = 4
	for _, failing := range []int{maxSpans, 2*maxSpans + 1} {
		t.Run(fmt.Sprint(failing), func(t *testing.T) {
			ctx := context.Background()
			f := newCompactFailureFixture(t, failing, 3)
			broken := errors.New("broken span")
			repo := &failingCompactRepo{SQLite: f.db, fail: func(c catalog.Compaction) error {
				if c.Tenant == "1:0" {
					return broken
				}
				return nil
			}}
			comp := f.compactor(repo, 0) // MaxSpans is 4 by default.

			// One round over all candidates is enough for the healthy ones.
			spans, passes := 0, (failing+3+maxSpans-1)/maxSpans
			for i := range passes {
				before := len(repo.commits)
				res, err := comp.RunPass(ctx)
				if !errors.Is(err, broken) {
					t.Fatalf("pass %d: err=%v, want the failure reported", i, err)
				}
				if tried := len(repo.commits) - before; tried > maxSpans {
					t.Fatalf("pass %d tried %d candidates, more than MaxSpans", i, tried)
				}
				spans += res.Spans
			}
			if spans != 3 || len(f.windows(t, "2:0")) != 3 {
				t.Fatalf("%d spans after %d passes, want the 3 healthy ones", spans, passes)
			}

			// Every failed candidate gets its turn again in the next round.
			repo.commits = nil
			for range (failing + maxSpans - 1) / maxSpans {
				res, err := comp.RunPass(ctx)
				if !errors.Is(err, broken) || res.Spans != 0 || res.More != (failing > maxSpans) {
					t.Fatalf("retry pass: %+v %v", res, err)
				}
			}
			tried := map[string]bool{}
			for _, commit := range repo.commits {
				tried[commit] = true
			}
			if len(tried) != failing {
				t.Fatalf("retried %d of %d failed candidates: %v", len(tried), failing, repo.commits)
			}
		})
	}
}

// A pass can resume between two candidates of one bucket, which the input
// limit divides here. Each pass takes the next candidate, in a circle.
func TestCompactorResumesInsideBucket(t *testing.T) {
	ctx := context.Background()
	f := newCompactFailureFixture(t, 4)
	broken := errors.New("broken span")
	repo := &failingCompactRepo{SQLite: f.db, fail: func(catalog.Compaction) error { return broken }}
	comp := f.compactor(repo, 1)
	comp.TargetWindow = 4 * time.Hour
	var pair int64
	for _, w := range f.windows(t, "1:0") {
		pair = max(pair, 2*(w.Packs[0].DataBytes+w.Packs[0].IndexBytes))
	}
	comp.MaxInputBytes = pair
	var want []string
	for i := range int64(8) {
		if res, err := comp.RunPass(ctx); !errors.Is(err, broken) || !res.More {
			t.Fatalf("pass %d: %+v %v", i, res, err)
		}
		want = append(want, fmt.Sprintf("1:0@%d", f.origin+(i%4)*2*compactFailureHourMS))
	}
	if fmt.Sprint(repo.commits) != fmt.Sprint(want) {
		t.Fatalf("tried %v, want %v", repo.commits, want)
	}
}

// A span that failed is compacted after its fault is gone, by the same
// compactor.
func TestCompactorRetriesAfterRecovery(t *testing.T) {
	ctx := context.Background()
	f := newCompactFailureFixture(t, 5, 1)
	var restore []func()
	for bucket := range 5 {
		restore = append(restore, f.removeObject(t, "1:0", 2*bucket+1))
	}
	comp := f.compactor(f.db, 0)
	for i := range 3 {
		if _, err := comp.RunPass(ctx); !errors.Is(err, objectstore.ErrNotFound) {
			t.Fatalf("pass %d: err=%v, want a missing object", i, err)
		}
	}
	for _, put := range restore {
		put()
	}
	spans := 0
	for range 2 {
		res, err := comp.RunPass(ctx)
		if err != nil {
			t.Fatal(err)
		}
		spans += res.Spans
	}
	if spans != 5 || len(f.windows(t, "1:0")) != 5 || len(f.windows(t, "2:0")) != 1 {
		t.Fatalf("%d spans after the recovery, want 5", spans)
	}
}

// A failure in one half of a span that the sample limit divided does not stop
// the other half.
func TestCompactorContinuesAfterFailedHalf(t *testing.T) {
	ctx := context.Background()
	f := newCompactFailureFixture(t, 2)
	broken := errors.New("broken half")
	repo := &failingCompactRepo{SQLite: f.db, fail: func(c catalog.Compaction) error {
		if c.Start == f.origin {
			return broken
		}
		return nil
	}}
	comp := f.compactor(repo, 0)
	comp.TargetWindow, comp.MaxSamples = 4*time.Hour, 3
	res, err := comp.RunPass(ctx)
	if !errors.Is(err, broken) || res.Spans != 1 {
		t.Fatalf("result %+v, err=%v, want the right half and the error of the left", res, err)
	}
}

// A lost lease ends the pass at once, with the errors before it, and callers
// recognize it.
func TestCompactorStopsOnLeaseLoss(t *testing.T) {
	f := newCompactFailureFixture(t, 1, 2, 1)
	broken := errors.New("broken span")
	repo := &failingCompactRepo{SQLite: f.db, fail: func(c catalog.Compaction) error {
		if c.Tenant == "1:0" {
			return broken
		}
		return fmt.Errorf("compact windows: %w", catalog.ErrLeaseLost)
	}}
	res, err := f.compactor(repo, 0).RunPass(context.Background())
	if !errors.Is(err, catalog.ErrLeaseLost) || !errors.Is(err, broken) {
		t.Fatalf("err=%v, want the lost lease and the failure before it", err)
	}
	if len(repo.commits) != 2 || res.Spans != 0 {
		t.Fatalf("commits %v, result %+v: the pass went on after the lost lease", repo.commits, res)
	}
}

// The same in the halves of a divided span.
func TestCompactorStopsOnLeaseLossInHalf(t *testing.T) {
	f := newCompactFailureFixture(t, 2)
	repo := &failingCompactRepo{SQLite: f.db, fail: func(catalog.Compaction) error { return catalog.ErrLeaseLost }}
	comp := f.compactor(repo, 0)
	comp.TargetWindow, comp.MaxSamples = 4*time.Hour, 3
	if _, err := comp.RunPass(context.Background()); !errors.Is(err, catalog.ErrLeaseLost) || len(repo.commits) != 1 {
		t.Fatalf("commits %v, err=%v, want a stop at the first half", repo.commits, err)
	}
}

// A canceled context ends the pass at once. The timeout of one span does not.
func TestCompactorStopsOnCancelButNotOnSpanTimeout(t *testing.T) {
	f := newCompactFailureFixture(t, 1, 1, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	repo := &failingCompactRepo{SQLite: f.db, fail: func(c catalog.Compaction) error {
		if c.Tenant == "1:0" {
			return context.DeadlineExceeded
		}
		cancel()
		return errors.New("connection closed")
	}}
	_, err := f.compactor(repo, 0).RunPass(ctx)
	if !errors.Is(err, context.Canceled) || len(repo.commits) != 2 {
		t.Fatalf("commits %v, err=%v, want a stop at the second span", repo.commits, err)
	}
}

// Damaged catalog rows of one stream make its selection fail. The pass
// reports that and compacts the other streams, before and behind it.
func TestCompactorContinuesAfterFailedSelect(t *testing.T) {
	ctx := context.Background()
	f := newCompactFailureFixture(t, 1, 1, 6)
	damaged := errors.New("damaged stream")
	repo := &failingCompactRepo{SQLite: f.db, failSelect: func(s catalog.Selection) error {
		if s.Tenant == "2:0" {
			return damaged
		}
		return nil
	}}
	comp := f.compactor(repo, 0)
	res, err := comp.RunPass(ctx)
	if !errors.Is(err, damaged) || !strings.Contains(err.Error(), "tenant 2:0 source hot") {
		t.Fatalf("err=%v, want the error of the damaged stream", err)
	}
	if res.Spans != 4 || !res.More || len(f.windows(t, "1:0")) != 1 {
		t.Fatalf("result: %+v, want 4 spans of the healthy streams and more", res)
	}
	if res, err = comp.RunPass(ctx); !errors.Is(err, damaged) || res.Spans != 3 || res.More {
		t.Fatalf("second pass: %+v %v, want the rest and the error", res, err)
	}
	// The stream is tried again when its rows are repaired.
	repo.failSelect = nil
	if res, err = comp.RunPass(ctx); err != nil || res.Spans != 1 || len(f.windows(t, "2:0")) != 1 {
		t.Fatalf("after the repair: %+v %v", res, err)
	}
}

// A lost lease and a canceled context end the search at once, and nothing
// that it found before is compacted.
func TestCompactorSearchStopsOnLeaseLossAndCancel(t *testing.T) {
	for _, want := range []error{catalog.ErrLeaseLost, context.Canceled} {
		t.Run(want.Error(), func(t *testing.T) {
			f := newCompactFailureFixture(t, 1, 1, 1, 1)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			damaged := errors.New("damaged stream")
			repo := &failingCompactRepo{SQLite: f.db, failSelect: func(s catalog.Selection) error {
				switch {
				case s.Tenant == "1:0":
					return nil
				case s.Tenant == "2:0":
					return damaged
				case errors.Is(want, context.Canceled):
					cancel()
					return errors.New("connection closed")
				}
				return fmt.Errorf("select: %w", want)
			}}
			res, err := f.compactor(repo, 0).RunPass(ctx)
			if !errors.Is(err, want) || !errors.Is(err, damaged) {
				t.Fatalf("err=%v, want %v and the failure before it", err, want)
			}
			if repo.selects != 3 || len(repo.commits) != 0 || res.Spans != 0 {
				t.Fatalf("selects=%d commits=%v: the pass went on", repo.selects, repo.commits)
			}
		})
	}
}

// When the catalog fails for every stream, the pass ends with a bounded
// report that still counts every stream.
func TestCompactorBoundsSearchErrors(t *testing.T) {
	buckets := make([]int, 11)
	for i := range buckets {
		buckets[i] = 1
	}
	f := newCompactFailureFixture(t, buckets...)
	down := errors.New("catalog down")
	repo := &failingCompactRepo{SQLite: f.db, failSelect: func(catalog.Selection) error { return down }}
	res, err := f.compactor(repo, 0).RunPass(context.Background())
	if !errors.Is(err, down) || res.Spans != 0 || res.More || repo.selects != 11 {
		t.Fatalf("result %+v, selects=%d, err=%v", res, repo.selects, err)
	}
	if got := strings.Count(err.Error(), down.Error()); got != 8 || !strings.Contains(err.Error(), "3 more") {
		t.Fatalf("%d errors reported, want 8 and the number of the others: %v", got, err)
	}
}

// A span whose halves failed is not marked as too large: it is tried again.
func TestCompactorRetriesDividedSpanAfterRecovery(t *testing.T) {
	ctx := context.Background()
	f := newCompactFailureFixture(t, 2)
	broken := errors.New("broken half")
	repo := &failingCompactRepo{SQLite: f.db, fail: func(catalog.Compaction) error { return broken }}
	comp := f.compactor(repo, 0)
	comp.TargetWindow, comp.MaxSamples = 4*time.Hour, 3
	if _, err := comp.RunPass(ctx); !errors.Is(err, broken) || len(repo.commits) != 2 {
		t.Fatalf("commits %v, err=%v, want both halves to fail", repo.commits, err)
	}
	repo.fail = nil
	if res, err := comp.RunPass(ctx); err != nil || res.Spans != 2 {
		t.Fatalf("after the recovery: %+v %v, want both halves", res, err)
	}
}

// A timeout ends the candidate that the sample limit divided: a store or a
// catalog that hangs costs one SpanTimeout, not one for every half.
func TestCompactorTimeoutEndsDividedSpan(t *testing.T) {
	f := newCompactFailureFixture(t, 8, 1)
	repo := &failingCompactRepo{SQLite: f.db, fail: func(c catalog.Compaction) error {
		if c.Tenant == "1:0" {
			return fmt.Errorf("commit: %w", context.DeadlineExceeded)
		}
		return nil
	}}
	comp := f.compactor(repo, 0)
	comp.TargetWindow, comp.MaxSamples = 16*time.Hour, 2
	_, err := comp.RunPass(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) || len(repo.commits) != 1 {
		t.Fatalf("commits %v, err=%v, want one attempt", repo.commits, err)
	}
}

// Failed selections that take long end the search, so that archiving does not
// wait for all streams. The next pass starts behind them.
func TestCompactorBoundsTimeOfFailedSearch(t *testing.T) {
	ctx := context.Background()
	f := newCompactFailureFixture(t, 1, 1, 1, 1, 1)
	slow := errors.New("slow failure")
	repo := &failingCompactRepo{SQLite: f.db, failSelect: func(s catalog.Selection) error {
		if s.Tenant == "1:0" || s.Tenant == "5:0" {
			return nil
		}
		time.Sleep(1100 * time.Millisecond)
		return slow
	}}
	comp := f.compactor(repo, 0)
	comp.SpanTimeout = 2 * time.Second
	// Streams 2 and 3 use up the time; the candidate before them is compacted.
	res, err := comp.RunPass(ctx)
	if !errors.Is(err, slow) || repo.selects != 3 || res.Spans != 1 || len(f.windows(t, "1:0")) != 1 {
		t.Fatalf("selects=%d result=%+v err=%v", repo.selects, res, err)
	}
	// The next pass starts at stream 4 and reaches stream 5.
	if res, err = comp.RunPass(ctx); !errors.Is(err, slow) || res.Spans != 1 || len(f.windows(t, "5:0")) != 1 {
		t.Fatalf("second pass: %+v %v, want the stream behind the slow ones", res, err)
	}
}
