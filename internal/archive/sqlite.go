package archive

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

// Archiver advances each configured stream independently. The owner calls
// RunPass serially and supplies the same blob store used by the read gateway.
// The callbacks run one at a time.
// Retry deadlines are disposable; persistent coverage is the restart checkpoint.
type Archiver struct {
	Store         objectstore.BlobStore
	Catalog       catalog.Repository
	Config        Config
	RetryInterval time.Duration
	WindowTimeout time.Duration
	// Workers is the number of streams that a pass archives at the same time.
	// Zero is one. Each worker holds the memory of one window.
	Workers int
	// OnWindowFailure observes an attempted window, including cancellation.
	// It must return promptly; no callback is made for a skipped retry.
	OnWindowFailure func(tenant, source string, err error)
	// OnWindowCommitted observes a published window and the time from the
	// start of its attempt (export, verification and upload) to its commit.
	// It must return promptly.
	OnWindowCommitted func(tenant, source string, elapsed time.Duration)
	retryAfter        map[string]time.Time
	// costlyFailures counts the failures of a stream in a row whose window
	// needed several exports.
	costlyFailures map[string]int
	groups         GroupHints
	// stalled has the time of the last timeout of each shard since its last
	// success. The next pass begins with the other shards.
	stalled map[string]time.Time
}

// RunPass archives at most one oldest eligible window per tenant/source. A failed
// stream receives a retry delay while healthy streams can continue. StartMS and
// EndMS in Config are ignored: coverage and the current archive-age boundary own
// scheduling. A successful empty window is published without payload objects.
// Workers export, verify and upload different streams at the same time, and
// publish one after the other (specs/workers.qnt). RunPass returns after all of
// them have ended.
func (a *Archiver) RunPass(ctx context.Context, now time.Time) (*Result, error) {
	// now is the time at entry: the catalog read below counts as elapsed
	// time, so the retention checks never run on an earlier clock.
	runStart := time.Now()
	clock := func() time.Time { return now.Add(time.Since(runStart)) }
	out := &Result{}
	if err := ctx.Err(); err != nil {
		return out, err
	}
	cfg, err := a.passConfig()
	if err != nil {
		return out, err
	}
	state, err := a.Catalog.Status(ctx)
	if err != nil {
		return out, err
	}
	// Streams added to the catalog after this configuration are left to a
	// process configured with them.
	if !catalog.ContractCovers(state.Contract, archiveContract(cfg)) {
		return out, errors.New("catalog contract differs from archive configuration")
	}
	w := cfg.Window.Milliseconds()
	eligibleEnd := (now.Add(-cfg.Age).UnixMilli() / w) * w
	if eligibleEnd <= cfg.CoverageStart {
		return out, nil
	}
	pass := a.newArchivePass(cfg, state.Generation, eligibleEnd, clock, out)
	pass.streams = stalledStreamsLast(oldestStreamsFirst(state.Coverage), a.stalled)
	pass.run(ctx)
	return out, joinFailures(pass.failures)
}

// archivePass is one pass. mu guards what follows it, the maps of the archiver
// and the result. A worker also holds it while it reads the catalog state and
// while it publishes, because each publication names the generation that the last
// one returned. Exports, verifications and uploads run without it.
type archivePass struct {
	archiver      *Archiver
	cfg           Config
	retryInterval time.Duration
	windowTimeout time.Duration
	sources       map[string]Source
	tenants       map[string]bool
	eligibleEnd   int64
	clock         func() time.Time

	mu           sync.Mutex
	streams      []catalog.StreamCoverage // not taken yet
	generation   uint64
	reloadNeeded bool
	refreshed    map[string]catalog.StreamCoverage
	out          *Result
	failures     []error
	// ended is the reason why the pass takes no more streams.
	ended error
	// stalls counts, for each URL, the shards that failed one after another
	// because the source did not answer.
	stalls map[string]int
}

// maxStalls is the number of shards of a source that may fail one after another
// in a pass because it does not answer. The shards share a URL, so the others
// would only delay the healthy sources, each by the whole timeout. Attempts of
// other workers that already run are not counted.
const maxStalls = 3

func (a *Archiver) newArchivePass(cfg Config, generation uint64, eligibleEnd int64, clock func() time.Time, out *Result) *archivePass {
	retryInterval := a.RetryInterval
	if retryInterval == 0 {
		retryInterval = 30 * time.Second
	}
	windowTimeout := a.WindowTimeout
	if windowTimeout == 0 {
		windowTimeout = 2 * time.Minute
	}
	if a.retryAfter == nil {
		a.retryAfter, a.costlyFailures, a.stalled = map[string]time.Time{}, map[string]int{}, map[string]time.Time{}
	}
	sources := make(map[string]Source, len(cfg.Sources))
	for _, source := range cfg.Sources {
		sources[source.ID] = source
	}
	tenants := make(map[string]bool, len(cfg.Tenants))
	for _, tenant := range cfg.Tenants {
		tenants[tenant] = true
	}
	return &archivePass{
		archiver: a, cfg: cfg, retryInterval: retryInterval, windowTimeout: windowTimeout,
		sources: sources, tenants: tenants, eligibleEnd: eligibleEnd,
		generation: generation, clock: clock, out: out, stalls: map[string]int{},
	}
}

// attempt is the work of one worker on the next window of a stream.
type attempt struct {
	source     Source
	stream     catalog.StreamCoverage
	key        string
	start, end int64
	began      time.Time
}

// run archives the streams of the pass and returns after every worker has ended.
func (p *archivePass) run(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var workers sync.WaitGroup
	for range min(max(p.archiver.Workers, 1), len(p.streams)) {
		cfg := p.cfg
		cfg.Memory = p.cfg.Memory.worker()
		workers.Go(func() {
			for {
				next, ok := p.take(ctx)
				if !ok {
					return
				}
				if errors.Is(p.runStream(ctx, cfg, next), catalog.ErrLeaseLost) {
					// No other publication of this pass can succeed.
					cancel()
				}
			}
		})
	}
	workers.Wait()
	if p.ended != nil {
		// joinFailures keeps the last error.
		p.failures = append(p.failures, p.ended)
	}
}

// take returns the next stream to archive. An error that is not about one stream
// ends the pass: the attempts of other workers finish, and none starts.
func (p *archivePass) take(ctx context.Context) (attempt, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.ended == nil && len(p.streams) > 0 {
		if p.ended = ctx.Err(); p.ended != nil {
			break
		}
		stream := p.streams[0]
		p.streams = p.streams[1:]
		next, ok, err := p.prepare(ctx, stream)
		p.ended = err
		if ok {
			return next, true
		}
	}
	return attempt{}, false
}

// A failed publication may have committed. Refresh both the generation and
// coverage before the next attempt or publication, keeping the pass's original
// stream order.
func (p *archivePass) reload(ctx context.Context) error {
	state, err := p.archiver.Catalog.Status(ctx)
	if err != nil {
		return fmt.Errorf("reload archive status: %w", err)
	}
	p.generation = state.Generation
	p.refreshed = make(map[string]catalog.StreamCoverage, len(state.Coverage))
	for _, stream := range state.Coverage {
		p.refreshed[stream.Tenant+"\x00"+stream.SourceID] = stream
	}
	p.reloadNeeded = false
	return nil
}

// prepare decides if a stream has a window to archive now. An error ends the
// pass.
func (p *archivePass) prepare(ctx context.Context, stream catalog.StreamCoverage) (attempt, bool, error) {
	source, known := p.sources[stream.SourceID]
	if !known || !p.tenants[stream.Tenant] {
		return attempt{}, false, nil
	}
	key := stream.Tenant + "\x00" + stream.SourceID
	if stream.End >= p.eligibleEnd || p.clock().Before(p.archiver.retryAfter[key]) || p.stalls[source.URL] >= maxStalls {
		return attempt{}, false, nil
	}
	if p.reloadNeeded {
		if err := p.reload(ctx); err != nil {
			return attempt{}, false, err
		}
	}
	if p.refreshed != nil {
		current, ok := p.refreshed[key]
		if !ok {
			return attempt{}, false, fmt.Errorf("missing coverage for tenant %s source %s after reload", stream.Tenant, stream.SourceID)
		}
		stream = current
		if stream.End >= p.eligibleEnd {
			return attempt{}, false, nil
		}
	}
	start, end := stream.End, stream.End+p.cfg.Window.Milliseconds()
	if end < start {
		return attempt{}, false, errors.New("archive window overflows timestamp range")
	}
	return attempt{source: source, stream: stream, key: key, start: start, end: end, began: time.Now()}, true, nil
}

// runStream archives one window. It records and returns the error of the
// attempt, which ends the pass only when it is ErrLeaseLost.
func (p *archivePass) runStream(ctx context.Context, cfg Config, next attempt) error {
	// A timeout belongs to one stream, so a stalled source cannot repeatedly
	// cancel the pass before unrelated streams get a chance to progress. It
	// includes the wait for the publications of other workers.
	windowCtx, cancel := context.WithTimeout(ctx, p.windowTimeout)
	defer cancel()
	window, err := p.archiver.stageStream(windowCtx, cfg, next.source, next.stream, p.clock)

	p.mu.Lock()
	defer p.mu.Unlock()
	if err == nil {
		err = p.publish(windowCtx, next, window)
	} else {
		// Only these errors can come from the source.
		p.recordStall(next.source, next.key, err)
	}
	result := window.result
	p.out.NormalizationFallbacks += result.NormalizationFallbacks
	if result.CommittedWindows > 0 {
		p.recordCommit(next, result)
	}
	if err != nil {
		p.recordFailure(next, result.exports, err)
		p.reloadNeeded = true
	}
	return err
}

// publish commits a staged window. Another worker can have lost the reply of its
// publication while this window was built or waited, so that the state of the
// pass is read again before this publication, not only before the next attempt.
func (p *archivePass) publish(ctx context.Context, next attempt, window stagedWindow) error {
	if err := p.reloadForPublication(ctx); err != nil {
		return err
	}
	if p.refreshed != nil {
		if end := p.refreshed[next.key].End; end != next.start {
			return fmt.Errorf("another process moved the coverage to %d while the window was built", end)
		}
	}
	generation, err := p.archiver.publishStaged(ctx, p.cfg, window, p.generation, p.clock)
	if window.result.CommittedWindows > 0 {
		p.generation = generation
	}
	return err
}

const (
	// maxReloadTime bounds the attempts to read the catalog state for a finished
	// window, so that a short outage does not discard it.
	maxReloadTime = 30 * time.Second
	reloadDelay   = 200 * time.Millisecond
)

// reloadForPublication reads the catalog state again if an error requires it. It
// releases the lock between its attempts, and any worker can succeed for all.
func (p *archivePass) reloadForPublication(ctx context.Context) error {
	giveUp := time.Now().Add(maxReloadTime)
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("a finished window waited for its publication: %w", err)
		}
		if !p.reloadNeeded {
			return nil
		}
		err := p.reload(ctx)
		if err == nil || time.Now().After(giveUp) {
			return err
		}
		slog.Warn("cannot read the catalog state for a finished window", "error", err)
		p.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-time.After(reloadDelay):
		}
		p.mu.Lock()
	}
}

func (p *archivePass) recordCommit(next attempt, result *Result) {
	if p.archiver.OnWindowCommitted != nil {
		p.archiver.OnWindowCommitted(next.stream.Tenant, next.stream.SourceID, time.Since(next.began))
	}
	delete(p.archiver.retryAfter, next.key)
	delete(p.archiver.costlyFailures, next.key)
	delete(p.archiver.stalled, next.key)
	delete(p.stalls, next.source.URL)
	p.out.CommittedWindows += result.CommittedWindows
	p.out.Entries += result.Entries
	p.out.Samples += result.Samples
	p.out.SourceSamples += result.SourceSamples
	p.out.StoredSamples += result.StoredSamples
	p.out.NormalizedWindows += result.NormalizedWindows
	p.out.SeriesGroups += result.SeriesGroups
	p.out.Bytes += result.Bytes
	slog.Info("archive stream committed", "tenant", next.stream.Tenant, "source", next.stream.SourceID, "start_ms", next.start, "end_ms", next.end, "generation", p.generation)
}

// maxRetryInterval bounds the growing delay after costly failures.
const maxRetryInterval = time.Hour

// retryDelay returns the delay after a failed attempt. One that made several
// exports can have uploaded a pack for each group, which stay as orphans. If
// that repeats, the window may never fit, so the delay doubles.
func (p *archivePass) retryDelay(key string, exports int) time.Duration {
	if exports <= 1 {
		return p.retryInterval
	}
	delay := p.retryInterval
	for range p.archiver.costlyFailures[key] {
		if delay >= maxRetryInterval/2 {
			delay = max(p.retryInterval, maxRetryInterval)
			break
		}
		delay *= 2
	}
	p.archiver.costlyFailures[key]++
	return delay
}

func (p *archivePass) recordFailure(next attempt, exports int, err error) {
	stream := next.stream
	if p.archiver.OnWindowFailure != nil {
		p.archiver.OnWindowFailure(stream.Tenant, stream.SourceID, err)
	}
	p.archiver.retryAfter[next.key] = p.clock().Add(p.retryDelay(next.key, exports))
	slog.Error("archive stream failed", "tenant", stream.Tenant, "source", stream.SourceID, "start_ms", next.start, "end_ms", next.end, "error", err)
	failure := fmt.Errorf("archive tenant %s source %s window [%d,%d): %w", stream.Tenant, stream.SourceID, next.start, next.end, err)
	if errors.Is(err, catalog.ErrLeaseLost) {
		// The last error of the pass is always reported, and the owner stops for
		// this one.
		failure, p.ended = p.ended, failure
	}
	if failure != nil {
		p.failures = append(p.failures, failure)
	}
}

// recordStall counts a shard whose source did not answer in time or at all. A
// source without shards is one stream for each tenant and is not limited.
func (p *archivePass) recordStall(source Source, key string, err error) {
	var network net.Error
	if len(source.Shard) == 0 || !errors.Is(err, context.DeadlineExceeded) && !errors.As(err, &network) {
		return
	}
	p.archiver.stalled[key] = p.clock()
	p.stalls[source.URL]++
	if p.stalls[source.URL] == maxStalls {
		slog.Warn("the source of several shards does not answer; its other shards wait for the next pass", "source", source.ID, "failed_shards", maxStalls)
	}
}

// stalledStreamsLast moves the streams that stalled behind the others, the one
// that was tried last to the end, so that shards which always time out do not
// keep the others from their turn.
func stalledStreamsLast(streams []catalog.StreamCoverage, stalled map[string]time.Time) []catalog.StreamCoverage {
	slices.SortStableFunc(streams, func(a, b catalog.StreamCoverage) int {
		return stalled[a.Tenant+"\x00"+a.SourceID].Compare(stalled[b.Tenant+"\x00"+b.SourceID])
	})
	return streams
}

// joinFailures joins the errors of a pass. Each failed stream has a log line of
// its own, so that only the first ones and the last one, which can be the reason
// for the end of the pass, are kept of many.
func joinFailures(failures []error) error {
	const kept = 10
	if n := len(failures) - kept - 1; n > 0 {
		failures = append(slices.Clone(failures[:kept]), fmt.Errorf("%d more streams failed", n), failures[len(failures)-1])
	}
	return errors.Join(failures...)
}

// passConfig validates the archiver and its configuration for one pass and
// applies the configuration defaults. StartMS and EndMS select the first
// window only so that the configuration can be validated.
func (a *Archiver) passConfig() (Config, error) {
	if a.Store == nil || a.Catalog == nil || a.RetryInterval < 0 || a.WindowTimeout < 0 || a.Workers < 0 {
		return Config{}, errors.New("archiver requires a catalog, blob store, and nonnegative retry/timeout durations and workers")
	}
	cfg := a.Config
	w := cfg.Window.Milliseconds()
	if w <= 0 || cfg.CoverageStart > math.MaxInt64-w {
		return cfg, errors.New("invalid archive coverage origin/window")
	}
	cfg.StartMS, cfg.EndMS = cfg.CoverageStart, cfg.CoverageStart+w
	if err := cfg.validateConfig(); err != nil {
		return cfg, err
	}
	if cfg.Retention-cfg.Age-cfg.SafetyMargin <= cfg.Window {
		return cfg, errors.New("require R-H > safety+window")
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = sourceClient()
	}
	if cfg.MaxSamples == 0 {
		cfg.MaxSamples = 5000000
	}
	if cfg.Groups == nil {
		cfg.Groups = &a.groups
	}
	return cfg, nil
}

// oldestStreamsFirst orders a copy of the stream coverage by coverage end,
// then by tenant and source.
func oldestStreamsFirst(coverage []catalog.StreamCoverage) []catalog.StreamCoverage {
	streams := append([]catalog.StreamCoverage(nil), coverage...)
	sort.Slice(streams, func(i, j int) bool {
		if streams[i].End != streams[j].End {
			return streams[i].End < streams[j].End
		}
		if streams[i].Tenant != streams[j].Tenant {
			return streams[i].Tenant < streams[j].Tenant
		}
		return streams[i].SourceID < streams[j].SourceID
	})
	return streams
}

// stagedWindow is a window whose verified packs are in the object store and that
// is not in the catalog yet. result is never nil.
type stagedWindow struct {
	publication catalog.Publication
	build       windowBuild
	result      *Result
}

// stageStream exports, verifies and uploads the next window of a stream.
func (a *Archiver) stageStream(ctx context.Context, cfg Config, source Source, stream catalog.StreamCoverage, clock func() time.Time) (stagedWindow, error) {
	window := stagedWindow{result: &Result{}}
	start, end := stream.End, stream.End+cfg.Window.Milliseconds()
	if err := cfg.validateTime(start, end, clock()); err != nil {
		return window, err
	}
	tenant, err := pack.ParseTenant(stream.Tenant)
	if err != nil {
		return window, err
	}
	refs, build, err := stageVerifiedPacks(ctx, a.Store, a.Catalog, cfg, source, tenant, start, end)
	window.build, window.result.exports = build, build.exports
	if build.fallback {
		window.result.NormalizationFallbacks = 1
	}
	window.publication = catalog.Publication{Tenant: stream.Tenant, SourceID: stream.SourceID, Start: start, End: end, Packs: refs}
	return window, err
}

// publishStaged commits a staged window and returns the next generation. It
// checks the time again, because the window can have waited for its turn.
func (a *Archiver) publishStaged(ctx context.Context, cfg Config, window stagedWindow, generation uint64, clock func() time.Time) (uint64, error) {
	if err := cfg.validateTime(window.publication.Start, window.publication.End, clock()); err != nil {
		return generation, err
	}
	if err := hook(cfg, "verified"); err != nil {
		return generation, err
	}
	next, err := a.Catalog.PublishWindow(ctx, generation, window.publication)
	if err != nil {
		return generation, err
	}
	out, build := window.result, window.build
	for _, ref := range window.publication.Packs {
		out.Bytes += ref.DataBytes + ref.IndexBytes
	}
	out.CommittedWindows, out.Entries, out.Samples = 1, 1, build.samples
	out.SourceSamples, out.StoredSamples = uint64(build.stats.PhysicalSamples), uint64(build.stats.StoredSamples)
	out.SeriesGroups = build.groups
	if build.normalized {
		out.NormalizedWindows = 1
	}
	return next, hook(cfg, "committed")
}

// publishStream archives the next window of one stream.
func (a *Archiver) publishStream(ctx context.Context, cfg Config, source Source, stream catalog.StreamCoverage, generation uint64, clock func() time.Time, expectedEmpty *bool) (uint64, *Result, error) {
	window, err := a.stageStream(ctx, cfg, source, stream, clock)
	if err != nil {
		return generation, window.result, err
	}
	if expectedEmpty != nil && *expectedEmpty != (window.build.samples == 0) {
		return generation, window.result, errors.New("verified window emptiness differs from import plan")
	}
	next, err := a.publishStaged(ctx, cfg, window, generation, clock)
	return next, window.result, err
}
