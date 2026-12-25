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
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

// Archiver advances each configured stream independently. The owner calls
// RunPass serially and supplies the same blob store used by the read gateway.
// Retry deadlines are disposable; persistent coverage is the restart checkpoint.
type Archiver struct {
	Store         objectstore.BlobStore
	Catalog       catalog.Repository
	Config        Config
	RetryInterval time.Duration
	WindowTimeout time.Duration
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
	for _, stream := range stalledStreamsLast(oldestStreamsFirst(state.Coverage), a.stalled) {
		if err := ctx.Err(); err != nil {
			return out, joinFailures(append(pass.failures, err))
		}
		stop, err := pass.runStream(ctx, stream)
		if err != nil {
			return out, joinFailures(append(pass.failures, err))
		}
		if stop {
			break
		}
	}
	return out, joinFailures(pass.failures)
}

type archivePass struct {
	archiver      *Archiver
	cfg           Config
	retryInterval time.Duration
	windowTimeout time.Duration
	sources       map[string]Source
	tenants       map[string]bool
	eligibleEnd   int64
	generation    uint64
	reloadNeeded  bool
	refreshed     map[string]catalog.StreamCoverage
	clock         func() time.Time
	out           *Result
	failures      []error
	// stalls counts, for each URL, the shards that failed one after another
	// because the source did not answer.
	stalls map[string]int
}

// maxStalls is the number of shards of a source that may fail one after another
// in a pass because it does not answer. The shards share a URL, so the others
// would only delay the healthy sources, each by the whole timeout.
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

// A failed publication may have committed. Refresh both the generation and
// coverage before the next attempt, keeping the pass's original stream order.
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

// runStream attempts one eligible stream. Per-stream failures are recorded in
// p.failures; stop is true when the pass must stop (ErrLeaseLost), while a
// non-nil fatalErr aborts the pass immediately.
func (p *archivePass) runStream(ctx context.Context, stream catalog.StreamCoverage) (stop bool, fatalErr error) {
	source, known := p.sources[stream.SourceID]
	if !known || !p.tenants[stream.Tenant] {
		return false, nil
	}
	key := stream.Tenant + "\x00" + stream.SourceID
	if stream.End >= p.eligibleEnd || p.clock().Before(p.archiver.retryAfter[key]) || p.stalls[source.URL] >= maxStalls {
		return false, nil
	}
	if p.reloadNeeded {
		if err := p.reload(ctx); err != nil {
			return false, err
		}
	}
	if p.refreshed != nil {
		current, ok := p.refreshed[key]
		if !ok {
			return false, fmt.Errorf("missing coverage for tenant %s source %s after reload", stream.Tenant, stream.SourceID)
		}
		stream = current
		if stream.End >= p.eligibleEnd {
			return false, nil
		}
	}
	start, end := stream.End, stream.End+p.cfg.Window.Milliseconds()
	if end < start {
		return false, errors.New("archive window overflows timestamp range")
	}
	// A timeout belongs to one stream, so a stalled source cannot repeatedly
	// cancel the pass before unrelated streams get a chance to progress.
	windowCtx, cancel := context.WithTimeout(ctx, p.windowTimeout)
	started := time.Now()
	next, result, err := p.archiver.publishStream(windowCtx, p.cfg, source, stream, p.generation, p.clock, nil)
	cancel()
	p.out.NormalizationFallbacks += result.NormalizationFallbacks
	if result.CommittedWindows > 0 && p.archiver.OnWindowCommitted != nil {
		p.archiver.OnWindowCommitted(stream.Tenant, stream.SourceID, time.Since(started))
	}
	if result.CommittedWindows > 0 {
		p.generation = next
		delete(p.archiver.retryAfter, key)
		delete(p.archiver.costlyFailures, key)
		delete(p.archiver.stalled, key)
		delete(p.stalls, source.URL)
		p.out.CommittedWindows += result.CommittedWindows
		p.out.Entries += result.Entries
		p.out.Samples += result.Samples
		p.out.SourceSamples += result.SourceSamples
		p.out.StoredSamples += result.StoredSamples
		p.out.NormalizedWindows += result.NormalizedWindows
		p.out.SeriesGroups += result.SeriesGroups
		p.out.Bytes += result.Bytes
		slog.Info("archive stream committed", "tenant", stream.Tenant, "source", stream.SourceID, "start_ms", start, "end_ms", end, "generation", p.generation)
	}
	if err != nil {
		p.recordFailure(stream, key, start, end, result.exports, err)
		p.recordStall(source, key, err)
		p.reloadNeeded = true
		return errors.Is(err, catalog.ErrLeaseLost), nil
	}
	return false, nil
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

func (p *archivePass) recordFailure(stream catalog.StreamCoverage, key string, start, end int64, exports int, err error) {
	if p.archiver.OnWindowFailure != nil {
		p.archiver.OnWindowFailure(stream.Tenant, stream.SourceID, err)
	}
	p.archiver.retryAfter[key] = p.clock().Add(p.retryDelay(key, exports))
	p.failures = append(p.failures, fmt.Errorf("archive tenant %s source %s window [%d,%d): %w", stream.Tenant, stream.SourceID, start, end, err))
	slog.Error("archive stream failed", "tenant", stream.Tenant, "source", stream.SourceID, "start_ms", start, "end_ms", end, "error", err)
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
	if a.Store == nil || a.Catalog == nil || a.RetryInterval < 0 || a.WindowTimeout < 0 {
		return Config{}, errors.New("archiver requires a catalog, blob store, and nonnegative retry/timeout durations")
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

func (a *Archiver) publishStream(ctx context.Context, cfg Config, source Source, stream catalog.StreamCoverage, generation uint64, clock func() time.Time, expectedEmpty *bool) (uint64, *Result, error) {
	out := &Result{}
	start, end := stream.End, stream.End+cfg.Window.Milliseconds()
	if err := cfg.validateTime(start, end, clock()); err != nil {
		return generation, out, err
	}
	tenant, err := pack.ParseTenant(stream.Tenant)
	if err != nil {
		return generation, out, err
	}
	refs, build, err := stageVerifiedPacks(ctx, a.Store, a.Catalog, cfg, source, tenant, start, end)
	out.exports = build.exports
	if build.fallback {
		out.NormalizationFallbacks = 1
	}
	if err != nil {
		return generation, out, err
	}
	if expectedEmpty != nil && *expectedEmpty != (build.samples == 0) {
		return generation, out, errors.New("verified window emptiness differs from import plan")
	}
	publication := catalog.Publication{Tenant: stream.Tenant, SourceID: stream.SourceID, Start: start, End: end, Packs: refs}
	var uploaded int64
	for _, ref := range refs {
		uploaded += ref.DataBytes + ref.IndexBytes
	}
	if err := cfg.validateTime(start, end, clock()); err != nil {
		return generation, out, err
	}
	if err := hook(cfg, "verified"); err != nil {
		return generation, out, err
	}
	next, err := a.Catalog.PublishWindow(ctx, generation, publication)
	if err != nil {
		return generation, out, err
	}
	out.CommittedWindows, out.Entries, out.Samples, out.Bytes = 1, 1, build.samples, uploaded
	out.SourceSamples, out.StoredSamples = uint64(build.stats.PhysicalSamples), uint64(build.stats.StoredSamples)
	out.SeriesGroups = build.groups
	if build.normalized {
		out.NormalizedWindows = 1
	}
	return next, out, hook(cfg, "committed")
}
