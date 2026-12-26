package archive

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/querylimit"
)

const (
	defaultCompactionMaxSpansPerPass = 4
	defaultCompactionMaxInputBytes   = 128 << 20
	defaultCompactionMaxSamples      = 5000000
	defaultCompactionSpanTimeout     = 2 * time.Minute
	maxSkippedCompactionEntries      = 4096
	// maxReportedSearchFailures bounds the errors that one search reports.
	maxReportedSearchFailures = 8
)

var errCompactionSampleLimit = errors.New("compaction sample limit exceeded")

// Compactor merges contiguous published windows of each configured stream into
// wider format-v1 compacted spans. All object reads, uploads, and read-back
// verifications use Store (sharing the process's S3 budget) outside catalog
// transactions; superseded pack keys move to the object ledger as retired for
// deferred deletion by garbage collection.
type Compactor struct {
	Store         objectstore.BlobStore
	Catalog       catalog.Repository
	TargetWindow  time.Duration
	MinAge        time.Duration
	MaxSpans      int
	MaxInputBytes int64
	MaxSamples    int
	PackLimits    pack.Limits
	// IndexEncoding selects the index encoding of the compacted packs, as
	// Config.IndexEncoding does for archived packs. Source packs can have
	// either encoding.
	IndexEncoding pack.IndexEncoding
	SpanTimeout   time.Duration
	Memory        *MemoryStats
	// Hook is for failure-injection tests. It is never enabled by the CLI.
	Hook func(stage string) error
	// now is the clock for MinAge; tests may replace it.
	now func() time.Time

	mu      sync.Mutex
	skipped map[string]struct{}
	// resume is where the next pass starts its search for candidates.
	resume compactionPosition
}

// compactionPosition is a point in the order in which passes take candidates:
// the coverage order of the streams, then time. Each pass starts behind the
// last candidate that the previous one tried and wraps around, so candidates
// that fail every time cannot keep MaxSpans from reaching the others, and
// each of them is tried again in the next round. The zero value is the start.
type compactionPosition struct {
	tenant, sourceID string
	ms               int64
}

// CompactResult summarizes one bounded compaction pass. More reports that
// additional eligible spans remain after reaching MaxSpans.
type CompactResult struct {
	Spans           int   `json:"spans"`
	ReplacedWindows int   `json:"replaced_windows"`
	OldPacks        int   `json:"old_packs"`
	NewPacks        int   `json:"new_packs"`
	OldBytes        int64 `json:"old_bytes"`
	NewBytes        int64 `json:"new_bytes"`
	More            bool  `json:"more"`
}

// RunPass finds up to MaxSpans eligible contiguous window groups across the
// catalog's streams, builds and independently verifies compacted format-v1
// packs, uploads and reads them back, and switches each span atomically. A
// candidate that fails, or a stream whose windows cannot be selected, does not
// stop the others: the pass goes on and returns the joined errors. It stops at
// once when ctx ends, the lease is lost (catalog.ErrLeaseLost) or the catalog
// status cannot be read.
func (c *Compactor) RunPass(ctx context.Context) (CompactResult, error) {
	var out CompactResult
	repoCompactor, err := c.validate()
	if err != nil {
		return out, err
	}
	status, err := c.Catalog.Status(ctx)
	if err != nil {
		return out, err
	}
	targetMS := c.TargetWindow.Milliseconds()
	if targetMS < 2*status.Contract.WindowMS || targetMS%status.Contract.WindowMS != 0 || targetMS/status.Contract.WindowMS > catalog.MaxCompactedWindows {
		return out, fmt.Errorf("compaction_window (%s) must be a whole multiple in [2,%d] of window (%dms)", c.TargetWindow, catalog.MaxCompactedWindows, status.Contract.WindowMS)
	}
	now := time.Now()
	if c.now != nil {
		now = c.now()
	}
	candidates, more, next, err := c.findCandidates(ctx, status, now)
	var failures []error
	if err != nil {
		if stopsCompaction(ctx, err) {
			return out, errors.Join(err, ctx.Err())
		}
		failures = append(failures, err)
	}
	out.More = more
	for _, cand := range candidates {
		if err := ctx.Err(); err != nil {
			return out, errors.Join(append(failures, err)...)
		}
		err := c.compactCandidate(ctx, repoCompactor, status.Contract, cand, &out)
		if err != nil {
			failures = append(failures, fmt.Errorf("compact tenant %s source %s span [%d,%d): %w", cand.tenant, cand.sourceID, cand.start, cand.end, err))
			if stopsCompaction(ctx, err) {
				return out, errors.Join(append(failures, ctx.Err())...)
			}
		}
		c.setResume(compactionPosition{tenant: cand.tenant, sourceID: cand.sourceID, ms: cand.end})
	}
	if next != nil {
		c.setResume(*next)
	}
	return out, errors.Join(failures...)
}

// stopsCompaction reports whether err ends the whole pass and not only the
// span or the stream that returned it. The timeout of one span does not end ctx.
func stopsCompaction(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, catalog.ErrLeaseLost)
}

func (c *Compactor) setResume(p compactionPosition) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.resume = p
}

// resumeIn returns the stream and the time at which the search starts. A
// stream that the catalog no longer has gives the start of the order.
func (c *Compactor) resumeIn(streams []catalog.StreamCoverage) (stream int, ms int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, s := range streams {
		if s.Tenant == c.resume.tenant && s.SourceID == c.resume.sourceID {
			return i, c.resume.ms
		}
	}
	return 0, math.MinInt64
}

func (c *Compactor) validate() (catalog.Compactor, error) {
	if c.Store == nil || c.Catalog == nil {
		return nil, errors.New("compactor requires a catalog repository and blob store")
	}
	comp, ok := c.Catalog.(catalog.Compactor)
	if !ok {
		return nil, errors.New("catalog repository does not support window compaction")
	}
	if c.TargetWindow <= 0 || c.TargetWindow%time.Millisecond != 0 {
		return nil, errors.New("compaction_window must be a positive whole number of milliseconds")
	}
	if c.MinAge < 0 || c.MinAge%time.Millisecond != 0 {
		return nil, errors.New("compaction_min_age must be a nonnegative whole number of milliseconds")
	}
	return comp, nil
}

func (c *Compactor) bounds() (maxSpans int, maxInputBytes int64, maxSamples int, spanTimeout time.Duration) {
	maxSpans = c.MaxSpans
	if maxSpans <= 0 {
		maxSpans = defaultCompactionMaxSpansPerPass
	}
	maxInputBytes = c.MaxInputBytes
	if maxInputBytes <= 0 {
		maxInputBytes = defaultCompactionMaxInputBytes
	}
	maxSamples = c.MaxSamples
	if maxSamples <= 0 {
		maxSamples = defaultCompactionMaxSamples
	}
	spanTimeout = c.SpanTimeout
	if spanTimeout <= 0 {
		spanTimeout = defaultCompactionSpanTimeout
	}
	return maxSpans, maxInputBytes, maxSamples, spanTimeout
}

func normalizePackLimits(in pack.Limits) pack.Limits {
	out := pack.DefaultLimits()
	if in.MaxPackBytes > 0 {
		out.MaxPackBytes = in.MaxPackBytes
	}
	if in.MaxIndexBytes > 0 {
		out.MaxIndexBytes = in.MaxIndexBytes
	}
	if in.MaxSeries > 0 {
		out.MaxSeries = in.MaxSeries
	}
	if in.MaxBlocks > 0 {
		out.MaxBlocks = in.MaxBlocks
	}
	if in.MaxBlockBytes > 0 {
		out.MaxBlockBytes = in.MaxBlockBytes
	}
	if in.MaxBlockRows > 0 {
		out.MaxBlockRows = in.MaxBlockRows
	}
	return out
}

type compactionCandidate struct {
	tenant   string
	sourceID string
	start    int64
	end      int64
	windows  []catalog.Window
}

func candidateSkipKey(contract catalog.Contract, cand compactionCandidate) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s\x00%s\x00%d\x00%d", cand.tenant, cand.sourceID, cand.start, cand.end)
	for _, w := range cand.windows {
		d, err := catalog.PublicationDigest(contract, w.Publication)
		if err != nil {
			return ""
		}
		_, _ = fmt.Fprintf(h, "\x00%s", d)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (c *Compactor) isSkipped(key string) bool {
	if key == "" {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.skipped[key]
	return ok
}

func (c *Compactor) markSkipped(key string) {
	if key == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.skipped == nil {
		c.skipped = map[string]struct{}{}
	}
	if len(c.skipped) >= maxSkippedCompactionEntries {
		clear(c.skipped)
	}
	c.skipped[key] = struct{}{}
}

// findCandidates scans streams in batched single-source Select queries for
// aligned TargetWindow buckets containing >= 2 windows older than MinAge. It
// starts at c.resume and wraps around, so it visits every bucket once unless
// it finds more than MaxSpans candidates before. A stream that fails keeps the
// candidates found before its failure, and the search goes on with the next
// stream: the error then comes together with the candidates. When the failed
// streams took SpanTimeout in all, the search ends, because archiving waits for
// it; next is then the stream behind the last failed one, where the next pass
// must start so that the streams behind it get their turn.
func (c *Compactor) findCandidates(ctx context.Context, status catalog.Status, now time.Time) (candidates []compactionCandidate, more bool, next *compactionPosition, err error) {
	maxSpans, maxInputBytes, _, maxFailedTime := c.bounds()
	contract := status.Contract
	targetMS := c.TargetWindow.Milliseconds()

	var out []compactionCandidate
	if len(status.Coverage) == 0 {
		return nil, false, nil, nil
	}
	var failures []error
	failed := 0
	var failedTime time.Duration
	joined := func() error {
		if failed > len(failures) {
			return errors.Join(append(failures, fmt.Errorf("and %d more failed selections", failed-len(failures)))...)
		}
		return errors.Join(failures...)
	}
	first, resumeMS := c.resumeIn(status.Coverage)
	for i := range len(status.Coverage) + 1 {
		if err := ctx.Err(); err != nil {
			return nil, false, nil, errors.Join(joined(), err)
		}
		// The first stream comes twice: from the resume time on, and at the
		// end the part before it.
		stream := status.Coverage[(first+i)%len(status.Coverage)]
		starts := timeRange{math.MinInt64, math.MaxInt64}
		if i == 0 {
			starts.from = resumeMS
		} else if i == len(status.Coverage) {
			starts.to = resumeMS
		}
		started := time.Now()
		more, err := c.findStreamCandidates(ctx, contract, stream, starts, now, targetMS, maxSpans, maxInputBytes, &out)
		if err != nil {
			err = fmt.Errorf("select windows of tenant %s source %s: %w", stream.Tenant, stream.SourceID, err)
			if stopsCompaction(ctx, err) {
				return nil, false, nil, errors.Join(joined(), err)
			}
			if failed++; len(failures) < maxReportedSearchFailures {
				failures = append(failures, err)
			}
			if failedTime += time.Since(started); failedTime >= maxFailedTime {
				behind := status.Coverage[(first+i+1)%len(status.Coverage)]
				return out, false, &compactionPosition{tenant: behind.Tenant, sourceID: behind.SourceID, ms: math.MinInt64}, joined()
			}
		}
		if more {
			return out, true, nil, joined()
		}
	}
	return out, false, nil, joined()
}

// timeRange is the half-open range [from, to) in milliseconds.
type timeRange struct{ from, to int64 }

// findStreamCandidates adds the candidates of one stream whose start lies in
// starts.
func (c *Compactor) findStreamCandidates(ctx context.Context, contract catalog.Contract, stream catalog.StreamCoverage, starts timeRange, now time.Time, targetMS int64, maxSpans int, maxInputBytes int64, out *[]compactionCandidate) (bool, error) {
	eligibleEnd := stream.End
	if c.MinAge > 0 {
		cutoff := ((now.UnixMilli() - c.MinAge.Milliseconds()) / contract.WindowMS) * contract.WindowMS
		if cutoff < eligibleEnd {
			eligibleEnd = cutoff
		}
	}
	if eligibleEnd <= stream.Start || starts.from >= eligibleEnd || starts.to <= stream.Start {
		return false, nil
	}
	firstBucket := contract.CoverageStart + ((stream.Start-contract.CoverageStart)/targetMS)*targetMS
	lastCompleteEnd := contract.CoverageStart + ((eligibleEnd-contract.CoverageStart)/targetMS)*targetMS
	if lastCompleteEnd <= firstBucket {
		return false, nil
	}
	// The buckets that starts cuts are read whole, because their windows decide
	// how the bucket is divided into candidates.
	if starts.from > firstBucket {
		firstBucket += ((starts.from - firstBucket) / targetMS) * targetMS
	}
	searchEnd := lastCompleteEnd
	if starts.to < lastCompleteEnd {
		searchEnd = min(lastCompleteEnd, firstBucket+((starts.to-firstBucket+targetMS-1)/targetMS)*targetMS)
	}
	chunkBuckets := max(int64(1), (512*contract.WindowMS)/targetMS)
	chunkMS := chunkBuckets * targetMS

	for cursor := firstBucket; cursor < searchEnd; {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		// A cursor inside a bucket, behind a cut of selectStreamRange, first
		// reads the rest of that bucket.
		hi := min(searchEnd, bucketEnd(contract, cursor, targetMS)+chunkMS-targetMS)
		wins, nextCursor, err := c.selectStreamRange(ctx, contract, stream.Tenant, stream.SourceID, max(cursor, stream.Start), hi, targetMS)
		if err != nil {
			return false, err
		}
		more := c.collectBucketCandidates(contract, stream, starts, wins, targetMS, lastCompleteEnd, maxSpans, maxInputBytes, out)
		if more {
			return true, nil
		}
		cursor = nextCursor
	}
	return false, nil
}

// bucketEnd returns the end of the TargetWindow bucket that holds ms, which is
// not before the coverage start.
func bucketEnd(contract catalog.Contract, ms, targetMS int64) int64 {
	return contract.CoverageStart + ((ms-contract.CoverageStart)/targetMS+1)*targetMS
}

// selectStreamRange queries a single stream's windows in [lo, hi), halving the
// queried range if a dense interval hits CatalogPlan limits. It cuts between
// buckets, and inside a bucket only when lo and hi lie in the same one. The
// cuts inside a bucket then do not depend on where the search started, so
// every search divides the bucket into the same candidates.
func (c *Compactor) selectStreamRange(ctx context.Context, contract catalog.Contract, tenant, sourceID string, lo, hi, targetMS int64) ([]catalog.Window, int64, error) {
	windowMS := contract.WindowMS
	for {
		plan, err := c.Catalog.Select(ctx, catalog.Selection{
			Tenant:       tenant,
			SourceID:     sourceID,
			Start:        lo,
			End:          hi,
			MaxWindows:   catalog.MaxCompactedWindows,
			MaxPacks:     catalog.MaxCompactedWindows * 4,
			MaxPlanBytes: 32 << 20,
		})
		if err == nil {
			return plan.Windows, hi, nil
		}
		if querylimit.Reason(err) != querylimit.CatalogPlan || hi-lo <= windowMS {
			return nil, lo, err
		}
		half := lo + (hi-lo)/2
		if firstEnd := bucketEnd(contract, lo, targetMS); hi > firstEnd {
			hi = max(firstEnd, bucketEnd(contract, half, targetMS)-targetMS)
		} else {
			hi = lo + max(windowMS, (half-lo)/windowMS*windowMS)
		}
	}
}

func (c *Compactor) collectBucketCandidates(contract catalog.Contract, stream catalog.StreamCoverage, starts timeRange, wins []catalog.Window, targetMS, lastCompleteEnd int64, maxSpans int, maxInputBytes int64, out *[]compactionCandidate) bool {
	if len(wins) == 0 {
		return false
	}
	// Group returned windows by their aligned TargetWindow bucket.
	var bucketWins []catalog.Window
	var curBucket int64 = -1
	flush := func() bool {
		if len(bucketWins) < 2 {
			bucketWins = bucketWins[:0]
			return false
		}
		for _, g := range partitionCandidateGroups(stream.Tenant, stream.SourceID, bucketWins, maxInputBytes) {
			if g.start < starts.from || g.start >= starts.to || c.isSkipped(candidateSkipKey(contract, g)) {
				continue
			}
			if len(*out) >= maxSpans {
				return true
			}
			*out = append(*out, g)
		}
		bucketWins = bucketWins[:0]
		return false
	}
	for _, w := range wins {
		if w.SourceID != stream.SourceID || w.Start < stream.Start {
			continue
		}
		bucketStart := contract.CoverageStart + ((w.Start-contract.CoverageStart)/targetMS)*targetMS
		bucketEnd := bucketStart + targetMS
		if bucketEnd > lastCompleteEnd || w.End > bucketEnd {
			continue
		}
		if curBucket != bucketStart {
			if flush() {
				return true
			}
			curBucket = bucketStart
		}
		bucketWins = append(bucketWins, w)
	}
	return flush()
}

// partitionCandidateGroups splits contiguous windows into maximal sub-groups
// of >= 2 windows that each fit within maxInputBytes and
// catalog.MaxCompactedWindows. Single already-compacted spans are never
// re-selected, avoiding futile re-packing loops on high-cardinality spans.
func partitionCandidateGroups(tenant, sourceID string, wins []catalog.Window, maxInputBytes int64) []compactionCandidate {
	var out []compactionCandidate
	for i := 0; i < len(wins); {
		var group []catalog.Window
		var bytes int64
		for i < len(wins) && len(group) < catalog.MaxCompactedWindows {
			wBytes := windowPackBytes(wins[i])
			if len(group) > 0 && bytes+wBytes > maxInputBytes {
				break
			}
			if len(group) == 0 && wBytes > maxInputBytes {
				i++
				break
			}
			group = append(group, wins[i])
			bytes += wBytes
			i++
		}
		if len(group) < 2 {
			continue
		}
		out = append(out, compactionCandidate{
			tenant:   tenant,
			sourceID: sourceID,
			start:    group[0].Start,
			end:      group[len(group)-1].End,
			windows:  group,
		})
	}
	return out
}

func windowPackBytes(w catalog.Window) int64 {
	var total int64
	for _, p := range w.Packs {
		total += p.DataBytes + p.IndexBytes
	}
	return total
}

// compactCandidate compacts one candidate span, automatically subdividing on
// errCompactionSampleLimit so dense buckets still compact into smaller spans
// instead of permanently blocking subsequent buckets and streams.
func (c *Compactor) compactCandidate(ctx context.Context, repoCompactor catalog.Compactor, contract catalog.Contract, cand compactionCandidate, out *CompactResult) error {
	err := c.compactSpan(ctx, repoCompactor, contract, cand, out)
	if !errors.Is(err, errCompactionSampleLimit) {
		return err
	}
	if len(cand.windows) <= 2 {
		c.markSkipped(candidateSkipKey(contract, cand))
		slog.Warn("skipping uncompactable window pair exceeding sample limit",
			"tenant", cand.tenant, "source", cand.sourceID,
			"start_ms", cand.start, "end_ms", cand.end, "windows", len(cand.windows))
		return nil
	}
	beforeSpans := out.Spans
	mid := len(cand.windows) / 2
	if mid < 2 {
		mid = 2
	}
	left := compactionCandidate{
		tenant:   cand.tenant,
		sourceID: cand.sourceID,
		start:    cand.windows[0].Start,
		end:      cand.windows[mid-1].End,
		windows:  cand.windows[:mid],
	}
	// A failure in the left half does not stop the right one, but a timeout
	// does: each half has its own, so a store that hangs would cost one for
	// every half.
	failure := c.compactCandidate(ctx, repoCompactor, contract, left, out)
	if failure != nil && (stopsCompaction(ctx, failure) || errors.Is(failure, context.DeadlineExceeded)) {
		return failure
	}
	if len(cand.windows)-mid >= 2 {
		right := compactionCandidate{
			tenant:   cand.tenant,
			sourceID: cand.sourceID,
			start:    cand.windows[mid].Start,
			end:      cand.windows[len(cand.windows)-1].End,
			windows:  cand.windows[mid:],
		}
		failure = errors.Join(failure, c.compactCandidate(ctx, repoCompactor, contract, right, out))
	}
	if failure != nil {
		return failure
	}
	if out.Spans == beforeSpans {
		c.markSkipped(candidateSkipKey(contract, cand))
	}
	return nil
}

func (c *Compactor) compactSpan(ctx context.Context, repoCompactor catalog.Compactor, contract catalog.Contract, cand compactionCandidate, out *CompactResult) error {
	_, _, maxSamples, spanTimeout := c.bounds()
	spanCtx, cancel := context.WithTimeout(ctx, spanTimeout)
	defer cancel()

	tenant, err := pack.ParseTenant(cand.tenant)
	if err != nil {
		return err
	}
	expectedDigests := make([]string, len(cand.windows))
	var oldPacks int
	var oldBytes int64
	for i, w := range cand.windows {
		d, err := catalog.PublicationDigest(contract, w.Publication)
		if err != nil {
			return err
		}
		expectedDigests[i] = d
		oldPacks += len(w.Packs)
		oldBytes += windowPackBytes(w)
	}

	// Empty windows collapse into a single empty span without any object I/O.
	if oldPacks == 0 {
		return c.commitCompaction(spanCtx, repoCompactor, catalog.Compaction{
			Tenant:          cand.tenant,
			SourceID:        cand.sourceID,
			Start:           cand.start,
			End:             cand.end,
			ExpectedDigests: expectedDigests,
		}, len(cand.windows), 0, 0, 0, out)
	}

	sourceSeries, expectedSamples, err := c.loadSourceSpan(spanCtx, tenant, cand.windows, maxSamples)
	if err != nil {
		return err
	}
	if c.Hook != nil {
		if err := c.Hook("loaded"); err != nil {
			return err
		}
	}

	// Build, stage (record pending -> PUT -> read-back byte comparison), and
	// independently verify compacted packs before the catalog transaction.
	limits := normalizePackLimits(c.PackLimits)
	cfg := Config{PackLimits: limits, IndexEncoding: c.IndexEncoding, Memory: c.Memory, Hook: c.Hook}
	hooks := newPackLedgerHooks(c.Catalog, cand.tenant)
	var refs []catalog.PackRef
	var newBytes int64
	verified := newWindowVerifier(c.Memory, nil, cand.start, cand.end)
	defer c.Memory.setVerifier(0)

	_, err = pack.BuildCompactedPacks(tenant, cand.start, cand.end, sourceSeries, limits, catalog.MaxPacksPerWindow, func(idx *pack.Index, data []byte) error {
		if err := spanCtx.Err(); err != nil {
			return err
		}
		ref, gotIndex, gotData, err := uploadAndReadBackPack(spanCtx, c.Store, hooks, cfg, idx, data)
		if err != nil {
			return err
		}
		// Independently decode the read-back bytes through the query read path
		// rather than trusting the builder's in-memory state.
		if err := verifyReadBackPack(tenant, cand.start, cand.end, ref, gotIndex, gotData, verified); err != nil {
			return err
		}
		refs = append(refs, ref)
		newBytes += ref.DataBytes + ref.IndexBytes
		return nil
	})
	if err != nil {
		return err
	}
	verified.deduplicate()
	if err := compareSampleMaps(expectedSamples, verified.samples, expectedSeriesNames(sourceSeries), verified.names); err != nil {
		return fmt.Errorf("compaction independent verification failed: %w", err)
	}
	if c.Hook != nil {
		if err := c.Hook("verified"); err != nil {
			return err
		}
	}
	return c.commitCompaction(spanCtx, repoCompactor, catalog.Compaction{
		Tenant:          cand.tenant,
		SourceID:        cand.sourceID,
		Start:           cand.start,
		End:             cand.end,
		ExpectedDigests: expectedDigests,
		Packs:           refs,
	}, len(cand.windows), oldPacks, oldBytes, newBytes, out)
}

func (c *Compactor) commitCompaction(ctx context.Context, repoCompactor catalog.Compactor, comp catalog.Compaction, replacedWindows, oldPacks int, oldBytes, newBytes int64, out *CompactResult) error {
	if _, err := repoCompactor.CompactWindows(ctx, comp); err != nil {
		return err
	}
	out.Spans++
	out.ReplacedWindows += replacedWindows
	out.OldPacks += oldPacks
	out.NewPacks += len(comp.Packs)
	out.OldBytes += oldBytes
	out.NewBytes += newBytes
	return nil
}

type compactSeriesAcc struct {
	labels     map[string]string
	nativeName []byte
	samples    []pack.DecimalSample
}

// loadSourceSpan downloads, checksum-verifies, clips, and deduplicates all
// samples of windows within maxSamples.
func (c *Compactor) loadSourceSpan(ctx context.Context, tenant pack.Tenant, windows []catalog.Window, maxSamples int) ([]pack.CompactedSeries, map[string][]sample, error) {
	byKey := map[string]*compactSeriesAcc{}
	physicalRows := 0
	for _, w := range windows {
		if err := c.loadSourceWindow(ctx, tenant, w, maxSamples, &physicalRows, byKey); err != nil {
			return nil, nil, err
		}
	}
	return finalizeCompactedSpan(byKey)
}

func (c *Compactor) loadSourceWindow(ctx context.Context, tenant pack.Tenant, w catalog.Window, maxSamples int, physicalRows *int, byKey map[string]*compactSeriesAcc) error {
	winByKey := map[string]*compactSeriesAcc{}
	for _, ref := range w.Packs {
		if err := c.loadSourcePack(ctx, tenant, w, ref, maxSamples, physicalRows, winByKey); err != nil {
			return err
		}
	}
	// Deduplicate per source window (matching each window's independent
	// visibility semantics) before appending into the span.
	return appendDeduplicatedWindow(byKey, winByKey)
}

// appendDeduplicatedWindow deduplicates the series of one window and appends
// them to the series of a span.
func appendDeduplicatedWindow(byKey, winByKey map[string]*compactSeriesAcc) error {
	for key, acc := range winByKey {
		if len(acc.samples) == 0 {
			continue
		}
		deduped, err := pack.DeduplicateDecimalSamples(acc.samples)
		if err != nil {
			return err
		}
		dst := byKey[key]
		if dst == nil {
			byKey[key] = &compactSeriesAcc{labels: acc.labels, nativeName: acc.nativeName, samples: deduped}
			continue
		}
		if string(dst.nativeName) != string(acc.nativeName) {
			return errors.New("inconsistent native name ordering across compacted windows")
		}
		dst.samples = append(dst.samples, deduped...)
	}
	return nil
}

// indexAgrees compares the index of a committed pack with its window and its
// reference in the catalog.
func indexAgrees(idx *pack.Index, tenant pack.Tenant, w catalog.Window, ref catalog.PackRef) bool {
	return idx.Tenant == tenant && idx.Start == w.Start && idx.End == w.End && idx.Size == ref.DataBytes && idx.SHA256 == ref.DataSHA256 && ref.Names.Agree(idx.Series)
}

func (c *Compactor) loadSourcePack(ctx context.Context, tenant pack.Tenant, w catalog.Window, ref catalog.PackRef, maxSamples int, physicalRows *int, winByKey map[string]*compactSeriesAcc) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idxData, err := objectstore.GetAtMost(ctx, c.Store, ref.IndexKey, ref.IndexBytes)
	if err != nil {
		return fmt.Errorf("read source index %q: %w", ref.IndexKey, err)
	}
	if int64(len(idxData)) != ref.IndexBytes || pack.Sum(idxData) != ref.IndexSHA256 {
		return errors.New("source index length or checksum mismatch")
	}
	idx, err := pack.ParseIndex(idxData, pack.Limits{})
	if err != nil {
		return fmt.Errorf("parse source index %q: %w", ref.IndexKey, err)
	}
	if !indexAgrees(idx, tenant, w, ref) {
		return errors.New("source index disagrees with committed catalog descriptor")
	}
	packData, err := objectstore.GetAtMost(ctx, c.Store, ref.DataKey, ref.DataBytes)
	if err != nil {
		return fmt.Errorf("read source pack %q: %w", ref.DataKey, err)
	}
	if int64(len(packData)) != ref.DataBytes || pack.Sum(packData) != ref.DataSHA256 {
		return errors.New("source pack length or checksum mismatch")
	}
	return appendSourcePackSeries(idx, packData, maxSamples, physicalRows, winByKey)
}

func appendSourcePackSeries(idx *pack.Index, packData []byte, maxSamples int, physicalRows *int, winByKey map[string]*compactSeriesAcc) error {
	for si, s := range idx.Series {
		keyBytes, err := pack.CanonicalSeriesKey(s.Labels)
		if err != nil {
			return err
		}
		key := string(keyBytes)
		acc := winByKey[key]
		if acc == nil {
			acc = &compactSeriesAcc{labels: s.Labels, nativeName: append([]byte(nil), s.NativeName...)}
			winByKey[key] = acc
		} else if string(acc.nativeName) != string(s.NativeName) {
			return errors.New("inconsistent native name ordering across source packs")
		}
		for bi, b := range s.Blocks {
			rows, err := pack.ExtractBlockSamples(idx, si, bi, packData[b.Offset:b.Offset+b.Length])
			if err != nil {
				return fmt.Errorf("extract source block: %w", err)
			}
			if len(rows) == 0 {
				continue
			}
			if len(rows) > maxSamples-*physicalRows {
				return errCompactionSampleLimit
			}
			*physicalRows += len(rows)
			acc.samples = append(acc.samples, rows...)
		}
	}
	return nil
}

func finalizeCompactedSpan(byKey map[string]*compactSeriesAcc) ([]pack.CompactedSeries, map[string][]sample, error) {
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	outSeries := make([]pack.CompactedSeries, 0, len(keys))
	expected := make(map[string][]sample, len(keys))
	for _, k := range keys {
		acc := byKey[k]
		deduped, err := pack.DeduplicateDecimalSamples(acc.samples)
		if err != nil {
			return nil, nil, err
		}
		if len(deduped) == 0 {
			continue
		}
		outSeries = append(outSeries, pack.CompactedSeries{
			Labels:     acc.labels,
			NativeName: acc.nativeName,
			Samples:    deduped,
		})
		exp := make([]sample, len(deduped))
		for i, ds := range deduped {
			exp[i] = sample{timestamp: ds.Timestamp, value: ds.Float64()}
		}
		expected[k] = exp
	}
	return outSeries, expected, nil
}

func sameSampleFloat(a, b float64) bool {
	if math.IsNaN(a) || math.IsNaN(b) {
		return decimal.IsStaleNaN(a) && decimal.IsStaleNaN(b)
	}
	if a == 0 && b == 0 {
		return true
	}
	return math.Float64bits(a) == math.Float64bits(b)
}

// uploadAndReadBackPack records pending keys (and any multipart upload ID),
// PUTs payload and index, reads both back, compares every byte, and returns the
// read-back bytes for independent decode verification without issuing a second GET.
func uploadAndReadBackPack(ctx context.Context, blobs objectstore.BlobStore, hooks packLedgerHooks, cfg Config, idx *pack.Index, data []byte) (catalog.PackRef, []byte, []byte, error) {
	return uploadPackReadBack(ctx, blobs, hooks, cfg, idx, data)
}

func verifyReadBackPack(tenant pack.Tenant, start, end int64, ref catalog.PackRef, indexData, packData []byte, verifier *windowVerifier) error {
	idx, err := pack.ParseIndex(indexData, pack.Limits{})
	if err != nil {
		return fmt.Errorf("verify compacted index: %w", err)
	}
	if idx.Tenant != tenant || idx.Start != start || idx.End != end || idx.Size != ref.DataBytes || idx.SHA256 != ref.DataSHA256 || !ref.Names.Agree(idx.Series) {
		return errors.New("compacted index disagrees with committed span metadata")
	}
	return verifier.addPack(idx, packData)
}

func expectedSeriesNames(series []pack.CompactedSeries) map[string]string {
	out := make(map[string]string, len(series))
	for _, s := range series {
		key, _ := json.Marshal(s.Labels)
		out[string(key)] = string(s.NativeName)
	}
	return out
}

func compareSampleMaps(expected, actual map[string][]sample, expectedNames, actualNames map[string]string) error {
	if len(expected) != len(actual) {
		return fmt.Errorf("series count differs: got %d, want %d", len(actual), len(expected))
	}
	for key, wantRows := range expected {
		gotRows, ok := actual[key]
		if !ok {
			return fmt.Errorf("missing compacted series %s", key)
		}
		if expectedNames[key] != actualNames[key] {
			return fmt.Errorf("compacted series native name differs for %s", key)
		}
		if len(gotRows) != len(wantRows) {
			return fmt.Errorf("sample count differs for %s: got %d, want %d", key, len(gotRows), len(wantRows))
		}
		for i, want := range wantRows {
			if gotRows[i].timestamp != want.timestamp || !sameSampleFloat(gotRows[i].value, want.value) {
				return fmt.Errorf("sample mismatch for %s at index %d: got (%d,%v), want (%d,%v)", key, i, gotRows[i].timestamp, gotRows[i].value, want.timestamp, want.value)
			}
		}
	}
	return nil
}
