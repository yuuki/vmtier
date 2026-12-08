package archive

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

const (
	defaultCompactionMaxSpansPerPass = 4
	defaultCompactionMaxInputBytes   = 128 << 20
	defaultCompactionMaxSamples      = 5000000
	defaultCompactionSpanTimeout     = 2 * time.Minute
)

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
	SpanTimeout   time.Duration
	Memory        *MemoryStats
	// Hook is for failure-injection tests. It is never enabled by the CLI.
	Hook func(stage string) error
	// now is the clock for MinAge; tests may replace it.
	now func() time.Time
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
// packs, uploads and reads them back, and switches each span atomically.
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
	if targetMS < 2*status.Contract.WindowMS || targetMS%status.Contract.WindowMS != 0 {
		return out, fmt.Errorf("compaction_window (%s) must be a whole multiple >= 2 of window (%dms)", c.TargetWindow, status.Contract.WindowMS)
	}
	now := time.Now()
	if c.now != nil {
		now = c.now()
	}
	candidates, more, err := c.findCandidates(ctx, status, now)
	if err != nil {
		return out, err
	}
	out.More = more
	for _, cand := range candidates {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		if err := c.compactSpan(ctx, repoCompactor, status.Contract, cand, &out); err != nil {
			return out, err
		}
	}
	return out, nil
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

type compactionCandidate struct {
	tenant   string
	sourceID string
	start    int64
	end      int64
	windows  []catalog.Window
}

// findCandidates scans streams for aligned TargetWindow buckets that contain
// multiple windows (or a consolidatable multi-pack window) older than MinAge.
func (c *Compactor) findCandidates(ctx context.Context, status catalog.Status, now time.Time) ([]compactionCandidate, bool, error) {
	maxSpans, maxInputBytes, _, _ := c.bounds()
	contract := status.Contract
	targetMS := c.TargetWindow.Milliseconds()
	limits := c.PackLimits
	if limits.MaxPackBytes == 0 {
		limits = pack.DefaultLimits()
	}

	var out []compactionCandidate
	for _, stream := range status.Coverage {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		eligibleEnd := stream.End
		if c.MinAge > 0 {
			cutoff := ((now.UnixMilli() - c.MinAge.Milliseconds()) / contract.WindowMS) * contract.WindowMS
			if cutoff < eligibleEnd {
				eligibleEnd = cutoff
			}
		}
		if eligibleEnd <= stream.Start {
			continue
		}
		firstBucket := contract.CoverageStart + ((stream.Start-contract.CoverageStart)/targetMS)*targetMS
		for bucketStart := firstBucket; bucketStart+targetMS <= eligibleEnd; bucketStart += targetMS {
			spanStart := max(bucketStart, stream.Start)
			spanEnd := bucketStart + targetMS
			if spanEnd-spanStart < contract.WindowMS {
				continue
			}
			groups, err := c.bucketCandidates(ctx, stream.Tenant, stream.SourceID, spanStart, spanEnd, maxInputBytes, limits)
			if err != nil {
				return nil, false, err
			}
			for _, g := range groups {
				if len(out) >= maxSpans {
					return out, true, nil
				}
				out = append(out, g)
			}
		}
	}
	return out, false, nil
}

func (c *Compactor) bucketCandidates(ctx context.Context, tenant, sourceID string, spanStart, spanEnd, maxInputBytes int64, limits pack.Limits) ([]compactionCandidate, error) {
	plan, err := c.Catalog.Select(ctx, catalog.Selection{
		Tenant:       tenant,
		Start:        spanStart,
		End:          spanEnd,
		MaxWindows:   catalog.MaxCompactedWindows,
		MaxPacks:     catalog.MaxCompactedWindows * 4,
		MaxPlanBytes: 16 << 20,
	})
	if err != nil {
		return nil, err
	}
	var wins []catalog.Window
	for _, w := range plan.Windows {
		if w.SourceID == sourceID && w.Start >= spanStart && w.End <= spanEnd {
			wins = append(wins, w)
		}
	}
	if len(wins) == 0 {
		return nil, nil
	}
	if len(wins) == 1 && len(wins[0].Packs) <= 1 {
		return nil, nil
	}
	return partitionCandidateGroups(tenant, sourceID, wins, maxInputBytes, limits), nil
}

// partitionCandidateGroups splits contiguous windows into maximal sub-groups
// that each fit within maxInputBytes and catalog.MaxCompactedWindows and
// reduce either window rows or pack count.
func partitionCandidateGroups(tenant, sourceID string, wins []catalog.Window, maxInputBytes int64, limits pack.Limits) []compactionCandidate {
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
		if len(group) == 0 {
			continue
		}
		if len(group) == 1 {
			dataBytes, indexBytes := windowSplitBytes(group[0])
			if len(group[0].Packs) <= 1 || dataBytes > limits.MaxPackBytes || indexBytes > limits.MaxIndexBytes {
				continue
			}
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

func windowSplitBytes(w catalog.Window) (dataBytes, indexBytes int64) {
	for _, p := range w.Packs {
		dataBytes += p.DataBytes
		indexBytes += p.IndexBytes
	}
	return dataBytes, indexBytes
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
	cfg := Config{PackLimits: c.PackLimits, Memory: c.Memory, Hook: c.Hook}
	record := func(rctx context.Context, objects []catalog.PendingObject) error {
		return c.Catalog.RecordPendingObjects(rctx, cand.tenant, objects)
	}
	var refs []catalog.PackRef
	var newBytes int64
	verified := newWindowVerifier(c.Memory, cand.start, cand.end)
	defer c.Memory.setVerifier(0)

	_, err = pack.BuildCompactedPacks(tenant, cand.start, cand.end, sourceSeries, c.PackLimits, catalog.MaxPacksPerWindow, func(idx *pack.Index, data []byte) error {
		if err := spanCtx.Err(); err != nil {
			return err
		}
		ref, gotIndex, gotData, err := uploadAndReadBackPack(spanCtx, c.Store, record, cfg, idx, data)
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
	if len(cand.windows) == 1 && len(refs) >= oldPacks {
		// Compaction did not shrink this single multi-pack window; leave
		// staged objects for orphan GC and skip the catalog transaction.
		return nil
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
	for key, acc := range winByKey {
		if len(acc.samples) == 0 {
			continue
		}
		deduped, err := deduplicateDecimalSamples(acc.samples)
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

func (c *Compactor) loadSourcePack(ctx context.Context, tenant pack.Tenant, w catalog.Window, ref catalog.PackRef, maxSamples int, physicalRows *int, winByKey map[string]*compactSeriesAcc) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	idxData, err := c.Store.Get(ctx, ref.IndexKey)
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
	if idx.Tenant != tenant || idx.Start != w.Start || idx.End != w.End || idx.Size != ref.DataBytes || idx.SHA256 != ref.DataSHA256 {
		return errors.New("source index disagrees with committed catalog descriptor")
	}
	packData, err := c.Store.Get(ctx, ref.DataKey)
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
				return errors.New("compaction sample limit exceeded")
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
		deduped, err := deduplicateDecimalSamples(acc.samples)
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

// deduplicateDecimalSamples applies the pinned VictoriaMetrics 1 ms
// deduplicator while preserving each surviving sample's exact native
// (Value, Scale) decimal pair.
func deduplicateDecimalSamples(rows []pack.DecimalSample) ([]pack.DecimalSample, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].Timestamp < rows[j].Timestamp })
	ts := make([]int64, len(rows))
	vs := make([]float64, len(rows))
	for i, r := range rows {
		ts[i] = r.Timestamp
		vs[i] = r.Float64()
	}
	dts, dvs := storage.DeduplicateSamples(ts, vs, 1)
	out := make([]pack.DecimalSample, 0, len(dts))
	srcIdx := 0
	for i := range dts {
		wantTS, wantV := dts[i], dvs[i]
		for srcIdx < len(rows) && rows[srcIdx].Timestamp < wantTS {
			srcIdx++
		}
		matched := false
		for j := srcIdx; j < len(rows) && rows[j].Timestamp == wantTS; j++ {
			if sameSampleFloat(rows[j].Float64(), wantV) {
				out = append(out, rows[j])
				matched = true
				break
			}
		}
		if !matched {
			return nil, errors.New("deduplicated sample did not match any source decimal sample")
		}
	}
	return out, nil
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

// uploadAndReadBackPack records pending keys, PUTs payload and index, reads
// both back, compares every byte, and returns the read-back bytes for
// independent decode verification without issuing a second GET.
func uploadAndReadBackPack(ctx context.Context, blobs objectstore.BlobStore, record func(context.Context, []catalog.PendingObject) error, cfg Config, idx *pack.Index, data []byte) (catalog.PackRef, []byte, []byte, error) {
	return uploadPackReadBack(ctx, blobs, record, cfg, idx, data)
}

func verifyReadBackPack(tenant pack.Tenant, start, end int64, ref catalog.PackRef, indexData, packData []byte, verifier *windowVerifier) error {
	idx, err := pack.ParseIndex(indexData, pack.Limits{})
	if err != nil {
		return fmt.Errorf("verify compacted index: %w", err)
	}
	if idx.Tenant != tenant || idx.Start != start || idx.End != end || idx.Size != ref.DataBytes || idx.SHA256 != ref.DataSHA256 {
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
