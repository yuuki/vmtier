package archive

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
)

// MaxBackfillWindows bounds the base windows of one backfill range.
const MaxBackfillWindows = catalog.MaxCompactedWindows

// ErrBackfillConflict reports that the source holds another value for a
// sample that Cold already stores. A backfill only adds samples.
var ErrBackfillConflict = errors.New("source holds another value for a stored sample; a backfill only adds samples")

// Backfiller adds the samples that an administrator wrote to a source after
// its windows were published to those windows (ADR 0023). For every stored
// window of [Start, End) it exports the window from the source with the
// archiver's verification, merges the export with the stored samples, and
// replaces the window with packs that hold the union. A stored sample is
// never removed or changed: a window whose source holds another value for a
// stored sample fails, and a sample that the source no longer holds stays.
//
// The staging follows the durability contract of publication and compaction:
// every key is recorded before its PUT, each object is read back and compared,
// the read-back packs are decoded independently, and one catalog transaction
// switches the window. Superseded objects move to the object ledger as
// retired.
type Backfiller struct {
	Store   objectstore.BlobStore
	Catalog catalog.Repository
	// Config is the archive configuration. StartMS and EndMS are ignored.
	Config           Config
	Tenant, SourceID string
	// Start and End select whole stored windows, in epoch milliseconds.
	Start, End int64
	// DryRun exports, verifies and compares, but stages and commits nothing.
	DryRun bool
	// MaxInputBytes bounds the stored packs of one window; MaxSamples bounds
	// the stored and exported rows of one window together.
	MaxInputBytes int64
	MaxSamples    int
	WindowTimeout time.Duration
	// now is the clock of the retention check; tests may replace it.
	now func() time.Time
}

// BackfillResult summarizes one backfill run.
type BackfillResult struct {
	// Windows counts the stored windows of the range; ReplacedWindows counts
	// those that gained a sample (with DryRun: those that would).
	Windows         int    `json:"windows"`
	ReplacedWindows int    `json:"replaced_windows"`
	AddedSamples    uint64 `json:"added_samples"`
	AddedSeries     int    `json:"added_series"`
	OldPacks        int    `json:"old_packs"`
	NewPacks        int    `json:"new_packs"`
	OldBytes        int64  `json:"old_bytes"`
	NewBytes        int64  `json:"new_bytes"`
	DryRun          bool   `json:"dry_run"`
}

type backfillRun struct {
	b        *Backfiller
	cfg      Config
	repo     catalog.Backfiller
	contract catalog.Contract
	source   Source
	tenant   pack.Tenant
	out      *BackfillResult
}

// Run backfills every stored window of [Start, End) in time order. It stops
// at the first failure; the windows before it stay replaced, and a later run
// of the same range continues, because a window without new samples is left
// unchanged.
func (b *Backfiller) Run(ctx context.Context) (BackfillResult, error) {
	out := BackfillResult{DryRun: b.DryRun}
	run, err := b.prepare(ctx, &out)
	if err != nil {
		return out, err
	}
	windows, err := run.storedWindows(ctx)
	if err != nil {
		return out, err
	}
	for _, w := range windows {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		if err := run.backfillWindow(ctx, w); err != nil {
			return out, fmt.Errorf("backfill tenant %s source %s window [%d,%d): %w", b.Tenant, b.SourceID, w.Start, w.End, err)
		}
		out.Windows++
	}
	return out, nil
}

func (b *Backfiller) clock() time.Time {
	if b.now != nil {
		return b.now()
	}
	return time.Now()
}

func (b *Backfiller) prepare(ctx context.Context, out *BackfillResult) (*backfillRun, error) {
	cfg, err := (&Archiver{Store: b.Store, Catalog: b.Catalog, Config: b.Config}).passConfig()
	if err != nil {
		return nil, err
	}
	repo, ok := b.Catalog.(catalog.Backfiller)
	if !ok {
		return nil, errors.New("catalog repository does not support backfill")
	}
	state, err := b.Catalog.Status(ctx)
	if err != nil {
		return nil, err
	}
	if !catalog.ContractCovers(state.Contract, archiveContract(cfg)) {
		return nil, errors.New("catalog contract differs from archive configuration")
	}
	if cfg.Groups == nil {
		cfg.Groups = &GroupHints{}
	}
	run := &backfillRun{b: b, cfg: cfg, repo: repo, contract: state.Contract, out: out}
	if run.tenant, err = pack.ParseTenant(b.Tenant); err != nil {
		return nil, err
	}
	stream, err := run.selectStream(state)
	if err != nil {
		return nil, err
	}
	return run, b.checkRange(state.Contract, stream)
}

// selectStream sets the configured source of the run and returns the
// coverage of its stream.
func (r *backfillRun) selectStream(state catalog.Status) (catalog.StreamCoverage, error) {
	for _, s := range r.cfg.Sources {
		if s.ID == r.b.SourceID {
			r.source = s
		}
	}
	for _, s := range state.Coverage {
		if r.source.ID != "" && s.Tenant == r.tenant.String() && s.SourceID == r.b.SourceID {
			return s, nil
		}
	}
	return catalog.StreamCoverage{}, errors.New("backfill requires a configured tenant and source of the catalog")
}

// checkRange requires whole windows inside the published range of the stream.
func (b *Backfiller) checkRange(contract catalog.Contract, stream catalog.StreamCoverage) error {
	w := contract.WindowMS
	if b.Start >= b.End || (b.Start-contract.CoverageStart)%w != 0 || (b.End-contract.CoverageStart)%w != 0 {
		return fmt.Errorf("backfill range must be whole windows of %dms from the coverage origin %d", w, contract.CoverageStart)
	}
	if (b.End-b.Start)/w > MaxBackfillWindows {
		return fmt.Errorf("backfill range exceeds %d windows; run several ranges", MaxBackfillWindows)
	}
	if b.Start < stream.Start || b.End > stream.End {
		return fmt.Errorf("backfill range [%d,%d) is outside the published range [%d,%d) of the stream", b.Start, b.End, stream.Start, stream.End)
	}
	return nil
}

// storedWindows returns the stored windows that partition [Start, End).
// A compacted span that reaches outside the range is refused with its bounds,
// because a replacement always covers a whole stored window.
func (r *backfillRun) storedWindows(ctx context.Context) ([]catalog.Window, error) {
	plan, err := r.b.Catalog.Select(ctx, catalog.Selection{
		Tenant: r.tenant.String(), SourceID: r.b.SourceID, Start: r.b.Start, End: r.b.End,
		MaxWindows: MaxBackfillWindows, MaxPacks: MaxBackfillWindows * 4, MaxPlanBytes: 32 << 20,
	})
	if err != nil {
		return nil, err
	}
	cursor := r.b.Start
	for _, w := range plan.Windows {
		if w.Start < r.b.Start || w.End > r.b.End {
			return nil, fmt.Errorf("stored span [%d,%d) reaches outside the backfill range; select the whole span", w.Start, w.End)
		}
		if w.Start != cursor {
			return nil, fmt.Errorf("stored windows are not contiguous at %d", cursor)
		}
		cursor = w.End
	}
	if cursor != r.b.End {
		return nil, fmt.Errorf("stored windows end at %d, before the backfill range", cursor)
	}
	return plan.Windows, nil
}

// timed runs one step of a window under the window timeout. The read of the
// stored window, the export of each base window, and the upload with its
// commit are separate steps: a compacted span of many base windows needs many
// exports, and only the last step holds pending keys, which must not outlive
// the minimum age of garbage collection.
func (r *backfillRun) timed(ctx context.Context, step func(context.Context) error) error {
	timeout := r.b.WindowTimeout
	if timeout <= 0 {
		timeout = defaultCompactionSpanTimeout
	}
	stepCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return step(stepCtx)
}

func (r *backfillRun) limits() (maxInputBytes int64, maxSamples int) {
	maxInputBytes, maxSamples = r.b.MaxInputBytes, r.b.MaxSamples
	if maxInputBytes <= 0 {
		maxInputBytes = defaultCompactionMaxInputBytes
	}
	if maxSamples <= 0 {
		maxSamples = defaultCompactionMaxSamples
	}
	return maxInputBytes, maxSamples
}

func (r *backfillRun) backfillWindow(ctx context.Context, w catalog.Window) error {
	// The source must still hold the whole window, as for its first
	// publication: an export of a window that the source is expiring cannot
	// be verified.
	if err := r.cfg.validateTime(w.Start, w.End, r.b.clock()); err != nil {
		return err
	}
	maxInputBytes, maxSamples := r.limits()
	oldBytes := windowPackBytes(w)
	if oldBytes > maxInputBytes {
		return fmt.Errorf("stored window holds %d bytes, above the backfill input limit of %d", oldBytes, maxInputBytes)
	}
	digest, err := catalog.PublicationDigest(r.contract, w.Publication)
	if err != nil {
		return err
	}
	rows := 0
	stored := map[string]*compactSeriesAcc{}
	if err := r.timed(ctx, func(ctx context.Context) error {
		return (&Compactor{Store: r.b.Store}).loadSourceWindow(ctx, r.tenant, w, maxSamples, &rows, stored)
	}); err != nil {
		return backfillLimitError(err)
	}
	exported, err := r.exportWindow(ctx, w, maxSamples, &rows)
	if err != nil {
		return backfillLimitError(err)
	}
	union, addedSamples, addedSeries, err := mergeBackfill(stored, exported)
	if err != nil {
		return err
	}
	if addedSamples == 0 {
		return nil
	}
	if r.b.DryRun {
		r.count(w, addedSamples, addedSeries, oldBytes, nil)
		return nil
	}
	var refs []catalog.PackRef
	if err := r.timed(ctx, func(ctx context.Context) error {
		if refs, err = r.stage(ctx, w, stored, union); err != nil {
			return err
		}
		if err := r.cfg.validateTime(w.Start, w.End, r.b.clock()); err != nil {
			return err
		}
		if err := hook(r.cfg, "verified"); err != nil {
			return err
		}
		_, err := r.repo.BackfillWindow(ctx, catalog.Backfill{
			Tenant: w.Tenant, SourceID: w.SourceID, Start: w.Start, End: w.End, ExpectedDigest: digest, Packs: refs,
		})
		return err
	}); err != nil {
		return err
	}
	r.count(w, addedSamples, addedSeries, oldBytes, refs)
	slog.Info("backfill window committed", "tenant", w.Tenant, "source", w.SourceID, "start_ms", w.Start, "end_ms", w.End, "added_samples", addedSamples, "added_series", addedSeries)
	return hook(r.cfg, "committed")
}

func backfillLimitError(err error) error {
	if errors.Is(err, errCompactionSampleLimit) {
		return errors.New("stored and exported rows of the window exceed the backfill sample limit")
	}
	return err
}

func (r *backfillRun) count(w catalog.Window, addedSamples uint64, addedSeries int, oldBytes int64, refs []catalog.PackRef) {
	r.out.ReplacedWindows++
	r.out.AddedSamples += addedSamples
	r.out.AddedSeries += addedSeries
	r.out.OldPacks += len(w.Packs)
	r.out.OldBytes += oldBytes
	r.out.NewPacks += len(refs)
	for _, ref := range refs {
		r.out.NewBytes += ref.DataBytes + ref.IndexBytes
	}
}

// exportWindow exports a stored window from the source, one base window at a
// time, so that each export stays inside the archiver's bounds and passes the
// archiver's checks against the source. It returns the deduplicated samples
// of every series. The packs that it builds are never stored.
func (r *backfillRun) exportWindow(ctx context.Context, w catalog.Window, maxSamples int, rows *int) (map[string]*compactSeriesAcc, error) {
	exported := map[string]*compactSeriesAcc{}
	for start := w.Start; start < w.End; start += r.contract.WindowMS {
		var window map[string]*compactSeriesAcc
		err := r.timed(ctx, func(ctx context.Context) error {
			window = map[string]*compactSeriesAcc{}
			var group map[string]*compactSeriesAcc
			kept := *rows
			_, err := buildVerifiedPacks(ctx, r.cfg, r.source, r.tenant, start, start+r.contract.WindowMS, packSink{
				// A group can be exported again in another form, or in parts.
				begin: func(bool) { group, *rows = map[string]*compactSeriesAcc{}, kept },
				emit: func(idx *pack.Index, data []byte) error {
					return appendSourcePackSeries(idx, data, maxSamples, rows, group)
				},
				keep: func() error {
					kept = *rows
					maps.Copy(window, group)
					return nil
				},
			})
			return err
		})
		if err != nil {
			return nil, err
		}
		if err := appendDeduplicatedWindow(exported, window); err != nil {
			return nil, err
		}
	}
	return exported, nil
}

// mergeBackfill returns the union of the stored and the exported samples of
// one window, and how many samples and series the export adds. Both inputs
// are deduplicated per series. It fails with ErrBackfillConflict when the two
// hold different values for one timestamp of a series.
//
// The exported value of a timestamp is the one that the deduplicator of the
// catalog contract keeps, as in a first publication. A second row of a stored
// timestamp that loses against the stored value there (a smaller value or a
// stale marker) is therefore not a conflict and adds nothing.
func mergeBackfill(stored, exported map[string]*compactSeriesAcc) ([]pack.CompactedSeries, uint64, int, error) {
	union := make(map[string]*compactSeriesAcc, len(stored)+len(exported))
	for key, acc := range stored {
		deduped, err := pack.DeduplicateDecimalSamples(acc.samples)
		if err != nil {
			return nil, 0, 0, err
		}
		acc.samples = deduped
		union[key] = &compactSeriesAcc{labels: acc.labels, nativeName: acc.nativeName, samples: append([]pack.DecimalSample(nil), deduped...)}
	}
	var addedSamples uint64
	addedSeries := 0
	for key, acc := range exported {
		if len(acc.samples) == 0 {
			continue
		}
		old := stored[key]
		if old == nil || len(old.samples) == 0 {
			addedSeries++
			addedSamples += uint64(len(acc.samples))
			union[key] = acc
			continue
		}
		if string(old.nativeName) != string(acc.nativeName) {
			return nil, 0, 0, errors.New("inconsistent native name ordering between the stored window and the source")
		}
		added, err := addedRows(old.samples, acc.samples)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("series %s: %w", key, err)
		}
		addedSamples += uint64(len(added))
		union[key].samples = append(union[key].samples, added...)
	}
	series, _, err := finalizeCompactedSpan(union)
	return series, addedSamples, addedSeries, err
}

// addedRows returns the rows of exported whose timestamps stored does not
// hold. Both are sorted by timestamp and hold one row per timestamp.
func addedRows(stored, exported []pack.DecimalSample) ([]pack.DecimalSample, error) {
	var added []pack.DecimalSample
	i := 0
	for _, row := range exported {
		for i < len(stored) && stored[i].Timestamp < row.Timestamp {
			i++
		}
		if i == len(stored) || stored[i].Timestamp != row.Timestamp {
			added = append(added, row)
			continue
		}
		if !sameSampleFloat(stored[i].Float64(), row.Float64()) {
			return nil, fmt.Errorf("%w (timestamp %d: stored %v, source %v)", ErrBackfillConflict, row.Timestamp, stored[i].Float64(), row.Float64())
		}
	}
	return added, nil
}

// stage builds the packs of the merged window, records, uploads and reads
// back each of them, and verifies the read-back bytes through the read path's
// decoder against the merged samples and, apart from the merge, against the
// stored samples: each of them must be in the new packs with its value.
func (r *backfillRun) stage(ctx context.Context, w catalog.Window, stored map[string]*compactSeriesAcc, union []pack.CompactedSeries) ([]catalog.PackRef, error) {
	expected := make(map[string][]sample, len(union))
	for _, s := range union {
		key, err := pack.CanonicalSeriesKey(s.Labels)
		if err != nil {
			return nil, err
		}
		rows := make([]sample, len(s.Samples))
		for i, ds := range s.Samples {
			rows[i] = sample{timestamp: ds.Timestamp, value: ds.Float64()}
		}
		expected[string(key)] = rows
	}
	limits := normalizePackLimits(r.cfg.PackLimits)
	cfg := Config{PackLimits: limits, IndexEncoding: r.cfg.IndexEncoding, Hook: r.cfg.Hook}
	hooks := newPackLedgerHooks(r.b.Catalog, w.Tenant)
	verified := newWindowVerifier(nil, nil, w.Start, w.End)
	var refs []catalog.PackRef
	_, err := pack.BuildCompactedPacks(r.tenant, w.Start, w.End, union, limits, catalog.MaxPacksPerWindow, func(idx *pack.Index, data []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		ref, gotIndex, gotData, err := uploadPackReadBack(ctx, r.b.Store, hooks, cfg, idx, data)
		if err != nil {
			return err
		}
		if err := verifyReadBackPack(r.tenant, w.Start, w.End, ref, gotIndex, gotData, verified); err != nil {
			return err
		}
		refs = append(refs, ref)
		return nil
	})
	if err != nil {
		return nil, err
	}
	verified.deduplicate()
	if err := compareSampleMaps(expected, verified.samples, expectedSeriesNames(union), verified.names); err != nil {
		return nil, fmt.Errorf("backfill independent verification failed: %w", err)
	}
	if err := checkStoredKept(stored, verified.samples); err != nil {
		return nil, fmt.Errorf("backfill independent verification failed: %w", err)
	}
	return refs, nil
}

// checkStoredKept requires every stored sample in the read-back samples of
// the new packs, with its value. It does not use the result of the merge, so
// a defect of the merge cannot hide a lost or changed sample.
func checkStoredKept(stored map[string]*compactSeriesAcc, readBack map[string][]sample) error {
	for key, acc := range stored {
		rows := readBack[key]
		i := 0
		for _, old := range acc.samples {
			for i < len(rows) && rows[i].timestamp < old.Timestamp {
				i++
			}
			if i == len(rows) || rows[i].timestamp != old.Timestamp || !sameSampleFloat(rows[i].value, old.Float64()) {
				return fmt.Errorf("stored sample of series %s at %d is not in the new packs", key, old.Timestamp)
			}
		}
	}
	return nil
}
