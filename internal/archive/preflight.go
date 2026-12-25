package archive

import (
	"context"
	"errors"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/pack"
)

// PreflightResult describes one source observation, not a published window or a
// workload guarantee. On failure, counters describe only work completed so far.
type PreflightResult struct {
	Verified   bool             `json:"verified"`
	Error      string           `json:"error,omitempty"`
	Tenant     string           `json:"tenant"`
	Source     string           `json:"source"`
	StartMS    int64            `json:"start_ms"`
	EndMS      int64            `json:"end_ms"`
	Policy     catalog.Contract `json:"policy"`
	PackLimits pack.Limits      `json:"pack_limits"`
	MaxPacks   int              `json:"max_packs_per_window"`
	// MaxPhysicalSamples bounds the exported rows, and MaxSamples the
	// samples that the verifier holds. They are equal for the exported form.
	MaxPhysicalSamples  int64 `json:"max_physical_samples"`
	MaxSamples          int   `json:"max_samples"`
	MaxRawResponseBytes int64 `json:"max_raw_response_bytes"`
	HotRetentionMS      int64 `json:"hot_retention_ms"`
	SafetyMarginMS      int64 `json:"safety_margin_ms"`
	AttemptBudgetMS     int64 `json:"attempt_budget_ms"`
	NativeInputBytes    int64 `json:"native_input_bytes"`
	NativeRecords       int   `json:"native_records"`
	PhysicalSamples     int   `json:"physical_samples"`
	// Normalization is "lossless" when the emitted packs hold clipped,
	// deduplicated blocks, and "off" when they hold the exported blocks.
	// NormalizationFallback reports that the window could not be normalized.
	Normalization         string `json:"normalization"`
	NormalizationFallback bool   `json:"normalization_fallback"`
	// StoredSamples counts the rows of the emitted blocks, which the reader
	// charges to a query that selects them.
	StoredSamples   int    `json:"stored_samples"`
	VerifiedSamples uint64 `json:"verified_deduplicated_samples"`
	// SeriesGroups is the number of groups of series that the window was
	// built from. MaxPhysicalSamples, MaxSamples and MaxRawResponseBytes
	// apply to each group.
	SeriesGroups int `json:"series_groups"`
	// RawResponseBytes is the smallest size of the raw verification response
	// of a normalized window, or the largest one of its groups. MaxRawResponseBytes bounds it.
	RawResponseBytes int64 `json:"raw_response_bytes"`
	// FullWindowQueryBytes is what the reader charges to a query that selects
	// every series of the window, however short its range is within a block.
	// Compare it with max_query_bytes.
	FullWindowQueryBytes int64           `json:"full_window_query_bytes"`
	UniqueSeries         int             `json:"unique_series"`
	Blocks               int             `json:"blocks"`
	DataBytes            int64           `json:"data_bytes"`
	IndexBytes           int64           `json:"index_bytes"`
	Packs                []PreflightPack `json:"packs"`
	ElapsedSeconds       float64         `json:"elapsed_seconds"`
}

type PreflightPack struct {
	DataBytes       int64 `json:"data_bytes"`
	IndexBytes      int64 `json:"index_bytes"`
	Series          int   `json:"series"`
	Blocks          int   `json:"blocks"`
	PhysicalSamples int   `json:"physical_samples"`
}

// Preflight uses the SQLite archive builder and independent completeness oracle
// without a catalog or blob store. Restrict the observation to one stream/window
// and require an attempt deadline, just as the service does for a window.
func Preflight(ctx context.Context, cfg Config, now time.Time) (out *PreflightResult, err error) {
	started := time.Now()
	out = &PreflightResult{StartMS: cfg.StartMS, EndMS: cfg.EndMS, Packs: []PreflightPack{}, MaxPacks: catalog.MaxPacksPerWindow}
	defer func() {
		out.ElapsedSeconds = time.Since(started).Seconds()
		if err != nil {
			out.Error = err.Error()
		}
	}()
	if err = preparePreflight(ctx, &cfg, out, now); err != nil {
		return out, err
	}
	tenant, _ := pack.ParseTenant(out.Tenant)
	// Describe only the packs of the attempts that the service would publish,
	// and those of an attempt that failed the window.
	var staged preflightPacks
	joiner := &packJoiner{limits: cfg.PackLimits, next: packSink{
		begin: func(bool) { staged = preflightPacks{} },
		emit: func(idx *pack.Index, data []byte) error {
			return staged.observe(idx, data, cfg.PackLimits, cfg.IndexEncoding)
		},
		keep: func() error {
			out.addPacks(staged)
			staged = preflightPacks{}
			return nil
		},
	}}
	build, buildErr := buildVerifiedPacks(ctx, cfg, cfg.Sources[0], tenant, cfg.StartMS, cfg.EndMS, joiner.sink())
	if buildErr != nil && joiner.held != nil {
		buildErr = errors.Join(buildErr, joiner.next.emit(joiner.held, joiner.heldData))
	}
	out.addPacks(staged)
	if joinErr := joiner.finish(); buildErr == nil {
		buildErr = joinErr
	}
	out.UniqueSeries = build.series
	out.SeriesGroups = build.groups
	stats, samples := build.stats, build.samples
	out.NativeInputBytes, out.NativeRecords, out.PhysicalSamples = stats.NativeInputBytes, stats.Records, stats.PhysicalSamples
	out.StoredSamples, out.NormalizationFallback = stats.StoredSamples, build.fallback
	out.RawResponseBytes = build.rawBytes
	out.Normalization = "off"
	out.MaxPhysicalSamples = int64(out.MaxSamples)
	if build.normalized {
		out.Normalization = "lossless"
		out.MaxPhysicalSamples = out.PackLimits.MaxReadRows
	}
	if buildErr != nil {
		return out, buildErr
	}
	if err = ctx.Err(); err != nil {
		return out, err
	}
	if err = cfg.validateTime(cfg.StartMS, cfg.EndMS, now.Add(time.Since(started))); err != nil {
		return out, err
	}
	out.Verified, out.VerifiedSamples = true, samples
	return out, nil
}

func preparePreflight(ctx context.Context, cfg *Config, out *PreflightResult, now time.Time) error {
	deadline, ok := ctx.Deadline()
	if !ok {
		return errors.New("preflight requires a bounded attempt deadline")
	}
	out.AttemptBudgetMS = time.Until(deadline).Milliseconds()
	if err := cfg.Validate(now); err != nil {
		return err
	}
	if len(cfg.Tenants) != 1 || len(cfg.Sources) != 1 || cfg.EndMS-cfg.StartMS != cfg.Window.Milliseconds() {
		return errors.New("preflight requires exactly one configured tenant, source, and complete logical window")
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = sourceClient()
	}
	if cfg.MaxSamples == 0 {
		cfg.MaxSamples = 5000000
	}
	var err error
	if cfg.PackLimits, err = pack.EffectiveLimits(cfg.PackLimits); err != nil {
		return err
	}
	out.PackLimits, out.MaxSamples, out.Policy = cfg.PackLimits, cfg.MaxSamples, archiveContract(*cfg)
	out.MaxRawResponseBytes, out.HotRetentionMS, out.SafetyMarginMS = maxOracleBytes, cfg.Retention.Milliseconds(), cfg.SafetyMargin.Milliseconds()
	out.Tenant, out.Source = cfg.Tenants[0], cfg.Sources[0].ID
	return nil
}

// preflightPacks describes the packs of one attempt of a group of series.
type preflightPacks struct {
	packs      []PreflightPack
	queryBytes int64
}

func (r *PreflightResult) addPacks(staged preflightPacks) {
	for _, p := range staged.packs {
		r.Packs = append(r.Packs, p)
		r.Blocks += p.Blocks
		r.DataBytes += p.DataBytes
		r.IndexBytes += p.IndexBytes
	}
	r.FullWindowQueryBytes += staged.queryBytes
}

func (s *preflightPacks) observe(idx *pack.Index, data []byte, limits pack.Limits, encoding pack.IndexEncoding) error {
	encoded, _, err := pack.EncodeIndex(idx, limits, encoding)
	if err != nil {
		return err
	}
	p := PreflightPack{DataBytes: int64(len(data)), IndexBytes: int64(len(encoded)), Series: len(idx.Series)}
	for _, series := range idx.Series {
		p.Blocks += len(series.Blocks)
		for _, block := range series.Blocks {
			p.PhysicalSamples += block.Rows
			// The reader's allowance for each block of its result.
			s.queryBytes += int64(len(series.NativeName))*2 + 512
		}
	}
	s.packs = append(s.packs, p)
	// The terms that cold.Reader charges for a pack that it reads completely.
	s.queryBytes += p.IndexBytes + pack.IndexMemoryEstimate(idx) + p.DataBytes + int64(p.PhysicalSamples)*32
	return nil
}
