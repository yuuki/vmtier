package archive

import (
	"context"
	"encoding/json"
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
	// RawResponseBytes is the smallest size of the raw verification response
	// of a normalized window. MaxRawResponseBytes bounds it.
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
	var seriesKeys map[string]bool
	build, buildErr := buildVerifiedPacks(ctx, cfg, cfg.Sources[0], tenant, cfg.StartMS, cfg.EndMS, func() func(*pack.Index, []byte) error {
		// Describe only the packs of the attempt that the service would publish.
		seriesKeys = map[string]bool{}
		out.Packs, out.Blocks, out.DataBytes, out.IndexBytes, out.FullWindowQueryBytes = []PreflightPack{}, 0, 0, 0, 0
		return func(idx *pack.Index, data []byte) error {
			return observePreflightPack(out, seriesKeys, idx, data, cfg.PackLimits, cfg.IndexEncoding)
		}
	})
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
	out.UniqueSeries = len(seriesKeys)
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

func observePreflightPack(out *PreflightResult, seriesKeys map[string]bool, idx *pack.Index, data []byte, limits pack.Limits, encoding pack.IndexEncoding) error {
	encoded, _, err := pack.EncodeIndex(idx, limits, encoding)
	if err != nil {
		return err
	}
	p := PreflightPack{DataBytes: int64(len(data)), IndexBytes: int64(len(encoded)), Series: len(idx.Series)}
	for _, series := range idx.Series {
		key, _ := json.Marshal(series.Labels)
		seriesKeys[string(key)] = true
		p.Blocks += len(series.Blocks)
		for _, block := range series.Blocks {
			p.PhysicalSamples += block.Rows
			// The reader's allowance for each block of its result.
			out.FullWindowQueryBytes += int64(len(series.NativeName))*2 + 512
		}
	}
	out.Packs = append(out.Packs, p)
	out.Blocks += p.Blocks
	out.DataBytes += p.DataBytes
	// The terms that cold.Reader charges for a pack that it reads completely.
	out.FullWindowQueryBytes += p.IndexBytes + pack.IndexMemoryEstimate(idx) + p.DataBytes + int64(p.PhysicalSamples)*32
	out.IndexBytes += p.IndexBytes
	return nil
}
