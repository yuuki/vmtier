package archive

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/decimal"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/pack"
)

// ReadOverlap emits a deterministic record stream for one closed interval.
// The configuration describes the assigned generation, but the overlap
// straddles its boundary and need not be aligned to archive windows.
func (c Config) ReadOverlap(ctx context.Context, tenant, source string, start, end int64, record func(string) error) error {
	if err := c.validateConfig(); err != nil {
		return err
	}
	i := slices.IndexFunc(c.Sources, func(s Source) bool { return s.ID == source })
	if i < 0 || !slices.Contains(c.Tenants, tenant) {
		return errors.New("unknown overlap tenant or source")
	}
	if len(c.Sources[i].Shard) > 0 {
		return errShardedHistory
	}
	t, err := pack.ParseTenant(tenant)
	if err != nil {
		return err
	}
	if start <= 0 || end <= start {
		return errors.New("invalid overlap interval")
	}
	if err = c.validateTime(start, end, time.Now()); err != nil {
		return err
	}
	c.HTTPClient = sourceClient()
	if c.MaxSamples == 0 {
		c.MaxSamples = 5000000
	}
	s := c.Sources[i]
	v, err := c.exportOverlap(ctx, s, t, start, end, true)
	if errors.Is(err, pack.ErrNotNormalizable) {
		v, err = c.exportOverlap(ctx, s, t, start, end, false)
	}
	if err != nil {
		return err
	}
	v.deduplicate()
	n, err := verifySamples(ctx, c, s, t, nil, start, end, v.samples)
	if err != nil {
		return err
	}
	if n == 0 {
		return errors.New("empty overlap")
	}
	if err = c.validateTime(start, end, time.Now()); err != nil {
		return err
	}
	return v.writeOverlap(ctx, n, record)
}

// exportOverlap reads one interval in the normalized form, whose limits count
// only the rows inside the interval, or in the exported form. Both hold the
// same deduplicated samples.
func (c Config) exportOverlap(ctx context.Context, s Source, t pack.Tenant, start, end int64, normalize bool) (*windowVerifier, error) {
	resp, err := openNativeExport(ctx, c, s, t, nil, start, end)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	v := newWindowVerifier(nil, nil, start, end)
	body := contextReader{ctx, resp.Body}
	if normalize {
		_, err = pack.BuildNormalizedPacks(body, t, start, end, c.PackLimits, catalog.MaxPacksPerWindow, c.MaxSamples, pack.NormalizerObserver{}, v.addPack)
	} else {
		err = pack.BuildPacks(body, t, start, end, c.PackLimits, catalog.MaxPacksPerWindow, c.MaxSamples, v.addPack)
	}
	return v, err
}

func (v *windowVerifier) writeOverlap(ctx context.Context, n uint64, record func(string) error) error {
	for _, key := range slices.Sorted(maps.Keys(v.samples)) {
		if err := record(key); err != nil {
			return err
		}
		for _, row := range v.samples[key] {
			if err := ctx.Err(); err != nil {
				return err
			}
			value := fmt.Sprint(row.value)
			if decimal.IsStaleNaN(row.value) {
				value = "stale"
			}
			if err := record(fmt.Sprintf("%d %s", row.timestamp, value)); err != nil {
				return fmt.Errorf("series %s: %w", key, err)
			}
		}
	}
	return record(fmt.Sprintf("end %d", n))
}
