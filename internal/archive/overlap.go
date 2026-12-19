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
	resp, err := openNativeExport(ctx, c, s, t, start, end)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	v := newWindowVerifier(nil, start, end)
	err = pack.BuildPacks(contextReader{ctx, resp.Body}, t, start, end, c.PackLimits, catalog.MaxPacksPerWindow, c.MaxSamples, v.addPack)
	if err != nil {
		return err
	}
	v.deduplicate()
	n, err := verifySamples(ctx, c, s, t, start, end, v.samples)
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
