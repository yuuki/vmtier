package config

import (
	"strings"
	"testing"
	"time"
)

func validCompactionConfig() Config {
	return Config{
		Store: Store{Type: "local", Path: "/tmp/vmtier-blobs"},
		Catalog: Catalog{
			Type: "sqlite",
			Path: "/tmp/vmtier-catalog",
			ID:   "compact-cfg",
		},
		Service: Service{
			OrphanGCInterval:   "10m",
			OrphanGCMinAge:     "1h",
			CompactionInterval: "1h",
			CompactionWindow:   "24h",
			CompactionMinAge:   "2h",
		},
		Tenants:          []string{"1:0"},
		Sources:          []Source{{ID: "hot", URL: "http://127.0.0.1:8481"}},
		ArchiveAge:       "2h",
		HotRetention:     "24h",
		Lateness:         "1h",
		SafetyMargin:     "2h",
		Window:           "1h",
		LatenessEnforced: true,
		CoverageStart:    1700002800000,
	}
}

func TestValidateCompactionConfig(t *testing.T) {
	c := validCompactionConfig()
	if err := c.Validate(); err != nil {
		t.Fatalf("valid compaction config failed: %v", err)
	}
	interval, window, minAge := c.Compaction()
	if interval != time.Hour || window != 24*time.Hour || minAge != 2*time.Hour {
		t.Fatalf("Compaction() = (%v, %v, %v)", interval, window, minAge)
	}

	// Omitted compaction_min_age defaults to 24h; explicit "0s" yields 0.
	cDefault := validCompactionConfig()
	cDefault.Service.CompactionMinAge = ""
	if err := cDefault.Validate(); err != nil {
		t.Fatalf("omitted compaction_min_age failed: %v", err)
	}
	if _, _, gotAge := cDefault.Compaction(); gotAge != DefaultCompactionMinAge {
		t.Fatalf("default compaction_min_age = %v, want %v", gotAge, DefaultCompactionMinAge)
	}
	cZero := validCompactionConfig()
	cZero.Service.CompactionMinAge = "0s"
	if err := cZero.Validate(); err != nil {
		t.Fatalf("explicit 0s compaction_min_age failed: %v", err)
	}
	if _, _, gotAge := cZero.Compaction(); gotAge != 0 {
		t.Fatalf("explicit 0s compaction_min_age = %v, want 0", gotAge)
	}

	cases := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{
			name:   "window-without-interval",
			mutate: func(c *Config) { c.Service.CompactionInterval = "" },
			want:   "require service.compaction_interval",
		},
		{
			name:   "missing-window",
			mutate: func(c *Config) { c.Service.CompactionWindow = "" },
			want:   "requires service.compaction_window",
		},
		{
			name:   "not-multiple-of-window",
			mutate: func(c *Config) { c.Service.CompactionWindow = "90m" },
			want:   "whole multiple in [2,1024]",
		},
		{
			name:   "equal-to-window",
			mutate: func(c *Config) { c.Service.CompactionWindow = "1h" },
			want:   "whole multiple in [2,1024]",
		},
		{
			name:   "exceeds-720h",
			mutate: func(c *Config) { c.Service.CompactionWindow = "744h" },
			want:   "up to 720h",
		},
		{
			name: "exceeds-1024-base-windows",
			mutate: func(c *Config) {
				c.Window = "1m"
				c.CoverageStart = 1700002800000
				c.Service.CompactionWindow = "24h"
			},
			want: "whole multiple in [2,1024]",
		},
		{
			name:   "negative-min-age",
			mutate: func(c *Config) { c.Service.CompactionMinAge = "-1h" },
			want:   "nonnegative whole milliseconds",
		},
		{
			name: "missing-orphan-gc",
			mutate: func(c *Config) {
				c.Service.OrphanGCInterval = ""
				c.Service.OrphanGCMinAge = ""
			},
			want: "requires service.orphan_gc_interval",
		},
		{
			name:   "orphan-gc-min-age-too-small",
			mutate: func(c *Config) { c.Service.OrphanGCMinAge = "5m" },
			want:   "at least 10m",
		},
		{
			name: "json-catalog-rejected",
			mutate: func(c *Config) {
				c.Catalog.Type = "local"
				c.Service.OrphanGCInterval = ""
				c.Service.OrphanGCMinAge = ""
			},
			want: "requires a SQLite or PostgreSQL catalog",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validCompactionConfig()
			tc.mutate(&cfg)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want substring %q", err, tc.want)
			}
		})
	}
}
