package config

import (
	"strings"
	"testing"

	"github.com/yuuki/vmtier/internal/objectstore"
)

func TestStoreMultipartConfigValidation(t *testing.T) {
	baseSQLiteS3 := func() *Config {
		c := good()
		c.Catalog = Catalog{Type: "sqlite", Path: t.TempDir(), ID: "sqlite-mp"}
		c.Store = Store{Type: "s3", Bucket: "bucket"}
		return &c
	}

	t.Run("disabled by default", func(t *testing.T) {
		c := baseSQLiteS3()
		if err := c.Validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("valid threshold with default part size", func(t *testing.T) {
		c := baseSQLiteS3()
		c.Service.OrphanGCInterval = "5m"
		c.Store.MultipartThresholdBytes = 16 << 20
		if err := c.Validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("valid threshold and explicit part size on postgres", func(t *testing.T) {
		c := good()
		c.Catalog = Catalog{Type: "postgres", DSNEnv: "VMTIER_PG_DSN", ID: "pg-mp"}
		c.Service.MaxReplicas = 2
		c.Service.OrphanGCInterval = "5m"
		c.Store = Store{
			Type:                    "s3",
			Bucket:                  "bucket",
			RequestsPerSecond:       100,
			MaxConcurrentRequests:   8,
			MaxQueuedRequests:       64,
			MultipartThresholdBytes: 16 << 20,
			MultipartPartBytes:      8 << 20,
		}
		if err := c.Validate(); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		per, err := c.perReplicaStore()
		if err != nil {
			t.Fatal(err)
		}
		if per.MultipartThresholdBytes != 16<<20 || per.MultipartPartBytes != 8<<20 {
			t.Fatalf("perReplicaStore altered multipart settings: %+v", per)
		}
		// Multipart settings must not change the pinned blob locator.
		withMP, err := c.BlobLocator()
		if err != nil {
			t.Fatal(err)
		}
		c.Store.MultipartThresholdBytes = 0
		c.Store.MultipartPartBytes = 0
		withoutMP, err := c.BlobLocator()
		if err != nil {
			t.Fatal(err)
		}
		if withMP != withoutMP {
			t.Fatalf("multipart settings changed blob locator: %+v vs %+v", withMP, withoutMP)
		}
	})

	cases := []struct {
		name   string
		mutate func(*Config)
		want   string
	}{
		{
			name: "multipart without orphan_gc_interval",
			mutate: func(c *Config) {
				c.Store.MultipartThresholdBytes = 16 << 20
			},
			want: "requires service.orphan_gc_interval",
		},
		{
			name: "local store rejects multipart",
			mutate: func(c *Config) {
				c.Service.OrphanGCInterval = "5m"
				c.Store = Store{Type: "local", Path: t.TempDir(), MultipartThresholdBytes: 16 << 20}
			},
			want: "local blobs",
		},
		{
			name: "json v2 catalog rejects multipart",
			mutate: func(c *Config) {
				c.Catalog = Catalog{Type: "local", Path: t.TempDir(), ID: "v2-cat"}
				c.Store.MultipartThresholdBytes = 16 << 20
			},
			want: "SQLite or PostgreSQL",
		},
		{
			name: "part bytes without threshold",
			mutate: func(c *Config) {
				c.Service.OrphanGCInterval = "5m"
				c.Store.MultipartPartBytes = objectstore.MinMultipartPartBytes
			},
			want: "requires store.multipart_threshold_bytes",
		},
		{
			name: "threshold below 5 MiB",
			mutate: func(c *Config) {
				c.Service.OrphanGCInterval = "5m"
				c.Store.MultipartThresholdBytes = objectstore.MinMultipartPartBytes - 1
			},
			want: "store.multipart_threshold_bytes",
		},
		{
			name: "threshold above 64 MiB",
			mutate: func(c *Config) {
				c.Service.OrphanGCInterval = "5m"
				c.Store.MultipartThresholdBytes = objectstore.DefaultMaxObjectBytes + 1
			},
			want: "store.multipart_threshold_bytes",
		},
		{
			name: "part below 5 MiB",
			mutate: func(c *Config) {
				c.Service.OrphanGCInterval = "5m"
				c.Store.MultipartThresholdBytes = 16 << 20
				c.Store.MultipartPartBytes = objectstore.MinMultipartPartBytes - 1
			},
			want: "store.multipart_part_bytes",
		},
		{
			name: "part above threshold",
			mutate: func(c *Config) {
				c.Service.OrphanGCInterval = "5m"
				c.Store.MultipartThresholdBytes = 8 << 20
				c.Store.MultipartPartBytes = 16 << 20
			},
			want: "store.multipart_part_bytes",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := baseSQLiteS3()
			tc.mutate(c)
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want substring %q", err, tc.want)
			}
		})
	}
}
