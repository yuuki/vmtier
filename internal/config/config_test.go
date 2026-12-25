package config

import (
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/cold/indexdisk"
)

func good() Config {
	return Config{Store: Store{Type: "local", Path: "ignored"}, Catalog: Catalog{Type: "sqlite", Path: "catalog-disk", ID: "test-catalog"}, Tenants: []string{"7"}, Sources: []Source{{ID: "hot", URL: "http://localhost:8481/"}}, ArchiveAge: "2h", HotRetention: "24h", Lateness: "1h", SafetyMargin: "2h", Window: "1h", CoverageStart: 3600000, LatenessEnforced: true}
}

func TestSQLiteServiceLimits(t *testing.T) {
	c := good()
	c.Catalog.Type = "sqlite"
	c.Store = Store{Type: "s3", Bucket: "fixture"}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.Store.RequestsPerSecond != 80 || c.Store.MaxConcurrentRequests != 8 || c.Store.MaxQueuedRequests != 64 || c.ArchiveInterval() != 30*time.Second || c.ArchiveTimeout() != 2*time.Minute {
		t.Fatal("service defaults do not enable the shared budget and bounded scheduler")
	}
	blob, err := c.BlobLocator()
	if err != nil || blob.Region != "us-east-1" {
		t.Fatalf("blob defaults: %+v %v", blob, err)
	}
	cases := map[string]func(*Config){
		"partial budget":               func(c *Config) { c.Store.MaxQueuedRequests = 0 },
		"negative rate":                func(c *Config) { c.Store.RequestsPerSecond = -1 },
		"nonfinite rate":               func(c *Config) { c.Store.RequestsPerSecond = math.Inf(1) },
		"NaN rate":                     func(c *Config) { c.Store.RequestsPerSecond = math.NaN() },
		"too many concurrent requests": func(c *Config) { c.Store.MaxConcurrentRequests = 10001 },
		"busy loop":                    func(c *Config) { c.Service.ArchiveInterval = "0s" },
		"unbounded timeout":            func(c *Config) { c.Service.ArchiveTimeout = "0s" },
		"submillisecond interval":      func(c *Config) { c.Service.ArchiveInterval = "10ms1ns" },
		"negative workers":             func(c *Config) { c.Service.ArchiveWorkers = -1 },
		"too many workers":             func(c *Config) { c.Service.ArchiveWorkers = 17 },
		"workers that fill the queue":  func(c *Config) { c.Service.ArchiveWorkers, c.Store.MaxQueuedRequests = 5, 9 },
		"workers that take all slots":  func(c *Config) { c.Service.ArchiveWorkers = 8 },
		"unbounded queue":              func(c *Config) { c.Store.MaxQueuedRequests = 100001 },
		"unsafe endpoint":              func(c *Config) { c.Store.Endpoint = "https://user:secret@example.test" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			bad := c
			mutate(&bad)
			if err := bad.Validate(); err == nil {
				t.Fatal("invalid service configuration accepted")
			}
		})
	}
	if c.ArchiveWorkers() != 1 {
		t.Fatal("streams are archived concurrently by default")
	}
	c.Service = Service{ArchiveInterval: "100ms", ArchiveTimeout: "30s", ArchiveWorkers: 16}
	c.Store.RequestsPerSecond, c.Store.MaxConcurrentRequests, c.Store.MaxQueuedRequests = 8, 17, 32
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.ArchiveInterval() != 100*time.Millisecond || c.ArchiveTimeout() != 30*time.Second || c.ArchiveWorkers() != 16 {
		t.Fatal("custom scheduling limits ignored")
	}
}
func TestOrphanGCSettings(t *testing.T) {
	c := good()
	c.Catalog.Type = "sqlite"
	c.Store = Store{Type: "s3", Bucket: "fixture"}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if interval, minAge := c.OrphanGC(); interval != 0 || minAge != 0 {
		t.Fatalf("garbage collection enabled by default: %v %v", interval, minAge)
	}
	c.Service.OrphanGCInterval = "1h"
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if interval, minAge := c.OrphanGC(); interval != time.Hour || minAge != DefaultOrphanGCMinAge {
		t.Fatalf("defaults: %v %v", interval, minAge)
	}
	c.Service.OrphanGCMinAge = "720h"
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, minAge := c.OrphanGC(); minAge != 720*time.Hour {
		t.Fatalf("custom minimum age ignored: %v", minAge)
	}
	cases := map[string]func(*Config){
		"age without interval":    func(c *Config) { c.Service.OrphanGCInterval = "" },
		"busy loop":               func(c *Config) { c.Service.OrphanGCInterval = "1ms" },
		"long interval":           func(c *Config) { c.Service.OrphanGCInterval = "25h" },
		"submillisecond interval": func(c *Config) { c.Service.OrphanGCInterval = "1s1ns" },
		"age below timeout":       func(c *Config) { c.Service.OrphanGCMinAge = "1m" },
		"long age":                func(c *Config) { c.Service.OrphanGCMinAge = "721h" },
		"invalid age":             func(c *Config) { c.Service.OrphanGCMinAge = "30d" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			bad := c
			mutate(&bad)
			if err := bad.Validate(); err == nil {
				t.Fatal("invalid garbage collection configuration accepted")
			}
		})
	}
	c.Service = Service{ArchiveTimeout: "10ms", OrphanGCInterval: "10ms", OrphanGCMinAge: "10ms"}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
}
func TestColdRetentionSettings(t *testing.T) {
	c := good()
	c.Catalog.Type = "sqlite"
	c.Store = Store{Type: "s3", Bucket: "fixture"}
	c.Service.OrphanGCInterval = "1h"
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.ColdRetentionPeriod() != 0 {
		t.Fatal("Cold retention enabled by default")
	}
	c.ColdRetention = "8760h"
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c.ColdRetentionPeriod() != 8760*time.Hour {
		t.Fatalf("Cold retention ignored: %v", c.ColdRetentionPeriod())
	}
	cases := map[string]func(*Config){
		"without collection": func(c *Config) { c.Service.OrphanGCInterval = "" },
		"short gc age":       func(c *Config) { c.Service.OrphanGCMinAge = "5m" },
		"not above hot":      func(c *Config) { c.ColdRetention = "24h" },
		"invalid":            func(c *Config) { c.ColdRetention = "365d" },
		"submillisecond":     func(c *Config) { c.ColdRetention = "8760h1ns" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			bad := c
			mutate(&bad)
			if err := bad.Validate(); err == nil {
				t.Fatal("invalid Cold retention accepted")
			}
		})
	}
}
func TestValidateNormalizesIdentity(t *testing.T) {
	c := good()
	if e := c.Validate(); e != nil {
		t.Fatal(e)
	}
	if c.Tenants[0] != "7:0" || c.Sources[0].URL != "http://localhost:8481" {
		t.Fatal("identities not normalized")
	}
	a := c.Archive(3600000, 7200000)
	if a.Tenants[0] != "7:0" {
		t.Fatal("archive tenant not propagated")
	}
}
func TestInvalidConfig(t *testing.T) {
	cases := map[string]func(*Config){
		"catalog dot":                 func(c *Config) { c.Catalog.ID = "." },
		"source dotdot":               func(c *Config) { c.Sources[0].ID = ".." },
		"missing authority":           func(c *Config) { c.Catalog = Catalog{} },
		"s3 authority":                func(c *Config) { c.Catalog.Type = "s3" },
		"removed local authority":     func(c *Config) { c.Catalog.Type = "local" },
		"removed http authority":      func(c *Config) { c.Catalog.Type = "http" },
		"mixed path and dsn":          func(c *Config) { c.Catalog.DSNEnv = "VMTIER_DSN" },
		"unsafe catalog id":           func(c *Config) { c.Catalog.ID = "a/b" },
		"unicode source id":           func(c *Config) { c.Sources[0].ID = "熱" },
		"same blob/catalog directory": func(c *Config) { c.Catalog.Path = "./ignored" },
		"missing blob path":           func(c *Config) { c.Store.Path = "" },
		"lateness":                    func(c *Config) { c.LatenessEnforced = false },
		"submillisecond":              func(c *Config) { c.ArchiveAge = "2h1ns" },
		"overflowsum":                 func(c *Config) { c.SafetyMargin = "2562047h"; c.Window = "2562047h" },
		"retentionbuffer":             func(c *Config) { c.HotRetention = "5h" },
		"alignment":                   func(c *Config) { c.CoverageStart++ },
		"duplicate tenant":            func(c *Config) { c.Tenants = []string{"7", "7:0"} },
		"duplicate sources":           func(c *Config) { c.Sources = append(c.Sources, Source{ID: "other", URL: "http://localhost:8481"}) },
		"userinfo":                    func(c *Config) { c.Sources[0].URL = "http://user:secret@localhost" },
		"source path":                 func(c *Config) { c.Sources[0].ID = "../hot" },
		"huge cache":                  func(c *Config) { c.CacheBytes = 1 << 40 },
	}
	for name, fn := range cases {
		t.Run(name, func(t *testing.T) {
			c := good()
			fn(&c)
			if e := c.Validate(); e == nil {
				t.Fatal("accepted invalid config")
			}
		})
	}
}
func TestValidateArchiveRange(t *testing.T) {
	c := good()
	if e := c.Validate(); e != nil {
		t.Fatal(e)
	}
	for _, r := range [][2]int64{{0, 3600000}, {3600000, 3600000}, {3600001, 7200000}, {3600000, 7200001}} {
		if e := c.ValidateArchiveRange(r[0], r[1]); e == nil {
			t.Fatalf("accepted %v", r)
		}
	}
	if e := c.ValidateArchiveRange(3600000, 10800000); e != nil {
		t.Fatal(e)
	}
}
func TestReadRejectsUnknownTrailingAndOversized(t *testing.T) {
	for _, body := range []string{`{"unknown":true}`, `{} {}`, strings.Repeat(" ", (1<<20)+1)} {
		p := filepath.Join(t.TempDir(), "config.json")
		if e := os.WriteFile(p, []byte(body), 0600); e != nil {
			t.Fatal(e)
		}
		if _, e := Read(p); e == nil {
			t.Fatal("accepted bad JSON config")
		}
	}
}

// The catalog.url key belonged to the removed JSON v2 HTTP authority.
func TestReadRejectsRemovedCatalogURL(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	body := `{"catalog":{"type":"sqlite","path":"catalog-disk","id":"test-catalog","url":"http://127.0.0.1:8491"}}`
	if e := os.WriteFile(p, []byte(body), 0600); e != nil {
		t.Fatal(e)
	}
	if _, e := Read(p); e == nil || !strings.Contains(e.Error(), `unknown field "url"`) {
		t.Fatalf("catalog.url: %v", e)
	}
}
func TestArchiveAndReaderUseIndependentAuthority(t *testing.T) {
	c := good()
	if e := c.Validate(); e != nil {
		t.Fatal(e)
	}
	a := c.Archive(3600000, 7200000)
	if a.CoverageStart != c.CoverageStart {
		t.Fatal("coverage origin not propagated")
	}
	r, e := c.RepositoryReader(nil, nil)
	if e != nil {
		t.Fatal(e)
	}
	if r.DedupMS != 1 || r.CoverageStart != c.CoverageStart {
		t.Fatal("reader contract not propagated")
	}
}

func TestDiskCacheConfig(t *testing.T) {
	c := good()
	dir := t.TempDir()
	disk := indexdisk.Config{Dir: dir, MaxBytes: 1 << 30, MaxEntries: 1000, MaxIO: 4, MaxFills: 2, MaxBufferBytes: 32 << 20, ReadTimeoutMS: 50, QueryWaitMS: 500, Eviction: "lru"}
	c.DiskCache = &disk
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*indexdisk.Config){
		func(d *indexdisk.Config) { d.Dir = "relative" },
		func(d *indexdisk.Config) { d.MaxIO = d.MaxFills },
		func(d *indexdisk.Config) { d.MaxBufferBytes-- },
		func(d *indexdisk.Config) { d.QueryWaitMS = 0 },
		func(d *indexdisk.Config) { d.ReadTimeoutMS = 1001 },
		func(d *indexdisk.Config) { d.MaxEntries = 0 },
		func(d *indexdisk.Config) { d.Eviction = "unknown" },
	} {
		bad := disk
		edit(&bad)
		c.DiskCache = &bad
		if c.Validate() == nil {
			t.Fatal("accepted", bad)
		}
	}
	c.DiskCache = &disk
	c.Catalog.Path = filepath.Join(dir, "catalog")
	if c.Validate() == nil {
		t.Fatal("accepted nested catalog")
	}
	c.Catalog.Path = "catalog"
	c.Store.Path = dir
	if c.Validate() == nil {
		t.Fatal("accepted overlapping store")
	}
}

func TestDiskCacheRejectsAliasedParent(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "cache")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(root, "alias")
	if err := os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	for _, catalog := range []bool{true, false} {
		c := good()
		c.DiskCache = &indexdisk.Config{Dir: dir, MaxBytes: 4096, MaxEntries: 2, MaxIO: 2, MaxFills: 1, MaxBufferBytes: 32 << 20, ReadTimeoutMS: 50, QueryWaitMS: 100, Eviction: "lru"}
		path := filepath.Join(alias, "missing", "child")
		if catalog {
			c.Catalog.Path = path
		} else {
			c.Store.Path = path
		}
		if err := c.Validate(); err == nil {
			t.Errorf("accepted overlap through missing path %s (catalog=%t)", path, catalog)
		}
	}
}

func TestResolveServicePath(t *testing.T) {
	root := t.TempDir()
	alias := filepath.Join(root, "alias")
	if err := os.Symlink(filepath.Join(root, "missing"), alias); err != nil {
		t.Fatal(err)
	}
	if _, err := resolveServicePath(filepath.Join(alias, "new")); err == nil {
		t.Fatal("accepted dangling parent")
	}
	path := filepath.Join(root, "new", "child")
	real, err := filepath.EvalSymlinks(root)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := resolveServicePath(path); err != nil || got != filepath.Join(real, "new", "child") {
		t.Fatal(got, err)
	}
}
