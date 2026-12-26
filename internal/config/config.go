package config

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/cold"
	"github.com/yuuki/vmtier/internal/cold/indexdisk"
	"github.com/yuuki/vmtier/internal/gateway"
	"github.com/yuuki/vmtier/internal/objectstore"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/seriesgroup"
)

var safeID = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)
var environmentName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,127}$`)

type Store struct {
	Type                    string  `json:"type"`
	Path                    string  `json:"path"`
	Endpoint                string  `json:"endpoint"`
	Region                  string  `json:"region"`
	Bucket                  string  `json:"bucket"`
	Prefix                  string  `json:"prefix"`
	RequestsPerSecond       float64 `json:"requests_per_second,omitempty"`
	MaxConcurrentRequests   int     `json:"max_concurrent_requests,omitempty"`
	MaxQueuedRequests       int     `json:"max_queued_requests,omitempty"`
	MultipartThresholdBytes int64   `json:"multipart_threshold_bytes,omitempty"`
	MultipartPartBytes      int64   `json:"multipart_part_bytes,omitempty"`
}

type Service struct {
	MaxReplicas     int    `json:"max_replicas,omitempty"`
	ArchiveInterval string `json:"archive_interval,omitempty"`
	ArchiveTimeout  string `json:"archive_timeout,omitempty"`
	// ArchiveWorkers is the number of streams that are archived at the same
	// time; zero is one.
	ArchiveWorkers  int    `json:"archive_workers,omitempty"`
	ArchiveLeaseTTL string `json:"archive_lease_ttl,omitempty"`
	// OrphanGCInterval enables garbage collection of failed attempts' objects.
	OrphanGCInterval string `json:"orphan_gc_interval,omitempty"`
	OrphanGCMinAge   string `json:"orphan_gc_min_age,omitempty"`
	// CompactionInterval enables periodic compaction of published windows into
	// CompactionWindow spans; requires orphan GC for deferred deletion.
	CompactionInterval string `json:"compaction_interval,omitempty"`
	CompactionWindow   string `json:"compaction_window,omitempty"`
	CompactionMinAge   string `json:"compaction_min_age,omitempty"`
}

// Catalog selects an authoritative control plane, independent of blob storage.
type Catalog struct {
	Type   string `json:"type"`
	Path   string `json:"path"`
	ID     string `json:"id"`
	DSNEnv string `json:"dsn_env,omitempty"`
}
type Source struct {
	ID  string `json:"id"`
	URL string `json:"url"`
	// Shards optionally divides the series of the source into fixed shards
	// (ADR 0039). Each leaf of the tree is a source of its own in the catalog.
	Shards *seriesgroup.Node `json:"shards,omitempty"`
}
type Config struct {
	// archiveSources and shardedSources are derived from Sources.
	archiveSources                                      []archive.Source
	shardedSources                                      []catalog.ShardedSource
	archiveTimeout                                      time.Duration
	Store                                               Store             `json:"store"`
	Catalog                                             Catalog           `json:"catalog"`
	Service                                             Service           `json:"service,omitempty"`
	Tenants                                             []string          `json:"tenants"`
	Sources                                             []Source          `json:"sources"`
	ArchiveAge                                          string            `json:"archive_age"`
	HotRetention                                        string            `json:"hot_retention"`
	ColdRetention                                       string            `json:"cold_retention,omitempty"`
	Lateness                                            string            `json:"lateness"`
	SafetyMargin                                        string            `json:"safety_margin"`
	PublicationAllowance                                string            `json:"publication_allowance,omitempty"`
	Window                                              string            `json:"window"`
	LatenessEnforced                                    bool              `json:"lateness_enforced"`
	CoverageStart                                       int64             `json:"coverage_start_ms"`
	DiskCache                                           *indexdisk.Config `json:"disk_cache,omitempty"`
	CacheBytes                                          int64             `json:"cache_bytes"`
	MaxQueryBytes                                       int64             `json:"max_query_bytes"`
	MaxPackBlocks                                       int               `json:"max_pack_blocks,omitempty"`
	MaxBlockRows                                        int               `json:"max_block_rows,omitempty"`
	ArchiveNormalization                                string            `json:"archive_normalization,omitempty"`
	ArchiveIndexEncoding                                string            `json:"archive_index_encoding,omitempty"`
	QueryMemoryBytes                                    int64             `json:"query_memory_bytes,omitempty"`
	age, retention, lateness, safety, window, allowance time.Duration
	archiveInterval                                     time.Duration
	archiveLeaseTTL                                     time.Duration
	orphanGCInterval, orphanGCMinAge                    time.Duration
	compactionInterval, compactionWindow, compactionAge time.Duration
	coldRetention                                       time.Duration
}

func Read(path string) (*Config, error) {
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	b, e := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	if e != nil {
		return nil, e
	}
	if len(b) > 1<<20 {
		return nil, errors.New("config too large")
	}
	var c Config
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if e = d.Decode(&c); e != nil {
		return nil, e
	}
	var extra any
	if d.Decode(&extra) != io.EOF {
		return nil, errors.New("trailing config data")
	}
	if e = c.Validate(); e != nil {
		return nil, e
	}
	return &c, nil
}

// Validate checks each section in turn and normalizes the configuration in
// place: it applies defaults, canonicalizes tenants and trims URLs.
func (c *Config) Validate() error {
	if err := c.validateCatalog(); err != nil {
		return err
	}
	if err := c.validateStore(); err != nil {
		return err
	}
	if _, err := c.BlobLocator(); err != nil {
		return err
	}
	if _, err := c.perReplicaStore(); err != nil {
		return err
	}
	if err := c.validateService(); err != nil {
		return err
	}
	if err := c.validatePolicy(); err != nil {
		return err
	}
	if len(c.Tenants) == 0 || len(c.Tenants) > 100 || len(c.Sources) == 0 || len(c.Sources) > catalog.MaxSources {
		return fmt.Errorf("require 1..100 tenants and 1..%d sources", catalog.MaxSources)
	}
	if err := c.normalizeTenants(); err != nil {
		return err
	}
	if err := c.normalizeSources(); err != nil {
		return err
	}
	if err := c.validateColdRetention(); err != nil {
		return err
	}
	if err := c.validateCompaction(); err != nil {
		return err
	}
	if c.DiskCache != nil {
		if err := c.validateDiskCache(); err != nil {
			return err
		}
	}
	return c.validateBudgets()
}

// MinColdRetentionGCAge is the smallest garbage collection age with Cold
// retention or window compaction: a query that selected a window before its
// retirement or compaction may read its objects for up to the gateway's
// 30-second request cap.
const MinColdRetentionGCAge = 10 * time.Minute

// validateCompaction parses the optional automatic compaction settings. Like
// Cold retention, compaction requires orphan GC so superseded objects are
// deleted only after MinColdRetentionGCAge.
func (c *Config) validateCompaction() error {
	c.compactionInterval, c.compactionWindow, c.compactionAge = 0, 0, 0
	if c.Service.CompactionInterval == "" {
		if c.Service.CompactionWindow != "" || c.Service.CompactionMinAge != "" {
			return errors.New("service.compaction_window and service.compaction_min_age require service.compaction_interval")
		}
		return nil
	}
	var ok bool
	if c.compactionInterval, ok = serviceDuration(c.Service.CompactionInterval, 0, 10*time.Millisecond); !ok {
		return errors.New("service.compaction_interval must be whole milliseconds between 10ms and 24h")
	}
	target, err := parseCompactionWindow(c.Service.CompactionWindow, c.window)
	if err != nil {
		return err
	}
	age, err := parseCompactionMinAge(c.Service.CompactionMinAge)
	if err != nil {
		return err
	}
	if c.orphanGCInterval == 0 {
		return errors.New("service.compaction_interval requires service.orphan_gc_interval, which deletes superseded objects")
	}
	if c.orphanGCMinAge < MinColdRetentionGCAge {
		return errors.New("service.compaction_interval requires service.orphan_gc_min_age of at least 10m")
	}
	c.compactionWindow, c.compactionAge = target, age
	return nil
}

// DefaultCompactionMinAge is the default minimum age past a window's end before
// scheduled compaction merges it, when service.compaction_min_age is omitted.
const DefaultCompactionMinAge = 24 * time.Hour

func parseCompactionWindow(raw string, base time.Duration) (time.Duration, error) {
	if raw == "" {
		return 0, errors.New("service.compaction_interval requires service.compaction_window")
	}
	target, err := time.ParseDuration(raw)
	if err != nil || target%time.Millisecond != 0 || target < 2*base || target%base != 0 || target > 30*24*time.Hour || target/base > catalog.MaxCompactedWindows {
		return 0, fmt.Errorf("service.compaction_window must be a whole multiple in [2,%d] of window, up to 720h", catalog.MaxCompactedWindows)
	}
	return target, nil
}

func parseCompactionMinAge(raw string) (time.Duration, error) {
	if raw == "" {
		return DefaultCompactionMinAge, nil
	}
	age, err := time.ParseDuration(raw)
	if err != nil || age < 0 || age%time.Millisecond != 0 || age > 30*24*time.Hour {
		return 0, errors.New("service.compaction_min_age must be nonnegative whole milliseconds up to 720h")
	}
	return age, nil
}

// validateColdRetention parses the optional Cold retention. Retired objects
// are deleted by garbage collection, which must be enabled. Cold must keep
// data longer than Hot, so that retirement never removes the only copy of a
// range that queries are guaranteed to find.
func (c *Config) validateColdRetention() error {
	c.coldRetention = 0
	if c.ColdRetention == "" {
		return nil
	}
	d, err := time.ParseDuration(c.ColdRetention)
	if err != nil || d%time.Millisecond != 0 || d <= c.retention || d > 100*365*24*time.Hour {
		return errors.New("cold_retention must be whole milliseconds greater than hot_retention, up to 876000h")
	}
	if c.orphanGCInterval == 0 {
		return errors.New("cold_retention requires service.orphan_gc_interval, which deletes retired objects")
	}
	if c.orphanGCMinAge < MinColdRetentionGCAge {
		return errors.New("cold_retention requires service.orphan_gc_min_age of at least 10m")
	}
	c.coldRetention = d
	return nil
}

func (c *Config) validateCatalog() error {
	if !safeID.MatchString(c.Catalog.ID) || c.Catalog.ID == "." || c.Catalog.ID == ".." {
		return errors.New("catalog.id must be a pinned nonempty safe identity (max 128 bytes)")
	}
	switch c.Catalog.Type {
	case "sqlite":
		return c.validateSQLiteCatalog()
	case "postgres":
		return c.validatePostgresCatalog()
	default:
		return errors.New("catalog.type must be sqlite or postgres; S3 is not a catalog authority")
	}
}

func (c *Config) validateSQLiteCatalog() error {
	if c.Catalog.Path == "" || c.Catalog.DSNEnv != "" {
		return errors.New("SQLite catalog requires path and no dsn_env")
	}
	if c.Store.Type == "local" && samePath(c.Catalog.Path, c.Store.Path) {
		return errors.New("catalog and blob directories must be distinct")
	}
	return nil
}

func (c *Config) validatePostgresCatalog() error {
	if !environmentName.MatchString(c.Catalog.DSNEnv) || c.Catalog.Path != "" {
		return errors.New("PostgreSQL catalog requires dsn_env naming an environment variable, with no path")
	}
	if c.Store.Type != "s3" {
		return errors.New("PostgreSQL service requires shared S3 blob storage")
	}
	return nil
}

// validateStore also applies the default S3 request limits of a SQLite catalog.
// A PostgreSQL catalog requires explicit aggregate limits.
func (c *Config) validateStore() error {
	switch c.Store.Type {
	case "local":
		if c.Store.Path == "" {
			return errors.New("local blob store requires path")
		}
		if c.Store.hasRequestLimits() {
			return errors.New("S3 request limits do not apply to local blobs")
		}
		if c.Store.MultipartThresholdBytes != 0 || c.Store.MultipartPartBytes != 0 {
			return errors.New("S3 multipart upload settings do not apply to local blobs")
		}
	case "s3":
		if c.Store.Bucket == "" {
			return errors.New("S3 blob store requires bucket")
		}
		if c.Catalog.Type == "sqlite" && !c.Store.hasRequestLimits() {
			c.Store.RequestsPerSecond, c.Store.MaxConcurrentRequests, c.Store.MaxQueuedRequests = 80, 8, 64
		}
		if c.Catalog.Type == "postgres" && (c.Store.RequestsPerSecond == 0 || c.Store.MaxConcurrentRequests == 0 || c.Store.MaxQueuedRequests == 0) {
			return errors.New("PostgreSQL service requires explicit aggregate S3 request limits")
		}
		if c.Store.hasRequestLimits() && !c.Store.requestLimitsBounded() {
			return errors.New("configure positive bounded S3 requests_per_second, max_concurrent_requests and max_queued_requests together")
		}
		if err := c.validateStoreMultipart(); err != nil {
			return err
		}
	default:
		return errors.New("store.type must be local or s3")
	}
	return nil
}

func (c *Config) validateStoreMultipart() error {
	if c.Store.MultipartThresholdBytes == 0 {
		if c.Store.MultipartPartBytes != 0 {
			return errors.New("store.multipart_part_bytes requires store.multipart_threshold_bytes")
		}
		return nil
	}
	if c.Store.MultipartThresholdBytes < objectstore.MinMultipartPartBytes || c.Store.MultipartThresholdBytes > objectstore.DefaultMaxObjectBytes {
		return fmt.Errorf("store.multipart_threshold_bytes must be in [%d,%d]", objectstore.MinMultipartPartBytes, objectstore.DefaultMaxObjectBytes)
	}
	if c.Store.MultipartPartBytes == 0 {
		return nil
	}
	maxPart := min(c.Store.MultipartThresholdBytes, objectstore.MaxMultipartPartBytes)
	if c.Store.MultipartPartBytes < objectstore.MinMultipartPartBytes || c.Store.MultipartPartBytes > maxPart {
		return fmt.Errorf("store.multipart_part_bytes must be in [%d,%d]", objectstore.MinMultipartPartBytes, maxPart)
	}
	return nil
}

func (s Store) hasRequestLimits() bool {
	return s.RequestsPerSecond != 0 || s.MaxConcurrentRequests != 0 || s.MaxQueuedRequests != 0
}

func (s Store) requestLimitsBounded() bool {
	if math.IsNaN(s.RequestsPerSecond) || math.IsInf(s.RequestsPerSecond, 0) || s.RequestsPerSecond <= 0 || s.RequestsPerSecond > 1000000 {
		return false
	}
	return s.MaxConcurrentRequests >= 1 && s.MaxConcurrentRequests <= 10000 && s.MaxQueuedRequests >= 1 && s.MaxQueuedRequests <= 100000
}

func (c *Config) validateService() error {
	if c.Service.ArchiveLeaseTTL != "" && c.Catalog.Type != "postgres" {
		return errors.New("service.archive_lease_ttl requires a PostgreSQL catalog")
	}
	var ok bool
	if c.archiveLeaseTTL, ok = serviceDuration(c.Service.ArchiveLeaseTTL, 30*time.Second, 3*time.Second); !ok {
		return errors.New("service.archive_lease_ttl must be whole milliseconds between 3s and 24h")
	}
	if c.archiveTimeout, ok = serviceDuration(c.Service.ArchiveTimeout, 2*time.Minute, 10*time.Millisecond); !ok {
		return errors.New("service.archive_timeout must be whole milliseconds between 10ms and 24h")
	}
	if c.archiveInterval, ok = serviceDuration(c.Service.ArchiveInterval, 30*time.Second, 10*time.Millisecond); !ok {
		return errors.New("service.archive_interval must be whole milliseconds between 10ms and 24h")
	}
	if err := c.validateArchiveWorkers(); err != nil {
		return err
	}
	return c.validateOrphanGC()
}

// MaxArchiveWorkers bounds the streams that are archived at the same time.
const MaxArchiveWorkers = 16

// validateArchiveWorkers keeps the workers from holding every S3 request slot and
// from filling the queue, which refuses the requests of queries when it is full.
// Each worker has at most one request at a time.
func (c *Config) validateArchiveWorkers() error {
	if c.Service.ArchiveWorkers < 0 || c.Service.ArchiveWorkers > MaxArchiveWorkers {
		return fmt.Errorf("service.archive_workers must be between 1 and %d", MaxArchiveWorkers)
	}
	store, err := c.perReplicaStore()
	if err != nil {
		return err
	}
	if c.Service.ArchiveWorkers <= 1 || !store.hasRequestLimits() {
		return nil
	}
	if c.Service.ArchiveWorkers >= store.MaxConcurrentRequests {
		return fmt.Errorf("service.archive_workers must be less than the %d concurrent S3 requests of a process, so that queries have a slot", store.MaxConcurrentRequests)
	}
	if c.Service.ArchiveWorkers > store.MaxQueuedRequests/2 {
		return fmt.Errorf("service.archive_workers must be at most half of the %d queued S3 requests of a process", store.MaxQueuedRequests)
	}
	return nil
}

// DefaultOrphanGCMinAge is the default age at which garbage collection may
// claim the objects of an attempt that has not published.
const DefaultOrphanGCMinAge = 24 * time.Hour

// validateOrphanGC parses the optional garbage collection settings. The
// minimum age keeps collection from discarding attempts that may still run.
func (c *Config) validateOrphanGC() error {
	c.orphanGCInterval, c.orphanGCMinAge = 0, 0
	if c.Service.OrphanGCInterval == "" {
		if c.Service.OrphanGCMinAge != "" {
			return errors.New("service.orphan_gc_min_age requires service.orphan_gc_interval")
		}
		if c.Store.MultipartThresholdBytes != 0 {
			return errors.New("store.multipart_threshold_bytes requires service.orphan_gc_interval")
		}
		return nil
	}
	var ok bool
	if c.orphanGCInterval, ok = serviceDuration(c.Service.OrphanGCInterval, 0, 10*time.Millisecond); !ok {
		return errors.New("service.orphan_gc_interval must be whole milliseconds between 10ms and 24h")
	}
	c.orphanGCMinAge = DefaultOrphanGCMinAge
	if c.Service.OrphanGCMinAge != "" {
		d, err := time.ParseDuration(c.Service.OrphanGCMinAge)
		if err != nil || d%time.Millisecond != 0 || d > 30*24*time.Hour {
			return errors.New("service.orphan_gc_min_age must be whole milliseconds up to 720h")
		}
		c.orphanGCMinAge = d
	}
	if c.orphanGCMinAge < c.archiveTimeout {
		return errors.New("service.orphan_gc_min_age must be at least service.archive_timeout")
	}
	return nil
}

// serviceDuration parses an optional service period, which must be whole
// milliseconds between minimum and 24h. An empty value selects the default.
func serviceDuration(value string, defaultValue, minimum time.Duration) (time.Duration, bool) {
	if value == "" {
		return defaultValue, true
	}
	d, err := time.ParseDuration(value)
	return d, err == nil && d >= minimum && d <= 24*time.Hour && d%time.Millisecond == 0
}

// validatePolicy parses the archive durations and checks the retention,
// lateness and coverage contract they define.
func (c *Config) validatePolicy() error {
	fields := []struct {
		key, s string
		p      *time.Duration
	}{
		{"publication_allowance", cmp.Or(c.PublicationAllowance, "0s"), &c.allowance},
		{"archive_age", c.ArchiveAge, &c.age},
		{"hot_retention", c.HotRetention, &c.retention},
		{"lateness", c.Lateness, &c.lateness},
		{"safety_margin", c.SafetyMargin, &c.safety},
		{"window", c.Window, &c.window},
	}
	for _, f := range fields {
		v, e := time.ParseDuration(f.s)
		if e != nil {
			return fmt.Errorf("%s: %w", f.key, e)
		}
		if v%time.Millisecond != 0 {
			return fmt.Errorf("%s: durations must be whole milliseconds", f.key)
		}
		*f.p = v
	}
	if c.lateness < 0 || c.age <= c.lateness || c.safety <= 0 || c.window <= 0 || c.window.Milliseconds() == 0 || c.age <= 0 || c.retention <= c.age || c.retention-c.age <= c.safety || c.retention-c.age-c.safety <= c.window {
		return errors.New("require H>L>=0, window>0, safety>0 and R-H>safety+window")
	}
	// Hot answers for an unpublished window until the allowance has passed.
	if c.allowance < 0 || c.retention-c.age-c.safety-c.window <= c.allowance {
		return errors.New("require publication_allowance>=0 and R-H>publication_allowance+safety+window")
	}
	if !c.LatenessEnforced {
		return errors.New("bounded lateness must be enforced outside vmtier; set lateness_enforced only after enforcing ingress policy")
	}
	if c.CoverageStart <= 0 || c.CoverageStart%c.window.Milliseconds() != 0 {
		return errors.New("coverage_start_ms must be positive and UTC window aligned")
	}
	return nil
}

// normalizeTenants rewrites each tenant in its canonical form and rejects duplicates.
func (c *Config) normalizeTenants() error {
	seen := map[string]bool{}
	for i, t := range c.Tenants {
		p, e := pack.ParseTenant(t)
		if e != nil {
			return e
		}
		t = p.String()
		if seen[t] {
			return errors.New("duplicate tenant")
		}
		seen[t] = true
		c.Tenants[i] = t
	}
	return nil
}

// normalizeSources trims the trailing slashes of each source URL and rejects
// duplicate IDs or URLs.
func (c *Config) normalizeSources() error {
	seen := map[string]bool{}
	urls := map[string]bool{}
	for i, s := range c.Sources {
		if !safeID.MatchString(s.ID) || s.ID == "." || s.ID == ".." || seen[s.ID] {
			return errors.New("invalid or duplicate source ID")
		}
		seen[s.ID] = true
		u, e := url.Parse(s.URL)
		if e != nil || !isHTTPBaseURL(u) {
			return errors.New("invalid source URL; use hot-only vmselect base URL without credentials")
		}
		s.URL = strings.TrimRight(s.URL, "/")
		if urls[s.URL] {
			return errors.New("duplicate source URL")
		}
		urls[s.URL] = true
		c.Sources[i] = s
	}
	return c.expandSources()
}

// expandSources replaces each source with shards by its shards.
func (c *Config) expandSources() error {
	c.archiveSources, c.shardedSources = nil, nil
	seen := map[string]bool{}
	for _, s := range c.Sources {
		sources := []archive.Source{{ID: s.ID, URL: s.URL}}
		if s.Shards != nil {
			sharded := catalog.ShardedSource{ID: s.ID, URLFingerprint: pack.Sum([]byte(s.URL)), Tree: s.Shards}
			shards, err := sharded.Shards()
			if err != nil {
				return err
			}
			c.shardedSources = append(c.shardedSources, sharded)
			sources = nil
			for _, shard := range shards {
				sources = append(sources, archive.Source{ID: shard.ID, URL: s.URL, Shard: shard.Group, Fingerprint: shard.Fingerprint})
			}
		}
		for _, source := range sources {
			if len(source.ID) > 128 || seen[source.ID] {
				return fmt.Errorf("source ID %q is too long or is also the ID of a shard", source.ID)
			}
			seen[source.ID] = true
		}
		c.archiveSources = append(c.archiveSources, sources...)
	}
	if len(c.archiveSources) > catalog.MaxSources || len(c.archiveSources)*len(c.Tenants) > catalog.MaxStreams {
		return fmt.Errorf("the configuration has %d sources and shards for %d tenants; the limits are %d of them and %d streams", len(c.archiveSources), len(c.Tenants), catalog.MaxSources, catalog.MaxStreams)
	}
	return nil
}

// ArchiveSources returns the sources of the catalog: a shard is one of its own.
func (c *Config) ArchiveSources() []archive.Source { return slices.Clone(c.archiveSources) }

// SelectSource returns the source that a -source flag selects. Without the flag
// it is the only source, or empty.
func (c *Config) SelectSource(id string) (string, error) {
	if id == "" && len(c.archiveSources) == 1 {
		return c.archiveSources[0].ID, nil
	}
	for _, s := range c.shardedSources {
		if s.ID != id {
			continue
		}
		shards, err := s.Shards()
		if err != nil {
			return "", err
		}
		return "", fmt.Errorf("source %s has the shards %s to %s; select one of them", id, shards[0].ID, shards[len(shards)-1].ID)
	}
	return id, nil
}

// SelectWholeSource is SelectSource for a command that works on a source with
// all its shards.
func (c *Config) SelectWholeSource(id string) string {
	if id == "" && len(c.Sources) == 1 {
		return c.Sources[0].ID
	}
	return id
}

// isHTTPBaseURL reports whether u is an HTTP(S) URL with a host and without
// credentials, query or fragment.
func isHTTPBaseURL(u *url.URL) bool {
	return u.Host != "" && (u.Scheme == "http" || u.Scheme == "https") && u.User == nil && u.RawQuery == "" && u.Fragment == ""
}

func (c *Config) validateBudgets() error {
	if c.CacheBytes < 0 || c.CacheBytes > 256<<20 || c.MaxQueryBytes < 0 || c.MaxQueryBytes > 1<<30 {
		return errors.New("cache/query budgets outside safe bounds")
	}
	if c.MaxPackBlocks < 0 || c.MaxPackBlocks > pack.DefaultLimits().MaxBlocks {
		return errors.New("max_pack_blocks must be 0 (default) or 1..100000")
	}
	if most := pack.DefaultLimits().MaxBlockRows; c.MaxBlockRows != 0 && (c.MaxBlockRows < pack.MinBlockRows || c.MaxBlockRows > most) {
		return fmt.Errorf("max_block_rows must be 0 (default) or %d..%d", pack.MinBlockRows, most)
	}
	if _, ok := archiveNormalization(c.ArchiveNormalization); !ok {
		return errors.New(`archive_normalization must be "lossless" (default) or "off"`)
	}
	if _, ok := archiveIndexEncoding(c.ArchiveIndexEncoding); !ok {
		return errors.New(`archive_index_encoding must be "binary" (default) or "json"`)
	}
	limits := c.GatewayLimits()
	if c.QueryMemoryBytes < 0 || limits.QueryMemoryBytes < limits.QueryWorkBytes || limits.QueryMemoryBytes > 8<<30 {
		return errors.New("query_memory_bytes must cover max_query_bytes and be at most 8 GiB (defaults: 256 MiB shared, 128 MiB per query)")
	}
	return nil
}

// GatewayLimits reserves the reader's full logical work budget before each query.
func (c *Config) GatewayLimits() gateway.Limits {
	work, shared := c.MaxQueryBytes, c.QueryMemoryBytes
	if work == 0 {
		work = 128 << 20
	}
	if shared == 0 {
		shared = 256 << 20
	}
	return gateway.Limits{QueryWorkBytes: work, QueryMemoryBytes: shared}
}

// ValidateArchiveRange prevents partial or differently aligned windows from
// making later scheduler retries overlap previously committed coverage.
func (c *Config) ValidateArchiveRange(start, end int64) error {
	if c.window < time.Millisecond {
		return errors.New("configuration must be validated before archive")
	}
	if start < c.CoverageStart || start >= end {
		return errors.New("archive range must start at/after coverage_start_ms and have start < end")
	}
	if start%c.window.Milliseconds() != 0 || end%c.window.Milliseconds() != 0 {
		return errors.New("archive start and end must be UTC window aligned")
	}
	return nil
}
func (c *Config) OpenBlobs() (objectstore.BlobStore, error) {
	store, err := c.perReplicaStore()
	if err != nil {
		return nil, err
	}
	switch store.Type {
	case "local":
		return objectstore.NewLocal(store.Path, 64<<20)
	case "s3":
		return objectstore.NewS3(objectstore.S3Config{
			Endpoint:                store.Endpoint,
			Region:                  store.Region,
			Bucket:                  store.Bucket,
			Prefix:                  store.Prefix,
			RequestsPerSecond:       store.RequestsPerSecond,
			MaxConcurrentRequests:   store.MaxConcurrentRequests,
			MaxQueuedRequests:       store.MaxQueuedRequests,
			MultipartThresholdBytes: store.MultipartThresholdBytes,
			MultipartPartBytes:      store.MultipartPartBytes,
		})
	default:
		return nil, fmt.Errorf("unsupported store type %q", c.Store.Type)
	}
}
func (c *Config) Archive(start, end int64) archive.Config {
	normalization, _ := archiveNormalization(c.ArchiveNormalization)
	indexEncoding, _ := archiveIndexEncoding(c.ArchiveIndexEncoding)
	return archive.Config{CoverageStart: c.CoverageStart, Tenants: c.Tenants, Sources: c.ArchiveSources(), ShardedSources: c.shardedSources, StartMS: start, EndMS: end, Age: c.age, Retention: c.retention, Lateness: c.lateness, SafetyMargin: c.safety, Window: c.window, LatenessEnforced: c.LatenessEnforced, PackLimits: c.PackLimits(), Normalization: normalization, IndexEncoding: indexEncoding}
}

// archiveIndexEncoding maps the archive_index_encoding key to the encoding of
// the index of new packs (ADR 0022). An omitted key selects the binary
// encoding.
func archiveIndexEncoding(value string) (pack.IndexEncoding, bool) {
	switch value {
	case "", "binary":
		return pack.IndexEncodingBinary, true
	case "json":
		return pack.IndexEncodingJSON, true
	}
	return pack.IndexEncodingBinary, false
}

// PackLimits returns the limits of the packs that the archiver and the compactor
// build. The zero values select the defaults.
func (c *Config) PackLimits() pack.Limits {
	return pack.Limits{MaxBlocks: c.MaxPackBlocks, MaxBlockRows: c.MaxBlockRows}
}

// archiveNormalization maps the archive_normalization key to the stored form
// of new windows (ADR 0021). An omitted key selects the lossless form.
func archiveNormalization(value string) (archive.Normalization, bool) {
	switch value {
	case "", "lossless":
		return archive.NormalizeLossless, true
	case "off":
		return archive.NormalizeOff, true
	}
	return archive.NormalizeLossless, false
}
func (c *Config) Retention() time.Duration { return c.retention }

func (c *Config) ArchiveInterval() time.Duration { return c.archiveInterval }

// ArchiveWorkers returns the number of streams that are archived at the same
// time.
func (c *Config) ArchiveWorkers() int { return max(c.Service.ArchiveWorkers, 1) }

func (c *Config) ArchiveTimeout() time.Duration { return c.archiveTimeout }

func (c *Config) ArchiveLeaseTTL() time.Duration { return c.archiveLeaseTTL }

// ColdRetentionPeriod returns how long Cold keeps archived windows; zero
// keeps them.
func (c *Config) ColdRetentionPeriod() time.Duration { return c.coldRetention }

// OrphanGC returns the garbage collection interval, zero when disabled, and
// the age at which an unpublished object may be claimed.
func (c *Config) OrphanGC() (interval, minAge time.Duration) {
	return c.orphanGCInterval, c.orphanGCMinAge
}

// Compaction returns the automatic compaction interval (zero when disabled),
// target compacted window width, and minimum window age.
func (c *Config) Compaction() (interval, targetWindow, minAge time.Duration) {
	return c.compactionInterval, c.compactionWindow, c.compactionAge
}

// PostgresDSN resolves credentials at use time; connection strings are never
// stored in the JSON configuration or included in configuration errors.
func (c *Config) PostgresDSN() (string, error) {
	if c.Catalog.Type != "postgres" || !environmentName.MatchString(c.Catalog.DSNEnv) {
		return "", errors.New("PostgreSQL catalog requires a valid dsn_env")
	}
	dsn := os.Getenv(c.Catalog.DSNEnv)
	if strings.TrimSpace(dsn) == "" {
		return "", fmt.Errorf("PostgreSQL connection environment variable %s is unset or empty", c.Catalog.DSNEnv)
	}
	return dsn, nil
}

func (c *Config) ArchiveContract() catalog.Contract {
	out := catalog.Contract{CoverageStart: c.CoverageStart, WindowMS: c.window.Milliseconds(), AgeMS: c.age.Milliseconds(), LatenessMS: c.lateness.Milliseconds(), DedupMS: 1, Tenants: append([]string(nil), c.Tenants...)}
	for _, source := range c.archiveSources {
		out.Sources = append(out.Sources, catalog.Source{ID: source.ID, Fingerprint: source.ContractFingerprint()})
	}
	out.ShardedSources = slices.Clone(c.shardedSources)
	return out
}

func (c *Config) BlobLocator() (catalog.BlobLocator, error) {
	return catalog.NormalizeBlobLocator(catalog.BlobLocator{Type: c.Store.Type, Path: c.Store.Path, Endpoint: c.Store.Endpoint, Region: c.Store.Region, Bucket: c.Store.Bucket, Prefix: c.Store.Prefix})
}

func (c *Config) RepositoryReader(s objectstore.BlobStore, db catalog.Repository) (*cold.Reader, error) {
	blob, err := c.BlobLocator()
	if err != nil {
		return nil, err
	}
	r := &cold.Reader{Store: s, Repository: db, BlobLocator: blob, DedupMS: 1, LatenessMS: c.lateness.Milliseconds(), Tenants: map[string]bool{}, SourceFingerprints: map[string]string{}, CoverageStart: c.CoverageStart, Age: c.age, Allowance: c.allowance, Window: c.window, CacheBytes: c.CacheBytes, MaxQueryBytes: c.MaxQueryBytes}
	for _, t := range c.Tenants {
		r.Tenants[t] = true
	}
	for _, s := range c.archiveSources {
		r.Sources = append(r.Sources, s.ID)
		r.SourceFingerprints[s.ID] = s.ContractFingerprint()
	}
	r.ShardedSources = slices.Clone(c.shardedSources)
	return r, nil
}

func samePath(a, b string) bool {
	absoluteA, errA := filepath.Abs(a)
	absoluteB, errB := filepath.Abs(b)
	if errA != nil || errB != nil {
		return false
	}
	if resolved, err := filepath.EvalSymlinks(absoluteA); err == nil {
		absoluteA = resolved
	}
	if resolved, err := filepath.EvalSymlinks(absoluteB); err == nil {
		absoluteB = resolved
	}
	return absoluteA == absoluteB
}

func (c *Config) validateDiskCache() error {
	d := c.DiskCache
	if err := d.Validate(); err != nil {
		return err
	}
	for _, path := range []string{c.Catalog.Path, c.Store.Path} {
		if path == "" {
			continue
		}
		abs, err := filepath.Abs(path)
		if err != nil {
			return err
		}
		// The cache itself refuses symlinks. Compare both the configured
		// paths and existing targets of the service's other directories.
		real, err := resolveServicePath(abs)
		if err != nil {
			return fmt.Errorf("check disk_cache overlap: %w", err)
		}
		for _, other := range []string{abs, real} {
			if other != "" && (strings.HasPrefix(d.Dir+"/", other+"/") || strings.HasPrefix(other+"/", d.Dir+"/") || other == "/") {
				return errors.New("disk_cache.dir overlaps catalog or object storage")
			}
		}
	}
	return nil
}

// Resolve existing parents even when initialization has yet to create the
// catalog or blob directory. A dangling link is not a missing directory.
func resolveServicePath(path string) (string, error) {
	for ancestor := path; ; ancestor = filepath.Dir(ancestor) {
		real, err := filepath.EvalSymlinks(ancestor)
		if err == nil {
			return filepath.Join(real, strings.TrimPrefix(path, ancestor)), nil
		}
		if !errors.Is(err, os.ErrNotExist) || ancestor == filepath.Dir(ancestor) {
			return "", err
		}
		if _, statErr := os.Lstat(ancestor); !errors.Is(statErr, os.ErrNotExist) {
			return "", err
		}
	}
}
