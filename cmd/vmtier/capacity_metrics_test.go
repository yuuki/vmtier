package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/storage"
	"github.com/yuuki/vmtier/internal/archive"
	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/cold"
	"github.com/yuuki/vmtier/internal/cold/indexdisk"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/gateway"
	"github.com/yuuki/vmtier/internal/pack"
	"github.com/yuuki/vmtier/internal/querylimit"
)

func TestWindowFailureMetricsAreBoundedAndResetOnRestart(t *testing.T) {
	config := &config.Config{Tenants: []string{"1:2"}}
	var m windowFailureMetrics
	m.init(config.Tenants, []archive.Source{{ID: "hot"}})
	var workers sync.WaitGroup
	for i := 0; i < 10; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			m.record("1:2", "hot", errors.New("secret dynamic error text"))
			m.record("1:2", "hot", fmt.Errorf("wrapped: %w", context.DeadlineExceeded))
			m.record("1:2", "hot", context.Canceled)
			// A mismatch counts as verification, also when it ends in a timeout.
			m.record("1:2", "hot", errors.Join(fmt.Errorf("verify: %w", archive.ErrVerificationMismatch), context.DeadlineExceeded))
			m.record("unknown", "hot", errors.New("unknown stream"))
			m.record("1:2", "hot", nil)
		}()
	}
	workers.Wait()
	var output bytes.Buffer
	m.write(&output)
	if strings.Contains(output.String(), "secret") || strings.Contains(output.String(), "unknown") || strings.Count(output.String(), "\n") != 4 {
		t.Fatalf("unbounded metric labels: %s", output.String())
	}
	for _, reason := range []string{"error", "timeout", "canceled", "verification"} {
		if !strings.Contains(output.String(), `reason="`+reason+`"} 10`) {
			t.Fatalf("missing %s attempts: %s", reason, output.String())
		}
	}
	m.init(config.Tenants, []archive.Source{{ID: "hot"}})
	output.Reset()
	m.write(&output)
	if strings.Count(output.String(), "} 0\n") != 4 {
		t.Fatalf("new process counters did not reset: %s", output.String())
	}
}

type metricsLimitBackend struct{}

func (metricsLimitBackend) Search(context.Context, *storage.SearchQuery) ([]storage.MetricBlock, error) {
	return nil, querylimit.Errorf(querylimit.ReadBytes, "fixture exceeded the read budget")
}

func TestCapacityMetricsObserveAuthorityAndQueryRefusals(t *testing.T) {
	ctx := context.Background()
	c, _ := sqliteCLIConfig(t, t.TempDir(), false)
	c.Catalog.Type, c.Catalog.Path = "sqlite", filepath.Join(t.TempDir(), "catalog")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	blob, err := c.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreateSQLite(ctx, c.Catalog.Path, c.Catalog.ID, c.ArchiveContract(), blob)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store, err := c.OpenBlobs()
	if err != nil {
		t.Fatal(err)
	}
	if closer, ok := store.(interface{ Close() error }); ok {
		defer closer.Close()
	}
	reader, err := c.RepositoryReader(store, db)
	if err != nil {
		t.Fatal(err)
	}
	api := gateway.New(metricsLimitBackend{}, gateway.Limits{})
	if _, err := api.InitSearch(context.Background(), nil, &storage.SearchQuery{AccountID: 1, ProjectID: 2, MinTimestamp: 1, MaxTimestamp: 2}); querylimit.Reason(err) != querylimit.ReadBytes {
		t.Fatalf("fixture refusal: %v", err)
	}
	var stats serviceStats
	stats.windowFailures.init(c.Tenants, c.ArchiveSources())
	stats.windowFailures.record("1:2", "hot", context.DeadlineExceeded)
	mux := serveMux(context.Background(), &c, reader, api, store, &stats)
	scrape := func() string {
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if recorder.Code != 200 {
			t.Fatalf("scrape status=%d", recorder.Code)
		}
		return recorder.Body.String()
	}
	output := scrape()
	for _, want := range []string{
		"vmtier_catalog_capacity_available 1\n", "vmtier_catalog_file_bytes{file=\"database\"}",
		"vmtier_catalog_committed_object_bytes{kind=\"data\"} 0\n", "vmtier_cache_used_bytes 0\n",
		"vmtier_stream_windows{tenant=\"1:2\",source=\"hot\"} 0\n",
		"vmtier_query_memory_reserved_bytes 0\n", "vmtier_query_limit_refusals_total{reason=\"read_bytes\"} 1\n",
		"vmtier_archive_failed_windows_total{tenant=\"1:2\",source=\"hot\",reason=\"timeout\"} 1\n",
		"vmtier_go_heap_objects_bytes ", "vmtier_go_heap_alloc_bytes_total ",
		"vmtier_archive_verifier_bytes 0\n", "vmtier_archive_pack_bytes 0\n", "vmtier_archive_normalizer_bytes 0\n", "vmtier_archive_normalizer_peak_bytes 0\n",
		"vmtier_cache_evictions_total 0\n", "vmtier_query_work_peak_bytes 0\n",
		"vmtier_build_info{version=", "vm_version=\"" + pack.VMVersion + "\"} 1\n",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("missing %q in %s", want, output)
		}
	}
	// A backend without local-file capacity still provides catalog status and
	// query service; it must not emit invented SQLite file or object gauges.
	reader.Repository = struct{ catalog.Repository }{db}
	output = scrape()
	if !strings.Contains(output, "vmtier_catalog_capacity_available 0\n") || strings.Contains(output, "vmtier_catalog_committed_object_bytes") || strings.Contains(output, "vmtier_stream_windows") || strings.Contains(output, "vmtier_catalog_file_bytes") || !strings.Contains(output, "vmtier_catalog_generation 0\n") {
		t.Fatalf("unsupported capacity was not separated from catalog status: %s", output)
	}
	reader.Repository = db
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	output = scrape()
	if !strings.Contains(output, "vmtier_catalog_capacity_available 0\n") || strings.Contains(output, "vmtier_catalog_committed_object_bytes") || strings.Contains(output, "vmtier_stream_windows") || strings.Contains(output, "vmtier_catalog_file_bytes") {
		t.Fatalf("unavailable catalog published false or stale capacity: %s", output)
	}
}

func TestPostgresCapacityMetricsOmitOnlyLocalFiles(t *testing.T) {
	ctx, c, _, dsn := postgresCLIConfig(t)
	blob, err := c.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreatePostgres(ctx, dsn, c.Catalog.ID, c.ArchiveContract(), blob)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// The S3 client needs credentials to be created; capacity metrics never
	// contact the store.
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	store, err := c.OpenBlobs()
	if err != nil {
		t.Fatal(err)
	}
	reader, err := c.RepositoryReader(store, db)
	if err != nil {
		t.Fatal(err)
	}
	var stats serviceStats
	stats.windowFailures.init(c.Tenants, c.ArchiveSources())
	mux := serveMux(context.Background(), &c, reader, gateway.New(metricsLimitBackend{}, gateway.Limits{}), store, &stats)
	scrape := func() string {
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if recorder.Code != 200 {
			t.Fatalf("scrape status=%d", recorder.Code)
		}
		return recorder.Body.String()
	}
	output := scrape()
	for _, want := range []string{
		"vmtier_catalog_capacity_available 1\n", "vmtier_catalog_committed_object_bytes{kind=\"data\"} 0\n",
		"vmtier_catalog_committed_object_bytes{kind=\"index\"} 0\n", "vmtier_catalog_windows 0\n", "vmtier_catalog_packs 0\n",
		"vmtier_stream_committed_object_bytes{tenant=\"1:2\",source=\"hot\",kind=\"data\"} 0\n",
		"vmtier_stream_committed_object_bytes{tenant=\"1:2\",source=\"hot\",kind=\"index\"} 0\n",
		"vmtier_stream_windows{tenant=\"1:2\",source=\"hot\"} 0\n", "vmtier_stream_packs{tenant=\"1:2\",source=\"hot\"} 0\n",
		"vmtier_stream_last_window_packs{tenant=\"1:2\",source=\"hot\"} 0\n",
	} {
		if !strings.Contains(output, want) {
			t.Fatalf("missing %q in %s", want, output)
		}
	}
	if strings.Contains(output, "vmtier_catalog_file_bytes") {
		t.Fatalf("PostgreSQL reported local SQLite files: %s", output)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	output = scrape()
	if !strings.Contains(output, "vmtier_catalog_capacity_available 0\n") || strings.Contains(output, "vmtier_catalog_committed_object_bytes") || strings.Contains(output, "vmtier_catalog_windows") || strings.Contains(output, "vmtier_stream_committed_object_bytes") || strings.Contains(output, "vmtier_stream_windows") {
		t.Fatalf("unavailable catalog published false or stale capacity: %s", output)
	}
}

func TestDiskCacheMetrics(t *testing.T) {
	var out bytes.Buffer
	reader := new(cold.Reader)
	writeDiskCacheMetrics(&out, reader)
	if out.Len() != 0 {
		t.Fatal("disabled cache emitted metrics")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	m, err := indexdisk.Start(t.Context(), indexdisk.Config{Dir: dir, MaxBytes: 1 << 20, MaxEntries: 1, MaxIO: 2, MaxFills: 1, MaxBufferBytes: 32 << 20, ReadTimeoutMS: 1000, QueryWaitMS: 2000, Eviction: "lru"})
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	reader.Disk = m
	writeDiskCacheMetrics(&out, reader)
	if !strings.Contains(out.String(), "vmtier_disk_cache_limit_bytes 1048576\n") || !strings.Contains(out.String(), "vmtier_disk_cache_hits_total 0\n") || strings.Contains(out.String(), dir) {
		t.Fatal(out.String())
	}
	waitIdle := func() {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if d := m.Stats(); d.Active && d.Jobs == 0 {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("cache not idle: %+v", m.Stats())
	}
	waitIdle()
	scope := indexdisk.Scope{StoreType: "local", CatalogID: "cat", Tenant: "0:1", SourceID: "hot", Generation: 1, Format: 1}
	data := []byte("index")
	for _, name := range []string{"first", "second"} {
		k, err := scope.Key(name, int64(len(data)), fmt.Sprintf("%x", sha256.Sum256(data)))
		if err != nil {
			t.Fatal(err)
		}
		probe := func() []byte {
			var g indexdisk.Waiters
			budget := m.Budget()
			defer g.Join(t.Context(), &budget)()
			return m.Probe(t.Context(), k, &g)
		}
		if probe() != nil {
			t.Fatal("unexpected hit")
		}
		m.Fill(k, data)
		waitIdle()
		if !bytes.Equal(probe(), data) {
			t.Fatal("missing hit")
		}
		waitIdle()
	}
	out.Reset()
	writeDiskCacheMetrics(&out, reader)
	for _, want := range []string{
		"limit_bytes 1048576", "entry_limit 1", "fill_limit 1", "job_limit 2", "buffer_limit_bytes 33554432",
		"hits_total 2", "misses_total 2", "read_bytes_total 10", "written_bytes_total 10",
		"successful_fills_total 2", "evictions_total 1", "io_errors_total 0",
		`evictions_by_limit_total{limit="entries"} 1`, `evictions_by_limit_total{limit="bytes"} 0`, `evictions_by_limit_total{limit="both"} 0`,
		fmt.Sprintf("evicted_bytes_total %d", m.Stats().Used),
	} {
		if !strings.Contains(out.String(), "vmtier_disk_cache_"+want+"\n") {
			t.Errorf("missing %q in %s", want, out.String())
		}
	}
	// An existing temporary blocks exclusive creation after eviction.
	k, err := scope.Key("blocked", int64(len(data)), fmt.Sprintf("%x", sha256.Sum256(data)))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, k.String()+".tmp"), data, 0600); err != nil {
		t.Fatal(err)
	}
	m.Fill(k, data)
	waitIdle()
	out.Reset()
	writeDiskCacheMetrics(&out, reader)
	for _, want := range []string{"io_errors_total 1", "dropped_fills_total 1", "evictions_total 2", "successful_fills_total 2"} {
		if !strings.Contains(out.String(), "vmtier_disk_cache_"+want+"\n") {
			t.Errorf("missing %q in %s", want, out.String())
		}
	}
}
