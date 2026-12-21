package main

import (
	"context"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/catalog"
	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/gateway"
	"github.com/yuuki/vmtier/internal/telemetry"
	"github.com/yuuki/vmtier/internal/telemetry/otlptest"
)

// newMetricsFixture returns the /metrics mux of a new SQLite catalog, with
// some recorded archive work.
func newMetricsFixture(t *testing.T, c *config.Config) (*serviceMux, *serviceStats) {
	t.Helper()
	ctx := context.Background()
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
	t.Cleanup(func() { db.Close() })
	store, err := c.OpenBlobs()
	if err != nil {
		t.Fatal(err)
	}
	if closer, ok := store.(interface{ Close() error }); ok {
		t.Cleanup(func() { closer.Close() })
	}
	reader, err := c.RepositoryReader(store, db)
	if err != nil {
		t.Fatal(err)
	}
	stats := newServiceStats()
	stats.windowFailures.init(c)
	stats.windowFailures.record("1:2", "hot", context.DeadlineExceeded)
	stats.passDuration.Observe(1.5)
	stats.observeWindow("1:2", "hot", 3*time.Second)
	return serveMux(ctx, c, reader, gateway.New(metricsLimitBackend{}, gateway.Limits{}), store, stats), stats
}

func sampleKey(name string, labels map[string]string) string {
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString(name)
	for _, k := range keys {
		b.WriteString("|" + k + "=" + labels[k])
	}
	return b.String()
}

// An export carries every sample of a /metrics scrape, with the type and help
// of metricFamilies: the two paths cannot drift.
func TestOTLPExportCarriesEveryScrapeSample(t *testing.T) {
	c, _ := sqliteCLIConfig(t, t.TempDir(), false)
	mux, _ := newMetricsFixture(t, &c)
	text, err := mux.renderMetrics(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var exposition strings.Builder
	if err := exposeMetrics(&exposition, text); err != nil {
		t.Fatal(err)
	}
	names := checkExposition(t, exposition.String())
	// The expected values: each non-histogram sample, and the count of each
	// histogram series.
	want := map[string]float64{}
	for _, line := range strings.Split(strings.TrimSpace(string(text)), "\n") {
		m := metricSampleLine.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("sample line %q", line)
		}
		family := metricFamilyName(m[1])
		labels := map[string]string{}
		for _, pair := range metricLabelPair.FindAllStringSubmatch(m[2], -1) {
			if value, err := strconv.Unquote(`"` + pair[2] + `"`); err == nil && pair[1] != "le" {
				labels[pair[1]] = value
			}
		}
		value, err := strconv.ParseFloat(m[3], 64)
		if err != nil {
			t.Fatal(err)
		}
		if metricFamilies[family].kind != histogram {
			want[sampleKey(family, labels)] = value
		} else if strings.HasSuffix(m[1], "_count") {
			want[sampleKey(family, labels)] = value
		}
	}
	start, now := processStart, time.Now()
	message, points, err := telemetry.EncodeMetrics(nil, text, otlpFamily, otlpResource(nil, "v-test", c.Catalog.ID), start, now)
	if err != nil {
		t.Fatal(err)
	}
	got, err := otlptest.Decode(message)
	if err != nil {
		t.Fatal(err)
	}
	if points != len(want) || len(got.Metrics) != len(names) {
		t.Fatalf("points=%d want %d; metrics=%d want %d", points, len(want), len(got.Metrics), len(names))
	}
	kinds := map[string]string{counter: "sum", gauge: "gauge", histogram: "histogram"}
	for i, m := range got.Metrics {
		family := metricFamilies[m.Name]
		if m.Name != names[i] || m.Kind != kinds[family.kind] || m.Description != family.help {
			t.Fatalf("metric %d: %s %s %q; /metrics has %s %s", i, m.Name, m.Kind, m.Description, names[i], family.kind)
		}
		if m.Kind != "gauge" && (m.Temporality != 2 || m.Points[0].Start != uint64(start.UnixNano())) {
			t.Fatalf("%s is not cumulative from the process start: %+v", m.Name, m)
		}
		if m.Kind == "sum" && !m.Monotonic {
			t.Fatalf("counter %s is not monotonic", m.Name)
		}
		for _, p := range m.Points {
			labels := map[string]string{}
			for _, a := range p.Attributes {
				labels[a.Key] = a.Value
			}
			value := p.Value
			if m.Kind == "histogram" {
				value = float64(p.Count)
				var total uint64
				for _, n := range p.BucketCounts {
					total += n
				}
				if total != p.Count || len(p.BucketCounts) != len(p.Bounds)+1 {
					t.Fatalf("%s: buckets %v do not sum to %d", m.Name, p.BucketCounts, p.Count)
				}
			}
			key := sampleKey(m.Name, labels)
			if expected, ok := want[key]; !ok || expected != value || p.Time != uint64(now.UnixNano()) {
				t.Fatalf("%s: OTLP has %v at %d, /metrics has %v (%v)", key, value, p.Time, expected, ok)
			}
			delete(want, key)
		}
	}
	if len(want) != 0 {
		t.Fatalf("samples missing from the export: %v", want)
	}
}

type otlpReceiver struct {
	mu       sync.Mutex
	requests []*otlptest.Request
	headers  []http.Header
	status   int
	retry    string
	hang     chan struct{}
}

func (r *otlpReceiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	decoded, err := otlptest.ReadRequest(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.mu.Lock()
	r.requests = append(r.requests, decoded)
	r.headers = append(r.headers, req.Header.Clone())
	status, retry, hang := r.status, r.retry, r.hang
	r.mu.Unlock()
	if hang != nil {
		select {
		case <-hang:
		case <-req.Context().Done():
		}
		return
	}
	if retry != "" {
		w.Header().Set("Retry-After", retry)
	}
	if status != 0 {
		w.WriteHeader(status)
	}
}

func (r *otlpReceiver) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.requests)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func otlpTestConfig(t *testing.T, endpoint string) config.Config {
	t.Helper()
	c, _ := sqliteCLIConfig(t, t.TempDir(), false)
	c.OTLPMetrics = &config.OTLP{
		Endpoint:           endpoint,
		HeadersEnv:         map[string]string{"Authorization": "VMTIER_TEST_OTLP_AUTHORIZATION"},
		ResourceAttributes: map[string]string{"deployment.environment.name": "test"},
	}
	t.Setenv("VMTIER_TEST_OTLP_AUTHORIZATION", "Bearer test-token")
	return c
}

func TestOTLPExportLoopSendsAtTheIntervalAndOnStop(t *testing.T) {
	receiver := &otlpReceiver{}
	server := httptest.NewServer(receiver)
	defer server.Close()
	c := otlpTestConfig(t, server.URL)
	mux, stats := newMetricsFixture(t, &c)
	export, err := configuredOTLPExport(&c)
	if err != nil || export == nil {
		t.Fatalf("exporter %v, %v", export, err)
	}
	export.interval = 20 * time.Millisecond
	stop := export.start(context.Background(), mux.renderMetrics, &stats.otlp)
	waitFor(t, "two periodic exports", func() bool { return receiver.count() >= 2 })
	before := receiver.count()
	stop()
	if receiver.count() <= before {
		t.Fatal("no final export at stop")
	}
	receiver.mu.Lock()
	defer receiver.mu.Unlock()
	if got := receiver.headers[0].Get("Authorization"); got != "Bearer test-token" {
		t.Fatalf("Authorization %q", got)
	}
	if got := receiver.headers[0].Get("Content-Encoding"); got != "gzip" {
		t.Fatalf("Content-Encoding %q", got)
	}
	last := receiver.requests[len(receiver.requests)-1]
	instance, _ := otlptest.Attr(last.Resource, "service.instance.id")
	for key, want := range map[string]string{"service.name": "vmtier", "service.version": currentBuild().Version, "vmtier.catalog.id": c.Catalog.ID, "deployment.environment.name": "test"} {
		if got, _ := otlptest.Attr(last.Resource, key); got != want {
			t.Fatalf("resource %s=%q, want %q", key, got, want)
		}
	}
	if !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(instance) {
		t.Fatalf("service.instance.id %q", instance)
	}
	if first, _ := otlptest.Attr(receiver.requests[0].Resource, "service.instance.id"); first != instance {
		t.Fatal("service.instance.id changed within the process")
	}
	// The export reports itself: the last request carries the counters.
	var enabled, exports float64
	for _, m := range last.Metrics {
		switch m.Name {
		case "vmtier_otlp_enabled":
			enabled = m.Points[0].Value
		case "vmtier_otlp_exports_total":
			exports = m.Points[0].Value
		}
	}
	if enabled != 1 || exports < 3 || stats.otlp.failed.Load() != 0 || stats.otlp.lastSuccess.Load() == 0 {
		t.Fatalf("enabled=%v exports=%v failed=%d last=%d", enabled, exports, stats.otlp.failed.Load(), stats.otlp.lastSuccess.Load())
	}
}

// A receiver that answers 503 with Retry-After delays the next exports, and
// the final export too; a failed export is counted, not queued.
func TestOTLPExportHonorsRetryAfter(t *testing.T) {
	receiver := &otlpReceiver{status: http.StatusServiceUnavailable, retry: "3600"}
	server := httptest.NewServer(receiver)
	defer server.Close()
	c := otlpTestConfig(t, server.URL)
	mux, stats := newMetricsFixture(t, &c)
	export, err := configuredOTLPExport(&c)
	if err != nil {
		t.Fatal(err)
	}
	export.interval = 10 * time.Millisecond
	stop := export.start(context.Background(), mux.renderMetrics, &stats.otlp)
	waitFor(t, "the first export", func() bool { return stats.otlp.failed.Load() == 1 })
	time.Sleep(100 * time.Millisecond)
	stop()
	if receiver.count() != 1 || stats.otlp.exports.Load() != 1 || stats.otlp.failed.Load() != 1 || stats.otlp.lastSuccess.Load() != 0 {
		t.Fatalf("requests=%d exports=%d failed=%d", receiver.count(), stats.otlp.exports.Load(), stats.otlp.failed.Load())
	}
}

// A receiver that never answers does not hold the scrape turn: /metrics
// answers while the export waits, and the export ends at its timeout.
func TestOTLPExportToAHungReceiverDoesNotBlockScrapes(t *testing.T) {
	hang := make(chan struct{})
	receiver := &otlpReceiver{hang: hang}
	server := httptest.NewServer(receiver)
	defer server.Close()
	defer close(hang)
	c := otlpTestConfig(t, server.URL)
	mux, stats := newMetricsFixture(t, &c)
	export, err := configuredOTLPExport(&c)
	if err != nil {
		t.Fatal(err)
	}
	export.render, export.stats = mux.renderMetrics, &stats.otlp
	done := make(chan struct{})
	go func() {
		defer close(done)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		export.exportOnce(ctx)
	}()
	waitFor(t, "the export to reach the receiver", func() bool { return receiver.count() == 1 })
	recorder := httptest.NewRecorder()
	started := time.Now()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusOK || time.Since(started) > time.Second {
		t.Fatalf("scrape during a hung export: %d after %s", recorder.Code, time.Since(started))
	}
	<-done
	export.exporter.Close()
	if stats.otlp.failed.Load() != 1 {
		t.Fatalf("failed=%d", stats.otlp.failed.Load())
	}
}

// An export that cannot get the scrape turn within its timeout fails.
func TestOTLPExportWaitsForTheScrapeTurnOnlyUntilItsTimeout(t *testing.T) {
	c := otlpTestConfig(t, "http://127.0.0.1:1")
	mux, stats := newMetricsFixture(t, &c)
	export, err := configuredOTLPExport(&c)
	if err != nil {
		t.Fatal(err)
	}
	defer export.exporter.Close()
	export.render, export.stats = mux.renderMetrics, &stats.otlp
	mux.scrape <- struct{}{}
	defer func() { <-mux.scrape }()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	started := time.Now()
	export.exportOnce(ctx)
	if stats.otlp.failed.Load() != 1 || time.Since(started) > 2*time.Second {
		t.Fatalf("failed=%d after %s", stats.otlp.failed.Load(), time.Since(started))
	}
	if _, err := mux.renderMetrics(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("render with an expired context: %v", err)
	}
}

func TestConfiguredOTLPExport(t *testing.T) {
	c, _ := sqliteCLIConfig(t, t.TempDir(), false)
	if export, err := configuredOTLPExport(&c); export != nil || err != nil {
		t.Fatalf("export without otlp_metrics: %v, %v", export, err)
	}
	c = otlpTestConfig(t, "https://127.0.0.1:1")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	os.Unsetenv("VMTIER_TEST_OTLP_AUTHORIZATION")
	if _, err := configuredOTLPExport(&c); err == nil || !strings.Contains(err.Error(), "VMTIER_TEST_OTLP_AUTHORIZATION") {
		t.Fatalf("unset header variable: %v", err)
	}
	t.Setenv("VMTIER_TEST_OTLP_AUTHORIZATION", "Bearer x")
	dir := t.TempDir()
	notPEM := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(notPEM, []byte("not a certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	c.OTLPMetrics.CAFile = notPEM
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, err := configuredOTLPExport(&c); err == nil {
		t.Fatal("a CA file without a certificate was accepted")
	}
	c.OTLPMetrics.CAFile, c.OTLPMetrics.CertFile, c.OTLPMetrics.KeyFile = "", filepath.Join(dir, "missing.pem"), filepath.Join(dir, "missing.key")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if _, err := configuredOTLPExport(&c); err == nil {
		t.Fatal("a missing client certificate was accepted")
	}
}

// An https receiver with its own CA: ca_file replaces the system roots.
func TestOTLPExportOverTLSWithACAFile(t *testing.T) {
	receiver := &otlpReceiver{}
	server := httptest.NewTLSServer(receiver)
	defer server.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	c := otlpTestConfig(t, server.URL)
	c.OTLPMetrics.CAFile = ca
	mux, stats := newMetricsFixture(t, &c)
	export, err := configuredOTLPExport(&c)
	if err != nil {
		t.Fatal(err)
	}
	defer export.exporter.Close()
	export.render, export.stats = mux.renderMetrics, &stats.otlp
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	export.exportOnce(ctx)
	if receiver.count() != 1 || stats.otlp.failed.Load() != 0 {
		t.Fatalf("requests=%d failed=%d", receiver.count(), stats.otlp.failed.Load())
	}
	// Without the CA file the system roots refuse the test certificate.
	c.OTLPMetrics.CAFile = ""
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	plain, err := configuredOTLPExport(&c)
	if err != nil {
		t.Fatal(err)
	}
	defer plain.exporter.Close()
	plain.render, plain.stats = mux.renderMetrics, &stats.otlp
	plain.exportOnce(ctx)
	if receiver.count() != 1 || stats.otlp.failed.Load() != 1 {
		t.Fatalf("untrusted certificate: requests=%d failed=%d", receiver.count(), stats.otlp.failed.Load())
	}
}
