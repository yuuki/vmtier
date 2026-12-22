package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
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
	answer   []byte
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
	status, retry, hang, answer := r.status, r.retry, r.hang, r.answer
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
	if answer != nil {
		w.Header().Set("Content-Type", "application/x-protobuf")
	}
	if status != 0 {
		w.WriteHeader(status)
	}
	_, _ = w.Write(answer)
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

// Stop cancels an export in progress, starts no other periodic export and
// sends one last export, bounded by finalTimeout. The interval equals the
// timeout, so a tick waits whenever an export ends at its timeout.
func TestOTLPExportStopIsBoundedWithAHungReceiver(t *testing.T) {
	receiver := &otlpReceiver{hang: make(chan struct{})}
	server := httptest.NewServer(receiver)
	defer server.Close()
	c := otlpTestConfig(t, server.URL)
	mux, stats := newMetricsFixture(t, &c)
	for _, timeout := range []time.Duration{100 * time.Millisecond, time.Hour} {
		for range 8 {
			export, err := configuredOTLPExport(&c)
			if err != nil {
				t.Fatal(err)
			}
			if export.finalTimeout != 5*time.Second {
				t.Fatalf("finalTimeout=%s", export.finalTimeout)
			}
			export.interval, export.timeout, export.finalTimeout = 100*time.Millisecond, timeout, 200*time.Millisecond
			first, failed := receiver.count(), stats.otlp.failed.Load()
			stop := export.start(context.Background(), mux.renderMetrics, &stats.otlp)
			waitFor(t, "an export in progress", func() bool { return receiver.count() > first })
			if timeout < time.Second {
				// The timeout bounds a periodic export too.
				waitFor(t, "a timed out export", func() bool { return stats.otlp.failed.Load() > failed })
			}
			before, failed, started := stats.otlp.exports.Load(), stats.otlp.failed.Load(), time.Now()
			stop()
			if elapsed := time.Since(started); elapsed > 2*time.Second {
				t.Fatalf("stop took %s", elapsed)
			}
			// At most the export that a tick started before the stop, and the last one.
			if n := stats.otlp.exports.Load() - before; n < 1 || n > 2 {
				t.Fatalf("%d exports started at the stop", n)
			}
			if timeout == time.Hour && stats.otlp.failed.Load()-failed != 1 {
				t.Fatalf("failed=%d; only the last export may fail", stats.otlp.failed.Load()-failed)
			}
		}
	}
}

// runServe starts the export, and the last one leaves after both listeners
// have closed and while the catalog is still open.
func TestServeExportsOTLPAndSendsTheLastExportAfterTheListenersClose(t *testing.T) {
	// vmselect registers process-global metrics once per server.
	if os.Getenv("VMTIER_TEST_OTLP_SERVER") != "1" {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
		cmd.Env = append(os.Environ(), "VMTIER_TEST_OTLP_SERVER=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	receiver := &otlpReceiver{}
	httpAddr, rpcAddr := freeAddress(t), freeAddress(t)
	open := func(address string) bool {
		conn, err := net.DialTimeout("tcp", address, time.Second)
		if err == nil {
			conn.Close()
		}
		return err == nil
	}
	var mu sync.Mutex
	var listening []bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		listening = append(listening, open(httpAddr) || open(rpcAddr))
		mu.Unlock()
		receiver.ServeHTTP(w, r)
	}))
	defer server.Close()
	c := otlpTestConfig(t, server.URL)
	c.OTLPMetrics.Interval = "1s"
	c.CoverageStart = time.Now().Add(time.Hour).Truncate(time.Hour).UnixMilli()
	createCatalog(t, &c)
	t.Run("missing header variable", func(t *testing.T) {
		t.Setenv("VMTIER_TEST_OTLP_AUTHORIZATION", "")
		if err := runServe(context.Background(), &c, rpcAddr, httpAddr); err == nil || !strings.Contains(err.Error(), "VMTIER_TEST_OTLP_AUTHORIZATION") {
			t.Fatalf("start without the header variable: %v", err)
		}
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runServe(ctx, &c, rpcAddr, httpAddr) }()
	waitFor(t, "a periodic export", func() bool { return receiver.count() >= 1 })
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("service shutdown did not finish")
	}
	mu.Lock()
	defer mu.Unlock()
	if n := len(listening); n < 2 || !listening[0] || listening[n-1] {
		t.Fatalf("a listener was open at each export: %v; want true first and false last", listening)
	}
	for _, m := range receiver.requests[len(receiver.requests)-1].Metrics {
		if m.Name == "vmtier_catalog_generation" {
			return
		}
	}
	t.Fatal("the last export could not read the catalog")
}

// A panic of the render is a failed export: it must not end the process.
func TestOTLPExportRecoversAPanic(t *testing.T) {
	c := otlpTestConfig(t, "http://127.0.0.1:1")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	export, err := configuredOTLPExport(&c)
	if err != nil {
		t.Fatal(err)
	}
	var stats otlpStats
	export.stats, export.render = &stats, func(context.Context) ([]byte, error) { panic("defect") }
	export.exportOnce(context.Background())
	if stats.failed.Load() != 1 {
		t.Fatalf("failed=%d", stats.failed.Load())
	}
}

// A catalog that does not answer uses at most half of the timeout, so that
// the metrics that report it still reach the receiver.
func TestOTLPExportSendsWhenTheCatalogHangs(t *testing.T) {
	receiver := &otlpReceiver{}
	server := httptest.NewServer(receiver)
	defer server.Close()
	c := otlpTestConfig(t, server.URL)
	mux, stats := newMetricsFixture(t, &c)
	export, err := configuredOTLPExport(&c)
	if err != nil {
		t.Fatal(err)
	}
	defer export.exporter.Close()
	mux.write = func(ctx context.Context, w io.Writer) {
		<-ctx.Done()
		fmt.Fprintln(w, "vmtier_ready 0")
	}
	export.render, export.stats = mux.renderMetrics, &stats.otlp
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	export.exportOnce(ctx)
	if receiver.count() != 1 || stats.otlp.failed.Load() != 0 {
		t.Fatalf("requests=%d failed=%d", receiver.count(), stats.otlp.failed.Load())
	}
}

// partialSuccess encodes an ExportMetricsServiceResponse with fewer than 128
// rejected points and bytes of message.
func partialSuccess(rejected byte, message string) []byte {
	partial := []byte{0x08, rejected, 0x12, byte(len(message))}
	partial = append(partial, message...)
	return append([]byte{0x0a, byte(len(partial))}, partial...)
}

func TestOTLPExportCountsAndLogsReceiverWarnings(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(previous)
	receiver := &otlpReceiver{}
	server := httptest.NewServer(receiver)
	defer server.Close()
	c := otlpTestConfig(t, server.URL)
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name                string
		status              int
		answer              []byte
		rejected, failed    uint64
		accepted            bool
		log                 string
		exportsLogTheirText int
	}{
		{"warning only", 0, partialSuccess(0, "slow down"), 0, 0, true, "slow down", 1},
		{"part rejected", 0, partialSuccess(1, "one bad point"), 1, 0, true, "one bad point", 1},
		{"all rejected", 0, partialSuccess(2, "all bad"), 2, 1, false, "all bad", 1},
		{"HTTP 500", 500, nil, 0, 1, false, "HTTP 500", 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			logs.Reset()
			receiver.mu.Lock()
			receiver.status, receiver.answer = tt.status, tt.answer
			receiver.mu.Unlock()
			export, err := configuredOTLPExport(&c)
			if err != nil {
				t.Fatal(err)
			}
			defer export.exporter.Close()
			var stats otlpStats
			export.stats, export.render = &stats, func(context.Context) ([]byte, error) {
				return []byte("vmtier_ready 1\nvmtier_catalog_generation 1\n"), nil
			}
			for range 3 {
				export.exportOnce(context.Background())
			}
			if stats.rejected.Load() != 3*tt.rejected || stats.failed.Load() != 3*tt.failed || (stats.lastSuccess.Load() != 0) != tt.accepted {
				t.Fatalf("rejected=%d failed=%d last=%d", stats.rejected.Load(), stats.failed.Load(), stats.lastSuccess.Load())
			}
			// Three exports within a minute log one warning.
			if n := strings.Count(logs.String(), tt.log); n != tt.exportsLogTheirText {
				t.Fatalf("logged %d times:\n%s", n, logs.String())
			}
		})
	}
}

// Names and units must agree: receivers that write Prometheus names append
// the word of a unit that the name lacks, and then alerts on the /metrics
// name find no data.
func TestOTLPUnitsKeepThePrometheusNames(t *testing.T) {
	words := map[string]string{"": "", "s": "_seconds", "By": "_bytes"}
	for name, family := range metricFamilies {
		text := name + " 1\n"
		if family.kind == histogram {
			text = name + "_bucket{le=\"+Inf\"} 1\n" + name + "_sum 1\n" + name + "_count 1\n"
		}
		message, _, err := telemetry.EncodeMetrics(nil, []byte(text), otlpFamily, telemetry.Resource{}, processStart, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		got, err := otlptest.Decode(message)
		if err != nil {
			t.Fatal(err)
		}
		word, ok := words[got.Metrics[0].Unit]
		if !ok || !strings.HasSuffix(strings.TrimSuffix(name, "_total"), word) {
			t.Errorf("%s has the unit %q", name, got.Metrics[0].Unit)
		}
	}
}

func TestOTLPResourceOverrides(t *testing.T) {
	r := otlpResource(map[string]string{"service.name": "cold", "service.instance.id": "pod-1", "b": "2", "a": "1"}, "v1", "cat")
	want := [][2]string{{"service.name", "cold"}, {"service.version", "v1"}, {"service.instance.id", "pod-1"}, {"vmtier.catalog.id", "cat"}, {"a", "1"}, {"b", "2"}}
	if !reflect.DeepEqual(r.Attributes, want) {
		t.Fatalf("attributes %v, want %v", r.Attributes, want)
	}
}

// Mutual TLS: the receiver requires the client certificate of cert_file. A
// receiver that offers only TLS 1.1 is refused.
func TestOTLPExportWithAClientCertificate(t *testing.T) {
	dir := t.TempDir()
	certFile, keyFile, clientCert := writeClientCertificate(t, dir)
	clients := x509.NewCertPool()
	clients.AddCert(clientCert)
	for name, serverTLS := range map[string]*tls.Config{
		"mutual TLS": {ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clients, MinVersion: tls.VersionTLS12},
		"TLS 1.1":    {MinVersion: tls.VersionTLS10, MaxVersion: tls.VersionTLS11},
	} {
		t.Run(name, func(t *testing.T) {
			receiver := &otlpReceiver{}
			server := httptest.NewUnstartedServer(receiver)
			server.TLS = serverTLS
			server.StartTLS()
			defer server.Close()
			ca := filepath.Join(t.TempDir(), "ca.pem")
			if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0o600); err != nil {
				t.Fatal(err)
			}
			c := otlpTestConfig(t, server.URL)
			c.OTLPMetrics.CAFile, c.OTLPMetrics.CertFile, c.OTLPMetrics.KeyFile = ca, certFile, keyFile
			if err := c.Validate(); err != nil {
				t.Fatal(err)
			}
			export, err := configuredOTLPExport(&c)
			if err != nil {
				t.Fatal(err)
			}
			defer export.exporter.Close()
			var stats otlpStats
			export.stats, export.render = &stats, func(context.Context) ([]byte, error) { return []byte("vmtier_ready 1\n"), nil }
			export.exportOnce(context.Background())
			accepted := receiver.count() == 1 && stats.failed.Load() == 0
			if accepted != (name == "mutual TLS") {
				t.Fatalf("requests=%d failed=%d", receiver.count(), stats.failed.Load())
			}
		})
	}
}

func writeClientCertificate(t *testing.T, dir string) (certFile, keyFile string, cert *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	if cert, err = x509.ParseCertificate(der); err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile = filepath.Join(dir, "client.pem"), filepath.Join(dir, "client.key")
	for file, block := range map[string]*pem.Block{certFile: {Type: "CERTIFICATE", Bytes: der}, keyFile: {Type: "EC PRIVATE KEY", Bytes: keyDER}} {
		if err := os.WriteFile(file, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return certFile, keyFile, cert
}

func freeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().String()
}

func createCatalog(t *testing.T, c *config.Config) {
	t.Helper()
	c.Catalog.Type, c.Catalog.Path = "sqlite", filepath.Join(t.TempDir(), "catalog")
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	blob, err := c.BlobLocator()
	if err != nil {
		t.Fatal(err)
	}
	db, err := catalog.CreateSQLite(context.Background(), c.Catalog.Path, c.Catalog.ID, c.ArchiveContract(), blob)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}
