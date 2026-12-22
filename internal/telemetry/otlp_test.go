package telemetry

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yuuki/vmtier/internal/telemetry/otlptest"
)

// fixtureText holds a counter, a gauge and a histogram with labels.
const fixtureText = "a_total{tenant=\"1:2\"} 5\n" +
	"g 0\n" +
	"h_seconds_bucket{rpc=\"x\",le=\"0.5\"} 2\n" +
	"h_seconds_bucket{rpc=\"x\",le=\"1\"} 3\n" +
	"h_seconds_bucket{rpc=\"x\",le=\"+Inf\"} 4\n" +
	"h_seconds_sum{rpc=\"x\"} 7.5\n" +
	"h_seconds_count{rpc=\"x\"} 4\n"

func fixtureLookup(sample string) (string, Family) {
	switch sample {
	case "a_total":
		return sample, Family{KindCounter, "A help"}
	case "g":
		return sample, Family{KindGauge, "G"}
	}
	for _, suffix := range []string{"_bucket", "_sum", "_count"} {
		if base, ok := strings.CutSuffix(sample, suffix); ok && base == "h_seconds" {
			return base, Family{KindHistogram, "H"}
		}
	}
	return sample, Family{}
}

var fixtureResource = Resource{Attributes: [][2]string{{"service.name", "vmtier"}}, ScopeName: "vmtier", ScopeVersion: "v1"}

// The test decoder must read a request that the official generated types of
// go.opentelemetry.io/proto/otlp v1.7.1 encoded (testdata/official-request.binpb,
// the same content as fixtureText): this checks its field numbers against
// opentelemetry-proto, so that it can check the field numbers of the encoder.
func TestDecoderReadsTheOfficialEncoding(t *testing.T) {
	official, err := os.ReadFile("testdata/official-request.binpb")
	if err != nil {
		t.Fatal(err)
	}
	want, err := otlptest.Decode(official)
	if err != nil {
		t.Fatal(err)
	}
	encoded, points, err := EncodeMetrics(nil, []byte(fixtureText), fixtureLookup, fixtureResource, time.Unix(100, 0), time.Unix(200, 0))
	if err != nil {
		t.Fatal(err)
	}
	if points != 3 {
		t.Fatalf("points=%d, want 3", points)
	}
	got, err := otlptest.Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("encoded request differs from the official encoding:\ngot  %+v\nwant %+v", got, want)
	}
	// The expected structure, so that both sides cannot be wrong together.
	if len(got.Metrics) != 3 || got.ScopeName != "vmtier" || got.ScopeVersion != "v1" {
		t.Fatalf("request %+v", got)
	}
	sum, gauge, hist := got.Metrics[0], got.Metrics[1], got.Metrics[2]
	if sum.Kind != "sum" || !sum.Monotonic || sum.Temporality != 2 || sum.Points[0].Value != 5 || sum.Points[0].Start != 100e9 || sum.Points[0].Time != 200e9 {
		t.Fatalf("counter %+v", sum)
	}
	if tenant, _ := otlptest.Attr(sum.Points[0].Attributes, "tenant"); tenant != "1:2" {
		t.Fatalf("counter attributes %+v", sum.Points[0].Attributes)
	}
	if gauge.Kind != "gauge" || !gauge.Points[0].HasValue || gauge.Points[0].Value != 0 || gauge.Points[0].Start != 0 {
		t.Fatalf("gauge %+v", gauge)
	}
	p := hist.Points[0]
	if hist.Kind != "histogram" || hist.Unit != "s" || hist.Temporality != 2 || p.Count != 4 || p.Sum != 7.5 || !reflect.DeepEqual(p.BucketCounts, []uint64{2, 1, 1}) || !reflect.DeepEqual(p.Bounds, []float64{0.5, 1}) {
		t.Fatalf("histogram %+v", hist)
	}
	if _, ok := otlptest.Attr(p.Attributes, "le"); ok {
		t.Fatal("le is an attribute")
	}
}

func TestEncodeMetricsGroupsSamplesAndUnescapesLabels(t *testing.T) {
	text := "# HELP x_bytes X\n# TYPE x_bytes gauge\n" +
		"x_bytes{file=\"a\\\"b\\\\c\\nd\"} 1\n" +
		"y_ms 2\n" +
		"x_bytes{file=\"e\"} 3e+06\n" +
		"z_seconds_total NaN\n"
	lookup := func(s string) (string, Family) {
		if s == "z_seconds_total" {
			return s, Family{KindCounter, "Z"}
		}
		return s, Family{KindGauge, ""}
	}
	encoded, points, err := EncodeMetrics(nil, []byte(text), lookup, fixtureResource, time.Unix(1, 0), time.Unix(2, 0))
	if err != nil {
		t.Fatal(err)
	}
	got, err := otlptest.Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if points != 4 || len(got.Metrics) != 3 {
		t.Fatalf("points=%d metrics=%+v", points, got.Metrics)
	}
	x := got.Metrics[0]
	if x.Name != "x_bytes" || x.Unit != "By" || len(x.Points) != 2 || x.Points[1].Value != 3e6 {
		t.Fatalf("x_bytes %+v", x)
	}
	if file, _ := otlptest.Attr(x.Points[0].Attributes, "file"); file != "a\"b\\c\nd" {
		t.Fatalf("label value %q", file)
	}
	// A name in _ms has no unit: a receiver would append _milliseconds to it.
	if got.Metrics[1].Unit != "" || got.Metrics[2].Unit != "s" || got.Metrics[2].Kind != "sum" {
		t.Fatalf("units or kinds %+v", got.Metrics)
	}
}

func TestEncodeMetricsRefusesMalformedSamples(t *testing.T) {
	for name, text := range map[string]string{
		"no value":          "a_total\n",
		"bad value":         "a_total abc\n",
		"unquoted label":    "a_total{x=1} 1\n",
		"open label":        "a_total{x=\"1} 1\n",
		"no +Inf":           "h_seconds_bucket{le=\"1\"} 1\nh_seconds_sum 1\nh_seconds_count 1\n",
		"bucket after +Inf": "h_seconds_bucket{le=\"+Inf\"} 1\nh_seconds_bucket{le=\"2\"} 1\n",
		"unordered buckets": "h_seconds_bucket{le=\"2\"} 1\nh_seconds_bucket{le=\"1\"} 1\nh_seconds_bucket{le=\"+Inf\"} 1\n",
		"bucket without le": "h_seconds_bucket 1\n",
	} {
		if _, _, err := EncodeMetrics(nil, []byte(text), fixtureLookup, fixtureResource, time.Unix(1, 0), time.Unix(2, 0)); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

// The real histograms of this package map to OTLP buckets that sum to their count.
func TestEncodeMetricsMapsHistogramWrite(t *testing.T) {
	h := NewHistogram(QueryBuckets)
	for _, v := range []float64{0.001, 0.2, 0.2, 7, 100} {
		h.Observe(v)
	}
	var text strings.Builder
	h.Write(&text, "q_seconds", `rpc="search"`)
	lookup := func(s string) (string, Family) {
		return "q_seconds", Family{KindHistogram, "Q"}
	}
	encoded, _, err := EncodeMetrics(nil, []byte(text.String()), lookup, fixtureResource, time.Unix(1, 0), time.Unix(2, 0))
	if err != nil {
		t.Fatal(err)
	}
	got, err := otlptest.Decode(encoded)
	if err != nil {
		t.Fatal(err)
	}
	p := got.Metrics[0].Points[0]
	var total uint64
	for _, c := range p.BucketCounts {
		total += c
	}
	if p.Count != 5 || total != 5 || len(p.BucketCounts) != len(QueryBuckets)+1 || !reflect.DeepEqual(p.Bounds, QueryBuckets) || p.BucketCounts[0] != 1 || p.BucketCounts[len(QueryBuckets)] != 1 {
		t.Fatalf("histogram point %+v", p)
	}
}

func TestExporterPostsGzipProtobufWithHeaders(t *testing.T) {
	answer, err := hex.DecodeString("0a0708031203626164") // official encoding: partial_success{rejected_data_points: 3, error_message: "bad"}
	if err != nil {
		t.Fatal(err)
	}
	var received atomic.Pointer[otlptest.Request]
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/metrics" || r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get("User-Agent") != "vmtier/test" || r.Header.Get("Content-Encoding") != "gzip" {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		req, err := otlptest.ReadRequest(r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		received.Store(req)
		w.Header().Set("Content-Type", "application/x-protobuf")
		_, _ = w.Write(answer)
	}))
	defer server.Close()
	message, _, err := EncodeMetrics(nil, []byte(fixtureText), fixtureLookup, fixtureResource, time.Unix(1, 0), time.Unix(2, 0))
	if err != nil {
		t.Fatal(err)
	}
	e := NewExporter(ExporterConfig{Endpoint: server.URL + "/v1/metrics", Gzip: true, Headers: http.Header{"Authorization": {"Bearer secret"}}, UserAgent: "vmtier/test"})
	defer e.Close()
	result, err := e.Export(context.Background(), message)
	if err != nil {
		t.Fatal(err)
	}
	if result.Rejected != 3 || result.Message != "bad" {
		t.Fatalf("result %+v", result)
	}
	if req := received.Load(); req == nil || len(req.Metrics) != 3 {
		t.Fatalf("receiver got %+v", req)
	}
}

func TestExporterFailures(t *testing.T) {
	var status atomic.Int32
	var retry atomic.Value
	retry.Store("")
	block := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/slow":
			select {
			case <-r.Context().Done():
			case <-block:
			}
			return
		case "/large":
			w.Header().Set("Content-Type", "application/x-protobuf")
			_, _ = w.Write(make([]byte, maxResponseBytes+1))
			return
		case "/html":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte("<html>login</html>"))
			return
		case "/redirect":
			http.Redirect(w, r, "/elsewhere", http.StatusFound)
			return
		}
		if v := retry.Load().(string); v != "" {
			w.Header().Set("Retry-After", v)
		}
		w.WriteHeader(int(status.Load()))
	}))
	defer server.Close()
	defer close(block)
	export := func(path string) (ExportResult, error) {
		e := NewExporter(ExporterConfig{Endpoint: server.URL + path})
		defer e.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		return e.Export(ctx, []byte{})
	}
	for _, c := range []struct {
		status int
		retry  string
		want   time.Duration
	}{{503, "7", 7 * time.Second}, {429, "999999", time.Hour}, {429, "Wed, 21 Oct 2015 07:28:00 GMT", 0}, {500, "7", 0}, {400, "", 0}} {
		status.Store(int32(c.status))
		retry.Store(c.retry)
		result, err := export("/v1/metrics")
		var exportErr *ExportError
		if !errors.As(err, &exportErr) || exportErr.Status != c.status || result.RetryAfter != c.want {
			t.Errorf("status %d Retry-After %q: result %+v err %v", c.status, c.retry, result, err)
		}
	}
	if _, err := export("/redirect"); err == nil || !strings.Contains(err.Error(), "302") {
		t.Errorf("redirect: %v", err)
	}
	if _, err := export("/large"); err == nil {
		t.Error("an answer over 64 KiB was accepted")
	}
	var started time.Time
	if _, err := export("/html"); err == nil {
		t.Error("an HTML page was accepted as an answer")
	}
	started = time.Now()
	if _, err := export("/slow"); !errors.Is(err, context.DeadlineExceeded) || time.Since(started) > 5*time.Second {
		t.Errorf("slow receiver: %v after %s", err, time.Since(started))
	}
	closed := httptest.NewServer(http.NotFoundHandler())
	url := closed.URL
	closed.Close()
	e := NewExporter(ExporterConfig{Endpoint: url})
	defer e.Close()
	if _, err := e.Export(context.Background(), nil); err == nil {
		t.Error("a closed receiver accepted the export")
	}
}

// A request that times out closes its connection, so that a connection that
// went silent fails one export only. HTTP/2 would keep it in use.
func TestExporterLeavesASilentConnection(t *testing.T) {
	var mu sync.Mutex
	var remotes, protocols []string
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		remotes, protocols = append(remotes, r.RemoteAddr), append(protocols, r.Proto)
		first := len(remotes) == 1
		mu.Unlock()
		if first {
			<-r.Context().Done()
		}
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	e := NewExporter(ExporterConfig{Endpoint: server.URL, TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}})
	defer e.Close()
	export := func(timeout time.Duration) error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		_, err := e.Export(ctx, []byte("x"))
		return err
	}
	if err := export(300 * time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("silent connection: %v", err)
	}
	if err := export(5 * time.Second); err != nil {
		t.Fatalf("export after a silent connection: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(remotes) != 2 || remotes[0] == remotes[1] || protocols[0] != "HTTP/1.1" || protocols[1] != "HTTP/1.1" {
		t.Fatalf("connections %v, protocols %v", remotes, protocols)
	}
}

func TestExporterIgnoresProxyVariables(t *testing.T) {
	e := NewExporter(ExporterConfig{Endpoint: "http://collector.example:4318"})
	if transport, ok := e.client.Transport.(*http.Transport); !ok || transport.Proxy != nil {
		t.Fatal("the exporter uses a proxy")
	}
}
