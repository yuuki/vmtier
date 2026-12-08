package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/prompb"
	"go.uber.org/goleak"
)

func TestMain(m *testing.M) {
	// Imported VictoriaMetrics packages start process-lifetime goroutines from init;
	// IgnoreCurrent excludes only those that exist before the first test starts.
	goleak.VerifyTestMain(m, goleak.IgnoreCurrent())
}

func snappyLiteral(raw []byte) []byte {
	var out []byte
	out = binary.AppendUvarint(out, uint64(len(raw)))
	for i := 0; i < len(raw); i += 65536 {
		chunk := raw[i:min(i+65536, len(raw))]
		n := len(chunk) - 1
		if n < 60 {
			out = append(out, byte(n<<2))
		} else {
			var buf [4]byte
			binary.LittleEndian.PutUint32(buf[:], uint32(n))
			width := 1
			for width < 4 && (n>>(8*width)) > 0 {
				width++
			}
			out = append(out, byte((59+width)<<2))
			out = append(out, buf[:width]...)
		}
		out = append(out, chunk...)
	}
	return out
}

func encodeWriteRequest(t *testing.T, enc string, series ...prompb.TimeSeries) []byte {
	t.Helper()
	wr := &prompb.WriteRequest{Timeseries: series}
	raw := wr.MarshalProtobuf(nil)
	switch enc {
	case "snappy":
		return snappyLiteral(raw)
	case "zstd":
		return encoding.CompressZSTDLevel(nil, raw, 1)
	default:
		t.Fatalf("unexpected encoding %q", enc)
		return nil
	}
}

func sampleSeries(name string, samples ...prompb.Sample) prompb.TimeSeries {
	return prompb.TimeSeries{
		Labels:  []prompb.Label{{Name: "__name__", Value: name}, {Name: "job", Value: "demo"}},
		Samples: samples,
	}
}

type failingReader struct{ err error }

func (f failingReader) Read([]byte) (int, error) { return 0, f.err }

func TestNewValidation(t *testing.T) {
	valid := Config{
		Upstream:       "http://127.0.0.1:8480",
		Tenants:        []string{"1:2", "7"},
		MaxIngressAge:  10 * time.Second,
		ForwardTimeout: 2 * time.Second,
	}
	gate, err := New(valid)
	if err != nil {
		t.Fatalf("expected valid config, got %v", err)
	}
	if got := strings.Join(gate.AllowedTenants(), ","); got != "1:2,7:0" {
		t.Fatalf("unexpected canonical tenants: %s", got)
	}
	tr, ok := gate.client.Transport.(*http.Transport)
	if !ok || tr.Proxy != nil || tr.MaxIdleConnsPerHost != DefaultMaxConcurrentRequests {
		t.Fatalf("expected dedicated no-proxy transport sized to concurrency, got %#v", gate.client.Transport)
	}

	cases := []struct {
		name string
		edit func(*Config)
	}{
		{"bad upstream path", func(c *Config) { c.Upstream = "http://127.0.0.1:8480/extra" }},
		{"upstream creds", func(c *Config) { c.Upstream = "http://user:pass@127.0.0.1:8480" }},
		{"no tenants", func(c *Config) { c.Tenants = nil }},
		{"bad tenant", func(c *Config) { c.Tenants = []string{"multitenant"} }},
		{"nonpositive age", func(c *Config) { c.MaxIngressAge = 0 }},
		{"sub-ms age", func(c *Config) { c.MaxIngressAge = time.Microsecond }},
		{"negative future skew", func(c *Config) { c.MaxFutureSkew = -time.Second }},
		{"forward timeout >= age", func(c *Config) { c.ForwardTimeout = c.MaxIngressAge }},
		{"tiny max bytes", func(c *Config) { c.MaxRequestBytes = 100 }},
		{"negative concurrency", func(c *Config) { c.MaxConcurrentRequests = -1 }},
		{"excessive concurrency", func(c *Config) { c.MaxConcurrentRequests = 5000 }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			tc.edit(&cfg)
			if _, err := New(cfg); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestBoundaryTimestampsAndEncodings(t *testing.T) {
	var upstreamHits atomic.Int64
	var lastPath string
	var lastBody []byte
	var lastEnc string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		lastPath = r.URL.Path
		lastEnc = r.Header.Get("Content-Encoding")
		lastBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()

	now := time.UnixMilli(1790000000000)
	maxAge := 10 * time.Second
	maxFuture := 2 * time.Second
	gate, err := New(Config{
		Upstream:       upstream.URL,
		Tenants:        []string{"1:2", "7"},
		MaxIngressAge:  maxAge,
		MaxFutureSkew:  maxFuture,
		ForwardTimeout: 2 * time.Second,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	cutoff := now.UnixMilli() - maxAge.Milliseconds()
	staleNaN := math.Float64frombits(0x7ff0000000000002)

	// Exact cutoff boundary (now - maxIngressAge) is allowed, preserving stale NaN bytes verbatim.
	for _, enc := range []string{"snappy", "zstd"} {
		body := encodeWriteRequest(t, enc, sampleSeries("ok_boundary",
			prompb.Sample{Timestamp: cutoff, Value: staleNaN},
			prompb.Sample{Timestamp: now.UnixMilli() + maxFuture.Milliseconds(), Value: 42.5},
		))
		req := httptest.NewRequest(http.MethodPost, "/insert/1:2/prometheus/api/v1/write", bytes.NewReader(body))
		req.Header.Set("Content-Encoding", enc)
		rec := httptest.NewRecorder()
		gate.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("%s exact boundary rejected: status=%d body=%s", enc, rec.Code, rec.Body.String())
		}
		if lastPath != "/insert/1:2/prometheus/api/v1/write" || lastEnc != enc || !bytes.Equal(lastBody, body) {
			t.Fatalf("%s forwarded payload mismatch", enc)
		}
	}
	if upstreamHits.Load() != 2 {
		t.Fatalf("expected 2 forwarded requests, got %d", upstreamHits.Load())
	}

	// Bare account tenant canonicalizes to account:0 when forwarding.
	bareBody := encodeWriteRequest(t, "snappy", sampleSeries("bare", prompb.Sample{Timestamp: now.UnixMilli(), Value: 1}))
	req := httptest.NewRequest(http.MethodPost, "/insert/7/prometheus/api/v1/write", bytes.NewReader(bareBody))
	req.Header.Set("Content-Encoding", "snappy")
	rec := httptest.NewRecorder()
	gate.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || lastPath != "/insert/7:0/prometheus/api/v1/write" {
		t.Fatalf("bare tenant failed: code=%d path=%s", rec.Code, lastPath)
	}

	// Reject 1 ms beyond cutoff, zero, negative, mixed batch, and 1 ms beyond future skew.
	rejectedCases := []struct {
		name    string
		samples []prompb.Sample
	}{
		{"cutoff minus 1ms", []prompb.Sample{{Timestamp: cutoff - 1, Value: 1}}},
		{"zero timestamp", []prompb.Sample{{Timestamp: 0, Value: 1}}},
		{"negative timestamp", []prompb.Sample{{Timestamp: -100, Value: 1}}},
		{"mixed batch atomic reject", []prompb.Sample{{Timestamp: now.UnixMilli(), Value: 1}, {Timestamp: cutoff - 1, Value: 2}}},
		{"future skew plus 1ms", []prompb.Sample{{Timestamp: now.UnixMilli() + maxFuture.Milliseconds() + 1, Value: 1}}},
	}
	hitsBefore := upstreamHits.Load()
	for _, tc := range rejectedCases {
		t.Run(tc.name, func(t *testing.T) {
			body := encodeWriteRequest(t, "snappy", sampleSeries("bad", tc.samples...))
			req := httptest.NewRequest(http.MethodPost, "/insert/1:2/prometheus/api/v1/write", bytes.NewReader(body))
			req.Header.Set("Content-Encoding", "snappy")
			rec := httptest.NewRecorder()
			gate.ServeHTTP(rec, req)
			if rec.Code != http.StatusConflict {
				t.Fatalf("expected 409 Conflict for %s, got %d: %s", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
	if upstreamHits.Load() != hitsBefore {
		t.Fatalf("rejected batches leaked to upstream: %d -> %d", hitsBefore, upstreamHits.Load())
	}
}

func TestBypassPathsHeadersEncodingsAndSizesBlocked(t *testing.T) {
	var upstreamHits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()

	now := time.UnixMilli(1790000000000)
	gate, err := New(Config{
		Upstream:        upstream.URL,
		Tenants:         []string{"1:2"},
		MaxIngressAge:   10 * time.Second,
		ForwardTimeout:  2 * time.Second,
		MaxRequestBytes: 2048,
		Clock:           func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	validSnappy := encodeWriteRequest(t, "snappy", sampleSeries("ok", prompb.Sample{Timestamp: now.UnixMilli(), Value: 1}))
	validZstd := encodeWriteRequest(t, "zstd", sampleSeries("ok", prompb.Sample{Timestamp: now.UnixMilli(), Value: 1}))

	cases := []struct {
		name       string
		method     string
		target     string
		rawPath    string
		headers    map[string][]string
		body       []byte
		wantStatus int
	}{
		{"GET write", http.MethodGet, "/insert/1:2/prometheus/api/v1/write", "", nil, nil, http.StatusMethodNotAllowed},
		{"import jsonl", http.MethodPost, "/insert/1:2/prometheus/api/v1/import", "", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusForbidden},
		{"import prometheus", http.MethodPost, "/insert/1:2/prometheus/api/v1/import/prometheus", "", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusForbidden},
		{"import csv", http.MethodPost, "/insert/1:2/prometheus/api/v1/import/csv", "", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusForbidden},
		{"import native", http.MethodPost, "/insert/1:2/prometheus/api/v1/import/native", "", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusForbidden},
		{"influx write", http.MethodPost, "/insert/1:2/influx/write", "", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusForbidden},
		{"otlp write", http.MethodPost, "/insert/1:2/opentelemetry/v1/metrics", "", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusForbidden},
		{"multitenant path", http.MethodPost, "/insert/multitenant/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusForbidden},
		{"unconfigured tenant", http.MethodPost, "/insert/9:9/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusForbidden},
		{"dotdot traversal", http.MethodPost, "/insert/1:2/prometheus/api/v1/write/../import", "", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusForbidden},
		{"double slash", http.MethodPost, "/insert//1:2/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusForbidden},
		{"encoded slash rawpath", http.MethodPost, "/insert/1:2/prometheus/api/v1/write", "/insert/1:2/prometheus/api/v1%2Fwrite", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusForbidden},
		{"query param smuggling", http.MethodPost, "/insert/1:2/prometheus/api/v1/write?extra_label=a=b", "", map[string][]string{"Content-Encoding": {"snappy"}}, validSnappy, http.StatusBadRequest},
		{"AccountID header", http.MethodPost, "/insert/1:2/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"snappy"}, "AccountID": {"7"}}, validSnappy, http.StatusBadRequest},
		{"multi-value AccountID smuggling", http.MethodPost, "/insert/1:2/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"snappy"}, "AccountID": {"", "7"}}, validSnappy, http.StatusBadRequest},
		{"ProjectID header", http.MethodPost, "/insert/1:2/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"snappy"}, "ProjectID": {"9"}}, validSnappy, http.StatusBadRequest},
		{"missing encoding", http.MethodPost, "/insert/1:2/prometheus/api/v1/write", "", nil, validSnappy, http.StatusUnsupportedMediaType},
		{"gzip encoding", http.MethodPost, "/insert/1:2/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"gzip"}}, validSnappy, http.StatusUnsupportedMediaType},
		{"zstd smuggled as snappy", http.MethodPost, "/insert/1:2/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"snappy"}}, validZstd, http.StatusBadRequest},
		{"snappy smuggled as zstd", http.MethodPost, "/insert/1:2/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"zstd"}}, validSnappy, http.StatusBadRequest},
		{"corrupt protobuf", http.MethodPost, "/insert/1:2/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"snappy"}}, snappyLiteral([]byte{0xff, 0xff, 0xff}), http.StatusBadRequest},
		{"oversized compressed body", http.MethodPost, "/insert/1:2/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"snappy"}}, bytes.Repeat([]byte("a"), 2049), http.StatusRequestEntityTooLarge},
		{"decompression bomb", http.MethodPost, "/insert/1:2/prometheus/api/v1/write", "", map[string][]string{"Content-Encoding": {"zstd"}}, encoding.CompressZSTDLevel(nil, bytes.Repeat([]byte("a"), 8192), 1), http.StatusRequestEntityTooLarge},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.target, bytes.NewReader(tc.body))
			if tc.rawPath != "" {
				req.URL.RawPath = tc.rawPath
			}
			for k, vals := range tc.headers {
				for _, v := range vals {
					req.Header.Add(k, v)
				}
			}
			rec := httptest.NewRecorder()
			gate.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("%s: got status %d, want %d (body=%s)", tc.name, rec.Code, tc.wantStatus, rec.Body.String())
			}
		})
	}

	// Body read errors must not be misclassified as 413 too_large.
	for _, tc := range []struct {
		name   string
		err    error
		status int
	}{
		{"truncated body", io.ErrUnexpectedEOF, http.StatusBadRequest},
		{"read timeout", context.DeadlineExceeded, http.StatusRequestTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/insert/1:2/prometheus/api/v1/write", failingReader{err: tc.err})
			req.ContentLength = -1
			req.Header.Set("Content-Encoding", "snappy")
			rec := httptest.NewRecorder()
			gate.ServeHTTP(rec, req)
			if rec.Code != tc.status {
				t.Fatalf("%s: got status %d, want %d", tc.name, rec.Code, tc.status)
			}
		})
	}

	// Fast-reject declared Content-Length > maxRequestBytes before reading body.
	bigReq := httptest.NewRequest(http.MethodPost, "/insert/1:2/prometheus/api/v1/write", failingReader{err: errors.New("should not read")})
	bigReq.ContentLength = 4096
	bigReq.Header.Set("Content-Encoding", "snappy")
	bigRec := httptest.NewRecorder()
	gate.ServeHTTP(bigRec, bigReq)
	if bigRec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected fast 413 on Content-Length, got %d", bigRec.Code)
	}

	if upstreamHits.Load() != 0 {
		t.Fatalf("bypass request reached upstream: %d hits", upstreamHits.Load())
	}
}

func TestQueuedRetryReevaluatedAndRejectedAfterExpiry(t *testing.T) {
	var upstreamStatus atomic.Int32
	upstreamStatus.Store(http.StatusServiceUnavailable)
	var upstreamHits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.WriteHeader(int(upstreamStatus.Load()))
	}))
	defer upstream.Close()

	now := time.UnixMilli(1790000000000)
	gate, err := New(Config{
		Upstream:       upstream.URL,
		Tenants:        []string{"1:2"},
		MaxIngressAge:  10 * time.Second,
		ForwardTimeout: 2 * time.Second,
		Clock:          func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	queuedBody := encodeWriteRequest(t, "snappy", sampleSeries("queued_retry", prompb.Sample{Timestamp: now.UnixMilli() - 5000, Value: 7}))

	// Attempt 1: sample is 5s old (< 10s), forwarded once (no gate retry), upstream returns 503.
	req := httptest.NewRequest(http.MethodPost, "/insert/1:2/prometheus/api/v1/write", bytes.NewReader(queuedBody))
	req.Header.Set("Content-Encoding", "snappy")
	rec := httptest.NewRecorder()
	gate.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable || upstreamHits.Load() != 1 {
		t.Fatalf("attempt 1: code=%d hits=%d", rec.Code, upstreamHits.Load())
	}

	// Client queues for 6s while upstream recovers. Sample is now 11s old (> 10s).
	now = now.Add(6 * time.Second)
	upstreamStatus.Store(http.StatusNoContent)

	// Attempt 2: gate re-checks timestamp against current clock and rejects with 409 without calling upstream.
	req = httptest.NewRequest(http.MethodPost, "/insert/1:2/prometheus/api/v1/write", bytes.NewReader(queuedBody))
	req.Header.Set("Content-Encoding", "snappy")
	rec = httptest.NewRecorder()
	gate.ServeHTTP(rec, req)
	if rec.Code != http.StatusConflict || upstreamHits.Load() != 1 {
		t.Fatalf("expired retry: code=%d hits=%d body=%s", rec.Code, upstreamHits.Load(), rec.Body.String())
	}

	// Fresh sample succeeds immediately after.
	freshBody := encodeWriteRequest(t, "snappy", sampleSeries("fresh", prompb.Sample{Timestamp: now.UnixMilli() - 1000, Value: 9}))
	req = httptest.NewRequest(http.MethodPost, "/insert/1:2/prometheus/api/v1/write", bytes.NewReader(freshBody))
	req.Header.Set("Content-Encoding", "snappy")
	rec = httptest.NewRecorder()
	gate.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent || upstreamHits.Load() != 2 {
		t.Fatalf("fresh write: code=%d hits=%d", rec.Code, upstreamHits.Load())
	}
}

func TestConcurrencyLimitClientCancelAndSeparateAdminHandler(t *testing.T) {
	inUpstream := make(chan struct{})
	release := make(chan struct{})
	var upstreamHits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if upstreamHits.Add(1) == 1 {
			close(inUpstream)
		}
		<-release
		w.WriteHeader(http.StatusNoContent)
	}))
	defer func() {
		close(release)
		upstream.Close()
	}()

	now := time.UnixMilli(1790000000000)
	gate, err := New(Config{
		Upstream:              upstream.URL,
		Tenants:               []string{"1:2"},
		MaxIngressAge:         time.Second,
		ForwardTimeout:        500 * time.Millisecond,
		MaxConcurrentRequests: 1,
		ExposeMetricsOnWrite:  false,
		Clock:                 func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	body := encodeWriteRequest(t, "snappy", sampleSeries("slow", prompb.Sample{Timestamp: now.UnixMilli(), Value: 1}))

	// When ExposeMetricsOnWrite is false, /metrics and /health are not served on ingestion listener.
	for _, p := range []string{"/health", "/metrics"} {
		rec := httptest.NewRecorder()
		gate.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected 405 on write listener for %s, got %d", p, rec.Code)
		}
	}

	// Start request 1 (holds the sole concurrency slot and is canceled by client).
	ctx1, cancel1 := context.WithCancel(context.Background())
	done1 := make(chan struct{})
	go func() {
		defer close(done1)
		req := httptest.NewRequest(http.MethodPost, "/insert/1:2/prometheus/api/v1/write", bytes.NewReader(body)).WithContext(ctx1)
		req.Header.Set("Content-Encoding", "snappy")
		gate.ServeHTTP(httptest.NewRecorder(), req)
	}()
	<-inUpstream

	// Request 2 overflows MaxConcurrentRequests=1 -> 503 Service Unavailable without calling upstream.
	req2 := httptest.NewRequest(http.MethodPost, "/insert/1:2/prometheus/api/v1/write", bytes.NewReader(body))
	req2.Header.Set("Content-Encoding", "snappy")
	rec2 := httptest.NewRecorder()
	gate.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 overloaded, got %d", rec2.Code)
	}

	// Cancel request 1 and verify client_canceled is tracked separately from upstream_error.
	cancel1()
	<-done1

	// AdminHandler serves /health and /metrics cleanly.
	admin := gate.AdminHandler()
	hRec := httptest.NewRecorder()
	admin.ServeHTTP(hRec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if hRec.Code != http.StatusOK {
		t.Fatalf("admin /health status=%d", hRec.Code)
	}
	mRec := httptest.NewRecorder()
	admin.ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if mRec.Code != http.StatusOK {
		t.Fatalf("admin /metrics status=%d", mRec.Code)
	}
	text := mRec.Body.String()
	for _, want := range []string{
		`vmtier_ingress_gate_max_concurrent_requests 1`,
		`vmtier_ingress_gate_requests_total{outcome="rejected",reason="overloaded"} 1`,
		`vmtier_ingress_gate_requests_total{outcome="client_canceled",reason="canceled"} 1`,
		`vmtier_ingress_gate_requests_total{outcome="upstream_error",reason="upstream_error"} 0`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, text)
		}
	}
}

func TestForwardTimeoutZeroRetriesAndMetrics(t *testing.T) {
	var upstreamHits atomic.Int64
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		<-release
		w.WriteHeader(http.StatusNoContent)
	}))
	defer func() {
		close(release)
		upstream.Close()
	}()

	now := time.UnixMilli(1790000000000)
	gate, err := New(Config{
		Upstream:             upstream.URL,
		Tenants:              []string{"1:2"},
		MaxIngressAge:        time.Second,
		ForwardTimeout:       50 * time.Millisecond,
		ExposeMetricsOnWrite: true,
		Clock:                func() time.Time { return now },
	})
	if err != nil {
		t.Fatal(err)
	}
	body := encodeWriteRequest(t, "snappy", sampleSeries("slow", prompb.Sample{Timestamp: now.UnixMilli(), Value: 1}))
	req := httptest.NewRequest(http.MethodPost, "/insert/1:2/prometheus/api/v1/write", bytes.NewReader(body))
	req.Header.Set("Content-Encoding", "snappy")
	rec := httptest.NewRecorder()
	gate.ServeHTTP(rec, req)
	if rec.Code != http.StatusGatewayTimeout || upstreamHits.Load() != 1 {
		t.Fatalf("expected single attempt 504, got code=%d hits=%d", rec.Code, upstreamHits.Load())
	}

	hRec := httptest.NewRecorder()
	gate.ServeHTTP(hRec, httptest.NewRequest(http.MethodGet, "/health", nil))
	if hRec.Code != http.StatusOK {
		t.Fatalf("/health status=%d", hRec.Code)
	}
	mRec := httptest.NewRecorder()
	gate.ServeHTTP(mRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if mRec.Code != http.StatusOK {
		t.Fatalf("/metrics status=%d", mRec.Code)
	}
	text := mRec.Body.String()
	for _, want := range []string{
		`vmtier_ingress_gate_max_ingress_age_seconds 1`,
		`vmtier_ingress_gate_samples_checked_total 1`,
		`vmtier_ingress_gate_requests_total{outcome="upstream_error",reason="upstream_error"} 1`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, text)
		}
	}
}
