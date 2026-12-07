package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/encoding/snappy"
	"github.com/VictoriaMetrics/VictoriaMetrics/lib/prompb"
)

const (
	// DefaultMaxRequestBytes matches stock vminsert's default -maxInsertRequestSize (32 MiB).
	DefaultMaxRequestBytes = 32 << 20
	// DefaultForwardTimeout keeps forwarding synchronous and bounded inside L.
	DefaultForwardTimeout = 5 * time.Second
	// DefaultMaxFutureSkew rejects accidental far-future clock timestamps when enabled.
	DefaultMaxFutureSkew = 5 * time.Minute
	// DefaultMaxConcurrentRequests bounds in-flight request body memory.
	DefaultMaxConcurrentRequests = 64
)

// Config defines the bounded-lateness ingress boundary in front of a private vminsert.
type Config struct {
	Upstream              string
	Tenants               []string
	MaxIngressAge         time.Duration
	MaxFutureSkew         time.Duration
	ForwardTimeout        time.Duration
	MaxRequestBytes       int
	MaxConcurrentRequests int
	ExposeMetricsOnWrite  bool
	Clock                 func() time.Time
	Client                *http.Client
}

type reasonKey struct {
	outcome string
	reason  string
}

var metricKeys = []reasonKey{
	{"allowed", "ok"},
	{"rejected", "method"},
	{"rejected", "path"},
	{"rejected", "tenant"},
	{"rejected", "query"},
	{"rejected", "headers"},
	{"rejected", "encoding"},
	{"rejected", "overloaded"},
	{"rejected", "too_large"},
	{"rejected", "read_error"},
	{"rejected", "decode"},
	{"rejected", "too_old"},
	{"rejected", "too_new"},
	{"client_canceled", "canceled"},
	{"upstream_error", "upstream_status"},
	{"upstream_error", "upstream_error"},
}

// Gate enforces bounded sample age and a strict Prometheus remote_write allowlist
// before forwarding validated compressed payloads untouched to a private vminsert.
type Gate struct {
	upstream             string
	tenants              map[string]bool
	maxIngressAge        time.Duration
	maxFutureSkew        time.Duration
	forwardTimeout       time.Duration
	maxRequestBytes      int
	exposeMetricsOnWrite bool
	sem                  chan struct{}
	clock                func() time.Time
	client               *http.Client

	requests          map[reasonKey]*atomic.Uint64
	samplesChecked    atomic.Uint64
	rejectedLateTotal atomic.Uint64
}

// New validates cfg and builds a stateless, zero-retry bounded-lateness gate.
func New(cfg Config) (*Gate, error) {
	upstream, err := validateUpstream(cfg.Upstream)
	if err != nil {
		return nil, err
	}
	tenants, err := normalizeTenants(cfg.Tenants)
	if err != nil {
		return nil, err
	}
	forwardTimeout, maxBytes, maxConcurrent, err := validateLimits(cfg)
	if err != nil {
		return nil, err
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	client := cfg.Client
	if client == nil {
		client = newUpstreamClient(maxConcurrent)
	}
	counters := make(map[reasonKey]*atomic.Uint64, len(metricKeys))
	for _, k := range metricKeys {
		counters[k] = new(atomic.Uint64)
	}
	return &Gate{
		upstream:             upstream,
		tenants:              tenants,
		maxIngressAge:        cfg.MaxIngressAge,
		maxFutureSkew:        cfg.MaxFutureSkew,
		forwardTimeout:       forwardTimeout,
		maxRequestBytes:      maxBytes,
		exposeMetricsOnWrite: cfg.ExposeMetricsOnWrite,
		sem:                  make(chan struct{}, maxConcurrent),
		clock:                clock,
		client:               client,
		requests:             counters,
	}, nil
}

func validateLimits(cfg Config) (forwardTimeout time.Duration, maxBytes, maxConcurrent int, err error) {
	if cfg.MaxIngressAge <= 0 || cfg.MaxIngressAge%time.Millisecond != 0 {
		return 0, 0, 0, errors.New("max_ingress_age must be positive whole milliseconds")
	}
	if cfg.MaxFutureSkew < 0 || cfg.MaxFutureSkew%time.Millisecond != 0 {
		return 0, 0, 0, errors.New("max_future_skew must be nonnegative whole milliseconds")
	}
	forwardTimeout = cfg.ForwardTimeout
	if forwardTimeout == 0 {
		forwardTimeout = DefaultForwardTimeout
	}
	if forwardTimeout <= 0 || forwardTimeout >= cfg.MaxIngressAge {
		return 0, 0, 0, errors.New("forward_timeout must be positive and strictly less than max_ingress_age")
	}
	maxBytes = cfg.MaxRequestBytes
	if maxBytes == 0 {
		maxBytes = DefaultMaxRequestBytes
	}
	if maxBytes < 1024 || maxBytes > 128<<20 {
		return 0, 0, 0, errors.New("max_request_bytes must be between 1024 and 134217728")
	}
	maxConcurrent = cfg.MaxConcurrentRequests
	if maxConcurrent == 0 {
		maxConcurrent = DefaultMaxConcurrentRequests
	}
	if maxConcurrent < 1 || maxConcurrent > 4096 {
		return 0, 0, 0, errors.New("max_concurrent_requests must be between 1 and 4096")
	}
	return forwardTimeout, maxBytes, maxConcurrent, nil
}

// newUpstreamClient creates a dedicated client with Proxy disabled (so HTTP_PROXY
// cannot reroute private vminsert traffic) and idle pooling sized to concurrency.
func newUpstreamClient(maxConcurrent int) *http.Client {
	dialer := &net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}
	tr := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		MaxIdleConns:          maxConcurrent,
		MaxIdleConnsPerHost:   maxConcurrent,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: time.Second,
	}
	return &http.Client{
		Transport: tr,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func validateUpstream(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("upstream must be an http(s) origin URL without credentials, path, query, or fragment")
	}
	return strings.TrimRight(raw, "/"), nil
}

func normalizeTenants(raw []string) (map[string]bool, error) {
	if len(raw) == 0 {
		return nil, errors.New("at least one allowed tenant is required")
	}
	out := make(map[string]bool, len(raw))
	for _, item := range raw {
		canonical, err := parseTenant(item)
		if err != nil {
			return nil, fmt.Errorf("invalid tenant %q: %w", item, err)
		}
		out[canonical] = true
	}
	return out, nil
}

func parseTenant(raw string) (string, error) {
	parts := strings.Split(raw, ":")
	if len(parts) > 2 {
		return "", errors.New("expected account or account:project")
	}
	account, err := strconv.ParseUint(parts[0], 10, 32)
	if err != nil {
		return "", errors.New("invalid account id")
	}
	var project uint64
	if len(parts) == 2 {
		project, err = strconv.ParseUint(parts[1], 10, 32)
		if err != nil {
			return "", errors.New("invalid project id")
		}
	}
	return fmt.Sprintf("%d:%d", account, project), nil
}

// ServeHTTP routes ingestion requests and, when ExposeMetricsOnWrite is true,
// also serves /health and /metrics on the same listener.
func (g *Gate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if g.exposeMetricsOnWrite && g.tryServeAdmin(w, r) {
		return
	}
	g.handleWrite(w, r)
}

// AdminHandler returns an HTTP handler serving only /health and /metrics for
// deployments that bind operational endpoints on a separate private listener.
func (g *Gate) AdminHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !g.tryServeAdmin(w, r) {
			http.NotFound(w, r)
		}
	})
}

func (g *Gate) tryServeAdmin(w http.ResponseWriter, r *http.Request) bool {
	if r.URL.RawPath != "" || r.URL.RawQuery != "" {
		return false
	}
	switch r.URL.Path {
	case "/health":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return true
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = io.WriteString(w, "ok\n")
		return true
	case "/metrics":
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return true
		}
		g.serveMetrics(w)
		return true
	default:
		return false
	}
}

func (g *Gate) serveMetrics(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	var b strings.Builder
	fmt.Fprintf(&b, "# TYPE vmtier_ingress_gate_max_ingress_age_seconds gauge\n")
	fmt.Fprintf(&b, "vmtier_ingress_gate_max_ingress_age_seconds %g\n", g.maxIngressAge.Seconds())
	fmt.Fprintf(&b, "# TYPE vmtier_ingress_gate_forward_timeout_seconds gauge\n")
	fmt.Fprintf(&b, "vmtier_ingress_gate_forward_timeout_seconds %g\n", g.forwardTimeout.Seconds())
	fmt.Fprintf(&b, "# TYPE vmtier_ingress_gate_max_concurrent_requests gauge\n")
	fmt.Fprintf(&b, "vmtier_ingress_gate_max_concurrent_requests %d\n", cap(g.sem))
	fmt.Fprintf(&b, "# TYPE vmtier_ingress_gate_inflight_requests gauge\n")
	fmt.Fprintf(&b, "vmtier_ingress_gate_inflight_requests %d\n", len(g.sem))
	fmt.Fprintf(&b, "# TYPE vmtier_ingress_gate_samples_checked_total counter\n")
	fmt.Fprintf(&b, "vmtier_ingress_gate_samples_checked_total %d\n", g.samplesChecked.Load())
	fmt.Fprintf(&b, "# TYPE vmtier_ingress_gate_rejected_late_samples_total counter\n")
	fmt.Fprintf(&b, "vmtier_ingress_gate_rejected_late_samples_total %d\n", g.rejectedLateTotal.Load())
	fmt.Fprintf(&b, "# TYPE vmtier_ingress_gate_requests_total counter\n")
	for _, k := range metricKeys {
		fmt.Fprintf(&b, "vmtier_ingress_gate_requests_total{outcome=%q,reason=%q} %d\n",
			k.outcome, k.reason, g.requests[k].Load())
	}
	_, _ = io.WriteString(w, b.String())
}

func (g *Gate) inc(outcome, reason string) {
	if c := g.requests[reasonKey{outcome: outcome, reason: reason}]; c != nil {
		c.Add(1)
	}
}

func (g *Gate) reject(w http.ResponseWriter, status int, reason, msg string) {
	g.inc("rejected", reason)
	http.Error(w, msg, status)
}

func (g *Gate) handleWrite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		g.reject(w, http.StatusMethodNotAllowed, "method", "only POST is allowed on ingestion endpoints")
		return
	}
	tenant, status, reason, msg := g.validateRequestMeta(r)
	if status != 0 {
		g.reject(w, status, reason, msg)
		return
	}
	enc, ok := parseContentEncoding(r.Header)
	if !ok {
		g.reject(w, http.StatusUnsupportedMediaType, "encoding", "require single Content-Encoding header of snappy or zstd")
		return
	}
	if r.ContentLength > int64(g.maxRequestBytes) {
		g.reject(w, http.StatusRequestEntityTooLarge, "too_large",
			fmt.Sprintf("compressed request body exceeds max_request_bytes (%d)", g.maxRequestBytes))
		return
	}
	select {
	case g.sem <- struct{}{}:
		defer func() { <-g.sem }()
	default:
		g.reject(w, http.StatusServiceUnavailable, "overloaded", "max_concurrent_requests limit reached")
		return
	}
	body, tooLarge, err := readBoundedBody(r.Body, g.maxRequestBytes)
	if err != nil {
		if tooLarge {
			g.reject(w, http.StatusRequestEntityTooLarge, "too_large", err.Error())
			return
		}
		if errors.Is(err, context.DeadlineExceeded) || isTimeoutErr(err) {
			g.reject(w, http.StatusRequestTimeout, "read_error", err.Error())
			return
		}
		g.reject(w, http.StatusBadRequest, "read_error", err.Error())
		return
	}
	raw, tooLarge, err := decompress(body, enc, g.maxRequestBytes)
	if err != nil {
		if tooLarge {
			g.reject(w, http.StatusRequestEntityTooLarge, "too_large", err.Error())
			return
		}
		g.reject(w, http.StatusBadRequest, "decode", err.Error())
		return
	}
	if status, reason, msg := g.validateSamples(raw); status != 0 {
		g.reject(w, status, reason, msg)
		return
	}
	g.forward(w, r, tenant, enc, body)
}

func isTimeoutErr(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func (g *Gate) validateRequestMeta(r *http.Request) (tenant string, status int, reason, msg string) {
	if r.URL.RawPath != "" || strings.Contains(r.URL.Path, "..") || strings.Contains(r.URL.Path, "//") {
		return "", http.StatusForbidden, "path", "unnormalized or disallowed ingestion path"
	}
	parts := strings.Split(r.URL.Path, "/")
	if len(parts) != 7 || parts[0] != "" || parts[1] != "insert" ||
		parts[3] != "prometheus" || parts[4] != "api" || parts[5] != "v1" || parts[6] != "write" {
		return "", http.StatusForbidden, "path", "only /insert/<tenant>/prometheus/api/v1/write is allowed"
	}
	canonical, err := parseTenant(parts[2])
	if err != nil || !g.tenants[canonical] {
		return "", http.StatusForbidden, "tenant", "tenant is not in the configured allowlist"
	}
	if r.URL.RawQuery != "" {
		return "", http.StatusBadRequest, "query", "query parameters are not allowed on ingestion requests"
	}
	if len(r.Header.Values("AccountID")) > 0 || len(r.Header.Values("ProjectID")) > 0 {
		return "", http.StatusBadRequest, "headers", "multitenancy headers are disallowed"
	}
	return canonical, 0, "", ""
}

func parseContentEncoding(h http.Header) (string, bool) {
	vals := h.Values("Content-Encoding")
	if len(vals) != 1 {
		return "", false
	}
	enc := strings.ToLower(strings.TrimSpace(vals[0]))
	if enc != "snappy" && enc != "zstd" {
		return "", false
	}
	return enc, true
}

func readBoundedBody(body io.Reader, limit int) (data []byte, tooLarge bool, err error) {
	data, err = io.ReadAll(io.LimitReader(body, int64(limit)+1))
	if err != nil {
		return nil, false, fmt.Errorf("read request body: %w", err)
	}
	if len(data) > limit {
		return nil, true, fmt.Errorf("compressed request body exceeds max_request_bytes (%d)", limit)
	}
	return data, false, nil
}

func decompress(body []byte, enc string, limit int) (raw []byte, tooLarge bool, err error) {
	if enc == "snappy" {
		raw, err = snappy.Decode(nil, body, limit)
	} else {
		raw, err = encoding.DecompressZSTDLimited(nil, body, limit)
	}
	if err != nil {
		if strings.Contains(err.Error(), "too big") || strings.Contains(err.Error(), "exceeds") || strings.Contains(err.Error(), "exceeding") {
			return nil, true, fmt.Errorf("decompressed payload exceeds max_request_bytes (%d): %w", limit, err)
		}
		return nil, false, fmt.Errorf("cannot decompress %s payload: %w", enc, err)
	}
	if len(raw) > limit {
		return nil, true, fmt.Errorf("decompressed payload exceeds max_request_bytes (%d)", limit)
	}
	return raw, false, nil
}

// validateSamples decodes the WriteRequest with stock vminsert's unmarshaler and
// evaluates sample timestamps against the current clock immediately before forwarding.
func (g *Gate) validateSamples(raw []byte) (status int, reason, msg string) {
	wru := prompb.GetWriteRequestUnmarshaler()
	defer prompb.PutWriteRequestUnmarshaler(wru)
	wr, err := wru.UnmarshalProtobuf(raw)
	if err != nil {
		return http.StatusBadRequest, "decode", fmt.Sprintf("invalid prometheus WriteRequest: %v", err)
	}
	nowMS := g.clock().UnixMilli()
	minAllowed := nowMS - g.maxIngressAge.Milliseconds()
	var maxAllowed int64
	if g.maxFutureSkew > 0 {
		maxAllowed = nowMS + g.maxFutureSkew.Milliseconds()
	}
	var checked, lateCount, futureCount uint64
	var oldestMS, newestMS int64
	for i := range wr.Timeseries {
		samples := wr.Timeseries[i].Samples
		for j := range samples {
			ts := samples[j].Timestamp
			checked++
			if ts <= 0 || ts < minAllowed {
				if lateCount == 0 || ts < oldestMS {
					oldestMS = ts
				}
				lateCount++
				continue
			}
			if g.maxFutureSkew > 0 && ts > maxAllowed {
				if futureCount == 0 || ts > newestMS {
					newestMS = ts
				}
				futureCount++
			}
		}
	}
	g.samplesChecked.Add(checked)
	if lateCount > 0 {
		g.rejectedLateTotal.Add(lateCount)
		// HTTP 409 Conflict causes both vmagent and Prometheus remote_write to drop
		// the expired batch permanently instead of retrying it indefinitely.
		return http.StatusConflict, "too_old", fmt.Sprintf(
			"rejected %d late sample(s): oldest timestamp %d ms is below cutoff %d ms (now=%d ms, max_ingress_age=%s)",
			lateCount, oldestMS, minAllowed, nowMS, g.maxIngressAge,
		)
	}
	if futureCount > 0 {
		return http.StatusConflict, "too_new", fmt.Sprintf(
			"rejected %d future sample(s): newest timestamp %d ms exceeds limit %d ms (now=%d ms, max_future_skew=%s)",
			futureCount, newestMS, maxAllowed, nowMS, g.maxFutureSkew,
		)
	}
	return 0, "", ""
}

func (g *Gate) forward(w http.ResponseWriter, r *http.Request, tenant, enc string, body []byte) {
	ctx, cancel := context.WithTimeout(r.Context(), g.forwardTimeout)
	defer cancel()
	target := g.upstream + "/insert/" + tenant + "/prometheus/api/v1/write"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		g.inc("upstream_error", "upstream_error")
		http.Error(w, "failed to construct upstream request", http.StatusInternalServerError)
		return
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", enc)
	if v := r.Header.Get("X-Prometheus-Remote-Write-Version"); v != "" {
		req.Header.Set("X-Prometheus-Remote-Write-Version", v)
	}
	if v := r.Header.Get("X-VictoriaMetrics-Remote-Write-Version"); v != "" {
		req.Header.Set("X-VictoriaMetrics-Remote-Write-Version", v)
	}
	resp, err := g.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) && r.Context().Err() != nil {
			g.inc("client_canceled", "canceled")
			return
		}
		g.inc("upstream_error", "upstream_error")
		if errors.Is(err, context.DeadlineExceeded) {
			http.Error(w, "upstream vminsert timed out", http.StatusGatewayTimeout)
			return
		}
		http.Error(w, "upstream vminsert unavailable", http.StatusBadGateway)
		return
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
	}()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode/100 == 2 {
		g.inc("allowed", "ok")
		w.WriteHeader(resp.StatusCode)
		return
	}
	g.inc("upstream_error", "upstream_status")
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
}

// AllowedTenants returns the sorted list of canonical allowed tenants.
func (g *Gate) AllowedTenants() []string {
	out := make([]string, 0, len(g.tenants))
	for t := range g.tenants {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}
