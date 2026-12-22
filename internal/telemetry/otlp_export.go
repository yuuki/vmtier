package telemetry

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/VictoriaMetrics/easyproto"
)

// maxResponseBytes bounds the answer that the exporter reads.
const maxResponseBytes = 64 << 10

// maxRetryAfter bounds the delay that a receiver can ask for.
const maxRetryAfter = time.Hour

// ExporterConfig configures an OTLP/HTTP metrics exporter.
type ExporterConfig struct {
	Endpoint  string // full URL, for example https://collector:4318/v1/metrics
	Gzip      bool
	Headers   http.Header // added to each request
	TLS       *tls.Config // nil uses the system roots
	UserAgent string
}

// Exporter sends ExportMetricsServiceRequest messages over OTLP/HTTP with
// binary protobuf. It uses HTTP/1.1, where a request that times out also
// closes its connection: an HTTP/2 connection that went silent would stay in
// use and fail every later export. It follows no redirect, ignores proxy variables and reads
// at most 64 KiB of an answer. It does not retry: the caller sends the next
// cumulative state at its next interval.
type Exporter struct {
	cfg    ExporterConfig
	client *http.Client
}

// ExportResult is the answer of a receiver.
type ExportResult struct {
	Rejected   int64         // data points that a partial success rejected
	Message    string        // error_message of a partial success
	RetryAfter time.Duration // requested delay of a 429 or 503 answer
}

// ExportError is an answer with a status other than 2xx.
type ExportError struct{ Status int }

func (e *ExportError) Error() string { return fmt.Sprintf("OTLP receiver answered HTTP %d", e.Status) }

// NewExporter returns an exporter for cfg.
func NewExporter(cfg ExporterConfig) *Exporter {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:       cfg.TLS,
		TLSHandshakeTimeout:   10 * time.Second,
		MaxIdleConns:          1,
		MaxIdleConnsPerHost:   1,
		MaxConnsPerHost:       1,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: time.Second,
		Protocols:             protocols,
		DisableCompression:    true,
	}
	client := &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &Exporter{cfg: cfg, client: client}
}

// Close closes idle connections.
func (e *Exporter) Close() { e.client.CloseIdleConnections() }

// Export sends one encoded ExportMetricsServiceRequest. ctx bounds the whole
// request, the answer included.
func (e *Exporter) Export(ctx context.Context, message []byte) (ExportResult, error) {
	body := message
	if e.cfg.Gzip {
		var compressed bytes.Buffer
		w := gzip.NewWriter(&compressed)
		if _, err := w.Write(message); err != nil {
			return ExportResult{}, err
		}
		if err := w.Close(); err != nil {
			return ExportResult{}, err
		}
		body = compressed.Bytes()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return ExportResult{}, err
	}
	for name, values := range e.cfg.Headers {
		for _, value := range values {
			req.Header.Add(name, value)
		}
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	if e.cfg.Gzip {
		req.Header.Set("Content-Encoding", "gzip")
	}
	if e.cfg.UserAgent != "" {
		req.Header.Set("User-Agent", e.cfg.UserAgent)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		// The URL holds no credential; the error names it and the cause.
		return ExportResult{}, err
	}
	defer resp.Body.Close()
	answer, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		result := ExportResult{}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			result.RetryAfter = retryAfter(resp.Header.Get("Retry-After"))
		}
		return result, &ExportError{Status: resp.StatusCode}
	}
	if readErr != nil {
		return ExportResult{}, fmt.Errorf("read OTLP answer: %w", readErr)
	}
	if len(answer) > maxResponseBytes {
		return ExportResult{}, errors.New("OTLP answer is larger than 64 KiB")
	}
	return parseAnswer(resp.Header.Get("Content-Type"), answer)
}

// parseAnswer reads the body of a 2xx answer. Only protobuf can hold a
// partial success; receivers also answer with no body or with another type.
func parseAnswer(contentType string, answer []byte) (ExportResult, error) {
	mediaType, _, _ := mime.ParseMediaType(contentType)
	if mediaType == "text/html" {
		// A login or error page of another server, not a receiver.
		return ExportResult{}, errors.New("OTLP endpoint answered with an HTML page")
	}
	if len(answer) == 0 || mediaType != "application/x-protobuf" {
		return ExportResult{}, nil
	}
	return parseExportResponse(answer)
}

// retryAfter reads a Retry-After value in seconds; an HTTP date or a value
// that does not parse gives no delay.
func retryAfter(value string) time.Duration {
	seconds, err := strconv.ParseInt(value, 10, 64)
	if err != nil || seconds <= 0 {
		return 0
	}
	if seconds > int64(maxRetryAfter/time.Second) {
		return maxRetryAfter
	}
	return time.Duration(seconds) * time.Second
}

// parseExportResponse reads the partial success of an
// ExportMetricsServiceResponse.
func parseExportResponse(answer []byte) (ExportResult, error) {
	partial, ok, err := easyproto.GetMessageData(answer, fieldResponsePartial)
	if err != nil {
		return ExportResult{}, fmt.Errorf("decode OTLP answer: %w", err)
	}
	if !ok {
		return ExportResult{}, nil
	}
	var result ExportResult
	var fc easyproto.FieldContext
	for len(partial) > 0 {
		if partial, err = fc.NextField(partial); err != nil {
			return ExportResult{}, fmt.Errorf("decode OTLP partial success: %w", err)
		}
		switch fc.FieldNum {
		case fieldPartialRejected:
			if n, ok := fc.Int64(); ok {
				result.Rejected = n
			}
		case fieldPartialErrorText:
			if s, ok := fc.String(); ok {
				result.Message = s
			}
		}
	}
	return result, nil
}
