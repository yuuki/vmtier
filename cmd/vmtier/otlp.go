package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/telemetry"
)

// otlpFinalTimeout bounds the last export at shutdown, and with it the time
// that the export adds to a shutdown.
const otlpFinalTimeout = 5 * time.Second

// otlpLogEvery is the shortest time between two logged export warnings.
const otlpLogEvery = time.Minute

// otlpStats counts the OTLP exports of this process (ADR 0036).
type otlpStats struct {
	enabled                   atomic.Bool
	exports, failed, rejected atomic.Uint64
	lastSuccess               atomic.Int64
}

func writeOTLPMetrics(w io.Writer, s *otlpStats) {
	enabled := 0
	if s.enabled.Load() {
		enabled = 1
	}
	fmt.Fprintf(w, "vmtier_otlp_enabled %d\nvmtier_otlp_exports_total %d\nvmtier_otlp_failed_exports_total %d\nvmtier_otlp_rejected_data_points_total %d\nvmtier_otlp_last_success_timestamp_seconds %d\n",
		enabled, s.exports.Load(), s.failed.Load(), s.rejected.Load(), s.lastSuccess.Load())
}

// otlpExport pushes the service metrics to an OTLP/HTTP receiver at a fixed
// interval. A nil *otlpExport exports nothing.
type otlpExport struct {
	exporter          *telemetry.Exporter
	resource          telemetry.Resource
	interval, timeout time.Duration
	finalTimeout      time.Duration

	// Used by the export goroutine, and after its end by the last export.
	render  func(context.Context) ([]byte, error)
	stats   *otlpStats
	retryAt time.Time
	lastLog time.Time
	// loggedFailure means that the log has a failure without its recovery.
	loggedFailure bool
}

// configuredOTLPExport builds the exporter of the otlp_metrics section. It
// reads the header variables and the TLS files now, so that a missing secret
// stops the start. It returns nil when the section is absent.
func configuredOTLPExport(c *config.Config) (*otlpExport, error) {
	settings, ok := c.OTLPMetricsExport()
	if !ok {
		return nil, nil
	}
	headers, err := settings.Headers()
	if err != nil {
		return nil, err
	}
	var tlsConfig *tls.Config
	if settings.CAFile != "" || settings.CertFile != "" {
		if tlsConfig, err = otlpTLS(settings); err != nil {
			return nil, err
		}
	}
	build := currentBuild()
	return &otlpExport{
		exporter: telemetry.NewExporter(telemetry.ExporterConfig{Endpoint: settings.Endpoint, Gzip: settings.Gzip, Headers: headers, TLS: tlsConfig, UserAgent: "vmtier/" + build.Version}),
		resource: otlpResource(settings.ResourceAttributes, build.Version, c.Catalog.ID),
		interval: settings.Interval,
		timeout:  settings.Timeout,

		finalTimeout: otlpFinalTimeout,
	}, nil
}

// otlpTLS reads the CA bundle and the client certificate of the receiver.
func otlpTLS(settings config.OTLPExport) (*tls.Config, error) {
	out := &tls.Config{MinVersion: tls.VersionTLS12}
	if settings.CAFile != "" {
		pem, err := os.ReadFile(settings.CAFile)
		if err != nil {
			return nil, fmt.Errorf("otlp_metrics.ca_file: %w", err)
		}
		out.RootCAs = x509.NewCertPool()
		if !out.RootCAs.AppendCertsFromPEM(pem) {
			return nil, errors.New("otlp_metrics.ca_file holds no PEM certificate")
		}
	}
	if settings.CertFile != "" {
		pair, err := tls.LoadX509KeyPair(settings.CertFile, settings.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("otlp_metrics.cert_file and key_file: %w", err)
		}
		out.Certificates = []tls.Certificate{pair}
	}
	return out, nil
}

// otlpResource returns the resource attributes: service.name,
// service.version, service.instance.id and vmtier.catalog.id first, then the
// other configured attributes in key order.
func otlpResource(configured map[string]string, version, catalogID string) telemetry.Resource {
	name, instance := "vmtier", newInstanceID()
	if v, ok := configured["service.name"]; ok {
		name = v
	}
	if v, ok := configured["service.instance.id"]; ok {
		instance = v
	}
	attributes := [][2]string{{"service.name", name}, {"service.version", version}, {"service.instance.id", instance}, {"vmtier.catalog.id", catalogID}}
	keys := make([]string, 0, len(configured))
	for key := range configured {
		if key != "service.name" && key != "service.instance.id" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		attributes = append(attributes, [2]string{key, configured[key]})
	}
	return telemetry.Resource{Attributes: attributes, ScopeName: "vmtier", ScopeVersion: version}
}

// newInstanceID returns a random UUID (version 4).
func newInstanceID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// otlpFamily maps a sample name to its metric name and metadata in
// metricFamilies, the registry of /metrics.
func otlpFamily(sample string) (string, telemetry.Family) {
	name := metricFamilyName(sample)
	family := metricFamilies[name]
	return name, telemetry.Family{Kind: family.kind, Help: family.help}
}

// start runs the export loop in its own goroutine until ctx ends, which also
// cancels an export in progress. The returned function ends the loop, waits
// for it and then sends one last export, so it takes at most otlpFinalTimeout
// against a receiver that never answers. The caller calls it while the catalog
// is still open. A nil x starts nothing.
func (x *otlpExport) start(ctx context.Context, render func(context.Context) ([]byte, error), stats *otlpStats) func() {
	if x == nil {
		return func() {}
	}
	x.render, x.stats = render, stats
	stats.enabled.Store(true)
	loop, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		x.run(loop)
	}()
	slog.Info("OTLP metrics export started", "interval", x.interval.String())
	return func() {
		stop()
		<-done
		defer x.exporter.Close()
		final, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(x.timeout, x.finalTimeout))
		defer cancel()
		x.exportOnce(final)
	}
}

func (x *otlpExport) run(ctx context.Context) {
	ticker := time.NewTicker(x.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Both cases can be ready: start no export after the end of ctx.
			if ctx.Err() != nil {
				return
			}
			export, cancel := context.WithTimeout(ctx, x.timeout)
			x.exportOnce(export)
			cancel()
		}
	}
}

// exportOnce renders one scrape and sends it. A failure is counted and
// dropped: the next export carries the cumulative values again. An export
// that the shutdown canceled is not a failure, because the last export
// follows it.
func (x *otlpExport) exportOnce(ctx context.Context) {
	if time.Now().Before(x.retryAt) {
		return
	}
	x.stats.exports.Add(1)
	result, err := x.send(ctx)
	if result.RetryAfter > 0 {
		x.retryAt = time.Now().Add(result.RetryAfter)
	}
	if result.Rejected > 0 {
		x.stats.rejected.Add(uint64(result.Rejected))
	}
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return
		}
		x.stats.failed.Add(1)
		if x.mayLog() {
			slog.Warn("OTLP metrics export failed", "error", err, "retry_after", result.RetryAfter.String(), "message", receiverMessage(result))
			x.loggedFailure = true
		}
		return
	}
	x.stats.lastSuccess.Store(time.Now().Unix())
	if x.loggedFailure {
		slog.Info("OTLP metrics export recovered")
		x.loggedFailure = false
	}
	if (result.Rejected > 0 || result.Message != "") && x.mayLog() {
		slog.Warn("OTLP receiver answered with a warning", "rejected", result.Rejected, "message", receiverMessage(result))
	}
}

// mayLog reports whether a warning may be logged now: at most one in
// otlpLogEvery.
func (x *otlpExport) mayLog() bool {
	if !x.lastLog.IsZero() && time.Since(x.lastLog) < otlpLogEvery {
		return false
	}
	x.lastLog = time.Now()
	return true
}

// receiverMessage bounds the text of a receiver for the log.
func receiverMessage(result telemetry.ExportResult) string {
	message := result.Message
	if len(message) > 256 {
		message = message[:256]
	}
	return strings.ToValidUTF8(message, "")
}

// send renders and sends one export. A panic becomes its error: it runs
// outside an HTTP handler, where net/http would not recover it, and a metrics
// defect must not end the queries and the archiver.
func (x *otlpExport) send(ctx context.Context) (result telemetry.ExportResult, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("OTLP export panicked: %v", p)
		}
	}()
	// The render may use half of the time: when the catalog does not answer,
	// the metrics that report it (vmtier_ready 0) still reach the receiver.
	render, cancel := ctx, context.CancelFunc(func() {})
	if deadline, ok := ctx.Deadline(); ok {
		render, cancel = context.WithTimeout(ctx, time.Until(deadline)/2)
	}
	text, err := x.render(render)
	cancel()
	if err != nil {
		return result, err
	}
	message, points, err := telemetry.EncodeMetrics(nil, text, otlpFamily, x.resource, processStart, time.Now())
	if err != nil {
		return result, err
	}
	if result, err = x.exporter.Export(ctx, message); err == nil && result.Rejected >= int64(points) && points > 0 {
		err = fmt.Errorf("OTLP receiver rejected all %d data points", points)
	}
	return result, err
}
