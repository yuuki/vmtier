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
	"sync/atomic"
	"time"

	"github.com/yuuki/vmtier/internal/config"
	"github.com/yuuki/vmtier/internal/telemetry"
)

// otlpFinalTimeout bounds the last export at shutdown.
const otlpFinalTimeout = 5 * time.Second

// otlpLogEvery is the shortest time between two logged export failures.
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

	// Used only by the export goroutine.
	render  func(context.Context) ([]byte, error)
	stats   *otlpStats
	retryAt time.Time
	failing bool
	lastLog time.Time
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

// start runs the export loop in its own goroutine. The loop does not stop
// with ctx: the returned function stops it, after one last export, and waits
// for it. The caller defers that function so that the last export runs while
// the catalog is still open. A nil x starts nothing.
func (x *otlpExport) start(ctx context.Context, render func(context.Context) ([]byte, error), stats *otlpStats) func() {
	if x == nil {
		return func() {}
	}
	x.render, x.stats = render, stats
	stats.enabled.Store(true)
	loop, stop := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	go func() {
		defer close(done)
		x.run(loop)
	}()
	slog.Info("OTLP metrics export started", "interval", x.interval.String())
	return func() {
		stop()
		<-done
	}
}

func (x *otlpExport) run(ctx context.Context) {
	defer x.exporter.Close()
	ticker := time.NewTicker(x.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			final, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(x.timeout, otlpFinalTimeout))
			x.exportOnce(final)
			cancel()
			return
		case <-ticker.C:
			// Stop does not cancel an export in progress: it ends within its
			// timeout, and the last export follows it.
			export, cancel := context.WithTimeout(context.WithoutCancel(ctx), x.timeout)
			x.exportOnce(export)
			cancel()
		}
	}
}

// exportOnce renders one scrape and sends it. A failure is counted, logged
// at most once a minute and dropped: the next export carries the cumulative
// values again.
func (x *otlpExport) exportOnce(ctx context.Context) {
	if time.Now().Before(x.retryAt) {
		return
	}
	x.stats.exports.Add(1)
	result, err := x.send(ctx)
	if result.RetryAfter > 0 {
		x.retryAt = time.Now().Add(result.RetryAfter)
	}
	if err != nil {
		x.stats.failed.Add(1)
		if !x.failing || time.Since(x.lastLog) >= otlpLogEvery {
			slog.Warn("OTLP metrics export failed", "error", err, "retry_after", result.RetryAfter.String())
			x.lastLog = time.Now()
		}
		x.failing = true
		return
	}
	x.stats.lastSuccess.Store(time.Now().Unix())
	if x.failing {
		slog.Info("OTLP metrics export recovered")
		x.failing = false
	}
	if result.Rejected > 0 {
		x.stats.rejected.Add(uint64(result.Rejected))
		if time.Since(x.lastLog) >= otlpLogEvery {
			message := result.Message
			if len(message) > 256 {
				message = message[:256]
			}
			slog.Warn("OTLP receiver rejected data points", "rejected", result.Rejected, "message", message)
			x.lastLog = time.Now()
		}
	}
}

func (x *otlpExport) send(ctx context.Context) (telemetry.ExportResult, error) {
	text, err := x.render(ctx)
	if err != nil {
		return telemetry.ExportResult{}, err
	}
	message, _, err := telemetry.EncodeMetrics(nil, text, otlpFamily, x.resource, processStart, time.Now())
	if err != nil {
		return telemetry.ExportResult{}, err
	}
	return x.exporter.Export(ctx, message)
}
