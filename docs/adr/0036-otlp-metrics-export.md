# ADR 0036: OTLP export of the service metrics

## Status

Accepted.

## Context

`vmtier serve` writes its own metrics only on `/metrics`, in the Prometheus
text format ([ADR 0032](0032-metrics-help-and-type.md)). An OpenTelemetry
Collector must scrape that endpoint with its Prometheus receiver. Some
deployments have no scraper near vmtier, or their network allows only outbound
connections: they want vmtier to push its metrics to a collector over OTLP.

The repository avoids heavy dependencies. The official OpenTelemetry Go SDK
(`go.opentelemetry.io/otel/sdk/metric` with the OTLP exporters) adds more than
ten modules, and its gRPC exporter adds `google.golang.org/grpc` and
`google.golang.org/protobuf`. The SDK also has its own instruments and
aggregation, so vmtier would keep a second copy of each metric next to the
sample lines of `/metrics`, and the two copies could drift.

## Decision

- **Transport.** vmtier exports with OTLP/HTTP and binary protobuf
  (`Content-Type: application/x-protobuf`, `POST` to the configured URL), which
  every OTLP receiver accepts. gRPC is not supported: it needs the gRPC module,
  and a collector receives both transports. JSON encoding is not offered.
- **No SDK.** A minimal exporter in `internal/telemetry` writes the
  `ExportMetricsServiceRequest` message with `github.com/VictoriaMetrics/easyproto`.
  The release binary already links this module through VictoriaMetrics, so
  the linked module set and `release/licenses.json` do not change; it moves
  from an indirect to a direct requirement in `go.mod`, and
  `THIRD_PARTY_NOTICES.md` lists it with the direct dependencies. The exporter uses only
  the standard library otherwise (`net/http`, `crypto/tls`, `compress/gzip`).
- **One source.** An export renders the same sample lines as a `/metrics`
  scrape, with the same writers, and maps them with the same registry
  (`metricFamilies`). The export takes the turn of the scrapes, so it reads the
  catalog like one scrape and never in parallel with one. A metric therefore
  cannot exist on one path and not on the other.
- **Mapping.**
  - The metric name is the Prometheus name, unchanged (`vmtier_archive_passes_total`),
    so that dashboards and alerts work for both paths, also behind a receiver
    that writes Prometheus names and appends the word of a missing unit. The
    description is the HELP line.
  - `counter` is a monotonic Sum and `histogram` is a Histogram with explicit
    bounds, both with cumulative temporality and the process start as the start
    time: a restart is a reset, as it is for Prometheus. `gauge` is a Gauge.
  - The `_bucket` samples give the explicit bounds (the `le` values without
    `+Inf`) and the bucket counts (the differences of the cumulative counts).
    `_sum` and `_count` give the sum and the count.
  - Labels become string attributes; `le` is not an attribute.
  - Values are doubles (`as_double`), as in the text format.
  - The unit comes from the name: `_seconds` is `s` and `_bytes` is `By`
    (before `_total`); other metrics have no unit. A name in `_ms` has none
    either: with the unit `ms`, such a receiver would rename
    `vmtier_coverage_end_ms` to `vmtier_coverage_end_ms_milliseconds`.
  - All data points of one export have the same time, the time of the render.
- **Resource.** `service.name` (default `vmtier`), `service.version` (the build
  version that `vmtier_build_info` reports), `service.instance.id` (a random
  UUID for each process start) and `vmtier.catalog.id`. The configuration can
  add attributes and replace `service.name` and `service.instance.id`, but not
  `service.version` or `vmtier.catalog.id`. The instrumentation scope is
  `vmtier` with the build version.
- **Configuration.** The optional top-level object `otlp_metrics` enables the
  export; without it nothing is exported and no connection is made. Its keys:
  - `endpoint`: required, an `http` or `https` URL. An empty path or `/`
    becomes `/v1/metrics`; another path is used as it is. User information,
    a query and a fragment are refused, because they are usual places for a
    credential. A secret in the path is not detected, and the log of a failed
    export shows the URL. An `http` endpoint receives the headers in clear text.
  - `interval`: default `60s`, from `1s` to `24h`.
  - `timeout`: default `10s` or the interval if shorter, from `100ms` to the
    interval. It bounds the whole export: the wait for the scrape turn, the
    render, the connection and the answer. The wait and the render may use
    half of it, so that a catalog that does not answer still leaves time to
    send the metrics that report it (`vmtier_ready 0`).
  - `compression`: `gzip` (default) or `none`.
  - `headers_env`: a map from an HTTP header name to the name of an
    environment variable that holds its value, for example
    `{"Authorization": "VMTIER_OTLP_AUTHORIZATION"}`. Values are read at startup;
    an unset or empty variable, or a value with a control character, stops
    startup with the variable name, never the value. Headers that the exporter
    or `net/http` sets, `User-Agent` included, are refused. There is no key for literal header values: secrets stay out of the
    configuration file, as with `catalog.dsn_env`.
  - `ca_file`, `cert_file`, `key_file`: PEM files for an `https` endpoint: a
    CA bundle that replaces the system roots, and a client certificate and key
    (both or neither) for mutual TLS. TLS 1.2 is the minimum. The files are
    read at startup.
  - `resource_attributes`: string attributes added to the resource.
  The standard `OTEL_EXPORTER_OTLP_*` environment variables are not read: the
  configuration file is the only place that turns the export on.
- **Failure behaviour.** One goroutine exports at the interval; it never runs
  two exports at once. An export that fails (no scrape turn in time, a
  connection error, a status other than 2xx, an HTML page as the answer, the
  rejection of every data point, a panic, or the timeout) is dropped and not
  retried. The exporter recovers a panic, because outside an HTTP handler it
  would end the process. Nothing is queued, so memory holds at most one rendered request.
  Cumulative temporality makes a dropped export lose only resolution: the next
  export carries the totals. A `429` or `503` answer with a `Retry-After` in
  seconds delays the next export, for at most one hour. The exporter follows no
  redirect and ignores `HTTP_PROXY`/`HTTPS_PROXY`, like the source requests. It
  reads at most 64 KiB of an answer. It logs at most one warning a
  minute, and the recovery after a logged failure. It uses HTTP/1.1 also over
  TLS: a request that times out then closes its connection, while an HTTP/2
  connection that went silent would stay in use and fail the later exports.
  With one request at a time, HTTP/2 has no advantage here. Queries, archive passes, compaction and garbage
  collection do not wait for the exporter; it shares only the scrape turn,
  which a scrape holds for at most five seconds.
- **Partial success.** When the answer reports rejected data points, vmtier
  counts them. It logs the message of the receiver, also when the receiver
  rejected nothing.
- **Shutdown.** A signal cancels an export in progress, which does not count as
  failed, and no other periodic export starts. After the archive worker and
  both listeners have stopped, and before the catalog closes, the exporter sends
  one last export, bounded by the timeout and by 5 seconds. The export
  therefore adds at most 5 seconds to a shutdown, for every `interval` and
  `timeout`, and these seconds do not keep a listener open. A `Retry-After` delay that has not ended skips the last export.
- **Own metrics.** `vmtier_otlp_enabled`, `vmtier_otlp_exports_total`,
  `vmtier_otlp_failed_exports_total`, `vmtier_otlp_rejected_data_points_total`
  and `vmtier_otlp_last_success_timestamp_seconds` show the export on both
  paths.

## Consequences

- An operator can push to a collector without a scraper. `/metrics` stays as it
  is, and both paths can be used together.
- An export reads the catalog like a scrape, once per interval for each
  process. With PostgreSQL every exporting replica reads the shared database.
- The OTLP field numbers are written by hand. The tests decode each request
  with a separate decoder (`internal/telemetry/otlptest`), and that decoder must
  read a fixture that the generated types of `go.opentelemetry.io/proto/otlp`
  v1.7.1 encoded (`internal/telemetry/testdata/official-request.binpb`) to the
  same result as the encoder's request. The module is not a dependency: the
  fixture was generated once outside the repository.
- Exemplars, exponential histograms, delta temporality, OTLP logs and traces,
  gRPC and JSON are not supported. Adding one is a new decision.
- New configuration keys and metrics are compatibility contracts: they can be
  added to, not renamed.
