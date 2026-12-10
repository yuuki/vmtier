# Bounded-lateness ingestion and query boundary example

`lateness_enforced: true` in a vmtier configuration is an **operator assertion**.
Setting that boolean does not activate any ingress filter, network firewall, or
query restriction inside vmtier. Because published Cold windows are immutable,
any sample that becomes searchable in Hot after its window is exported can be
omitted from Cold once Hot retention expires.

This directory provides one concrete, operator-owned deployment boundary around
unmodified stock VictoriaMetrics (`vminsert`, `vmstorage`, `vmselect`) and
`vmtier serve`:

- [`lateness-gate/`](lateness-gate/) — a stateless, zero-retry HTTP ingress gate
  placed in front of a private `vminsert`. It accepts only Prometheus
  `remote_write` for configured tenants, decodes every batch with stock
  VictoriaMetrics' own unmarshaler (`lib/prompb`), rejects any batch containing
  a sample older than `max_ingress_age` with `HTTP 409 Conflict`, caps
  in-flight concurrency (`-max-concurrent-requests`), and forwards validated
  compressed bytes untouched to `vminsert`.
- [`haproxy.cfg`](haproxy.cfg) — an HTTP boundary in front of the combined
  Hot+Cold `vmselect` that allowlists read-only Prometheus query/metadata APIs
  for canonical `<account>:<project>` tenants and blocks deletion and
  administrative mutation APIs before they can modify Hot.
- [`config.json`](config.json) — an editable `vmtier serve` template matching
  the documented timing budget (`lateness_enforced: false` and
  `coverage_start_ms: 0` until you deploy and verify this boundary).

Read [the bounded-lateness deployment guide](../../docs/bounded-lateness.md) for
the full contract and [validation evidence](../../docs/bounded-lateness-validation.md)
for the recorded E2E measurements and limitations.

## Topology

```mermaid
flowchart LR
  Producers[Metric producers / vmagent / Prometheus] -->|POST /insert/tenant/prometheus/api/v1/write| Gate[Operator lateness-gate]
  Gate -->|Validated bytes only, private network| Insert[Private stock vminsert]
  Insert --> Hot[Private stock vmstorage: Hot + -maxBackfillAge]
  Readers[Query clients] -->|Read-only Prometheus APIs| QueryProxy[Operator HAProxy]
  QueryProxy -->|Private network| QuerySelect[Private stock vmselect: Hot+Cold]
  QuerySelect --> Hot
  QuerySelect --> Service[vmtier serve]
  Export[Private Hot-only stock vmselect] --> Hot
  Service --> Export
```

## Timing budget (`H > L`)

Per [ADR 0010](../../docs/adr/0010-lateness-until-searchable.md), vmtier's
configured `lateness` (`L`) bounds the total delay from a sample's timestamp `t`
until every Hot source returns it in `/api/v1/export`, measured on the archiver
host's clock. Set both `lateness-gate`'s `-max-ingress-age` and `vmstorage`'s
`-maxBackfillAge` strictly below `L`:

```text
max_ingress_age + forward_timeout <= vmstorage_max_backfill_age
vmstorage_max_backfill_age + hot_searchable_delay + clock_skew_bound <= L < H
```

- `max_ingress_age`: cutoff enforced by `lateness-gate` against its own clock
  immediately after decoding and immediately before forwarding (`t >= now - max_ingress_age`).
- `forward_timeout`: synchronous HTTP timeout from `lateness-gate` to `vminsert`
  (zero retries inside the gate).
- `vmstorage_max_backfill_age`: storage-layer cutoff (`-maxBackfillAge` on
  `vmstorage`). Stock `vminsert` buffers accepted rows in memory (`sn.br`),
  retries delivery to `vmstorage` indefinitely (~200 ms interval) without
  re-checking timestamps, and ignores HTTP cancellation if `sn.br` is full
  during a `504` timeout. `-maxBackfillAge` drops stale rows at `vmstorage`
  itself (`vm_rows_ignored_total{reason="small_timestamp"}`) so buffered
  flushes cannot land past `L`. Because `-maxBackfillAge` drops rows silently,
  it complements rather than replaces `lateness-gate`'s atomic `409 Conflict`.
- `hot_searchable_delay`: time from `vmstorage` accepting rows until it flushes
  in-memory buffers and serves them from `/api/v1/export` (2–11 seconds on an
  idle node with default `-inmemoryDataFlushInterval=5s` in ADR 0010; longer
  under load).
- `clock_skew_bound`: maximum clock offset across `lateness-gate`, `vmstorage`,
  and `vmtier serve` hosts (keep synchronized via NTP/chrony, slewing rather
  than stepping).
- `H - L`: extra margin for delays that `L` leaves out; keep it at minutes or
  hours.

With the template values in [`config.json`](config.json) (`archive_age = 720h`,
`lateness = 48h`, `hot_retention = 888h`, `safety_margin = 24h`, `window = 6h`),
an operator can configure `lateness-gate` with `-max-ingress-age=47h -forward-timeout=5s`
and `vmstorage` with `-maxBackfillAge=47h10m`, leaving 50 minutes inside `L`
for Hot flush visibility and clock skew, plus 672 hours of `H - L` margin.

## Supported write path and bypass prevention

| Path or vector | Enforcement in this deployment |
| --- | --- |
| Allowed writes | `POST /insert/<tenant>/prometheus/api/v1/write` with a single `Content-Encoding: snappy` or `Content-Encoding: zstd` header, configured tenants only, no query parameters, no `AccountID`/`ProjectID` headers, and every sample within `[now - max_ingress_age, now + max_future_skew]`. Validated compressed bytes are forwarded untouched, preserving stale NaN bit patterns (`0x7ff0000000000002`), NaN, ±Inf, duplicates, and label ordering. |
| Late samples and mixed batches | Any sample with `t <= 0` or `t < now - max_ingress_age` rejects the **entire** batch with `HTTP 409 Conflict` before forwarding. Both `vmagent` and Prometheus `remote_write` drop `409 Conflict` permanently instead of retrying forever. Keep `-max-request-bytes >= vmagent -remoteWrite.maxBlockSize` because `vmagent` retries `413 Request Entity Too Large` indefinitely. |
| Direct writes and `vminsert` buffering | Bind `vminsert` and `vmstorage` to private/loopback interfaces reachable only from `lateness-gate` and internal VM peers (enforce with host firewalls or Kubernetes `NetworkPolicy`). Keep `vmstorage` `-enableIngestionAPI=false` (default), set `-maxBackfillAge` on `vmstorage`, and disable all non-HTTP listeners on `vminsert` (`-graphiteListenAddr=""`, `-influxListenAddr=""`, `-opentsdbListenAddr=""`, `-opentsdbHTTPListenAddr=""`, `-clusternativeListenAddr=""`). |
| Imports, backfill, and other protocols | `lateness-gate` rejects every path other than `/insert/<tenant>/prometheus/api/v1/write` with `403 Forbidden`, blocking `/import`, `/import/prometheus`, `/import/csv`, `/import/native`, `/influx/*`, `/opentelemetry/*`, `/datadog/*`, `/newrelic/*`, `/zabbixconnector/*`, `/insert/multitenant/*`, unconfigured tenants, and path-traversal / double-slash / encoded-separator tricks. Run `vminsert` with `-enableMultitenancyViaHeaders=false`. |
| Queued retries (`vmagent`, Prometheus) | Upstream collectors may buffer locally during an outage. `lateness-gate` holds no queue and never retries; if `vminsert` fails or times out, it returns `502`/`503`/`504`. When the upstream collector later replays a queued block, `lateness-gate` re-evaluates its sample timestamps against the **current** clock and rejects expired blocks with `409 Conflict`, which `vmagent` drops cleanly. |
| Unsupported mutation APIs | Put [`haproxy.cfg`](haproxy.cfg) in front of the combined Hot+Cold `vmselect` (private bind). HAProxy allows only read-only Prometheus query/metadata endpoints for configured canonical tenants (remove `export` from `read_path` if raw exports are not needed) and denies `/delete/*`, `/select/*/graphite/tags/delSeries`, `/admin/*`, `/internal/*`, `/metrics`, and `/flags` with `403 Forbidden`. As defense in depth, run `vmselect` with `-enableMultitenancyViaHeaders=false` and unshared `-deleteAuthKey`, `-metricNamesStatsResetAuthKey`, `-search.resetCacheAuthKey`, `-pprofAuthKey`, and `-flagsAuthKey` flags. |

## Build and run

Build `lateness-gate` from the repository root after `make bootstrap`:

```sh
make ingress-gate
```

Hardened stock VictoriaMetrics flags (private addresses; adjust shards,
replication, and generated auth keys for your cluster):

```sh
# Hot vmstorage (private addresses; -enableIngestionAPI defaults to false)
vmstorage \
  -httpListenAddr=127.0.0.1:8484 \
  -vminsertAddr=127.0.0.1:8400 \
  -vmselectAddr=127.0.0.1:8401 \
  -storageDataPath=/var/lib/vmstorage \
  -retentionPeriod=37d \
  -maxBackfillAge=47h10m \
  -dedup.minScrapeInterval=1ms \
  -forceFlushAuthKey="replace-with-unshared-random-secret" \
  -forceMergeAuthKey="replace-with-unshared-random-secret" \
  -logNewSeriesAuthKey="replace-with-unshared-random-secret" \
  -snapshotAuthKey="replace-with-unshared-random-secret"

# Private vminsert (reachable only from lateness-gate; no TCP/UDP protocol listeners)
vminsert \
  -httpListenAddr=127.0.0.1:8480 \
  -storageNode=127.0.0.1:8400 \
  -enableMultitenancyViaHeaders=false

# Operator bounded-lateness ingress gate (front -listen with TLS + client auth at your edge;
# bind -metrics-listen privately so /health and /metrics are not exposed to producers)
.bin/lateness-gate \
  -listen=0.0.0.0:8488 \
  -metrics-listen=127.0.0.1:8487 \
  -upstream=http://127.0.0.1:8480 \
  -tenants=1:2,7:9 \
  -max-ingress-age=47h \
  -forward-timeout=5s \
  -max-future-skew=5m \
  -max-concurrent-requests=64

# Private combined Hot+Cold vmselect (reachable only from HAProxy)
vmselect \
  -httpListenAddr=127.0.0.1:8483 \
  -storageNode=127.0.0.1:8401,127.0.0.1:8489 \
  -replicationFactor=1 -globalReplicationFactor=1 \
  -search.skipSlowReplicas=false -search.denyPartialResponse=true \
  -search.disableCache -dedup.minScrapeInterval=1ms \
  -enableMultitenancyViaHeaders=false \
  -deleteAuthKey="replace-with-unshared-random-secret" \
  -metricNamesStatsResetAuthKey="replace-with-unshared-random-secret" \
  -search.resetCacheAuthKey="replace-with-unshared-random-secret" \
  -pprofAuthKey="replace-with-unshared-random-secret" \
  -flagsAuthKey="replace-with-unshared-random-secret"

# Operator HAProxy query boundary (blocks /delete/*, delSeries, /admin/*, /internal/*)
haproxy -f examples/ingress/haproxy.cfg
```

Only after this boundary is active and verified, copy [`config.json`](config.json),
set your bucket, coverage origin, and `"lateness_enforced": true`, run
[capacity preflight](../../docs/preflight.md), initialize the catalog, and start
`vmtier serve`.

## Monitoring `lateness-gate`

When `-metrics-listen` is set, `/health` and `/metrics` are served exclusively
on that private listener (omitting `-metrics-listen` serves them on `-listen`).
Exported Prometheus metrics:

- `vmtier_ingress_gate_max_ingress_age_seconds`, `vmtier_ingress_gate_forward_timeout_seconds`
- `vmtier_ingress_gate_max_concurrent_requests`, `vmtier_ingress_gate_inflight_requests`
- `vmtier_ingress_gate_samples_checked_total`, `vmtier_ingress_gate_rejected_late_samples_total`
- `vmtier_ingress_gate_requests_total{outcome,reason}` (`allowed`, `rejected`, `client_canceled`, `upstream_error`)

## Qualification

Run the Go unit tests (including exact millisecond boundary checks, concurrency
limits, body read errors, and queued-retry expiry) and the disposable stock-VM
end-to-end suite (requires `haproxy` and `make bootstrap build ingress-gate stock`):

```sh
make bootstrap build ingress-gate stock
go test -race -mod=vendor ./examples/ingress/lateness-gate
python3 scripts/e2e_ingress.py --replicas 1 --workdir .cache/ingress-local
python3 scripts/e2e_ingress.py --replicas 2 --workdir .cache/ingress-replicated
```

## Explicit limitations

- **Atomic batch rejection:** one late sample rejects the entire `WriteRequest`
  batch (`409 Conflict`). Producers must not bundle fresh and historical samples
  in the same request.
- **One supported write protocol:** only Prometheus `remote_write` (`snappy` or
  `zstd`) at `/insert/<tenant>/prometheus/api/v1/write` is supported. Influx,
  Graphite, OpenTSDB, OTLP, Datadog, and bulk `/import*` paths are blocked.
- **No automatic backfill or deletion:** this boundary rejects late writes.
  An administrator who bypasses it on purpose adds the samples to Cold with
  the [manual backfill](../../docs/operations.md#manual-backfill) while Hot
  still holds the window; older history and series deletion remain
  unsupported; see [operations](../../docs/operations.md#late-writes-backfill-and-deletion).
- **Network isolation, TLS, and authentication:** this example enforces HTTP
  path/tenant/timestamp boundaries and concurrency caps; you must separately
  enforce network isolation around `vminsert`/`vmstorage`/`vmselect`, TLS
  termination, and client authentication/authorization per tenant.
- **Clock and flush assumptions:** stepping clocks backward or letting Hot flush
  latency exceed `L - vmstorage_max_backfill_age` (and `H - L`) can still cause
  a sample to miss an exported window.
- **Not a generic vmtier framework:** `lateness-gate` is an operator-owned
  reference deployment outside the `vmtier` binary, not an authentication or
  multi-protocol ingestion framework inside `vmtier`.
