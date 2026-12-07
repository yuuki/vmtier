# Externally enforced bounded-lateness deployment

Published Cold windows in vmtier are immutable and never re-exported. The
[time contract](design.md#data-and-time-contract) therefore requires `H > L`
and an external ingestion boundary ensuring every accepted sample with timestamp
`t` is served by every Hot source no later than `t + L` on the archiver host's
clock ([ADR 0010](adr/0010-lateness-until-searchable.md)).

Setting `"lateness_enforced": true` in a vmtier configuration file **does not
activate enforcement**. It is an operator assertion checked at startup and
initialization (`internal/config/config.go`). vmtier is a read gateway and
archiver; it cannot intercept direct writes to `vminsert` or `vmstorage`, nor
prevent a deletion through `vmselect` from modifying Hot before Cold rejects
the RPC.

This guide documents one concrete, operator-owned deployment configuration
under [`examples/ingress/`](../examples/ingress/README.md) that enforces `L`
before samples reach Hot and blocks unsupported bypass and mutation paths,
without embedding an ingestion or authentication framework inside `vmtier`.
See [bounded-lateness validation](bounded-lateness-validation.md) for the
executed stock-VM qualification evidence and scope.

## Deployment boundary

```mermaid
flowchart LR
  Producers[Producers / vmagent / Prometheus] -->|POST /insert/tenant/prometheus/api/v1/write| Gate[examples/ingress/lateness-gate]
  Gate -->|Validated compressed bytes, private network| Insert[Private stock vminsert]
  Insert --> Hot[Private stock vmstorage: Hot]
  Clients[Query clients] -->|Read-only Prometheus APIs| Proxy[HAProxy: examples/ingress/haproxy.cfg]
  Proxy -->|Private network| Select[Private stock vmselect: Hot+Cold]
  Select --> Hot
  Select --> Service[vmtier serve]
  Export[Private Hot-only stock vmselect] --> Hot
  Service --> Export
```

The boundary has three operator-owned pieces around unmodified stock
VictoriaMetrics:

1. **Bounded-lateness ingestion gate (`examples/ingress/lateness-gate`):** a
   stateless, zero-retry HTTP reverse proxy placed in front of a private
   `vminsert`. It parses incoming Prometheus `remote_write` batches with stock
   VictoriaMetrics' own decoders (`lib/encoding/snappy`, `lib/encoding`, and
   `lib/prompb`), evaluates every sample timestamp against the current clock
   after parsing and immediately before forwarding, rejects any batch with a
   sample older than `max_ingress_age` using `HTTP 409 Conflict`, and forwards
   validated compressed bytes verbatim to `vminsert`.
2. **Hardened private Hot cluster (`vminsert` and `vmstorage`):** bind
   `vminsert` and `vmstorage` to private addresses unreachable from producers
   (enforce via host firewall or Kubernetes `NetworkPolicy`). Keep
   `vmstorage`'s `-enableIngestionAPI=false` (default), set
   `-enableMultitenancyViaHeaders=false` on `vminsert`, and leave all non-HTTP
   protocol listeners (`-graphiteListenAddr`, `-influxListenAddr`,
   `-opentsdbListenAddr`, `-opentsdbHTTPListenAddr`,
   `-clusternativeListenAddr`) disabled.
3. **Read-only query boundary (`examples/ingress/haproxy.cfg` + hardened
   `vmselect`):** place HAProxy in front of the private combined Hot+Cold
   `vmselect`, allowlisting only read-only Prometheus query and metadata paths
   for configured tenants and denying `/delete/*`,
   `/select/*/graphite/tags/delSeries`, `/admin/*`, and `/internal/*` with
   `403 Forbidden`. As defense in depth, run the combined `vmselect` with
   `-deleteAuthKey=<unshared-secret>` and `-enableMultitenancyViaHeaders=false`
   so even an unproxied delete attempt fails with `401 Unauthorized` without
   modifying Hot.

## Timing budget, buffering, retries, and clocks

Stock VictoriaMetrics does not expose a sample in `/api/v1/export` immediately
when `vminsert` returns `HTTP 204`; `vminsert` delivers batches to `vmstorage`
and `vmstorage` flushes its in-memory buffers first (measured at 2–11 seconds
on an idle node in [ADR 0010](adr/0010-lateness-until-searchable.md), and
longer under load). Size `lateness-gate`'s `-max-ingress-age` strictly below
vmtier's `lateness` (`L`):

```text
max_ingress_age + forward_timeout + hot_searchable_delay + clock_skew_bound <= L < H
```

- **No gate buffering or retries:** `lateness-gate` holds no queue and never
  retries. Forwarding uses a single synchronous request bounded by
  `-forward-timeout` (default `5s`, required to be strictly less than
  `max_ingress_age`). Upstream failures return `502`/`503`/`504`.
- **Upstream collector queues and retries:** `vmagent` and Prometheus may
  buffer samples locally during a Hot outage and retry later. When a queued
  block is replayed through `lateness-gate`, its timestamps are re-evaluated
  against the **current** clock. Any block that aged past `max_ingress_age`
  receives `HTTP 409 Conflict`. Both stock `vmagent` (`app/vmagent/remotewrite/client.go`)
  and Prometheus `remote_write` drop `409 Conflict` permanently rather than
  retrying forever (unlike `5xx` or unmapped `4xx` codes, and without triggering
  `vmagent`'s `400`/`415` zstd-to-snappy downgrade retry).
- **Clock synchronization:** Synchronize the `lateness-gate` host and the
  `vmtier serve` archiver host with NTP/chrony, preferring slewing over
  stepping, and include the maximum expected offset in `clock_skew_bound`.
  Keep `H - L` at minutes or hours as additional margin for transient Hot flush
  delays or skew spikes.
- **Exact boundary semantics:** With admission clock `now` (taken after
  reading, decompressing, and unmarshaling the request, immediately before
  forwarding) and `cutoff = now - max_ingress_age`, samples with `t >= cutoff`
  (and `t <= now + max_future_skew` when enabled) are allowed; any sample with
  `t <= 0` or `t < cutoff` rejects the entire batch with `409 Conflict`.

## Supported write paths and blocked vectors

Only **one** ingestion path is supported through this boundary:

- `POST /insert/<tenant>/prometheus/api/v1/write`
  - `<tenant>` must match a configured tenant in the gate's allowlist
    (canonical `<account>:<project>` or `<account>`, normalized to
    `<account>:0`).
  - Exactly one `Content-Encoding` header of `snappy` (Prometheus remote_write
    v1) or `zstd` (VictoriaMetrics remote_write) is required.
  - Compressed and decompressed sizes are capped (`-max-request-bytes`,
    default 32 MiB matching stock `vminsert`).
  - Query parameters and `AccountID`/`ProjectID` headers are rejected.
  - Because validated compressed bytes are forwarded untouched, stale NaN bit
    patterns (`0x7ff0000000000002`), NaN, ±Inf, duplicate timestamps, empty
    labels, and label ordering remain identical to direct `vminsert` ingestion.

All other write, backfill, bypass, and mutation vectors are blocked:

- **Direct writes:** blocked by private binds and operator network controls
  around `vminsert` and `vmstorage`, `-enableIngestionAPI=false` on
  `vmstorage`, and disabled TCP/UDP listeners on `vminsert`.
- **Imports and backfill:** `/insert/*/prometheus/api/v1/import`,
  `/import/prometheus`, `/import/csv`, and `/import/native` return `403 Forbidden`
  at `lateness-gate`.
- **Other write protocols:** `/influx/*`, `/opentelemetry/*`, `/datadog/*`,
  `/newrelic/*`, `/zabbixconnector/*`, and `/prometheus/api/v1/push` return
  `403 Forbidden`.
- **Tenant and path smuggling:** `/insert/multitenant/*`, unconfigured tenants,
  `..`, `//`, percent-encoded separators, query strings (`?extra_label=...`),
  and `AccountID`/`ProjectID` headers are rejected before reaching `vminsert`.
- **Mutation and admin APIs on the query frontend:** `/delete/*`,
  `/select/*/graphite/tags/delSeries`, `/admin/*`, and `/internal/*` return
  `403 Forbidden` at HAProxy, and unauthenticated direct deletes to `vmselect`
  return `401 Unauthorized` via `-deleteAuthKey`.

## Explicit limitations

- **Assertion flag does not enforce anything:** setting `lateness_enforced: true`
  in vmtier's JSON only acknowledges that you deployed and verified an external
  boundary such as this one. Leaving it `false` refuses startup/initialization.
- **Whole-batch atomic rejection:** `lateness-gate` does not rewrite protobuf
  batches to strip late samples. A batch mixing one fresh sample and one late
  sample is rejected as a whole (`409 Conflict`).
- **Single ingestion protocol:** deployments that require Influx, Graphite,
  OpenTSDB, OTLP, or `/import*` must build an equivalent parser/enforcer or
  convert to Prometheus `remote_write` before the gate; they cannot bypass it.
- **No backfill or deletion:** historical backfill and series deletion remain
  unsupported; see [operations](operations.md#late-writes-backfill-and-deletion).
- **Network isolation, TLS, and client auth are external:** this example
  enforces HTTP routing and sample-age checks, not TLS termination, per-tenant
  authentication, or L3/L4 firewalling of private VM ports.
- **Unbounded Hot flush stalls or backward clock jumps:** if Hot takes longer
  than `L - max_ingress_age - forward_timeout` plus `H - L` to make an admitted
  write searchable, or the ingress clock steps backward beyond the skew budget,
  an admitted sample can still miss a published window without an error.
- **Example scope:** `examples/ingress/lateness-gate` is an operator-owned
  deployment example outside the `vmtier` binary, not a supported generic
  ingestion or authentication framework inside `vmtier`.
