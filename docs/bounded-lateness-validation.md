# Bounded-lateness deployment validation

The operator-owned bounded-lateness deployment in
[`examples/ingress/`](../examples/ingress/README.md) was qualified on 2026-12-07
against unmodified OSS VictoriaMetrics `v1.156.0-cluster`, commit
`02bcbd7e56a1d341b31dfb74d96d631e8df323f7`, using
[`scripts/e2e_ingress.py`](../scripts/e2e_ingress.py),
[`examples/ingress/lateness-gate`](../examples/ingress/lateness-gate/), and
HAProxy `2.8.30-0ubuntu0.24.04.2` running [`examples/ingress/haproxy.cfg`](../examples/ingress/haproxy.cfg).
This is the scoped qualification evidence for issue #17; see
[bounded-lateness deployment](bounded-lateness.md) for the operational contract
and explicit limitations.

Both sequential final runs passed **600 exact query comparisons in total** (plus
16 exact metadata comparisons and 15 scenario checks per run):

| Fixture | Exact query comparisons | Metadata comparisons | Scenario checks | Result |
| --- | ---: | ---: | ---: | --- |
| One Hot replica ([local.json](results/bounded-lateness/local.json)) | 300 | 8 | 15 | Passed |
| Two Hot replicas ([replicated.json](results/bounded-lateness/replicated.json)) | 300 | 8 | 15 | Passed |

## Timing contract and scenario

The harness enforces a real wall-clock `H > L` contract with no clock override
in `vmtier`, `lateness-gate`, or stock VictoriaMetrics:

- Window width `w = 15s`, Hot retention `R = 240h`, safety margin `s = 10s`.
- `lateness-gate`: `max_ingress_age = 30s`, `forward_timeout = 3s` (zero
  retries), `max_future_skew = 5m`, `max_concurrent_requests = 64`, with
  `/health` and `/metrics` isolated on a separate `-metrics-listen` port.
- Initial Hot `vmstorage`: `-maxBackfillAge=33s` (`max_ingress_age +
  forward_timeout`) as storage-layer defense-in-depth against `vminsert`'s
  in-memory buffer/retry behavior, `-enableIngestionAPI=false`, and
  `-inmemoryDataFlushInterval=1s` (non-default; stock default is `5s`, chosen so
  short 15-second fixture windows flush promptly).
- `vmtier serve`: `lateness (L) = 42s` (leaving `9s` inside `L` above
  `vmstorage -maxBackfillAge` for Hot's accept-to-searchable flush delay and
  clock skew), `archive_age (H) = 48s` (`H - L = 6s`).

The fixture covers two tenants (`1:2` and `7:9`), 16+ series per tenant at
one-second intervals across three 15-second windows (Window 0 and Window 1
archived to Cold; Window 2 retained in Hot), including counter resets,
irregular gaps, stale NaN markers (`0x7ff0000000000002`), NaN, ±Inf, duplicate
timestamps, empty and absent labels, and millisecond boundary samples
(`boundary - 1`, `boundary`, `boundary + 1`). Stock `vmselect` result caching
is disabled and deduplication is `1ms`. The archiver's Hot-only `vmselect` keeps
stock `-search.latencyOffset=30s`; the query frontends (`ref` and `tiered`) use
`-search.latencyOffset=1s` so recent Window 2 samples are evaluated identically.

Each run verifies:

1. **Assertion fail-closed:** `vmtier catalog-init` with
   `lateness_enforced=false` exits non-zero and refuses to initialize a catalog.
2. **Allowed writes within `L`:** Window 0, Window 1, and Window 2 batches are
   admitted through `lateness-gate` using both Prometheus `snappy` and
   VictoriaMetrics `zstd` encodings and mirrored into the reference VM.
3. **Near-edge late-but-permitted write:** a dedicated `late_but_permitted`
   sample targeting Window 0 is written **after** Window 0 ends at age
   `~27.0s` (only `~3.0s` inside `max_ingress_age = 30s`), admitted through
   `lateness-gate`, naturally flushed, archived into Cold, and verified
   identical in raw Cold export and differential queries.
4. **Late and boundary rejections:** samples beyond `max_ingress_age` (including
   a tight 250 ms margin beyond cutoff), an atomic mixed batch containing one
   fresh sample and one late sample, a zero timestamp, a far-future timestamp,
   and a late write targeting already-published Window 0 are all rejected with
   `HTTP 409 Conflict` without forwarding a single request to `vminsert`.
   Separate Go unit tests in
   [`examples/ingress/lateness-gate/gate_test.go`](../examples/ingress/lateness-gate/gate_test.go)
   verify the exact 1 ms boundary (`cutoff` allowed vs `cutoff - 1 ms` rejected),
   concurrency overflow (`503`), body read errors (`400`/`408`), multi-value
   header smuggling, client disconnects, and separate admin listeners with a
   deterministic clock.
5. **Imports, backfill, protocol, direct-bypass, and storage-floor checks:**
   `/import`, `/import/prometheus`, `/import/csv`, `/import/native`,
   `/influx/write`, `/opentelemetry/v1/metrics`,
   `/insert/multitenant/prometheus/api/v1/write`, unconfigured tenant `999:999`,
   path traversal (`..`), query parameter smuggling (`?extra_label=...`),
   `AccountID`/`ProjectID` headers, unsupported `Content-Encoding: gzip`
   (`415`), zstd-as-snappy smuggling (`400`), and `GET /health` / `GET /metrics`
   on the ingestion listener (`405`) all fail before reaching `vminsert`. Direct
   `vmstorage` ingestion on its actual `/insert/1:2/prometheus/api/v1/write` and
   `/insert/1:2/prometheus` paths is rejected (`-enableIngestionAPI=false`),
   `vminsert` rejects header-only multitenancy
   (`-enableMultitenancyViaHeaders=false`), and a stale sample sent directly to
   `vminsert` past `-maxBackfillAge=33s` (simulating a stale `vminsert` buffer
   flush) is dropped by `vmstorage`
   (`vm_rows_ignored_total{reason="small_timestamp"}` increments by the replica
   count and zero rows appear in Hot).
6. **Queued retry expiry (simulated client):** with `vminsert` paused (`503`),
   a fresh sentinel batch receives `503` (zero gate retries). After waiting
   until the queued sample ages past `max_ingress_age` and restoring `vminsert`,
   replaying the exact batch is rejected with `HTTP 409 Conflict` (zero hits on
   `vminsert`), while subsequent fresh writes resume succeeding with
   `204 No Content`.
7. **Natural Hot searchability and archival under `H > L`:** without calling
   `/internal/force_flush` before archival, `vmtier serve` archives Window 0 and
   Window 1 for both tenants (`generation = 4`, `4` windows, `4` packs) once
   each window ages past `H`.
8. **Mutation and admin API blocking:** HAProxy blocks `POST` `/delete/*`,
   `/select/*/graphite/tags/delSeries`, `/admin/*`, `/internal/*`, unconfigured
   tenants, and path-traversal attempts, plus `GET` `/admin/tenants`,
   `/metrics`, `/flags`, unconfigured tenants, `%2F`-encoded paths, and `//`
   paths with `403 Forbidden`. Direct unauthenticated `delete_series` and
   `graphite/tags/delSeries` against `vmselect` both return `401 Unauthorized`
   via `-deleteAuthKey`. Hot data remains unmodified.
9. **Hot absence and exact differential parity:** `vmtier serve` is stopped
   cleanly before Hot is reconstructed with only `[boundary, end]` samples
   (without `-maxBackfillAge` during replay) and verified empty over
   `[start, boundary)`, then restarted so archival cannot race Hot downtime.
   Through HAProxy, 25 expressions × 2 tenants × 3 periods (Cold, Boundary,
   Hot) × 2 APIs (instant and range) = **300 exact comparisons** and 8 metadata
   checks (`labels`, `label/cold_label/values`, `label/__name__/values`,
   `series`) match the full-history reference VM with zero tolerance, and zero
   rejected `bypass_*` sentinel series exist in Hot or Cold.

## Measurements and provenance

Both final runs executed sequentially on `devbox` (`Ubuntu 24.04.5 LTS`, Linux
`6.18.65`, `x86_64`, 2 logical CPUs, Go `1.27.4`, Python `3.12.16`,
`GOMAXPROCS=2` for every child process) on 2026-12-07:

- One replica: `15:54:21` to `15:55:39` UTC
  ([`docs/results/bounded-lateness/local.json`](results/bounded-lateness/local.json))
- Two replicas: `15:55:40` to `15:56:54` UTC
  ([`docs/results/bounded-lateness/replicated.json`](results/bounded-lateness/replicated.json))

| Observation | One replica | Two replicas |
| --- | ---: | ---: |
| Exact query comparisons / metadata comparisons | 300 / 8 | 300 / 8 |
| Catalog generation / archived windows / packs | 4 / 4 / 4 | 4 / 4 / 4 |
| Near-edge `late_but_permitted` age / margin to `30s` cutoff | 27.010 s / 2.990 s | 27.009 s / 2.991 s |
| `vmstorage -maxBackfillAge` stale rows dropped (`reason="small_timestamp"`) | 1 | 2 |
| Samples checked by `lateness-gate` | 1,373 | 1,373 |
| Requests allowed / rejected (`too_old`, `too_new`, `path`, `tenant`, `method`, `query`, `headers`, `encoding`, `decode`) | 10 / 22 (6, 1, 7, 2, 2, 1, 1, 1, 1) | 10 / 22 (6, 1, 7, 2, 2, 1, 1, 1, 1) |
| Upstream `503` outage pass-through (`upstream_status`) | 1 | 1 |
| Cold range query median / p95 (through HAProxy) | 3.22 ms / 5.69 ms | 3.17 ms / 6.11 ms |
| Boundary range query median / p95 (through HAProxy) | 2.89 ms / 4.95 ms | 2.94 ms / 4.69 ms |
| Hot range query median / p95 (through HAProxy) | 2.87 ms / 5.60 ms | 3.05 ms / 4.85 ms |

Recorded SHA-256 provenance shared by both runs:

- `vmtier` binary: `a17209de2a52d2f2f46ac247ff76d462ece855bcf2863729ca4d2327b103c034`
- `lateness-gate` binary: `248e2fc42915402ffd56cea1805a271b9338a7e764583eef529d2cc38de5b662`
- Go source tree (`cmd/`, `internal/`, `go.mod`, `go.sum`): `c0cefc38a7c4bdb9f225df02d1c0bd4199612e3bf2591a67676660d54f169153`
- `scripts/e2e_ingress.py`: `ae77818c6d91f72aade5890c942960c50fb70cbd6340c9f60ab643e017f2fda2`
- `examples/ingress/haproxy.cfg`: `04c2007740c87a7ec03f4d880904f33c48a9798801695b8c824135f828fdcac4`
- `examples/ingress/lateness-gate/gate.go`: `b61b931ec32e77883cc02cf34a237a708391651c92d8107efa1eac4ca495fd20`
- `examples/ingress/lateness-gate/main.go`: `895e0022c1be819ebe99bb20e43701a50d97c94310c7dd15e2c2c6ede7d8eb4d`

`make check` (`golangci-lint`, `go mod tidy -diff`, `actionlint`, `zizmor`,
`go test -race ./...`, and `unittest` over `scripts/test_*.py`) passed on the
same tree, including all focused unit tests in
`examples/ingress/lateness-gate`.

## Scope and limitations

- All traffic stayed on loopback inside one host; no real L3/L4 firewall,
  Kubernetes `NetworkPolicy`, TLS termination, client authentication, or real
  S3 bucket was exercised.
- `vmstorage` ran with `-inmemoryDataFlushInterval=1s` (stock default is `5s`)
  so short 15-second fixture windows flush within the 9-second margin inside
  `L`; production deployments using the default `5s` flush interval or higher
  load must size `L - vmstorage_max_backfill_age` and `H - L` accordingly
  ([ADR 0010](adr/0010-lateness-until-searchable.md)).
- Queued-retry expiry was exercised by a Python client holding and replaying a
  compressed `remote_write` payload against `lateness-gate`, not by running a
  live `vmagent` binary (stock `vmagent`'s permanent drop on `HTTP 409 Conflict`
  was verified in pinned `app/vmagent/remotewrite/client.go`).
- Hot absence after archival was proved by reconstructing Hot with recent-only
  samples (without `-maxBackfillAge` during replay), not by waiting for natural
  30-day VictoriaMetrics retention expiry (#16).
- Query latency observations are from a small loopback fixture with result
  caching disabled, not production throughput or latency SLOs.
- Setting `lateness_enforced=true` in vmtier's JSON remains an operator
  assertion; operators must independently deploy and verify network isolation
  and this ingress/query boundary.

## Reproduction

```sh
make bootstrap build ingress-gate stock
go test -race -mod=vendor ./examples/ingress/lateness-gate
python3 scripts/e2e_ingress.py --replicas 1 --workdir .cache/ingress-local
python3 scripts/e2e_ingress.py --replicas 2 --workdir .cache/ingress-replicated
```
