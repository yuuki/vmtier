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

- Window width `w = 20s`, Hot retention `R = 240h`, safety margin `s = 10s`.
- `lateness-gate`: `max_ingress_age = 24s`, `forward_timeout = 3s` (zero
  retries), `max_future_skew = 5m`.
- `vmtier serve`: `lateness (L) = 32s` (leaving `5s` inside `L` for Hot's
  accept-to-searchable flush delay and clock skew), `archive_age (H) = 36s`
  (`H - L = 4s`).

The fixture covers two tenants (`1:2` and `7:9`), 16+ series per tenant at
one-second intervals across three 20-second windows (Window 0 and Window 1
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
3. **Late-but-permitted write:** a dedicated `late_but_permitted` sample
   targeting Window 0 is written **after** Window 0 ends while still within
   `max_ingress_age`, admitted through `lateness-gate`, archived into Cold, and
   verified identical in raw Cold export and differential queries.
4. **Late and boundary rejections:** samples beyond `max_ingress_age` (including
   a tight 250 ms margin beyond cutoff), an atomic mixed batch containing one
   fresh sample and one late sample, a zero timestamp, a far-future timestamp,
   and a late write targeting already-published Window 0 are all rejected with
   `HTTP 409 Conflict` without forwarding a single request to `vminsert`.
   Separate Go unit tests in
   [`examples/ingress/lateness-gate/gate_test.go`](../examples/ingress/lateness-gate/gate_test.go)
   verify the exact 1 ms boundary (`cutoff` allowed vs `cutoff - 1 ms` rejected)
   with a deterministic clock.
5. **Imports, backfill, protocol, and direct-bypass prevention:** `/import`,
   `/import/prometheus`, `/import/csv`, `/import/native`, `/influx/write`,
   `/opentelemetry/v1/metrics`, `/insert/multitenant/prometheus/api/v1/write`,
   unconfigured tenant `999:999`, path traversal (`..`), query parameter
   smuggling (`?extra_label=...`), `AccountID`/`ProjectID` headers, unsupported
   `Content-Encoding: gzip` (`415`), and zstd-as-snappy smuggling (`400`) all
   fail before reaching `vminsert`. Direct `vmstorage` ingestion is disabled
   (`-enableIngestionAPI=false`), and `vminsert` rejects header-only
   multitenancy (`-enableMultitenancyViaHeaders=false`).
6. **Queued retry expiry:** with `vminsert` paused (`503`), a fresh sentinel
   batch receives `503` (zero gate retries). After waiting until the queued
   sample ages past `max_ingress_age` and restoring `vminsert`, replaying the
   exact batch is rejected with `HTTP 409 Conflict` (zero hits on `vminsert`),
   while subsequent fresh writes resume succeeding with `204 No Content`.
7. **Natural Hot searchability and archival under `H > L`:** without calling
   `/internal/force_flush` before archival, `vmtier serve` archives Window 0 and
   Window 1 for both tenants (`generation = 4`, `4` windows, `4` packs, `1,012`
   logical archived samples) once each window ages past `H`.
8. **Mutation API blocking:** HAProxy blocks `/delete/*`,
   `/select/*/graphite/tags/delSeries`, `/admin/*`, `/internal/*`, unconfigured
   tenants, and path-traversal attempts with `403 Forbidden`. Direct
   unauthenticated `delete_series` against `vmselect` returns `401 Unauthorized`
   via `-deleteAuthKey`. Hot data remains unmodified.
9. **Hot absence and exact differential parity:** Hot is reconstructed with only
   `[boundary, end]` samples and verified empty over `[start, boundary)`.
   Through HAProxy, 25 expressions × 2 tenants × 3 periods (Cold, Boundary,
   Hot) × 2 APIs (instant and range) = **300 exact comparisons** and 8 metadata
   checks (`labels`, `label/cold_label/values`, `label/__name__/values`,
   `series`) match the full-history reference VM with zero tolerance, and zero
   rejected `bypass_*` sentinel series exist in Hot or Cold.

## Measurements and provenance

Both final runs executed sequentially on `devbox` (`Ubuntu 24.04.5 LTS`, Linux
`6.18.65`, `x86_64`, 2 logical CPUs, Go `1.27.4`, Python `3.12.16`,
`GOMAXPROCS=2` for every child process) on 2026-12-07:

- One replica: `13:53:55` to `13:55:02` UTC
  ([`docs/results/bounded-lateness/local.json`](results/bounded-lateness/local.json))
- Two replicas: `13:55:03` to `13:56:22` UTC
  ([`docs/results/bounded-lateness/replicated.json`](results/bounded-lateness/replicated.json))

| Observation | One replica | Two replicas |
| --- | ---: | ---: |
| Exact query comparisons / metadata comparisons | 300 / 8 | 300 / 8 |
| Catalog generation / archived windows / packs | 4 / 4 / 4 | 4 / 4 / 4 |
| Logical archived samples (`vmtier_archive_samples_total`) | 1,012 | 1,012 |
| Samples checked by `lateness-gate` | 1,817 | 1,817 |
| Requests allowed / rejected (`too_old`, `too_new`, `path`, `tenant`, `query`, `headers`, `encoding`, `decode`) | 10 / 20 (6, 1, 7, 2, 1, 1, 1, 1) | 10 / 20 (6, 1, 7, 2, 1, 1, 1, 1) |
| Upstream `503` outage pass-through (`upstream_status`) | 1 | 1 |
| Cold range query median / p95 (through HAProxy) | 3.45 ms / 7.05 ms | 3.10 ms / 5.13 ms |
| Boundary range query median / p95 (through HAProxy) | 3.03 ms / 6.07 ms | 3.09 ms / 6.40 ms |
| Hot range query median / p95 (through HAProxy) | 3.06 ms / 7.04 ms | 3.01 ms / 5.20 ms |

Recorded SHA-256 provenance shared by both runs:

- `vmtier` binary: `6374059f92143033059a7f22f64f883c4529c76cbb3e04aa6c8f3f02815df4c7`
- `lateness-gate` binary: `bc330f4d39152a870fc4f0aff289103b6a7d1b113d13182c67910be50d9ea88c`
- Go source tree (`cmd/`, `internal/`, `go.mod`, `go.sum`): `c0cefc38a7c4bdb9f225df02d1c0bd4199612e3bf2591a67676660d54f169153`
- `scripts/e2e_ingress.py`: `48c901cc994159f1c193f315cbb5dc6a2a910ad26e900f790ed682b2e9df4cdb`
- `examples/ingress/haproxy.cfg`: `1adc03a1381cf3f7e9489c327e9c05915c49348bb6520c137167c2f8a93192ef`
- `examples/ingress/lateness-gate/gate.go`: `5b3aae227f87a09e245d12fe350dd513440457d39ec082e5ba3d9668202978f2`
- `examples/ingress/lateness-gate/main.go`: `f26c4215ea260dc00a881288d093f6b6e956620119e33b5a49f76a035e67613e`

`make check` (`golangci-lint`, `go mod tidy -diff`, `actionlint`, `zizmor`,
`go test -race ./...`, and `unittest` over `scripts/test_*.py`) passed on the
same tree, including all focused unit tests in
`examples/ingress/lateness-gate`.

## Scope and limitations

- All traffic stayed on loopback inside one host; no real L3/L4 firewall,
  Kubernetes `NetworkPolicy`, TLS termination, client authentication, or real
  S3 bucket was exercised.
- Hot absence after archival was proved by reconstructing Hot with recent-only
  samples, not by waiting for natural 30-day VictoriaMetrics retention expiry
  (#16).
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
