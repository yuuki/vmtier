# Window compaction validation

This report records the measurements, differential tests, PostgreSQL
integration checks, fuzzing, and formal verification supporting
[ADR 0015](adr/0015-window-compaction.md) (#45).

## 90-day long-range workload measurement

Uncompacted 1-hour windows require at least one index GET and one range GET per
window on a cold cache. Over a 90-day range (2,160 hourly windows per stream),
a single cold-cache query issues at least 4,320 GETs per stream, which saturates
an S3-compatible object store with a 500 req/s rate limit under modest
concurrency.

Reproducible measurement (`VMTIER_MEASURE_COMPACTION_90D=1 go test -v -mod=vendor -run TestCompactionMeasurement90Days ./internal/archive`):

- Fixture (exact parameters in `TestCompactionMeasurement90Days`): 1 stream
  (`1:0` / `hot`), 90 days (2,160 hourly windows), 5 series per window
  (`node_cpu_seconds_total{host="node-00"..="node-04"}`), 2 samples per hour
  per series (at `+60s` and `+30m`), cold cache (`CacheBytes = 0`), local
  object store, full 90-day narrow single-series query (`host="node-00"` via
  `cold.Reader.Search`), exact sample-by-sample parity check before and after
  compaction into 90 × 24-hour spans.

| Metric | Before compaction (1h windows) | After compaction (24h spans) | Reduction |
| --- | --- | --- | --- |
| Planned windows per query | 2,160 | 90 | 24.0× |
| Index GET requests | 2,160 | 90 | 24.0× |
| Range GET requests | 2,160 | 90 | 24.0× |
| Total object GETs per query | 4,320 | 180 | 24.0× |
| Bytes downloaded per query | 4,064,061 B (3.88 MiB) | 180,764 B (176.5 KiB) | 22.5× |
| Cold-cache query latency | 731.1 ms | 33.2 ms | 22.0× |
| Committed archive bytes | 4,301,745 B (4.10 MiB) | 231,700 B (226.3 KiB) | 18.6× |

At 500 req/s, a 4,320-GET query consumes 8.64 seconds of aggregate bucket
request budget by itself; after 24h compaction, 180 GETs consume 0.36 seconds
of budget (24× more headroom).

## Stock VictoriaMetrics differential verification

`scripts/e2e_serve.py` runs unmodified stock VictoriaMetrics `v1.156.0-cluster`
(`vmstorage`, `vminsert`, `vmselect`) against `vmtier serve` and `vmtier compact`:

- Archives 3 hourly windows per tenant across 2 tenants (`1:2`, `7:9`), including
  irregular gaps, counter resets, stale markers, `NaN`, `+Inf`, `-Inf`,
  duplicate/conflicting timestamps, millisecond boundaries, and absent labels.
- Runs 360 exact instant and range comparisons plus 8 metadata endpoints
  (`labels`, `label/cold_label/values`, `label/__name__/values`, `series`)
  against the reference VictoriaMetrics cluster before compaction.
- Runs `vmtier compact -window 2h -min-age 0s`, confirms:
  - 6 hourly windows → 4 spans (one 2h compacted span + one 1h span per tenant),
    exercising mixed span widths and straddling-span queries.
  - Under `--pack-max-blocks 4`, 24 packs → 16 packs; all 32 superseded data
    and index keys are recorded in `pending_objects` with `state = 'retired'`
    and remain present in storage prior to GC.
  - Physically deletes all superseded source objects from the store, runs
    `vmtier verify`, restarts `vmtier serve`, and re-runs all 360 exact instant
    and range comparisons plus all 8 metadata endpoints with zero tolerance:
    100% exact match.

## Formal verification

- **TLA+ (`spec/VmtierPublication.tla`):**
  - `VmtierPublication_Compact.cfg`: pass (two competing archivers, lease
    fencing, lost replies, Cold retention, compaction).
  - `VmtierPublication_CompactReplay.cfg`: pass (lost replies, idempotent
    replay, Cold retention, GC, compaction).
  - `VmtierPublication_CompactNoFencing.cfg`: expected violation
    `MonotoneFencing` caught (stale leader commits after successor even when
    compaction removes earlier rows from `windows`).
  - `VmtierPublication_CompactUnrecorded.cfg`: expected violation
    `StoredObjectsAccounted` caught (omitting superseded keys from the retired
    ledger leaks objects permanently).
- **Quint (`specs/coldread.qnt`):**
  - `coldread_compact_impl` (`Safety`, `PlanObjectsReadable`): pass,
    exhaustively checked via TLC with zero violations; non-trivial reachability
    witnesses `NeverCompactedRead` and `NeverSuccessAfterCompaction` (guarded on
    `lastStep == "success"`) both reached.
  - `coldread_compact_record_before_commit` (`PlanObjectsReadable`): expected
    violation caught (aging superseded keys before commit breaks pre-compaction
    readers on stalled commits, validating ADR 0014 post-commit settling for
    compaction).

## PostgreSQL integration, unit tests, and fuzzing

- `make test-integration` against PostgreSQL 16 (`cmd/vmtier` and
  `internal/catalog` under `-race` and `goleak`): verifies schema 5 creation,
  upgrades from released schema 2, 3, and 4 DDL fixtures, archiver lease
  fencing on `CompactWindows`, post-commit settling of superseded compaction
  keys (`TestPostgresCompactSettlesSupersededKeysAfterCommit` checking
  `postgresUnsettledMS` before and after settling), and `ImportSQLiteToPostgres`
  migration of compacted multi-window spans.
- `FuzzCompactBlockRoundTrip` (`internal/pack/compact_test.go`): exercises
  lossless native `(int64, int16)` VictoriaMetrics decimal re-encoding on
  3-sample tuples across extreme scale jumps, `StaleNaN` (mapping any NaN input
  to `StaleNaN`), `±Inf`, and scale-mismatch splitting; caught a 1 ULP drift in
  `float64` round-tripping (`3.3333333333332996e-13`) during development and
  subsequently passed 100k+ executions with zero failures.
- `TestCompactBlockLargeChunkAndAlternatingScales` (`internal/pack/compact_test.go`):
  exercises multi-chunk splitting past `maxCompactedBlockRows` (8,192 rows) and
  O(N) two-pass lossless scale calibration across alternating scales and special
  values.
- `TestCompactorDoesNotLoopOnMultiPackSpans` and
  `TestCompactorSubdividesAndSkipsOnSampleLimit` (`internal/archive/compact_test.go`):
  verify multi-pack spans do not trigger re-compaction loops and dense spans
  exceeding `MaxSamples` subdivide or skip without starving other streams.

## Scope and limitations

- Measurements were collected on a single local development VM using a local
  object store (and local Moto/proxy in S3 E2E runs); they do not certify
  real-provider S3 latency, quotas, or billing.
- Real-cluster 90-day cardinality (tens of thousands of series per window) will
  rotate multiple packs per compacted 24h span within the 64 MiB pack / 10,000
  series / 100,000 blocks v1 bounds, so the GET reduction factor equals the
  ratio of source packs to compacted packs (typically 8×–24× depending on series
  churn and pack fullness).
