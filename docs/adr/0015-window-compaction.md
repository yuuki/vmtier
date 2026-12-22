# ADR 0015: Window compaction

## Status

Accepted and implemented for the service backends (#45). It bumps the catalog
schemas to SQLite 4 and PostgreSQL 5 while keeping pack and index format v1
unchanged. Compaction is opt-in through `service.compaction_*` or one-shot
`vmtier compact`.

## Context

Each published window occupies at least two objects (an index and one or more
data packs) whose bounds equal the base archive `window` (typically 1 hour).
Over long query ranges—such as 90 days (2,160 hourly windows per stream)—an
uncached query must issue at least 2,160 index GETs and 2,160 range GETs per
stream (4,320+ S3 requests per query). Against an S3-compatible object store
with a per-bucket request rate limit (for example 500 req/s), even a handful of
concurrent long-range queries saturate the shared S3 budget or hit the catalog
plan window limit.

A controlled measurement over 90 days of hourly windows (2,160 windows compacted
into 90 × 24h spans, `TestCompactionMeasurement90Days`) showed:

- Planned windows per query: 2,160 → 90 (24× fewer)
- Object GETs per cold-cache query: 4,320 → 180 (24× fewer)
- Downloaded bytes per query: 4,064,061 → 180,764 (22.5× less)
- Cold-cache query latency (`CacheBytes = 0`): 731.1 ms → 33.2 ms (22.0× faster)
- Stored archive bytes: 4,301,745 → 231,700 (18.6× smaller)

Replacing published windows introduces hazards that append-only publication did
not have:

- In-flight queries holding pre-compaction plans still read the superseded
  packs while compaction commits.
- Multi-window spans can straddle the start of a query range (`start_ms < selStart < end_ms`),
  and Cold retention must only retire a compacted span once its entire interval
  is older than the retention boundary.
- Re-encoding VictoriaMetrics portable blocks through `float64` loses 1 ULP on
  some decimal representations because `decimal.FromFloat(decimal.ToFloat(v, s))`
  is not idempotent.
- Older releases assume every window has length `window_ms` and select/retire
  by `start_ms` alone.

## Decision

- **Pack and index format v1 are unchanged.** `pack.Index` already records
  arbitrary `Start < End` bounds and `cold.Reader` verifies `idx.Start == entry.Start && idx.End == entry.End`.
  Existing v1 packs and fixtures remain readable without rewriting or relabeling.
- **Catalog schemas bump to SQLite 4 and PostgreSQL 5** (explicit
  `catalog-upgrade` required). Older releases refuse the bumped schema instead
  of missing straddling spans or retiring compacted spans early.
  - Both backends add `CREATE INDEX windows_end ON windows (end_ms, start_ms, tenant, source_id)`.
  - `Select` locates the single possible straddling span with one backward
    index seek (`start_ms <= selStart ORDER BY start_ms DESC LIMIT 1`) followed
    by the bounded range scan `start_ms >= lower AND start_ms <= upper AND end_ms > selStart ORDER BY start_ms LIMIT ?`,
    inside one snapshot transaction (`REPEATABLE READ` on PostgreSQL, single
    read transaction on SQLite), preserving O(log N + K) index-only planning
    with no temporary B-tree.
  - `RetireWindows` selects spans by `WHERE end_ms <= before ORDER BY end_ms, start_ms, tenant, source_id LIMIT ?`
    where `before = RetentionBoundary(now, cold_retention, window)`. Because a
    span is retired only when its exclusive `end_ms` is at or before the
    retention boundary, `coverage.start_ms <= RetentionBoundary` always holds
    and the timing proof in `spec/lean/VmtierTiming.lean` holds unchanged.
  - `retired_windows` counts retired base windows `(end_ms - start_ms) / window_ms`
    so `base_windows + retired_windows <= generation` remains invariant across
    compaction, backup/restore, and SQLite-to-PostgreSQL import.
- **Lossless portable block re-encoding.** `internal/pack/compact.go` extracts
  native VictoriaMetrics `(int64, int16)` decimal pairs (`DecimalSample`)
  directly from decoded source blocks instead of converting through `float64`,
  deduplicates with VictoriaMetrics' 1 ms interval, and calibrates chunks onto
  a shared scale in O(N) time before `storage.Block.Init` + `MarshalPortable`.
  Each encoded chunk is round-trip verified through `decodePortable`; if scale
  calibration or `MaxBlockBytes` would lose precision or overflow, the encoder
  splits the chunk so single-sample encoding is always lossless.
- **Durability contract and independent verification.** For each aligned target
  span `[lo, hi)` of at least two committed windows:
  1. Read and merge source packs within bounded limits (`MaxInputBytes`,
     `MaxSamples`, `SpanTimeout`) over the shared S3 budget. Empty spans
     collapse with zero object I/O.
  2. Record every new attempt object key in `pending_objects` before its PUT.
  3. PUT each pack/index with `Content-MD5`, read back and compare raw bytes.
  4. Independently decode the read-back compacted packs through `pack.ParseIndex`
     and `pack.LoadBlock` + `UnmarshalData` + 1 ms deduplication, and require
     exact series, timestamp, and bit-pattern value parity against the merged
     source samples.
  5. Commit in one atomic `CompactWindows` catalog transaction.
- **Atomic replacement, fencing, and deferred deletion.** `CompactWindows` takes
  the catalog state lock, verifies the PostgreSQL archiver lease and fencing
  token inside the transaction, checks that the source windows are still
  contiguous across `[Start, End)` with exact `ExpectedDigests` (rejecting
  stale plans if retention or another compactor modified the span, while
  treating an identical digest replay as idempotent), consumes the new pending
  keys, replaces the source `windows`/`packs` rows with one span row, updates
  `coverage` stream totals, increments `generation`, and inserts all superseded
  pack keys into `pending_objects` as `retired`.
  - Superseded objects are never deleted inside `CompactWindows`; garbage
    collection claims and deletes them only after `max(orphan_gc_min_age, MinRetiredObjectAge)`
    (at least 10 minutes), far above the gateway's 30-second request cap.
  - On PostgreSQL, superseded keys are inserted with `postgresUnsettledMS` and
    settled in a separate transaction after commit per
    [ADR 0014](0014-retired-keys-age-from-commit.md), so `REPEATABLE READ`
    readers that selected a pre-compaction plan before the commit still finish
    before GC can delete any superseded object.
- **Failure isolation (#141).** The failure of one candidate span must not stop
  the compaction of the others, however often it repeats, and must stay visible.
  - A pass goes on after a failed candidate, and after a failed half of a span
    that the sample limit divided. It returns the joined errors, so it counts in
    `vmtier_compaction_failed_passes_total`. A failed candidate counts against
    `MaxSpans`. A timeout also ends the rest of a divided span, so a pass has at
    most `MaxSpans` attempts that time out, `SpanTimeout` each. The halves that
    succeed have their own `SpanTimeout`, as before.
  - The search for candidates isolates streams in the same way. When the
    selection of one stream fails, for example because its catalog rows are
    damaged, the pass keeps what it found before, searches the other streams and
    returns the error at the end. The search reads up to 512 base windows of a
    stream at once. The part of the stream from the read that holds the damage
    on waits until the catalog is repaired, also the healthy spans in that read.
  - A pass stops at once when its context ends or the archiver lease is lost:
    no further work can commit, so it also drops the candidates that it found.
  - A catalog that is not available as a whole ends the pass at its first call,
    which reads the catalog status. If the catalog fails later, a selection
    error does not tell whether one stream or the whole catalog is affected.
    The pass then asks for the other streams instead of guessing, because a
    wrong guess would block the healthy ones again. That costs one failed
    selection per stream, and one more for the stream where the search starts.
    Nothing is written for them, and the pass reports the first eight errors
    and the number of the others.
  - Archiving waits for a compaction pass. The search therefore ends when the
    streams that failed took `SpanTimeout` in all, and the next pass starts
    behind the last of them, so slow failures cannot hide the streams behind
    them.
  - Each pass starts behind the last candidate that the previous one tried and
    wraps around. Every candidate gets its turn in each round, so `MaxSpans` or
    more failing spans cannot hide the ones behind them, and a failed span is
    tried again without a record of failures that could grow or exclude it for
    good. The position is kept in memory only: a restart, a new archiver lease
    and each `vmtier compact` run start from the first candidate.
  - A failed pass never causes an immediate next pass, also when more spans are
    left: the next one waits for `service.compaction_interval`.
- **Configuration and operational controls.**
  - Scheduled compaction inside `vmtier serve` is opt-in via
    `service.compaction_interval`, `service.compaction_window` (whole multiple
    >= 2 of `window`, up to 720h), and `service.compaction_min_age`. Enabling
    scheduled compaction requires `service.orphan_gc_interval` with
    `service.orphan_gc_min_age >= 10m` so superseded objects are reclaimed. On
    PostgreSQL, compaction runs inside the archiver leadership loop so only the
    lease holder compacts.
  - One-shot `vmtier compact -config FILE [-window DURATION] [-min-age DURATION] [-max-spans N]`
    runs a bounded pass offline on SQLite (under directory flock) or online on
    PostgreSQL (acquiring and renewing the archiver lease).
- **Formal verification.** `spec/VmtierPublication.tla` models `StartCompact`
  and `CompactCommit` racing publication, lease expiry/handoff, lost replies,
  Cold retention, and garbage collection. `specs/coldread.qnt` models
  concurrent gateway readers holding pre-compaction plans against compaction,
  late commits, post-commit settling, and garbage collection.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Keep schema versions unchanged (SQLite 3 / PG 4) | Older binaries select windows assuming fixed `window_ms` width and retire by `start_ms`; they would silently miss straddling spans or delete live compacted spans early |
| New pack format v2 with cross-window super-index | Unnecessary format complexity; v1 `pack.Index` already supports arbitrary `[Start, End)` spans and v1 readers stay compatible |
| Re-encode blocks from `float64` samples | `decimal.FromFloat(decimal.ToFloat(v, s))` drifts by 1 ULP on some values; carrying native `(int64, int16)` decimal pairs avoids precision loss |
| Delete superseded objects immediately after `CompactWindows` | Breaks in-flight queries holding pre-compaction plans and violates the rule against object I/O inside or coupled to catalog commits |
| Compact without a PostgreSQL lease | Competing replicas would duplicate S3 reads/writes and waste request budget; sharing the archiver lease serializes compaction with publication |

## Consequences

- Published windows are no longer strictly fixed-width, though every span
  remains an aligned whole multiple of `window_ms`, contiguous across each
  stream's `[start_ms, end_ms)`, and immutable once committed except for
  compaction replacement or Cold retention retirement.
- Superseded source objects remain billed in object storage for
  `max(orphan_gc_min_age, 10m)` plus up to one GC interval after compaction
  commits, trading brief duplicate storage for zero-downtime concurrent reads.
- A catalog backup older than a compaction references the superseded objects and
  loses the compacted range once they are deleted
  ([ADR 0038](0038-backups-and-superseded-objects.md)).
- Cold retention retires a compacted span only once its entire span `[s, e)`
  passes `RetentionBoundary`, so compacted data can remain retained up to
  `compaction_window` longer than uncompacted hourly windows (e.g., up to 24h
  longer for daily spans).
- Upgrading an existing catalog to SQLite 4 / PostgreSQL 5 requires running
  `vmtier catalog-upgrade` once; downgraded binaries will refuse the upgraded
  catalog with an explicit schema-version error.
