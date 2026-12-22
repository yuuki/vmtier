# ADR 0023: Manual backfill of published windows

## Status

Accepted and implemented for the service backends. It reuses the replacement
transaction and the object ledger of [window compaction](0015-window-compaction.md)
and needs no catalog schema change and no pack or index format change.

## Context

A published window was never exported again. A sample that an administrator
wrote to Hot after its window was published (a late import, a repaired
collector, a replayed queue) was served from Hot only, and was lost when Hot
retention removed it. The only remedy was to rebuild the whole archive under a
new prefix.

Replacing a published window with a new export raises questions that
compaction did not:

- A new export alone can hold less than Cold: a series may have been deleted
  from Hot, or Hot may have been restored from an older state.
- The source can hold another value for a timestamp that Cold already stores.
  The pinned deduplicator would then keep the greater value, which silently
  changes or ignores a stored sample.
- A window may already be part of a compacted span.
- The export is trusted only with the archiver's checks against the source,
  and those need a source that still holds the whole window.

## Decision

- `vmtier backfill -config FILE -start MS -end MS [-tenant T] [-source S] [-dry-run]`
  is a manual, one-shot command. Nothing in `serve` runs it, and the lateness
  contract is unchanged: ingress must still enforce `L`. The command is for
  the exceptional write that an administrator made on purpose.
- **Add-only.** For each stored window of the range, the command exports the
  window from the configured source, merges the export with the samples that
  Cold stores, and replaces the window with packs that hold the union.
  - A stored sample is never removed: a sample that the source no longer
    holds stays in Cold.
  - A stored sample is never changed: a window for which the source serves
    another value for a stored timestamp of a series fails with both values in the
    error, and nothing of that window is uploaded or committed. Correction and
    deletion of samples stay unsupported.
  - A window that gains no sample is left as it is, with no upload and no
    catalog write. Repeating a range is therefore safe and cheap.
- **The export has the archiver's guarantees.** Each base window is exported
  and verified with the same code as a first publication (native export,
  raw oracle, count queries, deduplication with the pinned 1 ms semantics).
  The source must still hold the whole window: `validateTime` applies
  unchanged, before the export and again before the commit. Windows older
  than Hot retention are out of scope for this command.
- **Stored bounds stay.** A replacement always covers one whole stored window
  or compacted span and keeps its bounds. A range that cuts a compacted span
  is refused with the span's bounds. A span is exported one base window at a
  time, so each export stays inside the archiver's bounds; the merged span is
  bounded like a compaction input (128 MiB of stored packs, 5,000,000 stored
  and exported rows together).
- **Durability contract.** Every new key is recorded in the ledger before its
  PUT, each object is read back and compared byte by byte, the read-back packs
  are decoded through the read path's decoder and compared with the merged
  samples, and one catalog transaction switches the window. A failed attempt
  leaves only recorded orphans; a retry uses fresh keys.
- **One transaction, shared with compaction.** `BackfillWindow` runs the
  compaction transaction with one source window: the catalog state lock, the
  PostgreSQL lease and fencing token, the expected digest of the stored
  window, the pending keys consumed, the superseded keys recorded as
  `retired` (settled after the commit on PostgreSQL, [ADR 0014](0014-retired-keys-age-from-commit.md)),
  stream totals and the generation. It differs only in what it accepts: exactly
  one stored window with the bounds of the replacement, and no requirement to
  reduce windows or packs. A replay with the same packs is idempotent; a
  window that a compaction, a retirement or another backfill changed in
  between is a conflict. Coverage, stream starts and the other windows do not
  change.
- **Where it runs.** Like `compact`: offline on SQLite, under the directory
  lock, and online on PostgreSQL, under the archiver lease, which the command
  acquires and renews. While a `serve` replica holds the lease the command is
  refused; the gateways keep serving.
- **Readers.** A query that selected the window before the replacement keeps
  reading the superseded objects, which garbage collection deletes no earlier
  than `max(orphan_gc_min_age, 10m)` after the commit, as after a compaction.
  The Cold block cache is keyed by object key and checksum, so it cannot serve
  superseded bytes for the new window.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Replace the window with the new export alone | Loses every stored sample that the source no longer holds; the command would be a deletion path without tombstone semantics |
| Let the deduplicator choose between a stored and an exported value | The greater value wins, so a correction downwards is silently ignored and one upwards silently changes Cold; a refusal with both values is explicit |
| An automatic re-export of recent windows in `serve` | Hides violations of the lateness contract and doubles the export load for every window; a manual command keeps the contract and the cost visible |
| A separate delta object next to the published packs | Needs a new reader path and catalog shape; a replacement keeps format v1 and one pack set per window |
| Split a compacted span back into base windows | Needs a replacement of one row by several and gives compaction the same work again; replacing the whole span keeps the transaction of ADR 0015 |
| Another source URL for windows that Hot no longer holds | Sound with the union, but a second source is outside the catalog's contract fingerprints and needs its own retention check; left for a later change |
| A schema column that marks backfilled windows | Nothing reads it; the generation of the window row and the log line already show the replacement |

## Consequences

- "Published windows are immutable" has a third exception next to compaction
  and Cold retention: an add-only backfill. The window's bounds and every
  stored sample are still immutable.
- A catalog backup older than a backfill references the superseded objects and
  loses the replaced windows once they are deleted
  ([ADR 0036](0036-backups-and-superseded-objects.md)).
- Query results over a backfilled window change, by design: they gain the
  added samples once Hot no longer serves them. Before the backfill the
  frontend already returned those samples from Hot, so the union of Hot and
  Cold does not change at the moment of the replacement. A stock result cache
  that stored an answer before the administrator's write must be
  [reset](../compatibility.md#stock-result-cache).
- A conflict is defined on the values that the source serves after the
  deduplicator of the catalog contract, which keeps the greatest value of the
  rows of one timestamp, as in a first publication. A row that an
  administrator writes at a stored timestamp with a smaller value or a stale
  marker loses there against the stored value. The export then serves the
  stored value, so the command neither fails nor changes anything, and does
  not report the row. Only a greater value or, for a stored stale marker, any
  value is a conflict.
- `archive_timeout` bounds the read of the stored window, the export of each
  base window, and the upload with its commit separately. A compacted span
  needs one export for each base window; only the last step holds pending
  keys, so `orphan_gc_min_age >= archive_timeout` still protects them.
- The comparison of a stored and an exported value is exact. If Hot returns
  another value for an unchanged stored sample (for example after a merge that
  changed the decimal scale of a block and lost digits), the window fails as
  a conflict. This fails safe, and the stock-VM suites have not shown it.
- The command cannot see a sample that Hot accepted but does not serve yet.
  Stock VictoriaMetrics serves a new series to the all-series selector of the
  export and of the oracle some seconds after it answers a query that names
  the series ([ADR 0010](0010-lateness-until-searchable.md)); in the service
  suite the fourth dry run, about four seconds after the flush, was the first
  to see the written samples. The export and the oracle agree during that
  time, so the checks pass with fewer samples. The administrator uses
  `-dry-run` until it reports the written number, and can repeat the range: a
  run that was too early only adds less.
- Superseded objects stay billed until garbage collection deletes them;
  without garbage collection they stay for good.
- `spec/VmtierPublication.tla` gains `StartBackfill`, which commits through
  `CompactCommit`; `specs/coldread.qnt` gains `backfillBegin` for readers of a
  replaced window. `spec/lean` is unchanged: the timing checks are the ones of
  a first publication.
