# ADR 0021: Lossless normalization of archived windows

## Status

Accepted and implemented (#84). New windows are archived in the normalized
form by default. Pack and index format v1 and both catalog schemas are
unchanged. The top-level configuration key `archive_normalization` selects
`"lossless"` (default) or `"off"`, which keeps the exported blocks unchanged as
before this decision.

## Context

The archiver stored the native blocks of a window exactly as the Hot source
exported them. A stored window therefore held more rows than a query of that
window can return:

- A VictoriaMetrics block is not cut at a window boundary. A block with one
  row inside the window is exported whole, and the same block is exported
  again for each other window that it touches.
- `/export/native` returns the blocks of every storage node without
  deduplication. With a replication factor of two, each sample is exported
  twice.

The Cold reader charges 32 bytes of query work for each row of a selected
block, before it clips the block to the window, because it must read, verify
and decode the whole block. The extra rows therefore consume the per-query
work allowance, object bytes, cache space and decode time.

The [workload qualification](../workload-validation.md) recorded 4,805,280
rows in a dense one-hour pack of a tenant with 1.2 million samples, and the
first broad query at the target of 10,000 series for each tenant exceeded the
128 MiB allowance. A new run of the same fixture at the current pin
(`v1.156.0-cluster`) reproduces both results in the exported form: about 4.05
stored rows for each of 24,026,400 samples, and the same refusal. See
[the measured results](#measured-results).

## Decision

### The normalized form

For one tenant, source and window `[start, end)`, the normalized form stores,
for each series, exactly the samples that the pinned deduplication returns for
the exported rows of that series inside the window:

- Every row with a timestamp before `start` or at or after `end` is dropped.
  The Cold reader never returned such a row: it clips each block to the
  coverage of its window.
- One row remains for each timestamp. The row is chosen by the pinned
  `storage.DeduplicateSamples` with the 1 ms interval of the catalog contract;
  the archiver calls that function and does not reimplement it.
- The rows of a series are stored in ascending order in blocks of at most
  `max_block_rows` rows (8,192 by default) that do not overlap. With the default a
  series never has more blocks than it has exported blocks with a row inside the
  window. A lower limit divides these blocks after that check, and keeps their
  scale: it adds at most one block for each full block of that size
  ([ADR 0039](0039-archive-streams-with-millions-of-series.md), item 7). Series are stored in the order
  of their canonical labels. Each series keeps the native metric name bytes
  that the source exported, because their tag order is the wire identity of
  the series.
- A record that has no row inside the window contributes nothing, as in the
  exported form.

The blocks are ordinary portable blocks of format v1. The index records the
same fields as before; `rows`, `min_timestamp` and `max_timestamp` of a block
now describe rows that a query can return.

### Duplicate and conflicting rows

At the pinned revision the 1 ms deduplication keeps, for rows with the same
timestamp:

1. the greatest value that is not a stale marker, or
2. a stale marker, when every row of that timestamp is a stale marker.

Both infinities take part in the comparison as numbers. Rows that are 1 ms
apart are different samples and all remain.

This choice is the maximum under a total preorder in which a stale marker is
below every number. A maximum does not depend on the order or on the grouping
of its operands. Therefore, for any other set of rows `B`:

```
dedup(dedup(A) ∪ B) = dedup(A ∪ B)
```

The one exception is the sign of a zero. A negative value below the `float64`
range, such as `-1e-310`, decodes to `-0`, which compares equal to `+0`. When
the greatest values of one timestamp are zeros of both signs, the function
keeps the last of them in the order of its input. Stock VictoriaMetrics
therefore returns either sign for such a timestamp, depending on the order in
which vmselect receives the blocks, with or without a Cold tier. The
normalized form stores the zero that the function returns for the order of the
export; value matching is bit-exact, so no other sample changes its bits.

Stock vmselect merges the blocks of all storage nodes for a series, sorts the
rows by timestamp, and applies the same function with
`-dedup.minScrapeInterval=1ms`, which the catalog contract requires. With `A`
the exported rows of a window and `B` every other row that the query receives
(Hot rows, rows of another Cold source, rows of another pack), the query
result is the same whether Cold serves `A` or `dedup(A)`. This includes Hot
rows that overlap archived rows, with equal, greater, smaller or stale values.

This holds for every request that vmselect answers from merged and
deduplicated rows: `query`, `query_range`, `/api/v1/export` in its default
mode, and the metadata APIs. Requests that return blocks as the storage nodes
hold them (`/api/v1/export/native`, and `/api/v1/export` and
`/api/v1/export/csv` with `reduce_mem_usage=1`) return the stored rows. For a
normalized window they return each sample once; for the exported form, as for
Hot, they return every replica copy.

The argument holds only for the 1 ms interval. A larger interval selects one
row for a whole time bucket and is not independent of grouping; the catalog
contract already fixes `DedupMS = 1`.

### Exact values

A sample is carried as the native pair `(int64 value, int16 scale)` of its
source row and never converted through `float64`, as in window compaction
(ADR 0015). Rows of different scales are brought onto one scale only when that
is exact; otherwise the encoder splits the block. Every encoded block is
decoded again with the pinned portable decoder and compared bit for bit with
its samples before it enters a pack.

A decimal pair that decodes to a NaN other than the stale marker has no exact
representation, and the exported form rejects it as before. The normalizer
does not judge such a pair itself, because the batch decoder of the pinned VM
serves one case that the single-value decoder does not: a block of zeros with
a scale above the `float64` range. It leaves the window to the exported form.

### Windows that are not normalized

After a window is read completely, the builder normalizes every series and
places every block in a dry run before it emits the first pack. It returns
`pack.ErrNotNormalizable`, and has emitted nothing, when:

- a series would need more normalized blocks than it has exported blocks with
  a row inside the window, before a lower `max_block_rows` divides them. Two exported blocks whose scales have no common
  exact scale, with timestamps that alternate, would otherwise become one
  block for each sample: more index bytes and more query work than the
  exported form;
- a sample has no lossless encoding within the block limit, or decodes to an
  ordinary NaN;
- the normalized blocks need more than the native input limit, or do not fit
  the pack bounds (a clipped block can need more bytes than the exported block
  that it comes from);
- any other step of the normalization fails after the complete read.

The archiver then exports the window again and archives its exported blocks
unchanged. The exported form counts the whole export, so a window whose export
exceeds those limits fails at this point, without a second export and without an
upload. Nothing was uploaded for the normalized form, so the window leaves
no unreferenced object. Each such attempt is counted in
`vmtier_archive_normalization_fallbacks_total` and logged as a warning. Both
exports run inside the same attempt deadline (`service.archive_timeout`).
Coverage of the stream is not blocked by a window that only the normalized
form cannot hold, as long as the exported form can hold it, and a published normalized series never has more rows,
nor with the default `max_block_rows` more blocks, than its exported form.

Every other failure fails the attempt as before: a truncated export, an input,
read or sample limit, an invalid series name, an upload error, or a difference
from the oracle.

### Verification and publication are unchanged

- The independent verifier decodes the packs that are about to be uploaded,
  not the exported stream. It compares their deduplicated samples with the raw
  JSON matrix of the source and with `count_over_time` and
  `stale_samples_over_time`. A normalization defect is therefore detected by
  the same independent oracle that detects a damaged export.
- In addition, the number of rows in the normalized packs must equal the
  number of samples that the source confirmed. A row outside the window or a
  second row of one timestamp fails the attempt.
- Each object key is recorded in the ledger before its PUT, each object is
  read back and compared, and one catalog transaction publishes the window. No
  object I/O runs inside a transaction.
- A normalized window is staged only after the native export has ended and
  the whole window is known to fit, because a native export does not group the
  blocks of a series. The exported form can stage a pack before the export
  ends. In both forms nothing is visible before the catalog transaction.
- A window that falls back has staged nothing for the normalized form. If a
  failure nevertheless occurs after a normalized pack was staged, its objects
  are unreferenced objects of a failed attempt: recorded in the ledger, never
  published, and deleted only by garbage collection. In the publication model
  `spec/VmtierPublication.tla` this is the existing `Abandon` step followed by
  `StartAttempt` with a fresh key, so the model does not change. The timing
  contract and the read path do not change either.

### Resource accounting

- The bounds of a normalized window apply to what the archiver retains, not to
  what it reads ([ADR 0039](0039-archive-streams-with-millions-of-series.md),
  item 1; before that, both limits applied to the whole export). A block that
  reaches outside the window is clipped and encoded again when it arrives. The
  limit of five million samples counts the deduplicated samples of the window,
  and the rows of any one series inside the window before deduplication. The
  128 MiB native input limit counts the clipped blocks and the names of their
  series. The stream has separate limits of 4 GiB and 500 million rows, and the
  attempt deadline.
- The exported form, also as the fallback, keeps the earlier limits on the whole
  export: it stores complete blocks. A window above them that cannot be
  normalized fails.
- The smallest possible size of the raw verification response is computed from
  the deduplicated samples before the first pack is emitted. When that size
  exceeds the 128 MiB limit, nothing is uploaded. A response that is only slightly
  larger than its computed size can still exceed the limit; the verification then
  refuses the window after its uploads.
- Every series needs a normalized block of at least 192 accounted bytes. As soon
  as the number of series shows that the blocks cannot fit the input limit (about
  699,000 series), the normalizer drops what it retained and only counts the rest.
- The normalizer retains the clipped blocks until the export ends, at most the
  native input limit. It then replaces the
  exported blocks of one series at a time by its normalized blocks, which it
  retains until they are placed, at most the native input limit as well. While
  a series is deduplicated it needs 40 bytes for each of its rows inside the
  window. One series that holds five million rows inside the window, the
  default limit, therefore needs about 190 MiB for a short
  time; the exported form does not have this cost.
  `vmtier_archive_normalizer_bytes` and `vmtier_archive_normalizer_peak_bytes`
  report the estimate. It does not include the scratch memory of one block
  that is encoded and verified.
- The verifier holds the samples of the packs that it checked: the
  deduplicated samples in the normalized form, and every physical row inside
  the window in the exported form.
- The Cold reader is unchanged. It charges 32 bytes for each row of a selected
  block. For a normalized window that is the number of samples in the block.
- `vmtier_archive_source_samples_total` counts the exported rows of committed
  windows and `vmtier_archive_stored_samples_total` the rows in their packs.
  Their ratio is the amplification that normalization removed.

### Compatibility

- **Pack and index format v1 are unchanged.** A normalized block is a valid
  portable block and a normalized index is a valid v1 index. No existing pack
  is rewritten or relabeled, and no fixture is regenerated.
- **Catalog schemas are unchanged** (SQLite 5, PostgreSQL 6). The catalog does
  not record the form of a window: a reader does not need it.
- A catalog can hold windows of both forms. Old windows stay in the exported
  form and stay readable.
- A release without this change that has the same VictoriaMetrics pin reads
  normalized windows, because they are ordinary v1 packs. Such a downgrade
  needs no migration. A release with another pin rejects every pack of this
  pin, in either form; that is the existing pin rule, not a property of
  normalization.
- `archive_normalization` is not part of the immutable catalog contract. It
  can change at any restart and applies to windows archived afterwards.
- [Window compaction](0015-window-compaction.md) already clips, deduplicates
  and re-encodes its source windows with the same functions, which now live in
  one place (`pack.DeduplicateDecimalSamples`). Compacting windows of the
  exported form produces the normalized form. Compaction is the migration path
  for old windows; there is no in-place rewrite. Compaction now also splits a
  series at the longest run that one scale can hold, where it halved a chunk
  repeatedly before; its output has the same samples in fewer blocks.

## Measured results

The historical fixtures of the workload qualification were run again at the
current pin in both forms, with one binary and unchanged budgets (128 MiB for
one query, 256 MiB shared, 16 MiB cache). The complete numbers, the method and
the remaining limits are in the
[normalization report](../normalization-validation.md). The stock-VM
differential harness `scripts/e2e_normalization.py` compares both forms with a
full-history stock cluster.

## Alternatives

- **Charge query work after clipping.** The reader would still fetch, verify
  and decode the extra rows; the charge reflects real work.
- **A new pack format with logical row counts.** Format v1 already describes
  a normalized block exactly, so a new version would add a migration without
  a benefit.
- **Deduplicate in the gateway.** This repeats the work for every query and
  does not reduce object bytes or read work.
- **Normalize while the export streams.** A native export interleaves the
  blocks of all series and storage nodes; a series is complete only when the
  export ends.
- **Downsampling.** It changes query results and is outside the scope.

## Consequences

- A window is stored with one row for each sample. Query work, index size and
  decode work fall in proportion to the removed rows.
- The archiver does more work for each window: it decodes each exported block
  twice, clips and encodes the blocks that reach outside the window, deduplicates, encodes, verifies each new block, and places the blocks
  twice. A window is uploaded only after its export has ended.
- Data bytes do not fall in proportion to rows. The pinned codec stores an
  encoded column without compression when it is shorter than 128 bytes, so
  many small blocks can need more bytes than few large ones.
- A normalized window keeps the row that the pinned deduplication chose when
  the window was archived. If a later VictoriaMetrics release changes the
  choice among rows of one timestamp, windows of the exported form follow the
  new choice at query time and windows normalized earlier do not. The
  [upgrade procedure](../compatibility.md#codec-and-upgrades) therefore
  compares the function before the pin moves.
- Operators can return to the exported form with
  `"archive_normalization": "off"` at any restart, without a migration, if their
  windows fit the limits of the exported form.

## Upgrade and rollback

- **Upgrade.** No catalog upgrade and no configuration change is needed.
  After the restart, new windows are normalized; published windows are not
  touched. Watch `vmtier_archive_normalization_fallbacks_total` and the
  resident memory of the archiver during the first passes.
- **Return to the exported form.** Set `"archive_normalization": "off"` and
  restart. Windows that were already normalized stay normalized and readable. New
  windows must fit the limits of the exported form, which count the whole export;
  otherwise coverage stops. Run `vmtier preflight` with that setting first. The
  same holds for a downgrade.
- **Downgrade.** A release without this change rejects the unknown key
  `archive_normalization`, and one without ADR 0039 item 7 rejects `max_block_rows`, so remove
  the keys first. With the same
  VictoriaMetrics pin it reads normalized windows without a migration and
  archives new windows in the exported form.
- **Existing windows.** They keep the exported form. Opt-in
  [window compaction](0015-window-compaction.md) rewrites the spans that it
  compacts into the normalized form; nothing else rewrites a published window.
