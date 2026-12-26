# Bounded multi-pack archive windows

Both SQLite and PostgreSQL service backends use the same pack-rotation pipeline
within a fixed logical tenant/source/window.
Every emitted pack retains the same start/end and tenant in its version-1 index;
rotation does not subdivide coverage or change the native payload format.

## Index encoding

Each pack has one index object: the directory of its series and blocks. The
top-level configuration key `archive_index_encoding` selects the encoding of
the index of packs that the archiver and
[window compaction](serve.md#window-compaction) write
([ADR 0022](adr/0022-binary-pack-index.md)):

- `"binary"` (default): the directory with a symbol table of label names and
  values, label postings, and fixed-size block records. A query reads the
  verified bytes in place. The postings narrow the pack to candidate series,
  and the query's matcher then decides each candidate, so the results are the
  results of the JSON index. In the [measured fixture](selective-index-validation.md)
  the binary index has about 27% of the bytes, and a selective query
  spends less than one hundredth of the index decode time.
- `"json"`: the original encoding. A query decodes and validates the whole
  index of each selected pack and evaluates its matchers on every series.
  Set it only to stop writing binary indexes, for example if a defect of the
  binary encoding is found.

Both encodings describe pack format v1 with the same payload and limits. One
catalog can hold both, and every command reads both. A reader
recognizes the encoding from the bytes of the object; the key suffix (`.json`
or `.idx`) is only a name. The catalog records the length and SHA-256 of the
index object in either encoding, and the reader verifies them before it uses
or caches the bytes.

The setting can change at any restart and applies to packs written
afterwards. A build from before this encoding cannot read a binary index and
fails queries of such a pack; see
[operations](operations.md#index-encoding-and-earlier-builds).

With `"binary"`, a pack still gets a JSON index when the binary index would exceed
the index byte limit (many short labels that are all distinct), or when a native metric name is not in the canonical form of the
pinned encoder. `vmtier_query_index_reads_total{encoding}` shows which
encoding queries read. The archiver does not compare the two sizes: a pack
with very few series gets a binary index that is some bytes larger than its
JSON index.

No command converts a published binary index back to JSON.

## Normalized windows

By default the archiver stores a window in the normalized form
([ADR 0021](adr/0021-lossless-window-normalization.md)). A Hot source exports
whole native blocks from every storage node. A block is not cut at a window
boundary, and each replica returns its own copy, so an export holds several
rows for each sample that a query of the window can return. The normalized
form stores exactly those samples:

- rows before the window start or at or after the window end are dropped;
- rows of one series with the same timestamp are reduced to one row by the
  pinned VictoriaMetrics deduplication with the 1 ms interval (the greatest
  number, and a number before a stale marker);
- each series is stored in ascending blocks of at most `max_block_rows` rows (8,192
  by default) that do not overlap, with the decimal value and scale of a source row. No value is
  converted through `float64`, and every new block is decoded again and
  compared with its samples before it enters a pack;
- with the default `max_block_rows`, a series never has more blocks than it has
  exported blocks with a row inside the window.

The results of queries, of the default `/api/v1/export` and of the metadata
APIs do not change. Stock vmselect applies the same deduplication to the rows
of all storage nodes, and its choice for a timestamp does not depend on
whether a subset was deduplicated first. Requests that return blocks without
deduplication (`/api/v1/export/native`, and the exports with
`reduce_mem_usage=1`) return each sample of a normalized window once, where
the exported form returns every replica copy. One value depends on the order
of the rows in stock VictoriaMetrics itself: the sign of a zero when `+0` and
`-0` conflict at one timestamp; see the ADR.

The blocks are ordinary blocks of pack format v1: windows of both forms can be
mixed in one catalog, existing windows stay as they are, and a release without
normalization that has the same VictoriaMetrics pin can read normalized
windows.

The independent checks do not change. The verifier decodes the packs that are
about to be uploaded and compares them with the raw JSON matrix and the sample
counts of the source. In addition, the rows in the normalized packs must equal
the confirmed sample count.

`"archive_normalization": "off"` at the top level of the configuration stores
the exported blocks unchanged, as releases before this form did. The setting
can change at any restart and applies to windows archived afterwards.

Without it, the archiver still archives some windows with their exported
blocks unchanged. It decides that after the export has ended and before it
uploads anything for the window. The cases are: a series would need more
normalized blocks than it has exported blocks, before a lower `max_block_rows` divides
them; a value has no lossless
encoding; or the normalized blocks do not fit the pack bounds below or the
input limit. The archiver then exports the window again, unless its export
exceeds the limits of the exported form: such a window fails.
`vmtier_archive_normalization_fallbacks_total` counts each such attempt and
the log names the window. [Window compaction](serve.md#window-compaction)
produces the normalized form from windows of either form.

Normalization has these costs:

- The blocks of a series can arrive anywhere in a native export. The archiver
  therefore retains the encoded rows inside the window until the export ends
  (at most the 128 MiB input limit). It clips each block when it arrives. It then replaces the
  exported blocks of one series at a time by its normalized blocks, and
  retains those until the whole window is known to fit. While a series is
  deduplicated, it needs 40 bytes for each of its rows inside the window.
  `vmtier_archive_normalizer_peak_bytes` reports the peak. The input limit counts
  encoded bytes, not the heap: a window with several hundred thousand series
  of a few samples can need several times as much.
- A normalized window is uploaded only after its export has ended. The
  exported form can upload a pack while the export still runs.
- Building a window costs about twice the CPU time of the exported form.
- Data bytes do not fall in proportion to rows. The pinned codec stores an
  encoded timestamp or value column shorter than 128 bytes without
  compression, so many short blocks can need more bytes than few long ones.
  See the [measured results](normalization-validation.md).

## Pack rotation and limits

A pack rolls before the next complete block would exceed payload bytes,
encoded index bytes, index accounting, distinct series, or block count. A block
that cannot fit an empty pack fails the attempt. Native-name and block framing,
portable decoding, checksums, and tenant checks remain mandatory. Index sizing
accounts for the complete serialized index, including the header and JSON
escaping, before accepting the record.

The existing defaults remain 64 MiB payload and 16 MiB index per pack, 10,000
series and 100,000 blocks per pack, 512 KiB per native block, and 64 KiB per metric
name. The optional top-level `max_pack_blocks` can lower the block limit to
1–100,000 (`0` or omission means 100,000). This changes packing rather than the
immutable window contract; the same limit is used by capacity preflight. Lower
values increase object and request counts, and do not increase window capacity.

The optional top-level `max_block_rows` (128 to 8,192; `0` or omission means 8,192) limits
the rows of each block that normalization, [compaction](serve.md#window-compaction) or
[manual backfill](operations.md#manual-backfill) encodes. A query pays 32 bytes for each row of a whole block, so with long windows a
lower limit lets a short query return more series. Each additional block adds 64 bytes to
the binary index, which every query that reads the pack pays, also to find one series.
With a 24-hour window and a sample every 15 seconds, 1,024 rows let a one-hour query return
1,840 series or more instead of 670 in 128 MiB, about 3,100 on average over its start, and
the index grows from 92 to 412 bytes for each series ([measurements](adr/0039-archive-streams-with-millions-of-series.md#7-use-long-windows-with-smaller-blocks)).

Smaller blocks also count toward the bounds of a pack and of a window: 256 bytes for each
block toward the 16 MiB bound of the index of a pack, 192 bytes toward the input limit, and
one toward `max_pack_blocks`. A low value can therefore need more packs, and more requests,
and in a window that is already close to a bound it can lead to the exported form or, if that
does not fit either, to a failure. Run [preflight](preflight.md) on the busiest windows with
the new value first, above all together with a low `max_pack_blocks`. One query reads fewer
than 100,000 blocks, whatever its `max_query_bytes` is.

The setting does not change the results of queries. It has no effect on blocks in the
exported form, nor on published windows until compaction or backfill rewrites them. Every
release with the same VictoriaMetrics pin reads the blocks, but one without the setting
rejects the key, so remove it before such a downgrade.

One attempt is also limited to 1,024 packs and `service.archive_timeout` (two
minutes by default). The other bounds apply to one export: of the whole window, or
of one [group of its series](#groups-of-series). The raw response of the
verification can have 128 MiB. The rest depends on the stored form:

| Bound | Normalized form | Exported form and fallback |
| --- | --- | --- |
| Five million samples | Deduplicated samples of the export, and the rows of any one series inside the window | Every exported row, including replicas and rows outside the window |
| 128 MiB native input | Clipped blocks and series names that are retained | The whole export |
| Whole export | 4 GiB and 500 million rows | As above |

VictoriaMetrics exports whole blocks of up to 8,192 rows from every replica, so
most rows of an export can lie outside the window. They cost time and no memory in
the normalized form. The raw response has 25 to 29 bytes for a typical sample, so
its limit is usually reached first, at about 4.6 million samples. Each series needs
at least one block, for which the normalizer counts 192 bytes, so a normalized
export has at most about 699,000 series. An attempt that cannot stay within the
bounds fails without advancing coverage.

### Groups of series

The archiver exports a window whole at first. When the series exceed one of these
bounds, or a limit of the source for the series, samples, memory or response of one
request, it divides them into groups and exports and verifies one group after the
other ([ADR 0039](adr/0039-archive-streams-with-millions-of-series.md)). The window
is published by one transaction after every group is verified.

- A group is a set of prefixes of the metric name, or of another label if all
  series of the group have one name. The archiver chooses them from the series counts
  in the index of the source (`/api/v1/status/tsdb` for a day of the
  window), so the source must answer that request. The counts decide only how the
  work is divided: every series is in exactly one group whatever they are. A wrong
  count costs time, or fails the window if it leaves no way to divide a group.
- Each group has its own export, raw comparison and sample counts, its own fallback to
  the exported form. A series that the source exports outside its group fails the
  window.
- The last pack of a group is usually not full. After its group is verified, the
  archiver joins it with those of the next groups, within the limits of one pack. It
  uploads such a pack only after later groups are verified, or at the end.
- The process keeps the groups of a stream for the next window and for a retry. It
  begins with the whole window again after a restart, so the first window
  repeats the exports that exceed a bound.
- Small groups that a split has made from one group are merged again, if together they
  use at most 60% of every bound above: the verified ones for the next window, and those
  that are left when the groups before them prove small. The archiver does not know the
  limits of the source. If a merged group exceeds one, or fails for another reason, its
  parts come back: at once after a size limit, and in the next attempt after another
  error, such as a timeout. The groups that follow stay smaller, and larger ones
  are tried again after 24 windows, then less and less often. Each such try can cost
  some failed exports.
- All groups of a window share `service.archive_timeout` (two minutes by default) and
  the 1,024 packs, and an attempt makes at most 4,096 exports. A much larger group is
  first divided into parts of about 10,000 series, where each replica counts, even if
  more would fit, so the first window of a stream with millions of series has more
  groups than the later ones. If a window reaches the 1,024 packs, the next attempt
  starts with the merged groups, up to 90% of the bounds. If it reaches the 4,096
  exports, the next attempt starts with the groups that this one made, and does not
  repeat the exports that were too large. This does not help a window
  that needs almost 1,024 packs or more: a pack holds at most 10,000 series, so that
  can start at about 8 million series. Such a window fails on every attempt.
  A stream with many groups usually needs a longer timeout.
- A failed attempt leaves the packs of its verified groups as orphans, and a retry
  exports and uploads every group again. The delay before the next attempt doubles
  with each failure of a divided window, from `service.archive_interval` up to one
  hour, and a commit resets it. Enable
  [garbage collection](serve.md#garbage-collection) for such streams, and alert on
  the archive lag.
- A window fails if one series exceeds a bound, if its series differ only in label values that
  cannot be used, or if the source does not return its series counts. An
  error of the source that does not depend on the size, such as a timeout, never
  divides a window.

`vmtier_archive_series_groups_total` counts the groups of the committed windows, and the
log reports each split. The memory of an attempt depends on its largest export and
not on the window.

**What the checks cannot see.** All checks of a group use its selector. They would not
notice a series that the source leaves out of a selector and also out of its negation.
vmtier uses only a form of selector for which the storage engine of the pinned
VictoriaMetrics selects each series exactly once in differential tests (assumption
`A-VM-2` in [properties.md](properties.md)). A window that is exported whole does not
depend on this.

**A window that can be archived is not always useful at that size:**

- The reader charges 32 bytes for each row of every block that a query touches,
  and a block can span the whole window. With the default `max_query_bytes` of 128
  MiB, one query of a 24-hour window with a sample every 15 seconds reads fewer
  than about 700 series, also when it asks for one hour. A lower
  [`max_block_rows`](#pack-rotation-and-limits) helps the short query. `vmtier preflight`
  reports the charge as `full_window_query_bytes`.
- [Manual backfill](operations.md#manual-backfill) refuses a window with more than
  about 2.5 million samples, however it was archived.
- [Window compaction](serve.md#window-compaction) skips two neighboring
  windows that together hold more than five million stored rows.

The pipeline retains one pack under construction/upload/read-back, for a divided
window also a shared pack that waits and the last pack of the current group, and a bounded
expected-sample map for one export. For a normalized window the map holds
the samples; for the exported form it holds every physical row inside the window. Upload verification temporarily holds
the returned object bytes alongside that pack. At most four payloads are in memory,
about 270 MiB at the default limits, or two for a window that is not divided. Index metadata, upload references, decoded-block scratch, deduplication
scratch, HTTP buffers, and allocator overhead also consume memory. These bounds
are not a process RSS guarantee.

Packs are uploaded and read back before the oracle completes, and in the exported
form also before native EOF. They remain invisible: only the final catalog transaction publishes all references and
advances coverage. Cross-pack duplicate timestamps, conflicting values, and stale
markers are deduplicated together with the pinned VM implementation. The complete
raw matrix and independent count/stale queries must agree before publication.
A failed export, oracle, object read-back, cancellation, or timeout leaves coverage
unchanged; any staged objects are unreferenced attempts. Restart retries from the
committed coverage and allocates fresh object keys. Each pack's keys are recorded in
the catalog's object ledger before upload, so opt-in
[garbage collection](serve.md#garbage-collection) can delete the staged objects of a
failed attempt.

The Go regressions exercise every rotation boundary and complete-record
preservation for the exported form, and for both stored forms the
physical/input/pack limits, empty streams, partial framing, cross-pack conflict and
stale semantics, oracle rejection after staging, and failed upload followed by
restart. They also check that both forms return the same samples through the
Cold reader, that the normalized form is charged less query work, that a window
which is not normalized is archived unchanged without an upload for the
normalized form, and that one catalog serves and compacts windows of both forms.
Run the stock-VM service fixture with forced rotation to check exact query
and metadata behavior after reconstructing Hot without the archived samples:

```sh
python3 scripts/e2e_serve.py --backend local --pack-max-blocks 4 \
  --workdir .cache/multipack-local-fresh
MOTO_SERVER=/path/to/moto_server python3 scripts/e2e_serve.py \
  --backend s3 --replicas 2 --pack-max-blocks 4 \
  --workdir .cache/multipack-s3-fresh
```

`scripts/e2e_normalization.py` archives one Hot cluster in both stored forms and
compares each with a full-history stock cluster; see [testing](testing.md).

The report records the selected block bound and actual pack counts; the forced
fixture requires multiple packs in each published window. These commands describe
reproduction, not a claim that a particular result has been recorded. Natural Hot
retention expiry and production capacity remain separate qualification work.
