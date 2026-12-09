# Bounded multi-pack archive windows

Both SQLite and PostgreSQL service backends use the same pack-rotation pipeline
within a fixed logical tenant/source/window.
Every emitted pack retains the same start/end and tenant in its version-1 index;
rotation does not subdivide coverage or change the native payload format.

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
- each series is stored in ascending blocks of at most 8,192 rows that do not
  overlap, with the decimal value and scale of a source row. No value is
  converted through `float64`, and every new block is decoded again and
  compared with its samples before it enters a pack.

Query results do not change. Stock vmselect applies the same deduplication to
the rows of all storage nodes, and its choice for a timestamp does not depend
on whether a subset was deduplicated first. The blocks are ordinary blocks of
pack format v1: windows of both forms can be mixed in one catalog, existing
windows stay as they are, and an older release can read normalized windows.

The independent checks do not change. The verifier decodes the packs that are
about to be uploaded and compares them with the raw JSON matrix and the sample
counts of the source. In addition, the rows in the normalized packs must equal
the confirmed sample count.

`"archive_normalization": "off"` at the top level of the configuration stores
the exported blocks unchanged, as releases before this form did. The setting
can change at any restart and applies to windows archived afterwards. Without
it, a window whose normalized form does not fit the pack bounds below is
exported again and archived with its exported blocks unchanged;
`vmtier_archive_normalization_fallbacks_total` counts such windows and the log
names them. [Window compaction](serve.md#window-compaction) produces the
normalized form from windows of either form.

Normalization has these costs:

- The blocks of a series can arrive anywhere in a native export. The archiver
  therefore retains the encoded blocks that have a row inside the window until
  the export ends (at most the 128 MiB input limit) and then decodes one
  series at a time. `vmtier_archive_normalizer_peak_bytes` reports the peak.
- A normalized window is uploaded only after its export has ended. The
  exported form can upload a pack while the export still runs.
- Data bytes do not fall in proportion to rows. The pinned codec stores a
  timestamp or value column of at most 128 delta-encoded bytes without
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

One attempt is also limited to 1,024 packs, 128 MiB of native input, five million
physical samples, the independently bounded raw oracle response, and
`service.archive_timeout` (two minutes by default). Native input and physical
sample counts apply across the complete stream. Physical counts include repeated
replica rows and rows outside the logical interval, before clipping or deduplication,
in both stored forms: normalization does not raise the size of a window that can be
archived. An attempt exceeding any bound fails without advancing coverage.

The pipeline retains one pack under construction/upload/read-back and a bounded
expected-sample map for the whole window. For a normalized window the map holds
the samples; for the exported form it holds every physical row inside the window. Upload verification temporarily holds
the returned object bytes alongside that pack; it does not accumulate prior pack
payloads. Index metadata, upload references, decoded-block scratch, deduplication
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

The Go regressions exercise every rotation boundary, complete-record preservation,
physical/input/pack limits, empty streams, partial framing, cross-pack conflict and
stale semantics, oracle rejection after staging, and failed upload followed by
restart, in both stored forms. They also check that both forms return the same
samples through the Cold reader, that the normalized form is charged less query
work, and that a window which cannot be normalized is archived unchanged. Run the stock-VM service fixture with forced rotation to check exact query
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
