# ADR 0022: Binary pack index with label postings

## Status

Accepted and implemented (#85). The binary encoding is the default: the
top-level configuration key `archive_index_encoding` selects `"binary"`
(default) or `"json"` for the index of new packs. Every reader accepts both
encodings in one catalog. Pack format v1, the block payload, both catalog
schemas and the publication protocol are unchanged.

## Context

Each pack has an index object that lists its series and, for each series, its
blocks. The Cold reader reads the index of every pack that a query selects
from the catalog, decodes it completely, evaluates the query's matchers on
every series, and then reads the payload of the matching blocks. The index is
JSON: each series holds its labels as an object and again as its base64 native
metric name, and each block holds its SHA-256 as 64 hexadecimal characters.

Issue #85 asked to measure index parsing, candidate selection and payload I/O
separately before a format is chosen. One pack at the default series limit
(10,000 series with eight labels, one block of 240 samples each;
`BenchmarkIndexSteps`, see
[selective index validation](../selective-index-validation.md)) gave:

| Step | Cost |
| --- | --- |
| Index object | 6.76 MiB, 708 bytes for each series |
| Decode and validate the JSON index | 115 ms |
| Evaluate two equality matchers on every decoded series | 0.2 ms |
| Decode one selected block | 0.011 ms |

A query that selects 50 of these series spends more than 99% of its CPU time
on the JSON decoder. The raw
bytes of an index are cached, but the decoded index is not, so a warm query
pays the same decode cost. Candidate selection on a decoded index is not the
bottleneck. The reader also charges the bytes of every index that it reads to
the per-query work allowance: a query over 24 windows with two such packs each
reads 330 MiB of JSON indexes, more than the default allowance of 128 MiB,
before it reads one sample.

## Decision

### Layout

A binary index is one object. All integers are little-endian.

| Bytes | Content |
| --- | --- |
| `[0:8]` | Magic `VMTIDX\x00\x01`. The last byte is the encoding version. A JSON index starts with `{` and cannot match. |
| `[8:12]` | Header length `H`, at most 4,096. |
| `[12:H-32]` | Pack format version, VictoriaMetrics version and revision, tenant, window start and end, pack size, pack SHA-256, the counts of series, blocks, symbols and posting lists, and one entry (offset, length, SHA-256) for each of the four sections. |
| `[H-32:H]` | SHA-256 of `[0:H-32]`. |
| `[H:]` | The sections `symbols`, `series`, `blocks`, `postings`, contiguous and in this order to the end of the object. |

- **symbols**: the distinct label names and label values of the pack in
  ascending byte order, as a table of end offsets followed by the bytes. A
  symbol number orders like its string, so a value is found by binary search.
- **series**: a table of end offsets, then one entry for each series in
  directory order: the symbol of the metric name, the tags as pairs of symbols
  in the tag order of the native metric name, the number of its first block
  and its block count.
- **blocks**: one 64-byte record for each block, grouped by series: offset,
  length, row count, minimum and maximum timestamp, SHA-256.
- **postings**: a table of (label name symbol, label value symbol, end offset)
  sorted by name and value, then for each pair the ascending numbers of the
  series that have this pair, as a count and varint deltas. The metric name is
  the label `__name__`.

The index stores no label twice. The reader rebuilds the native metric name of
a series with the pinned `storage.MetricName` encoder from the stored tags.
The tag order is the wire identity of a series, so the encoder of the index
decodes each native name and refuses a name whose bytes the pinned encoder
does not reproduce.

The header and each section can be fetched and verified alone, because the
header records the offset, length and SHA-256 of each section and has its own
checksum. This release reads the whole object; see
[Range reads of the index](#range-reads-of-the-index).

### One encoding for each index

`pack.MarshalBinaryIndex` is deterministic: symbols, postings and series
entries have exactly one valid order and varints have exactly one valid form.
`pack.ParseIndex`, the complete decoder, accepts a binary index only if:

1. the header checksum and the four section checksums match, and the sections
   cover the object exactly;
2. the decoded directory passes every rule of the JSON index
   (`pack.ValidateIndex`): limits, label rules, the agreement of labels and
   native name, unique series, and blocks that cover every byte of the pack
   exactly once;
3. encoding the decoded directory again gives the same bytes.

Rule 3 proves that the symbols are sorted and unique and that the postings
list exactly the series that have each label pair. An index with a missing
posting entry is not the encoding of any directory and is rejected.

### Integrity model and binding

The catalog remains the only authority. It records the key, length and
SHA-256 of each index object, and the index header records the tenant, the
window, and the length and SHA-256 of its pack.

- The archiver and the compactor encode the index from the directory that
  they built and validated, upload it, read it back, and compare every byte,
  as before. The binary encoder also decodes its own output with the
  complete decoder and compares the result with the directory before it
  returns the bytes; a difference fails the attempt before any upload. The
  compactor and `vmtier verify` decode every index that they read with the
  complete decoder.
- The complete decoder compares the postings with the label pairs of the
  decoded series. This check does not use the encoder, so it also finds a
  posting list that the encoder itself built wrong.
- The Cold reader verifies the SHA-256 of the whole index object against the
  catalog before it uses or caches the bytes, as before, and compares the
  header with the committed window and pack descriptor. A wrong, truncated,
  missing or foreign index fails the query.
- The reader then reads the verified bytes in place
  (`pack.OpenIndexView`). It checks the header checksum and the section
  layout, but it does not hash the sections again and it does not decode the
  whole directory. Every access is bounds-checked. Content that the encoder
  cannot have produced, where an access meets it, is an error and never an
  empty result.
- Each series that the reader takes from the index passes the label and
  block rules of the JSON index: non-empty and unique label names, valid
  UTF-8, the name size limit, and block records inside the pack and the
  window. Each block is verified against its SHA-256 and decoded from its
  payload before a result is returned, as before.

The reader therefore relies on two facts for the completeness of the
postings: the bytes are the bytes that the archiver published (SHA-256 in the
catalog), and the archiver publishes only the output of the deterministic
encoder, after the complete decoder accepted that output. `vmtier verify`
checks the second fact again for stored objects. The reader itself does not
compare the postings with the series: an index that passes the catalog
SHA-256 but lists a series in no posting would lose that series without an
error. The self-check of the encoder exists to keep such an index from
publication.

### Matching semantics

The postings only narrow a pack to candidate series. They never decide a
match:

1. The gateway compiles the query's matchers with the pinned VictoriaMetrics
   regular expression implementation, as before.
2. `Matcher.Prefilters` returns, for each group of the query (groups are
   alternatives), the filters that reject a missing label: a filter is a
   prefilter exactly when it does not match the empty string. In the pinned
   VictoriaMetrics a missing label and a label with an empty value are the
   same, so a series can satisfy such a filter only with a non-empty value of
   that label that the filter accepts. Negative matchers, `label=""`, a
   regular expression that matches the empty string, and the special
   `label!~".*"` are not prefilters.
3. For each group the reader intersects, over its prefilters, the union of
   the posting lists of the label values that the prefilter accepts. An
   equality prefilter finds its one list by binary search; any other
   prefilter is evaluated once for each distinct value of the label, with the
   same compiled matcher. The candidates of the query are the union over its
   groups. A group without prefilters, and a query without matchers, select
   every series.
4. The reader decodes each candidate series and applies the complete matcher
   to its labels, as it does for every series of a JSON index.

Step 3 can keep a series that does not match; step 4 removes it. Step 3
cannot drop a matching series: `FuzzMatcher` checks this property for
arbitrary filters and labels, and the differential tests compare the results
of both encodings for regular expressions, negative matchers, and empty and
missing labels. A tenant is not a label: the reader selects packs by tenant
from the catalog and compares the tenant in the index header, as before.

Sample-time filtering is unchanged. The reader keeps a matching series only
if a block overlaps the query interval, reads and validates the payload of
those blocks, and the gateway filters the decoded rows by the query interval.
The label, label value and series APIs are still answered from validated
blocks; an index alone never answers them.

### Resource accounting

- **I/O**: one GET of the index object for each selected pack, bounded by the
  length that the catalog records (at most 16 MiB), then the same Range GETs
  of payload as before. The cache holds the verified index bytes; the reader
  uses them in place, so the cached bytes replace a cache of decoded indexes.
- **Query work**: the index bytes are charged as before. Instead of the
  estimate of a whole decoded directory, the reader charges 256 bytes, one
  byte for each series of the pack, eight bytes for each candidate, and the
  existing per-series estimate for each matching series that it keeps, and
  refuses the query with the existing reason when the allowance is exceeded.
  A selective query no longer pays for the series that it does not select.
- **Limits**: the index byte limit, the series and block limits and the
  label limits of pack format v1 apply to both encodings.

`vmtier_query_index_reads_total{encoding}` and
`vmtier_query_index_decode_seconds_total{encoding}` report the directories
that queries read and the time spent to decode and select from them.

### Indexes that keep the JSON encoding

With `"binary"`, a pack still gets a JSON index when:

- a native metric name is not in the canonical form of the pinned encoder
  (for example a name with a raw byte `0x02`, which the pinned decoder
  accepts and the pinned encoder escapes), or
- the binary index would exceed the index byte limit. The pack builder closes
  a pack by the size of its JSON index, and only a pack with many short labels
  that are all distinct has a binary index near that size.

The encoder does not compare the two sizes. A pack with very few series gets
a binary index that is some bytes larger than its JSON index (491 against 472
bytes for one series).

The decision is made before the upload. The key of a binary index ends in
`.idx`, the key of a JSON index in `.json`; readers recognize the encoding
from the bytes and never from the key.

### Rollout, fallback and compatibility

- The binary encoding is the default because vmtier had no release when this
  decision was made: the first release reads both encodings, so no released
  version can meet an index that it cannot read. An opt-in default would only
  have protected fleets that mix versions, and no such fleet exists.
- The JSON encoding stays for three reasons: packs that the binary encoding
  cannot store (above), catalogs and fixtures that were written before this
  decision, and the setting `"json"` as a switch if a defect of the binary
  encoding is found.
- A build from before this decision cannot read a binary index: its queries
  of such a pack fail (they do not return an empty result), and its
  compaction and `vmtier verify` fail on it. A deployment of such a build
  must update every process that reads the catalog (all `serve` replicas,
  and hosts that run `vmtier compact` or `vmtier verify`) before any process
  writes with the new default, or set `"archive_index_encoding": "json"` on
  the writers until then.
- The setting can change at any restart and applies to packs written
  afterwards. Published packs are immutable and keep their index.
  [Window compaction](../serve.md#window-compaction) writes the configured
  encoding and reads sources of either encoding, so it converts the windows
  that it rewrites. It rewrites only a span that holds two or more windows:
  a window that already has the target width is never rewritten.
- To write JSON indexes again, set `"json"` and restart. Binary indexes that
  are already published stay readable.
- No command converts a published binary index to JSON. Compaction under the
  JSON setting converts only the spans that it rewrites, and a wider
  compaction target cannot be made narrow again. Windows with binary indexes
  otherwise leave the catalog only through
  [Cold retention](../serve.md#cold-retention). A catalog with binary
  indexes therefore cannot go back to a build from before this decision;
  that build also rejects the unknown configuration key.
- The catalog has no column for the encoding. The index key that it records
  ends in `.idx` for a binary index; `vmtier plan` prints
  the keys. The metrics above show which encoding queries read.

## Alternatives considered

### Range reads of the index

The layout allows a reader to fetch the header and only the sections or
entries that a query needs. This release does not do it:

- The catalog records the SHA-256 of the whole index object. A reader that
  fetches a part cannot verify it against the catalog. Recording a header
  digest needs a new column in both catalog schemas, a migration, and the
  matching changes of the publication and compaction transactions.
- The binary index of the measured pack is about 27% of its JSON index,
  and a selective query needs several ranges of it (header, symbols, posting
  lists, series entries, block records). For objects of this size the request
  count, not the byte count, dominates the cost of an object store.
- The cached whole object serves every later query of any selectivity.

The section entries stay in the header so that a later release can add range
reads without another encoding.

### A cache of decoded JSON indexes

A cache of decoded indexes removes the decode cost of a warm query only. It
needs its own memory accounting (a decoded directory is larger than its
bytes), keeps the 7 MiB transfer and the full decode on every miss, and keeps
charging whole directories to the query. The binary index needs no second
cache.

### Postings as the only matcher

Deciding matches from postings alone needs set complements for negative
matchers and exact handling of empty values in the index. A defect there
would drop series silently. Narrowing with postings and deciding with the
existing matcher keeps one implementation of the matching semantics.

### Index-only answers for the metadata APIs

A block record gives the first and last timestamp of a block, which can prove
that a series has a sample in a query interval. Answering the label and
series APIs from it would return a result for data whose payload is missing
or corrupt, and would change the rule that a result comes only from validated
blocks. It is not part of this decision.

### Skipping packs without reading their index

The reader still reads one index for each pack that the catalog selects. A
summary for each window (for example the range of metric names of each pack)
would let it skip packs. This needs a new object or catalog column and is
left for a later decision.

## Consequences

- New packs have a smaller index that the reader does not
  decode completely. The [measurements](../selective-index-validation.md)
  give the sizes, times and work for selective and broad queries.
- A broad query still decodes every matching series; its index cost falls
  less than that of a selective query.
- The archiver encodes one index for each pack as before; the binary encoder
  is deterministic and decodes its own output with the complete decoder,
  which about doubles the time to encode a binary index.
- The publication model `spec/VmtierPublication.tla`, the timing contract in
  `spec/lean` and the read-path models in `specs/` do not change: the index
  is still one immutable object per pack, recorded in the ledger before its
  PUT, verified against the catalog before use, and cached only after its
  checksum was verified.
