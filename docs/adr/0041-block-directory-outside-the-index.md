# ADR 0041: Keep the block directory outside the pack index

## Status

Proposed ([#174](https://github.com/yuuki/vmtier/issues/174)). Nothing is implemented. The
sizes below come from the current encoder and synthetic labels. The effect on queries is
derived from them, and must be measured before this record is accepted.

## Context

The binary index of [ADR 0022](0022-binary-pack-index.md) has two kinds of content:

- the **label part**: the sections symbols, series and postings. A query needs it to find
  the series that match;
- the **block directory**: the section blocks, one record of 64 bytes for each block, of
  which 32 are its SHA-256. A query needs only the records of the series that match.

Every query reads the whole index of each pack that it selects. ADR 0022 rejected range
reads, because the index of its measurement had one block for each series. Since then
[ADR 0039](0039-archive-streams-with-millions-of-series.md#7-use-long-windows-with-smaller-blocks)
recommends a window of 24 hours with smaller blocks (`max_block_rows`), so a series has
several blocks. The label part does not grow with them, but the directory does. Bytes for
each series, and the most series that one pack of the archiver had:

| Labels | Blocks for each series | Index | Label part | Block directory | Series in a pack |
| --- | ---: | ---: | ---: | ---: | ---: |
| of Kubernetes objects | 1 | 192 | 128 | 64 (33%) | 10,000 |
| | 6 | 513 | 129 | 384 (75%) | 7,743 |
| | 12 | 897 | 129 | 768 (86%) | 4,532 |
| of node metrics | 1 | 107 | 43 | 64 (60%) | 10,000 |
| | 6 | 428 | 44 | 384 (90%) | 9,479 |
| | 12 | 812 | 44 | 768 (95%) | 5,076 |

The bytes come from the encoder with 10,000 series. A pack has fewer series with more blocks,
because the archiver counts 256 bytes for each block toward the 16 MiB bound of an index. The packs of node metrics were
measured with similar labels, not with the same ones.

Six blocks are a day of samples at 15 s with 1,024 rows. The index bytes count against
`max_query_bytes`, so they limit the size of a metric in which a query can find one series:
about 260,000 series, in 34 packs, for one day at 128 MiB with the first labels and six blocks.

[CloudTS](https://www.usenix.org/conference/fast26/presentation/zhang-kai) (FAST 2026) also
separates the data that finds series from the data that locates their samples. It is the
origin of this proposal, but its formats and its results do not carry over.

## Decision

### Layout

A new version of the pack format, v2. Packs of v1 stay readable, and their objects never
change.

- The **data object** has the block payloads as today, and after them the block directory:
  the records of v1 in the same order, so the blocks of one series are adjacent.
- The **index object** has the label part, and a new section with the offset, length and
  SHA-256 of each **part** of the directory. A part has a fixed number of records. The
  series entries keep the number of the first block and the block count, so a reader
  computes which parts it needs.

A part of 1,024 records has 64 KiB. A pack of 7,743 series with six blocks each then has 46
parts, and their list takes about 2 KB.

### Reads

1. Read the index and find the matching series. A pack without a match needs nothing else.
2. Read the parts that hold their records. Read a directory of at most 256 KiB as a whole.
   Near parts share a request, by the rule that already joins near blocks.
3. Select the blocks by time, and read them as today.

Reads ahead ([#175](https://github.com/yuuki/vmtier/issues/175)) get one more stage. The model
`specs/readahead.qnt` must have that stage before the code does.

### Integrity

The chain has one more link: the catalog has the SHA-256 of the index, the index has that of
each part, and a part has that of each block. Every byte is verified before it is used or
cached, as today. A missing or damaged part is an error, never an empty result. The catalog
already records the size and the SHA-256 of the whole data object, which now include the
directory.

Both catalog schemas refuse a data object above 64 MiB, and today the payload alone may have
that size. So the archiver must count the directory toward the 64 MiB when it closes a pack.
With that rule no new catalog schema is expected.

The rule that blocks cover every byte of the pack exactly once becomes: the blocks and then
the directory cover every byte of the data object exactly once. The complete decoder needs
the index and the directory, and still accepts only the one valid encoding. The archiver
reads both objects back and compares them before the publication, as today.

### Compatibility

- A build that does not know v2 must refuse the pack with an error. This needs a test with
  the last release, not only an argument.
- New packs use v2 only when a configuration key says so. The default changes one release
  after the readers, so that a rollback by one release can read every pack.
- Compaction and backfill write the configured version. But compaction rewrites only spans of
  two or more windows, never a window that already has the target width. So windows of 24
  hours, the main case of this proposal, stay v1 unless a separate conversion is added.
- A pack whose names the binary encoding cannot store, or an archiver with the setting
  `"json"`, keeps a v1 pack with a JSON index. The proposal has no JSON form of v2.
- `vmtier verify`, the audit, compaction and backfill read the whole directory.

## Consequences

Derived from the table, for a query that matches few series in the largest pack with six blocks
for each series:

| Labels | Bytes read to find the blocks, today | Proposed |
| --- | ---: | ---: |
| of Kubernetes objects | 3.97 MB | about 1.1 MB |
| of node metrics | 4.06 MB | about 0.5 MB |

- The metric in which a query can find one series for one day at 128 MiB grows from about
  260,000 to about 0.9 million series with the first labels, if the packs have the same size.
- The memory and disk caches hold the label part of up to about four times as many packs with
  the first labels and six blocks for each series, less the parts of directories that they hold.
- **A pack with a match needs one more request** before its blocks. The latency of a query
  that matches in every pack grows, and so does its use of the request budget. A query that
  selects all series reads the same bytes with more requests.
- The estimate that refuses a query for its requests counts only indexes before matching, so
  it stays a lower bound, but a weaker one.
- With one block for each series the gain is small. The format is for long windows.

## Alternatives

- **Range reads of the current index.** They need no new format: the header has the offset
  and the SHA-256 of each section. But a reader must read the header first, which is one more
  request for every pack, also for those without a match, and the SHA-256 of the section
  blocks covers all records, so a part cannot be verified alone. The catalog verifies the
  index only as a whole, so it would also need the digest of the header.
- **A third object for the directory.** Every pack would have one more key in the ledger, one
  more PUT, and one more object for garbage collection. The protocol and its models would change.
- **Records next to the payload of their series.** A query that finds a series would need no
  extra request if it guessed the length. But the time range of a block would be known only
  after its request, and the index would need an offset for each series.
- **Fewer bytes in each record.** Half of a record is its SHA-256. A shorter digest weakens
  the integrity rule, and one digest for several blocks makes a query read all of them.
- **A global dictionary of labels, as in CloudTS.** It would save part of the symbols, which
  are at most 27% of the indexes above. A pack would depend on a mutable or versioned
  object outside it, which every publication, deletion and restore would have to respect.
- **Compression of the label part** ([#177](https://github.com/yuuki/vmtier/issues/177)). It
  complements this decision, and gains little without it, because the digests in the directory
  do not compress. If both are accepted, one format version should have both.

## Verification before acceptance

1. Measure selective and broad queries with 20, 50 and 100 ms of latency, with v1 and v2, and
   on a real S3 bucket. Broad queries must not become slower by more than the extra request
   explains.
2. Measure the index sizes with the labels of the qualification of
   [#163](https://github.com/yuuki/vmtier/issues/163).
3. Decide whether the builder still counts 256 bytes for each block toward the bound of the
   index. Without this a pack can have more series, and a query needs fewer packs.
4. Decide the number of records in a part, and the size up to which a directory is read as a
   whole, from these measurements.

## Verification with the implementation

- The complete decoder with fuzzing, and fixtures of v1 that stay unchanged.
- The differential suites against stock VictoriaMetrics with v1, v2 and mixed catalogs.
- Damaged, missing and exchanged parts of a directory: each must be an error.
- A new stage in `specs/readahead.qnt`, and in `specs/coldread.qnt` a pack whose directory is
  missing or damaged.
