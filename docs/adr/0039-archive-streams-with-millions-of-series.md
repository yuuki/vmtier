# ADR 0039: Archive streams with millions of series

## Status

Proposed. Nothing here is implemented. The [work items](#work-items) are
separate pull requests, each with its own model change and checks. The numbers
marked "derived" are arithmetic, not measurements, and the design must pass the
[qualification](#qualification) before anyone relies on it.

## Context

The target is one tenant on one source with 13 million active series and
700,000 samples/s before replication, two Hot replicas, and native blocks that
hold 2,000 to 8,192 rows. A series then has a sample about every 19 seconds.

A stream is a tenant and a source, and one window of a stream is exported,
verified and published as a whole. The fixed limits therefore apply to all
series of the tenant together:

| Limit for one window | Value | Where |
| --- | ---: | --- |
| Physical samples exported | 5,000,000 | `Config.MaxSamples` |
| Native input | 128 MiB | `pack.Limits.MaxInputBytes` |
| Raw verification response | 128 MiB | `maxOracleBytes` |
| Count verification response | 16 MiB | `queryCounts` |
| Packs | 1,024 | `catalog.MaxPacksPerWindow`, schema `CHECK` |
| Series in a pack | 10,000 | `pack.Limits.MaxSeries` |

A query can select 4,096 windows and 4,096 packs, and reads the index of every
selected pack.

### What was measured

Stock `v1.156.0-cluster`, two storage nodes with replication factor two, 100
series with a 15-second interval over four days, after a forced merge,
`-dedup.minScrapeInterval=1ms`, a four-CPU container. One short run each: these
are orders of magnitude, not capacity evidence.

| Window | Samples in the window | Physical rows exported | Native bytes |
| --- | ---: | ---: | ---: |
| 1 h | 24,000 | 1,638,400 | 2,735,592 |
| 6 h | 144,000 | 1,638,400 | 2,735,592 |
| 24 h | 576,000 | about 2,966,000 | 4,967,678 |

- **The physical sample limit is reached first.** `/export/native` returns
  whole blocks from every replica. With full blocks, a series costs 16,384
  physical rows for any window that is shorter than a block, so one window
  holds about 305 series. A shorter window does not help: it reads the same
  blocks again for every window.
- A count response had 211 bytes for each series with seven node-exporter-like
  labels, so 16 MiB holds about 79,000 series. This limit is real but far away.
- `vmtier preflight` verified the 24-hour window (576,000 samples) in 0.99 s,
  and the 1-hour window in 0.17 s. The raw comparison alone processes about
  720,000 samples/s on one core (`BenchmarkVerifyRaw`).
- A binary index has about 110 bytes for each series with one block (20,000
  series, 2,188,246 bytes).
- A selector and its negation returned every series exactly once for prefix
  regular expressions on `__name__` and on another label, including series
  without the label, without a name, and with a newline or non-ASCII
  characters. **This does not hold for every regular expression:** `x!~".*"`
  also returned the series that have no label `x`, which `x=~".*"` returned
  too.

### What follows for the target (derived)

With `W` samples of a series in the window and blocks of `B` rows, an export
reads about `W + B` rows of a series from each replica.

| Window | Rows read for each sample kept, `B` = 2,000 / 8,192 | Physical rows/s, two replicas |
| --- | ---: | ---: |
| 1 h | 11.3 / 43 | 16 M / 60 M |
| 6 h | 2.7 / 8.0 | 3.8 M / 11 M |
| 24 h | 1.4 / 2.8 | 2.0 M / 3.9 M |

The raw query and the two count queries make the storage nodes scan the same
blocks again, so the storage nodes see about four times these rates. One day
has 60 billion samples: 12,000 units of five million samples.

## Decision

### 1. Bound what is retained, not what is read

The normalizer clips each exported block when it arrives and retains only its
rows inside the window, still encoded. Two limits then bound memory:
`MaxInputBytes` the encoded bytes that are retained, and `MaxSamples` the
deduplicated samples that the verifier holds, checked before a pack is emitted.
Rows that are read and dropped cost time only. The rows and the native bytes
read get separate, higher limits, and the attempt deadline still applies.

The exported form (`archive_normalization: "off"`, and the fallback for a
window that cannot be normalized) stores whole blocks and keeps today's limits.

### 2. Split a window into groups of series

A window is exported and verified in groups. Each group has its own export, raw
comparison and count checks, with the limits above applied to the group, and
packs of its own.

- The groups are the leaves of a binary decision tree. A node splits its series
  by one label and a set `P` of nonempty literal prefixes: one child has the
  series whose value starts with a prefix in `P`, the other child has all the
  others, including those without the label. The leaves therefore contain every
  series once, whatever labels and prefixes the tree uses.
- Only `label=~"(p1|p2|...).*"` with quoted literals, and its negation, is
  used, because arbitrary regular expressions are not complementary in stock
  VictoriaMetrics.
- The tree starts as one leaf. When a group exceeds a size limit, its attempt
  ends and the leaf is split at a label value that halves the series seen so
  far. Two different series differ in a label, so a split always exists; one
  series that exceeds a limit fails the window, as today. Any other error fails
  the window and never splits.
- The last tree of a stream is kept in memory as the first guess for the next
  window. It is only a hint: a wrong tree costs time, not correctness.
- The archiver evaluates the predicate of the group on every exported series,
  and rejects a series outside its group or present in two groups.
- For a window with more than one group, the archiver also lists the series of
  the whole stream and of each group with `/api/v1/series` over the window. The
  group lists must be disjoint and together equal the list of the stream, which
  does not use the group selectors. This detects a series that the source leaves
  out of both children. It reads the index and no samples; the list can name
  series without samples in the window, on both sides alike. The source must
  allow a list of that size (`-search.maxSeries`, 30,000 by default).

The window is still published by one catalog transaction after every group is
verified and every object is read back. The durability contract, the ledger and
the publication protocol do not change.

### 3. Split a source into shards that the contract records

Groups alone are not enough: a window of the target needs about 12,000 packs,
and a restart would lose the work of a whole window. A source can therefore be
declared as a fixed set of shards. A shard is a source of the contract: it has
its own ID, coverage and publications.

- The shards of one URL split the tenant's series by prefixes of `__name__`.
  No prefix of a shard starts with a prefix of another shard, and exactly one
  shard, the rest, has all other series. Configuration and catalog reject any
  other set, and reject two sources with one URL that are not such shards.
- The predicate is part of the contract and of the source fingerprint. It
  cannot change later. A shard that grows gets more groups, so a bad balance
  costs time and not correctness. Another partition needs a new catalog, as
  resharding does today.
- The coverage of a tenant is already the minimum over its sources, and a query
  over a range that one source has not archived already fails. Shards need no
  new visibility rule.
- The limit of 100 sources rises to 1,024. With 256 shards, a 24-hour window of
  a shard has about 47 groups (derived).
- An older release rejects the unknown contract field, so it cannot serve a
  sharded catalog as if it were complete.

### 4. Archive shards concurrently

A bounded number of workers archives different streams of one pass. One stream
never has two attempts at a time. Catalog publications are serialized, because
each one names the generation that it expects, and no object I/O moves into a
transaction. The memory limit is the group limit times the number of workers.
Workers share the S3 budget.

One preflight-sized worker verified about 580,000 samples/s, less than the
target rate. The goal is twice the ingestion rate, so that the archiver can
catch up; that needs three or more such workers (derived).

### 5. Select only packs that can match

Without a change, a query reads the index of every pack in its range.

- **Shards.** When every filter group of a query restricts `__name__` to known
  values, `Select` gets only the shards that can hold one of them.
- **Packs.** The catalog records the smallest and largest `__name__` of each
  pack, and `Select` leaves out packs whose range cannot match. This needs new
  schemas (SQLite 6, PostgreSQL 7). A pack without a recorded range is always
  selected.
- Leaving out a pack or shard must be provably safe: any other filter selects
  everything. Coverage is still checked for every shard, also for one that is
  left out.
- The 4,096 limits then apply to what remains. A query without a usable name
  filter over the target is refused with the existing `CatalogPlan` reason. It
  never returns a partial result.

A pack holds one group, about 1,000 series and a 120 KB index for a 24-hour
window, so a query of one metric reads few and small indexes. A metric with
hundreds of thousands of series still spreads over many packs, and a query of
one instance of it reads all of their indexes. This is an open limit.

### 6. Use long windows, with smaller blocks

The recommendation for the target is a 24-hour window, because of the table
above. It has two costs. Hot must retain `R > H + s + 24h`. And the reader
charges 32 bytes for each row of a whole block, so a one-hour query of a
24-hour block pays for a day: about 900 series fit in 128 MiB instead of about
21,000 with one-hour windows (derived).

The normalizer therefore gets a limit of rows for each stored block below
8,192. This relaxes the rule of [ADR 0021](0021-lossless-window-normalization.md)
that a normalized series has no more blocks than its export; a new bound
replaces it. With 1,024 rows, about 4,000 series fit. The value, and the choice
between 6 and 24 hours, are to be measured before the catalog of the target is
created, because the window cannot change afterwards.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Shorter windows | The same blocks are read for every window: 16 to 60 million physical rows/s at one hour |
| Only raise the limits | One hour of the target is 2.5 billion samples; the verifier alone would hold 40 GB |
| Groups without shards | Needs 12,000 packs in one publication, and a restart repeats the whole window |
| Shards without groups | The partition is fixed, but the size of a shard is not: growth would stop its coverage |
| Record verified groups in the catalog to resume a window | Adds a staging state to the publication protocol, the ledger and all of its models; shards give a restart point without one |
| Decode the count response as a stream | Unnecessary: a group is limited to 10,000 series, far below the 16 MiB limit |
| Drop the raw comparison or sample it | Weakens the durability contract |
| Compare one sample count of the whole stream with the sum of its groups | Scans every block of the stream again and can exceed the source's query limits; the series lists need the index only |
| A filtering proxy in front of the source | The archiver cannot see what the proxy leaves out |
| Read vmstorage backups ([ADR 0030](0030-bootstrap-from-vmstorage-backups.md)) | Useful to move the load off Hot, but the restored cluster is read through the same limits |

## Properties to add

Each work item adds its properties to `specs/properties.json` and states and
checks the model before the code changes.

| Property | Statement | Planned check |
| --- | --- | --- |
| Partition | For every tree and every valid shard set, each series is in exactly one leaf and one shard | Lean proof; differential test against stock VM |
| Group completeness | A window is published only with the packs of every leaf of one tree | `specs/lifecycle.qnt`, with a variant and a mutant that omit a group |
| One attempt for each stream | Concurrent workers keep the publication, ledger and lease properties | `specs/lifecycle.qnt` with two streams, and `spec/VmtierPublication.tla` |
| Safe selection | A pack or shard that is left out holds no series that the query matches | Lean proof or Quint model of the decision; differential test |

The Lean statement assumes that VictoriaMetrics evaluates a literal prefix
expression and its negation as complements. That assumption goes into the
registry. The stock-VM test and the comparison of the series lists check it.

## Work items

In order. Each one is useful without the next.

| # | Change | Effect | Contracts touched |
| --- | --- | --- | --- |
| 1 | Clip on arrival; separate limits for rows read and rows retained | For the target's sample rate, about 1,000 series for each 24-hour window, or 25,000 for one hour, instead of about 305 (derived) | Meaning of the sample limit, preflight fields |
| 2 | Decision tree and prefix predicates, with the proof and the stock-VM test | None alone | None |
| 3 | Groups inside a window, split on overflow | A stream is limited by time and by 1,024 packs | Metrics, preflight |
| 4 | Shards as sources, and a command that proposes a balanced set | Restart point and unit of parallel work | Configuration, catalog contract |
| 5 | Concurrent workers | Throughput | Configuration, metrics |
| 6 | Selection by shard and by the name range of a pack | Queries of one metric over long ranges | Catalog schemas, upgrade |
| 7 | Smaller normalized blocks | Short queries over long windows | ADR 0021 |
| 8 | Qualification | Evidence | Limits documentation |

## Qualification

Before the target uses this design, an isolated cluster that receives a part of
the real series must show:

- exact results against a stock cluster with the full history;
- archiving at twice the ingestion rate of that part, with the number of
  workers, the memory, and the added load on the storage nodes recorded for 6
  and 24 hours;
- recovery after the archiver is killed in the middle of a window;
- the index bytes and latency of the dashboards' real queries over 1 hour, 1
  day and 30 days.

The four scans of each block are the main risk for Hot. If the measured load is
too high, the choices are a longer window, an isolated copy of Hot, or one count
query instead of two; the last one is a change of the verification contract and
needs its own decision.

## Consequences

- Small deployments keep their configuration: a source without shards whose
  window fits one group behaves as today, except that item 1 admits more.
- An existing catalog cannot be sharded. The partition and the window are
  chosen once, before `catalog init`.
- A sharded tenant has as many streams as shards, in the catalog, in the
  metrics with a source label, and in compaction.
- The tenant's coverage advances at the speed of its slowest shard. A metric
  name is never divided between shards, so a very large metric sets a lower
  bound on the time of a window.
- Deduplication stays at 1 ms. Archiving a source that uses a longer interval
  is outside this decision.
