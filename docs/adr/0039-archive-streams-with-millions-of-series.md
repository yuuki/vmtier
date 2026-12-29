# ADR 0039: Archive streams with millions of series

## Status

Proposed, except for items 1 to 7, which are implemented. The [work items](#work-items) are
separate pull requests, each with its own model change and checks. The numbers
marked "derived" are arithmetic, not measurements, and the design must pass the
[qualification](#qualification) before anyone relies on it.

## Context

The target is one tenant on one source with 13 million active series and
700,000 samples/s before replication, two Hot replicas, and native blocks that
hold 2,000 to 8,192 rows. A series then has a sample about every 19 seconds.

A stream is a tenant and a source, and one window of a stream is exported,
verified and published as a whole. The fixed limits therefore apply to all
series of the tenant together. The table shows them before item 1:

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
- A binary index has 110 to 174 bytes for each series with one block, depending
  on the labels, and each further block adds 64 bytes.
- The raw response has 25 to 29 bytes for each sample, so its 128 MiB limit is
  reached at about 4.6 million samples, before the sample limit.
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

If Hot keeps only one sample each minute
([ADR 0040](0040-hot-deduplication-longer-than-1ms.md)), a series has 1,440
samples a day, and the same formula gives 1.0 to 2.9 M physical rows/s for 24
hours, 2.8 to 10 M for 6 hours and 15 to 60 M for one hour. The number of samples
falls to a third, but the reads fall much less.

The raw query and the two count queries make the storage nodes scan the same
blocks again, so the storage nodes see about four times these rates. One day
has 60 billion samples: about 18,000 units of the size that one raw response
can hold, if the units are three quarters full. At twice the ingestion rate,
the load on the storage nodes is also twice as high, about eight times the
table.

### What the object store allows

The bucket is a limit of its own. The
[standard plan](https://manual.sakura.ad.jp/cloud/objectstorage/about.html) that
the [examples](../../examples/serve-sakura.json) use allows for each bucket 100
requests per second, 10 million objects and 10 TiB. A request above the rate gets
HTTP 429, and an upload above the size or the count gets HTTP 403
([FAQ](https://manual.sakura.ad.jp/cloud/objectstorage/faq.html)). The provider
can raise the size and the count on request, but documents no way to raise the
rate. All processes of a catalog share the bucket and its rate.

A pack is two objects and four requests: two uploads and two reads back.
Multipart uploads and the deletes of garbage collection add requests. The provider
also names a limit of 100 concurrent requests. How reads behave in a bucket that
has reached its size or count limit is not documented, and the provider can
decline to raise a limit; both belong to the qualification. With
one pack for each group, and 1.7 bytes for each sample as in the measurement
above, the target needs (derived, one source, without compaction):

| | Target sample rate | One sample each minute |
| --- | ---: | ---: |
| Packs a day | 18,000 | 5,500 |
| Requests per second to archive, average | 0.8 | 0.3 |
| Days until 10 million objects | 280 | 900 |
| Days until 10 TiB | 110 | 350 |

- **Archiving fits the rate**, also at several times the ingestion rate.
- **Queries do not fit it by themselves.** Every selected pack costs a request for
  its index and at least one for its blocks. The default budget of 80 requests
  per second gives a query of 30 seconds at most 2,400 requests, and with two
  replicas each has half of that. The limit of 4,096 packs is above both. A query
  also reads its packs one after the other today, with one request in flight, so it
  reaches 2,400 requests only if each takes less than 12.5 ms. At 50 ms it is about
  600. One
  metric with 500,000 series has about 680 packs a day, so its indexes alone use
  up that time after four days.
- **The object count and the size are limits of retention.** When one is reached,
  uploads fail and coverage stops, although reads continue.

## Decision

### 1. Bound what is retained, not what is read

The normalizer clips each exported block when it arrives and retains only its
rows inside the window, still encoded. Two limits then bound memory:
`MaxInputBytes` the encoded bytes that are retained, and `MaxSamples` the
deduplicated samples that the verifier holds, checked before a pack is emitted.
Rows that are read and dropped cost time only. The rows and the native bytes
read get separate, higher limits, and the attempt deadline still applies.

The expected size of the raw response joins the limits that are checked before
the first upload, so that a response that cannot fit does not waste an upload.

The exported form (`archive_normalization: "off"`, and the fallback for a
window that cannot be normalized) stores whole blocks and keeps today's limits.

### 2. Allow time to publish

Today the archiver's eligible end and the reader's required end are the same
formula. When a window becomes eligible, every query that reaches it fails until
it is published, although Hot still has its samples, and `/ready` fails too. That
is short for a small window. For a 24-hour window that is archived at twice the
ingestion rate it would be about 12 hours of every day, and a shorter window
gives the same share of the time.

A publication allowance `G` separates the two:

    eligible_end(now) = floor((now - H) / w) * w          (unchanged)
    required_end(now) = floor((now - H - G) / w) * w
    R > H + G + s + w

Until `G` has passed, Hot answers for a window that is not published, which the
retention inequality guarantees. `G` must hold the time to archive one window of
all shards, the time of the largest shard once more, because an interrupted
attempt starts again, and the outage of the archiver during which queries must not
fail.
The setting is `publication_allowance`. The default is zero, the earlier behavior. `spec/lean` proves the new
inequality before the code changes.

`G` does not give the archiver more time before data is lost. A window must be
committed within `R - H - s - w` after it becomes eligible. After that its
samples are too close to expiry, and the coverage of the stream stops for good.
At the minimum of the inequality that moment is the end of `G`, so a deployment
needs a reserve above the minimum in which an operator can act.

The allowance must not hide an outage, which is why
[ADR 0009](0009-load-balancer-check.md) refused a grace period for `/ready`.
Readiness and queries use the required end. The lag metrics use the eligible end
and therefore count a late window from the start. They also count a window that is
being archived normally, so an alert needs a duration. Operators must alert on them
and on the existing `vmtier_retention_headroom_seconds`. This amends ADR 0009. The
allowance is not part of the catalog contract: it only delays when a process
requires a window, so it can change at a restart. Raising it together with the Hot
retention after samples have expired would hide their loss, and vmtier cannot detect
that ([operating rule](../serve.md#changing-the-allowance)).

### 3. Split a window into groups of series

A window is exported and verified in groups. Each group has its own export, raw
comparison and count checks, with the limits above applied to the group.

- The groups are the leaves of a decision tree. A node splits its series
  by one label and a set `P` of nonempty literal prefixes: one child has the
  series whose value starts with a prefix in `P`, the other child has all the
  others, including those without the label. The leaves therefore contain every
  series once, if the source evaluates the selector and its negation as
  complements.
- Only `label=~"(p1|p2|...).*"` with quoted literals, and its negation, is
  used, because arbitrary regular expressions are not complementary in stock
  VictoriaMetrics. Prefixes are valid UTF-8 and end at a character boundary. They
  have no U+FFFD, which the regular expressions of the source also match for an
  invalid byte, and none of the bytes 0, 1 and 2, which the index escapes: with
  several alternatives its search then also finds values with another of these
  bytes. They also do not have the four characters `\x00`, `\x01` or `\x02`, such
  as in the path `C:\x01`: the source rewrites this text in a regular expression and
  then looks for `\x001`. The groups stay complements in that case, but the
  archiver would refuse the exported series as outside of their group, in every
  attempt. A differential test found the second case, and a review the third. The
  label `__graphite__` is never used, because stock VictoriaMetrics gives it
  another meaning. The predicate is added to both branches of the `or` selector
  that also names series without a metric name.
- The complete selector must fit `-search.maxQueryLen` (16 KiB by default). A
  long selector is refused before the first request. Whole metric names as prefixes
  reach the limit with a few hundred names, so a tree uses the shortest prefixes that
  divide the names. The query is part of the URL, where the encoding can make it more
  than twice as long; a proxy between the archiver and the source must accept that.
- Only labels of the form `[a-zA-Z_][a-zA-Z0-9_]*` divide series, because other names
  need an escape in a selector. A label such as `service.name` is not used.
- A tree splits by `__name__` first, and by another label only where one name is
  known. Otherwise every pack would span all names, and selection by name would
  not save anything. A prefix also matches longer names that appear later. This
  costs reads and not correctness, because selection uses the recorded names.
- A window starts as one group, so a small stream is exported as before. The first
  tree comes from the first limit that this group exceeds. The splits come from
  the series counts of the source's index
  (`/api/v1/status/tsdb` for the day, by name and then by one label), which reads
  no samples. The source caps that list at 1,000 names by default, so it is a
  guess. All names that it leaves out can share the prefix of the listed ones, so
  a split must divide the listed names: a part that has only unlisted names can be
  empty, and its sibling is then the same group again. The counts are of one day;
  a group that the first day of the window does not divide is looked up on the later
  ones. A window whose source refuses the counts fails with both errors; the
  request for the first split has no selector, because the source limits only the
  series that a selector matches.
- A group is split when it exceeds a limit that depends on its size: samples,
  retained bytes, 10,000 series, the raw or the count response, a size limit of
  the source, or its own deadline. The number of parts follows from the counts
  of the index, or is two without them, and the number of split attempts is
  bounded. A split after a deadline is not kept, because a slow source looks like
  a large group; the present code does not split after a deadline at all. A series that exceeds a
  limit alone, or series that differ only in bytes that cannot be used, fail the
  window. Every other error fails the window and never splits.
- Other splits are kept after a failed attempt, so that a retry makes progress.
  The groups for the next attempt come from the sizes that were verified last,
  also in a failed attempt: the two sides of a node are merged again if they use at
  most 60% of every limit together. The rest is left for growth. The first split of
  a window can be far too fine, because the index says nothing about the samples or
  bytes of a series. The groups that are left are therefore merged in the same
  attempt, before their export, when the groups before them prove small. This is a
  guess that can cost an export, and a wrong one halves the number of groups that
  the next one can merge. After an attempt that ran out of packs the limit is 90%,
  because fewer groups are then worth more than room for growth.
- A merge never makes a window fail for good. The limits of the source are not
  known, and an error such as a timeout of one query does not say that the size
  caused it. A merged group that fails is therefore taken apart: in the same attempt
  after a size limit, or if one of its series would force all of them into the
  exported form, and for the next attempt after another error. The failed
  group is not formed again for 24 complete builds. If the sizes of its parts were
  known, the load up to which groups are merged is lowered below that of the
  failed group. It is raised by half after 24 complete builds, and after each new
  failure the wait doubles, up to 1,536. A refusal of single groups would not be
  enough: all of them would end together, and every group would fail again.
- After a restart the indexes of the last published window give the sizes of the
  series and their names, from which the groups are computed again; a shared pack
  does not record its groups. All of this is a hint: a wrong tree costs time or
  fails the window, and never makes a wrong one.
- A failed attempt at a divided window leaves the packs that it uploaded in the
  object store. The delay before the next attempt therefore doubles with each such
  failure of the stream, up to one hour.
- The archiver evaluates the predicate of the group on every exported series,
  and rejects a series outside its group. As each series is in one group only,
  this also excludes a series in two groups.
- A group whose normalization fails falls back alone.
- **Verified groups that follow each other in the tree share a pack**, up to the
  limits of a pack: 64 MiB and 10,000 series. A pack holds only verified groups,
  and never those of two shards. Only the last pack of a group is joined: the
  others are full, and are uploaded before their group is verified, as before.
- The groups of a tree are almost in the order of the metric names, but the second
  child of a node holds all other names, so its groups can lie on both sides of
  the first child. The name range of a shared pack can then cover names that it
  does not hold. An order check of the names would not prevent that, because it
  does not see the names between two packs. In simulations such a check cost up to
  38% more packs, and changed the index reads for a name little. There is none.
- With full packs the target would have about 1,600 packs a day instead of 18,000, a
  tenth of the objects and of the requests. With one sample each minute the limit
  of 10,000 series comes first: about 1,300 instead of 5,500, a quarter. These are
  lower bounds, because a pack is joined as a whole and never divided. Simulations
  with 3 million series gave 338 packs where 300 is the least for a 24-hour window
  with one sample each minute. For windows of one hour the groups are almost as
  large as a pack, and the join saves only about a sixth.
- The cost is that a query of a small metric reads the index entries of its
  neighbors, up to 1.7 MB for each pack, or about 4 MB with the smaller blocks of
  section 7. The target size is first that of the pack limits. It becomes a
  setting if the qualification finds from the requests and the index bytes of real
  queries that another one is better.
- A pack with rows outside the window, as the exported form of a group can have
  them, is not shared. The shared pack and the last pack of the group that is being
  built stay in memory. While a full pack of that group is uploaded and read back,
  four payloads are in memory for each worker, about 270 MiB at the default limits.
  A window that is not divided holds no pack back.
- An upload of a shared pack that fails, fails the window: the groups in it are
  verified, but not stored.

The window is still published by one catalog transaction after every group is
verified and every object is read back. The durability contract, the ledger and
the publication protocol do not change.

**What the checks cannot see.** The export, the raw comparison and the counts of
a group use the same selector. If the source left a series out of a predicate
and also out of its negation, no check of the window would notice. This design
handles that as an explicit assumption about stock VictoriaMetrics, not as a
verified property. No counterexample was found for the restricted selectors. The
evidence is a differential test against the pinned stock release with generated
labels, repeated for every change of the pin, and an audit command. The audit
takes the metric names of the source without any group or shard selector, lists
the series of each name, and compares them with the published indexes. It runs
apart from publication, while Hot still holds the window. The lists are only
candidates: the index has day granularity and is filled for the next day in
advance, so each difference is confirmed with a sample count of that series. A
name with more than `-search.maxSeries` series (30,000 by default) is divided by
the values of its other labels, with equality filters only, and series without a
name need a request of their own. If a list lacks a published series or is
shorter than the index statistics of the source, the audit is incomplete and
fails instead of reporting no difference. It cannot detect every list that a
source with lowered limits cuts. The command is `vmtier audit`
([operations](../operations.md#audit-the-series-of-published-windows)).

### 4. Split a source into shards that the contract records

Groups alone are not enough: a window of the target needs about 1,600 packs
even when groups share them, above the limit of 1,024, and a restart would lose
the work of a whole window. A source can therefore be
declared with a fixed set of shards. A shard is a source of the contract: it has
its own ID, coverage and publications.

- The shards of a source are the leaves of one decision tree of the same kind as
  above. The contract stores the tree and the fingerprint of the URL as separate
  fields, and the catalog rejects a tree whose leaves are not exactly the
  declared shards. The fingerprint of each shard also covers the whole tree, so
  every existing comparison of contracts refuses a configuration with another
  tree. A second label can divide a very large metric between shards.
- The fields are left out for a source without shards, so that existing contracts
  and their comparison do not change. An older release rejects the unknown
  fields, so it cannot serve a sharded catalog as if it were complete.
- A configuration declares the tree at the source (`shards`), so it names all
  shards or none. The IDs are derived: `hot.0003` is the fourth leaf of the source
  `hot`. A base ID is not a stream. The archiver and the readers use the configured
  tree only after it equals the tree of the stored contract.
- A source with all its shards can be added to a catalog. The catalog refuses to add
  a second source with the URL of a sharded one, because its series would be archived
  twice. It compares fingerprints, so it does not notice another spelling of the URL. The series of a shard may be divided further, so its own selector is
  limited to half of the bytes of a selector, 7,680. A contract with shards is
  limited to 1 MiB, the size up to which both backends read it.
- The tree cannot change later. A shard that grows gets more groups, **up to
  1,024 packs for each window**: about 750,000 series at the target's rate, 24
  hours and one pack for each three-quarter-full group, and more where groups share
  packs. Beyond that its coverage stops, and only a
  new catalog can divide it, unless a later schema raises the limit. Metrics show the packs of the
  largest shard, and the proposed tree must leave a reserve.
- The coverage of a tenant is already the minimum over its sources, and a query
  over a required range that one source has not archived already fails.
- The limit of 100 sources rises to 1,024, and a contract has at most 10,000
  tenant/source pairs, as before. With 256 shards, a 24-hour window of
  a shard has about 70 groups and takes about 7 minutes on one worker, so
  `service.archive_timeout` must be well above its default of 2 minutes
  (derived).
- The shards of a source share its failures. After three shards in a row that time
  out, the archiver leaves the others for the next pass, which begins with them.
  Otherwise a source that hangs would delay the healthy ones by one timeout for each shard.
- The audit covers all shards of a source together: it finds series through metric
  names, not through the selector of a shard. Compaction skips
  the windows of a large shard and merges those of a small one, so the audit goes by the
  shortest windows. A series of a longer window counts as published in the ranges that
  one of its blocks touches. It also reports series that are in a shard whose conditions they do not meet.
- `vmtier shards` proposes the tree. It divides the series by the index statistics
  of one day like the archiver divides a window, but down to 250,000
  series, a third of what the packs of a window hold without sharing. The
  statistics list only the 1,000 largest names or values, and of equal ones the first in
  their order. The archiver takes them for a sample, which costs it only time. A tree is
  permanent, so here the names that are left out come from the list of all values, with
  equal shares of the other series. Each part is counted again,
  and divided further if it is too large. A single metric is divided by the label with the
  fewest values that are small enough, because they change less. One tree serves all tenants, so the tenant
  with the most series in a part decides. The result is a proposal: the command writes no
  configuration, and measures a tree that an operator changed.
- The command also sends a query with the longest selector of the archiver,
  because a lower limit of the source would show only when a shard is first divided.
- History import refuses shards at first, because they share one URL, and manual
  backfill refuses a window above its present limits. Both stay limited until
  they work group by group. Compaction already skips spans of this size.

### 5. Archive shards concurrently

A bounded number of workers (`service.archive_workers`, 1 to 16, default 1) archives
different streams of one pass. One stream never has two attempts at a time. Catalog publications are serialized, because
each one names the generation that it expects, and no object I/O moves into a
transaction. After an ambiguous commit, the publisher reloads the generation and
the coverage before it publishes the finished work of any other worker. The
retention check runs again after an attempt has waited for its turn to publish.
When the lease is lost, all workers are canceled and have ended before a new
pass starts. The memory limit is the group limit, and one pack under construction,
or two copies of it during the read-back, times the number of workers.

Workers share the S3 budget with queries, collection and compaction. The budget
queues 64 requests and refuses more, and each worker waits for one request at a
time, so the number of workers must stay far below the queue: at most half of the
share of one process. An upload holds one of the concurrent requests until it ends.
The workers must be fewer than these, so that a query always finds a slot that no
upload holds. The configured rate
of all processes together stays below the rate of the bucket, with room for
retries: 80 of 100, which PostgreSQL deployments already divide by
`service.max_replicas`.

One worker verified about 540,000 to 580,000 samples/s, less than the target
rate. The goal is twice the ingestion rate, so that the archiver can catch up;
that needs three such workers without a reserve for uploads and splits, so four
or more (derived).

Measured with 80,000 series in 8 shards of about the same size, one sample every 15
seconds, two replicas and a window of one hour, on 4 cores that also ran the stock
cluster: 810,000 samples/s with one worker and 1,290,000 with two. Three and four
workers were not faster, probably because the cores were busy. The peak RSS of the
process grew by about 105 MiB for each worker. How many workers the target needs is
for the qualification.

A pass takes one window of each stream and ends with its last one, so workers can be
idle at its end. That is simple and keeps compaction and garbage collection between
passes. Shards of about the same size lose little by it.

The properties are in a model of their own, `specs/workers.qnt`, and not in
`specs/lifecycle.qnt` with two streams, as first planned. The catalog, the ledger and
the lease already have a check with two concurrent attempts
(`lifecycle_two_archivers`, and `spec/VmtierPublication.tla`); a second stream
would multiply their states. New are the generation that the workers share and the
order of their steps, which need no objects. The model also states the rule "after an
ambiguous commit, reload coverage first", which no model had.

### 6. Select only packs that can match

Without a change, a query reads the index of every pack in its range.

- **Shards** (implemented). A filter group of a query can list the values that a label
  has: an exact value, or a regular expression of at most 100 alternatives. `Select`
  leaves out a shard if the listed values of every group contradict its conditions.
  This holds for every label by which the tree divides, not only for `__name__`,
  because the proof is the same and a tree divides a large metric by another label.
- **Packs** (implemented). The catalog records the smallest and largest native `__name__` of
  each pack. The reader does not read a pack whose range cannot match. This needs
  new schemas (SQLite 6, PostgreSQL 7).
- The range decides results, so it is protected like the other pack fields: it is
  covered by the publication digest, and absent from the digest of older windows.
  It is stored as bytes and compared in Go, because a name can hold bytes that a
  PostgreSQL `TEXT` rejects and its collation is not byte order. An unrecorded
  range is different from an empty name, and its pack is always read. So is a pack
  with a name above 256 bytes, which has no recorded range. Compaction
  and backfill write it, and backup, restore and import carry it.
- Packs are left out after the rows of a window have been loaded and its count
  and digest checked. The plan byte limit bounds the loaded rows, and the limit
  of 4,096 packs the packs that remain. A row of a pack takes about 700 bytes of it, so
  the 16 MiB of a query are enough for about 24,000 packs (14,700 with the longest names).
- With 80,000 series of 160 metrics in one window of a stock cluster, a query of one
  metric needs 1 pack of 8, with 8 shards and without shards (counted from the recorded
  ranges).
- Leaving out a pack or shard must be provably safe: any other filter selects
  everything. For shards this is `left_out_holds_no_match` in
  `spec/lean/VmtierGroups.lean`. The decision uses the tree in the contract of the
  same snapshot.
- For a shard that is left out, only its coverage is compared with the required
  end, and its windows are not loaded. They could not change the answer, so this
  narrows the check of [ADR 0037](0037-selection-requires-complete-coverage.md) to
  the shards that are read. Loading them would exceed the limit of 4,096 windows
  after 16 days with 256 shards.
- The windows of all selected shards come from one bounded query, their packs from
  a second one, and a range behind all coverage loads none (implemented with item 4).
  Before, each source needed two statements and each window one. With 256 shards a
  selection of 257 windows takes 3 ms instead of 15 ms on SQLite, and 21 ms on
  PostgreSQL with a delay of about 1 ms for each message. It sends 12 messages, whatever
  the number of shards. A query that only Hot answers takes 0.5 ms instead of 10 ms on SQLite.

- **Indexes of one query are read in parallel** (implemented), with a small bound
  below the requests in flight of the budget. Without this the latency of the store,
  not its rate, decides how many packs a query can read.
  - While a query uses one pack, it starts the index reads of the next ones, and it
    takes the results in the order of the packs. So answers and errors stay the same.
  - All queries together start such a read only while fewer than 8 of the 16 shared
    reads exist, and fewer than half of the requests in flight and of the queue of the
    budget. The rest
    remains for the reads that a query waits for, one for each of the eight queries of
    the stock server. If the shared reads leave no room, the query starts no read
    ahead, and if the queue of the budget is full, the read ahead is dropped. In both cases
    the query reads the index in its turn, as before. The model is `sharedread_ahead` in `specs/sharedread.qnt`.
  - A read ahead is charged when it starts, and starts only if it fits. A query that
    would exceed `max_query_bytes` gives up its reads ahead first, so they never make a
    query fail. A query whose indexes alone exceed the limit fails without a request.
  - Measured with 100 packs, an S3 server with a fixed latency and the default budget of
    80 requests/s and 8 in flight: the indexes take 1.4 s instead of 5.1 s at 50 ms, and
    2.7 s instead of 10.1 s at 100 ms. The rate alone allows 1.25 s.
- **A query is refused before its first read when it cannot finish** (implemented). The
  plan knows its number of packs. If the indexes that are not cached need more requests
  than the budget admits before the deadline, the query fails with the reason
  `request_budget` instead of a timeout that has used up the rate for all others. The
  plan does not know which packs hold a matching series, so it counts only the indexes.
  After matching, the check runs again with the reads of the blocks of that pack.
  - The estimate is a lower bound: it counts only the pacing of the requests of this
    query, and not the queue, other traffic, retries or the latency
    (`s3budget_estimate` in `specs/s3budget.qnt`). So a query that is not refused can
    still time out, and one that is refused could finish only if another query read the
    same objects for it.
- **Blocks of the next packs are read ahead too** (implemented, [#175](https://github.com/yuuki/vmtier/issues/175)).
  With only the indexes ahead, a query that reads blocks of every pack still waited for
  one block range after another.
  - While a query waits for the blocks of one pack, it selects the blocks of the next
    packs whose indexes have arrived, and starts to read their ranges. It does so in the
    order of the packs, and takes the results in that order.
  - Such a query ends exactly as one that takes one pack after another: with the same
    blocks, the same refusal for its bytes or its number of blocks, or the error of the
    same pack. Its deadline and the refusal for the request budget depend on time, so they
    are not part of this rule. Work ahead only must not make that estimate stricter. A failure of a later pack is reported in the turn of that
    pack. A later pack that does not fit into the limit waits for its turn, and a query
    that needs the room gives up all its work ahead. The model is
    `specs/readahead.qnt`; its pack has one range, and it leaves out the request budget.
  - A later pack is selected only if 4 MiB of `max_query_bytes` remain, and a range is
    started ahead only if 8 MiB remain. So the blocks of later packs leave the current
    range the room for its gaps. Indexes that are only read ahead can still take that room,
    as before. A query whose limit is nearly used reads one pack after another.
  - The first later pack that does not fit ends the selection ahead for the rest of the
    query, so at most one index is decoded twice. A JSON index is decoded ahead only if 16
    times its size fits, because its decoder needs the memory before the query can charge it.
  - The ranges share the limits of the indexes above, so all queries together still read
    at most 8 objects ahead. The queries that run divide them, and each may have at least
    one. Without this rule a query of 160 packs held all of them: a query of 20 packs next to
    it took 2.4 s, instead of 0.8 s when only indexes were read ahead. With the rule it takes
    1.1 s (80 requests/s, 32 in flight, 20 ms). It stayed slower than before, because the long
    query used more of the same rate. The order of waiting requests in
    [ADR 0042](0042-order-of-waiting-s3-requests.md) reduces it to 0.75 s.
  - The parsed indexes of several packs can be held at a time. Each is charged until the
    query has read the blocks of its pack.
  - Measured with the server and the budget above, 100 packs with one block each, and no
    cache, so 200 requests, of which the rate alone allows the last after 2.5 s:

    | Latency | Only indexes ahead | Blocks ahead too |
    | ---: | ---: | ---: |
    | 20 ms | 3.0 s | 2.6 s |
    | 50 ms | 5.9 s | 3.0 s |
    | 100 ms | 10.9 s | 5.2 s |

    At 100 ms the limit is the 4 reads that one query may have at a time, half of the 8
    requests in flight. The latency of real S3 was not measured.

### 7. Use long windows, with smaller blocks

The recommendation for the target is a 24-hour window, because of the table
above, unless the qualification shows that 6 hours is affordable. The window
cannot change afterwards. With a 24-hour window, `G` must be at least 12 hours
plus the outage to tolerate.

The reader charges 32 bytes for each row of a whole block, so a one-hour query
of a 24-hour block pays for a day. The normalizer therefore has a limit of rows for
each stored block, the setting `max_block_rows` (implemented). This relaxes the rule of
[ADR 0021](0021-lossless-window-normalization.md) that a normalized series has no
more blocks than its export: a limit below 8,192 adds at most one block for each full
block. The normalizer first encodes the blocks of the default size, and then divides
them without a change of their decimal scale. A part that is encoded for itself can get
another scale, for which its values do not come back exactly, and one block became
thousands in a constructed case. Compaction keeps the same limit, because it would join
the blocks again.

Each block costs 64 bytes in the index, and a query reads the whole index of a pack to
find one series. So smaller blocks help queries that return many series of a short
range, and hurt those that search few series in a large metric. The blocks of series with
the same sample interval end at about the same time, so a query that crosses such a time
pays two blocks for every series. How many series fit therefore depends on the start of
the query. Computed from the charges for the blocks and the index of a 24-hour pack with
1,000 series, as the number of series that fit in 128 MiB, for the worst start of the
query and (in parentheses) for the average charge over all starts:

| Sample interval | `max_block_rows` | Index, bytes for each series | Data, bytes for each series | 1 hour | 6 hours | 24 hours |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 15 s | 8,192 | 92 | 14,235 | 670 (670) | 670 (670) | 670 |
| 15 s | 2,048 | 220 | 14,979 | 930 (1,810) | 930 (1,170) | 660 |
| 15 s | 1,024 | 412 | 15,603 | 1,840 (3,130) | 1,220 (1,580) | 650 |
| 15 s | 512 | 796 | 16,355 | 3,540 (4,900) | 1,780 (1,890) | 630 |
| 60 s | 8,192 | 92 | 3,770 | 2,640 (2,640) | 2,640 (2,640) | 2,640 |
| 60 s | 1,024 | 156 | 3,951 | 2,600 (4,240) | 2,600 (3,330) | 2,600 |
| 60 s | 512 | 220 | 4,086 | 3,590 (6,930) | 3,590 (4,500) | 2,550 |
| 60 s | 256 | 412 | 4,340 | 6,780 (11,400) | 4,550 (5,840) | 2,430 |

A dashboard must stay below the first number, or some of its queries are refused as its
range moves. While a query reads a pack, it also pays 192 bytes for each block of the
series that it finds there.

Smaller blocks have three more costs. They are encoded twice, which added about 0.1
seconds of CPU for each million samples. Each block counts 256 bytes toward the bound of a
pack's index, so a pack of long series can hold fewer than 10,000 series (4,900 with a
sample each minute and 128 rows). And they count toward the bounds of a window, which can
therefore refuse one that is already close to them.

The default stays 8,192, which changes nothing for existing deployments; windows of one
hour rarely have a series with more than 1,024 rows. For the target, 1,024 with a sample
every 15 to 20 seconds, or 512 with one each minute, are the starting points of the
qualification. The setting can change at any restart and applies to new windows.

Smaller blocks alone would multiply the requests. The blocks of one series follow each
other in a pack, so a short query of a metric would select one block of each series and
skip the others, and the reader merged only exactly adjacent blocks: one request for each
series. The reader therefore reads small gaps with the blocks around them (implemented):

- A range includes a gap of at most 256 KiB, and still has at most 4 MiB. At 80
  requests/s a request costs 12.5 ms of the budget and one round trip, more than the
  transfer of a gap if the link has more than about 21 MB/s for all queries together.
  Slower links lose: 8 concurrent queries of every 18th series took 21 s instead of 12 s
  at 10 MB/s, and 4.3 s instead of 11.7 s at 50 MB/s. In that worst case the store sent
  16 times as many bytes.
- A range also passes over a cached block, and reads it again. Otherwise a dashboard whose
  window moves to the next block would need one request for each series again.
- The gap is not verified, cached or decoded, because nothing uses it. A damaged block
  that no query selects does not fail a query, as before.
- The gap is charged to the query while its range is held. All gaps of a query together
  are at most `max_query_bytes`, so apart from retries and index reads that it
  repeats, a query reads at most twice its limit from the store. Without room the blocks are read apart, so a gap never makes a query fail.
- Measured with a 24-hour pack of 2,000 series (16 MB) and a query of every tenth
  series, S3 without latency and 80 requests/s: 4 requests and 0.08 s instead of 200
  requests and 2.7 s, for 14 MB more to read.

## What queries still cannot do

These limits exist today. The design does not remove them, and they decide
whether the target is useful for dashboards (derived, target sample rate):

| Query of Cold data | Limit at 128 MiB | At the maximum of 1 GiB |
| --- | ---: | ---: |
| Series with raw samples over 1 day | 900 | 7,200 |
| Series with raw samples over 30 days | 30 | 240 |
| Size of the metric in which one series can be found, 1 day | 770,000 series | 6 million series, if the requests allow it |
| The same over 30 days | 26,000 series | 100,000 series |

- The first two rows hold only for metrics below the last two. Finding a series
  reads the index of its whole metric, 174 bytes for each series and day. With the smaller blocks of section 7
  the index is about 2.5 times as large (1,024 rows, at the target's rate), and the limits at 128 MiB fall accordingly.
  Recording the range of a second label for each pack could raise them.
- The requests are a further limit for data that is not cached: at most 2,400
  indexes, or 1,200 packs with one block read each, in 30 seconds at the default
  budget, half of that with two replicas, and less when the latency is high. With
  a pack for each group, 1,200 packs hold about 900,000 series of one day, so this
  limit comes before the 1 GiB. Shared packs raise it.
- With one sample each minute (ADR 0040) the first two rows are about three times
  as high.
- Label names, label values and series lists read blocks like a query. Without a
  metric name they select every pack and are refused.

Long ranges over many series need another change, such as downsampling (#46) or a
reader that returns results as a stream. That is a separate decision, and it is
needed before dashboards over weeks can use Cold data at this size.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Shorter windows | The same blocks are read for every window: 16 to 60 million physical rows/s at one hour |
| Only raise the limits | One hour of the target is 2.5 billion samples; the verifier alone would hold 40 GB |
| Groups without shards | Needs more than 1,024 packs in one publication, also with shared packs, and a restart repeats the whole window |
| Shards without groups | The partition is fixed, but the size of a shard is not: growth would stop its coverage |
| Record verified groups in the catalog to resume a window | Adds a staging state to the publication protocol, the ledger and all of its models; shards give a restart point without one |
| Decode the count response as a stream | Unnecessary: a group is limited to 10,000 series, far below the 16 MiB limit |
| Drop the raw comparison or sample it | Weakens the durability contract |
| Compare the series lists of the stream and of its groups before each publication | The list of a shard uses the shard's own selector; new series of the same day make the lists differ; `-search.maxSeries` and the 5-second limit of the labels API apply |
| Compare one sample count of the whole tenant with the sum of its groups | Scans every block again and exceeds the source's query limits |
| Larger groups that hold encoded blocks and compare the raw response as a stream | Not rejected. It could give several times fewer groups and packs, and also a larger limit for a shard. Item 1 should measure it, including the load on the source |
| A filtering proxy in front of the source | The archiver cannot see what the proxy leaves out |
| Read vmstorage backups ([ADR 0030](0030-bootstrap-from-vmstorage-backups.md)) | Useful to move the load off Hot, but the restored cluster is read through the same limits |

## Properties to add

Each work item adds its properties to `specs/properties.json` and states and
checks the model before the code changes.

| Property | Statement | Planned check |
| --- | --- | --- |
| Partition | For every tree, each series is in exactly one leaf, given complementary selectors | Lean proof |
| Complementary selectors | Stock VictoriaMetrics returns each series for exactly one of a prefix selector and its negation | Assumption; differential test against stock VM, audit command |
| Group completeness | A window is published only with the packs of every leaf of one tree | `specs/groups.qnt`, with a variant for each way to lose or repeat series, and mutants. The attempt of `specs/lifecycle.qnt` has one pack, and more would multiply its states |
| One tree | The archiver and every reader of a catalog use the tree of its contract, and another tree is refused | Go tests of every comparison, with a mutant |
| No gap during the allowance | A range that Cold does not have yet and that is not required is still in Hot | Lean proof in `spec/lean` |
| One attempt for each stream | Concurrent workers keep the publication, ledger and lease properties, also after a lost lease, and waste no finished window | `specs/workers.qnt` for the pass, with a variant for each rule, and mutants; `specs/lifecycle.qnt` (`lifecycle_two_archivers`) and `spec/VmtierPublication.tla` for concurrent attempts on one catalog |
| Safe selection | A pack or shard that is left out holds no series that the query matches | Lean proof or Quint model of the decision; differential test |

## Work items

In order. Items 1 and 2 are useful alone, with limits: a window that only item 1
admits can exceed the default budget of one query (about 700 series with a sample
every 15 seconds and a 24-hour window), and one above about 2.5 million samples
cannot be backfilled or compacted with a neighbor of its size. The target needs
items 1 to 7.

| # | Change | Effect | Contracts touched |
| --- | --- | --- | --- |
| 1 | Clip on arrival; separate limits for rows read and rows retained; raw size checked before upload | For the target's sample rate, about 1,000 series for each 24-hour window, or 23,000 for one hour, instead of about 305 (derived) | Meaning of the sample limit, preflight fields |
| 2 | Publication allowance, and lag metrics from the eligible end | Queries keep working while a window is archived | Timing contract, configuration, readiness, metrics |
| 3 | Packs that several groups share. Decision trees, their first guess and groups inside a window, with the proof, the stock-VM test and the audit | A stream is limited by time, by 1,024 packs and by 4,096 exports in one attempt | Metrics, preflight, commands |
| 4 | Shards in the contract, one selection query for all of them, and a command that proposes a tree and checks the source's limits | Restart point and unit of parallel work | Configuration, catalog contract |
| 5 | Concurrent workers | Throughput | Configuration, metrics |
| 6 | Selection by shard and by the name range of a pack; parallel index reads; refusal of a query that the request budget cannot serve | Queries of one metric read few indexes | Catalog schemas, upgrade |
| 7 | Smaller normalized blocks; one request for near blocks | Short queries over long windows | ADR 0021, configuration |
| 8 | Qualification | Evidence | Limits documentation |

## Qualification

Before the target uses this design, an isolated cluster that receives a part of
the real series must show:

- exact results against a stock cluster with the full history;
- archiving at twice the ingestion rate of that part, with the number of
  groups and workers, the memory, and the added load on the storage nodes recorded for 6
  and 24 hours;
- recovery after the archiver is killed in the middle of a window;
- the index bytes, the requests and the latency of the dashboards' real queries
  over 1 hour, 1 day and 30 days, on a bucket of the provider, with archiving at
  the same time and no HTTP 429;
- the bytes for each sample of the real data, from which the size and the object
  count of the bucket follow for the planned retention.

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
- The tenant's coverage advances at the speed of its slowest shard.
- A catalog has one bucket, so its size and object count bound the retention of
  Cold. They are agreed with the provider, or `cold_retention` is set, before the
  target starts.
- Hot retention grows by `G`, and the flags of the source (`-search.maxQueryLen`,
  the series and duration limits) become part of the deployment requirements.
- What is archived stays deduplicated at 1 ms. [ADR
  0040](0040-hot-deduplication-longer-than-1ms.md) proposes how a Hot cluster with
  a longer interval can be archived. If Hot keeps one sample each minute, the
  target has 19 billion samples a day instead of 60, and with item 1 the numbers
  of groups fall to about a third.
