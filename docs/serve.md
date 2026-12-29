# Run the SQLite service

For an external catalog with renewable archiver ownership, see the
[PostgreSQL service guide](postgres-catalog.md). This guide remains specific to
the SQLite single-owner deployment.

`vmtier serve` runs the archiver, SQLite catalog, and Cold read gateway in one
process. They share one blob-store client and its S3 request budget. The catalog
is independent of S3: no conditional PUT, ETag CAS, or LIST-based discovery is used.

The service includes bounded pack rotation, incremental oracle verification,
capacity preflight, LRU caching, near-range reads, and query work admission.
It remains under development: the [first-release design](design.md) tracks workload,
provider, retention, ingress, recovery, and release qualification. The
[stage 2 validation](serve-validation.md) is historical evidence for its recorded
revision; new implementation and focused tests do not replace that provenance.
Garbage collection of failed attempts' objects, [Cold retention](#cold-retention),
and [window compaction](#window-compaction) are opt-in. This SQLite deployment has no automatic failover;
[PostgreSQL HA](ha-deployment.md) is the separate multi-instance option.

## Configuration and startup

Build using [getting started](getting-started.md). Copy [the Sakura configuration](../examples/serve-sakura.json)
and set the real bucket, fixed Hot-only source URLs, tenants, archive policy, and
window-aligned `coverage_start_ms`. The example deliberately has an invalid coverage
start and `lateness_enforced=false`; do not enable that assertion until all ingestion
paths actually enforce the lateness limit. Source data must still be queryable in Hot.
Run [capacity preflight](preflight.md) against representative busy windows before
initialization fixes their width in the catalog contract.

```sh
cp examples/serve-sakura.json serve.json
# Edit serve.json for your deployment before initializing the catalog.
```

Create the S3 bucket beforehand. Supply credentials through `AWS_ACCESS_KEY_ID`
and `AWS_SECRET_ACCESS_KEY`, plus `AWS_SESSION_TOKEN` when needed. The S3 client
reads these environment variables directly; it does not load AWS profiles or use
instance-role discovery. Never put credentials in configuration files or source URLs.

The service settings are:

```json
{
  "catalog": {
    "type": "sqlite",
    "path": ".state/catalog-sqlite",
    "id": "sakura-serve-001"
  },
  "service": {
    "archive_interval": "30s",
    "archive_timeout": "2m"
  }
}
```

This fragment belongs in the full configuration, not in a standalone file. Create
the durable parent directory, initialize the authority explicitly, then start the service:

```sh
mkdir -p .state
.bin/vmtier catalog init -config serve.json
.bin/vmtier serve -config serve.json \
  -listen 127.0.0.1:8489 -http 127.0.0.1:8490
```

Initialization takes the path and ID from the service configuration. Startup refuses
missing state, another owner, wrong identity, or a changed contract/blob locator.
Startup does not silently create a catalog or contact S3 before those checks.
Relative catalog and local blob paths resolve against the process working directory,
not the configuration file's directory. Use stable absolute paths for a supervised
service so startup and offline maintenance refer to the same state.

Keep the state directory on persistent local storage. The lock covers this directory
on this host, not another host or another directory targeting the same bucket.
Run only one owner for the bucket. No automatic failover is provided.

## Configuration reference

Configuration is one JSON object; unknown fields and trailing data are rejected.
Durations use Go syntax such as `30s`, `6h`, or `720h` (not `30d`) and must be whole
milliseconds. Time intervals are half-open, `[start,end)`, in UTC epoch milliseconds.
The table covers SQLite; PostgreSQL adds the catalog connection, lease, and replica
settings in its [configuration guide](postgres-catalog.md#configuration-and-lifecycle).

| Fields | Meaning and constraints |
| --- | --- |
| `catalog.type`, `catalog.path`, `catalog.id` | Use `sqlite`, a persistent local directory, and an explicit ID. IDs contain 1–128 ASCII letters, digits, `.`, `_`, or `-`; `.` and `..` are invalid. The initialized ID must match. |
| `store.type` | `s3` or `local`. Local blobs require `store.path`, distinct from the catalog directory, and no S3 fields or request limits. |
| `store.endpoint`, `store.region`, `store.bucket`, `store.prefix` | S3 location. Bucket is required. Omitted endpoint uses the AWS endpoint; omitted region is `us-east-1`; omitted prefix uses the bucket root. Custom endpoints are HTTP(S) origins without credentials, query, or path. The client uses path-style addressing. |
| `tenants` | 1–100 unique account/project IDs, for example `"1:2"`. |
| `sources` | 1–1,024 unique `{ "id": "hot", "url": "http://127.0.0.1:8481" }` entries, with at most 10,000 tenant/source pairs. A [source with shards](#sources-with-shards) counts once for each shard. Each URL is a Hot-only vmselect base URL covering all shards for that source. Requests go directly to it: vmtier follows no redirect and ignores `HTTP_PROXY`/`HTTPS_PROXY` for sources. IDs use the catalog ID character rules. The optional `shards` divides a source that is too large for one stream. |
| `archive_age`, `lateness`, `hot_retention`, `safety_margin`, `window` | Required timing policy: `H > L >= 0`, positive safety margin and window, and `R > H + safety_margin + window`, plus `publication_allowance` if it is set. `safety_margin` must also exceed the longest query plus the clock difference between the Hot nodes and the gateways. Set retention to match the actual Hot deployment. |
| `publication_allowance` | Optional duration, default `0s`: how long after a window becomes eligible queries and `/ready` may do without it, because Hot still answers for it. Requires `R > H + publication_allowance + safety_margin + window`. See [publication allowance](#publication-allowance). |
| `coverage_start_ms` | Required positive epoch milliseconds, divisible by the window width in milliseconds. Choose the earliest complete window still available from Hot; history before it is outside the coverage guarantee. |
| `lateness_enforced` | Must be `true` only after every ingestion path enforces `lateness`: Hot serves each accepted sample within `lateness` of its timestamp, on this host's clock, which includes Hot's delay between accepting and serving a write ([time contract](design.md#data-and-time-contract), [bounded-lateness deployment](bounded-lateness.md)). This is an operator assertion, not an ingestion control. |
| `cache_bytes` | Immutable raw index/block LRU cache allowance in bytes, including key/bookkeeping charges; omitted or zero disables retention. Maximum 256 MiB. Parsed indexes and shared-read buffers have separate accounting. |
| `disk_cache` | Optional [persistent index cache](#persistent-index-cache). Omit to disable. |
| `max_query_bytes` | Per-query read/decoded-work allowance in bytes; omitted or zero uses 128 MiB. Maximum 1 GiB, subject to the shared allowance below. This is not a process RSS limit. |
| `query_memory_bytes` | Shared query work reservations; omitted or zero uses 256 MiB. Must cover one effective `max_query_bytes` reservation, at most 8 GiB. See [query work admission](#query-work-admission). |
| `max_pack_blocks` | Optional per-pack block limit, 1–100,000; omitted or zero uses 100,000. Changes packing, not window capacity or the immutable contract. See [archive packing](archive-packs.md). |
| `max_block_rows` | Optional limit of the rows in each block that normalization, compaction or backfill encodes, 128–8,192; omitted or zero uses 8,192. A lower value helps short queries over long windows and enlarges the index. See [pack limits](archive-packs.md#pack-rotation-and-limits). |
| `archive_normalization` | Stored form of newly archived windows: `"lossless"` (default when omitted) stores one row for each sample that a query can return; `"off"` stores the exported blocks unchanged. It does not change the results of queries, the pack format or the immutable contract. See [normalized windows](archive-packs.md#normalized-windows). |
| `archive_index_encoding` | Encoding of the index of newly written packs: `"binary"` (default when omitted), a small index with label postings that queries do not decode completely, or `"json"`, the original encoding, which every query decodes completely. The setting does not change the results of queries, the block payload or the immutable contract, and readers accept both encodings in one catalog. See [index encoding](archive-packs.md#index-encoding). |
| `service.archive_workers` | Optional; the number of tenant/source streams that are archived at the same time, 1–16. Default 1. Fewer than the concurrent S3 requests of one process, and at most half of its queued ones. See [archive workers](#archive-workers). |
| `service.archive_interval`, `service.archive_timeout` | Default `30s` and `2m`; each accepts 10 ms through 24 hours. See [scheduling](#scheduling-and-publication). |
| `cold_retention` | Optional; omitted keeps Cold data forever. Whole milliseconds greater than `hot_retention`, up to `876000h`. Requires `service.orphan_gc_interval` and a `service.orphan_gc_min_age` of at least `10m`. See [Cold retention](#cold-retention). |
| `service.orphan_gc_interval`, `service.orphan_gc_min_age` | Garbage collection of failed attempts' objects; omitted interval disables it. The interval accepts 10 ms through 24 hours; the minimum age defaults to `24h`, accepts up to `720h`, and must be at least `archive_timeout`. With compaction or backfill, keep it longer than the age of the oldest catalog backup that may be restored ([backups, compaction, and backfill](operations.md#backups-compaction-and-backfill)). See [garbage collection](#garbage-collection). |
| `service.compaction_interval`, `service.compaction_window`, `service.compaction_min_age` | Opt-in scheduled [window compaction](#window-compaction); omitted interval disables it. `compaction_window` must be an exact whole multiple >= 2 of `window` (up to `720h`); `compaction_min_age` defaults to `24h` (up to `720h`). Requires `service.orphan_gc_interval` and `service.orphan_gc_min_age` of at least `10m`. |
| `store.requests_per_second`, `store.max_concurrent_requests`, `store.max_queued_requests` | Shared S3 limits; see [shared S3 budget](#shared-s3-budget). |
| `store.multipart_threshold_bytes`, `store.multipart_part_bytes` | Opt-in S3 multipart upload for large objects (`store.type = "s3"` and SQLite/PostgreSQL catalogs only); omitted or zero disables it. Threshold accepts 5 MiB–64 MiB (16 MiB recommended); part size defaults to `min(8 MiB, threshold)` and accepts `[5 MiB, min(threshold, 64 MiB)]`. See [ADR 0018](adr/0018-s3-multipart-upload.md). |

Initialization pins the coverage start, window, archive age, lateness, tenant set,
source IDs/URL fingerprints, 1 ms deduplication, and normalized blob location.
Tenants and sources can be [added](#add-tenants-or-sources); changing any other
pinned value requires rebuilding under a new catalog and object prefix. Backend
import commands preserve the archive contract and object location. Restarting
with a configuration the catalog does not cover fails. Shard topology behind a
source URL must also stay fixed, although the gateway cannot detect a topology
change.

Cache/query budgets, `max_pack_blocks`, `max_block_rows`, `archive_normalization`, `archive_index_encoding`, scheduling intervals, S3 limits, and S3 multipart thresholds can
change on restart. `hot_retention`, `safety_margin` and `publication_allowance` are validated runtime
settings rather than persisted contract fields; changes must still reflect the
real Hot policy and leave enough time to archive and recover. Before you raise
`hot_retention` or `publication_allowance`, read
[changing the allowance](#changing-the-allowance).

## Add tenants or sources

Stop `serve`, add the new tenants or sources to the configuration, keeping every
existing tenant and source unchanged, then add their streams to the catalog and
start `serve` with the new configuration:

```sh
.bin/vmtier catalog add-streams -config serve.json
```

Each new tenant/source pair starts and ends at one origin that the catalog chooses:
the archive-age boundary of its clock, which the gateway already requires, so the
stream is complete from the start and needs no catch-up. History before the origin
is not archived for the new stream and is outside its query guarantee. The command
prints the added streams and the new status. A SQLite `serve` must then run with the
new configuration: it refuses a configuration that lacks any of the catalog's
streams. Removing tenants or sources, or changing a source's URL, is not supported.
See [ADR 0008](adr/0008-adding-streams.md).

## Sources with shards

One stream holds at most 1,024 packs for each window, and a failure repeats the
whole window. For a source with millions of series, declare fixed shards
([ADR 0039](adr/0039-archive-streams-with-millions-of-series.md)). Each shard is
archived as a source of its own, with its own windows and coverage:

```json
{
  "id": "hot",
  "url": "http://127.0.0.1:8481",
  "shards": {
    "label": "__name__",
    "prefixes": ["container_", "kube_"],
    "with": { "label": "namespace", "prefixes": ["prod"] },
    "without": { "label": "__name__", "prefixes": ["node_"] }
  }
}
```

- `shards` is a decision tree. A series whose value of `label` starts with one of
  `prefixes` belongs to `with`, and every other series, also one without the label,
  to `without`. An omitted branch is one shard. So each series belongs to exactly
  one shard, also a metric that appears later.
- The shards are numbered from 0 in the order of the tree, `with` before
  `without`. The example has four: `hot.0000` (`container_` and `kube_` in
  namespaces that start with `prod`), `hot.0001` (the other namespaces), `hot.0002`
  (`node_`) and `hot.0003` (everything else). Metrics, `status` and the `-source`
  flag of `preflight` and `backfill` use these IDs.
- **Choose the tree before `catalog init`. It can never change**, and neither can a
  source without shards become one with shards. That needs a new catalog and object
  prefix. A new source with its shards can be [added](#add-tenants-or-sources). A
  configuration with another tree is refused.
- The coverage of a tenant is that of its slowest shard. By default the archiver
  works on the shards one after another, so a pass over many shards takes long.
  [Archive workers](#archive-workers) archive several at the same time. If the
  source does not answer for three shards in a row, its other shards wait for the
  next pass, which begins with them. Attempts that other workers have already
  started then still run into their timeout.
- Prefixes are not empty, sorted, and none starts another one in the same node. The
  conditions of one shard take at most 7,680 bytes as a selector.
- A query reads only the shards that can have its series. It leaves out a shard only
  if each of its alternatives lists values for a label of the tree, as `metric`,
  `{__name__=~"a|b"}` (at most 100 alternatives) or `metric{host="x"}` do, and none of
  them belongs to the shard. A query with nothing but prefixes such as
  `{__name__=~"node_.*"}`, negative filters and filters on other labels reads every
  shard. Every shard must still
  cover the required range.
- A query selects at most 4,096 windows of all shards that it reads: 64 shards with
  24-hour windows reach that after 64 days. The metrics grow by about 13 time series
  for each tenant and shard. Use as few shards as the packs of the
  largest one allow, with a reserve for growth.
- Watch `max by (tenant) (vmtier_stream_last_window_packs)`: a shard stops when a
  window needs more than 1,024 packs, and only a new catalog can divide it.
- An earlier release refuses a catalog with shards, and one with more than 100
  sources. Upgrade every process before you add them; afterwards a downgrade is
  not possible. `history import` does not support shards yet.

### Choose the shards

`vmtier shards` proposes a tree from the index statistics of the source. It reads
no samples and no catalog, and writes nothing:

```sh
.bin/vmtier shards -config candidate.json -source hot -replication-factor 2 > shards.json
```

Copy `tree` from the report to `shards` of the source, and run the command again:
for a source that has shards it measures those, and it fails if one has more series
than wanted. Use it in this way for a tree that you changed by hand, and later to
watch the growth of the shards.

- `-max-series` is the most series of one tenant in a shard, 250,000 by default. The
  1,024 packs of a window hold about 750,000 series if its groups share no packs, so
  the default leaves room to grow to three times the size. This is an estimate for one
  window a day and a sample about every 19 seconds. Run
  [preflight](preflight.md) for the largest proposed shards before `catalog init`.
- `-replication-factor` is how many storage nodes hold each series: `-replicationFactor`
  of `vminsert`, times the number of groups if it writes to several groups of storage
  nodes. The source adds up the series of all nodes, so with the default of 1 a
  replicated cluster seems to have several times its series, and gets more shards than
  it needs.
- **Run it while all storage nodes are up.** A `vmselect` with `-replicationFactor`
  above 1 answers without an error when a node is missing, or a slow one with
  `-search.skipSlowReplicas`, and the counts are then too low. A `vmselect` without these
  flags reports the missing node. The command fails if the shards do not add up to the
  source, which shows a node that was missing for only a part of the run. Compare the
  number of series in `tenants` with the number that you expect.
- `-date` is the UTC day to measure, yesterday by default. Choose a busy one. A window longer than a day has more series than the day if series come and go.
- The shards apply to all configured tenants, so the report shows for each shard the
  tenant that has the most series in it (`shards`), and the series of each tenant
  (`tenants`).
- The command divides by metric name first. For a single large metric it takes the label
  with the fewest values that can make parts of the wanted size. **Read the tree before
  you use it.** Prefixes of values that change, such as the names of pods, can divide the
  series of a later month less evenly. Values that grow with time, such as
  numbers of jobs or timestamps, are worse: all new series go to one shard. Replace such
  a label by hand.
- The statistics count only the 1,000 largest names or values. For more, the command
  takes the list of the source and assumes that the others are equally large, and counts
  each part again. It does not use a label with 100,000 values or more
  (`-search.maxTagValues`). In tests the proposal had 1.3 to 1.6 times the least
  possible number of shards.
- A source that needs no shards gets no `tree`. After an error the report has the shards
  that were measured, and the tree as far as it was divided.
- The command first sends a query with the longest selector that the archiver uses. It
  fails if the source refuses it: `-search.maxQueryLen` of `vmselect` must be 16 KiB, the
  default, or more. Each shard is counted by at least one request for each
  tenant. A storage node refuses to count more than `-search.maxTSDBStatusSeries` series of
  one part (10 million by default).

## Packs that a query reads

The catalog records the smallest and the largest metric name of each pack, and a query
reads only the packs that can have one of its names.

- This works if each alternative of the query lists its names, as `metric` or
  `{__name__=~"a|b"}` (at most 100 alternatives) do. Any other query reads every pack of
  the [shards](#sources-with-shards) that it needs.
- It helps most if a window is divided into [groups of series](archive-packs.md), because
  the packs of each group have few names. A pack that has series from everywhere is read by
  most queries.
- A query can still have at most 4,096 packs, now without those that are left out. The rows
  of all packs count against its plan limit of 16 MiB, enough for about 24,000 packs with
  names of about 30 bytes, and 14,700 with the longest recorded names.
- `vmtier catalog upgrade` prepares an existing catalog. Packs that were published before
  have no range, so every query reads them, until [compaction](#window-compaction) or a
  backfill replaces them. So does a pack with a metric name above 256 bytes.

While a query uses one pack, it reads the indexes and the selected blocks of the next ones
ahead: up to 8 reads of all queries at a time, at most half of `store.max_concurrent_requests` and of
`store.max_queued_requests`, and with a [persistent index cache](#persistent-index-cache)
at most `max_io` less `max_fills`. These limits, and the one below, use the share of one
process: the configured budget divided by `service.max_replicas`. The limit includes the pack
in use, so a process needs a share of at least 4 requests in flight to read ahead. Blocks are
read ahead only while 8 MiB of `max_query_bytes` remain for the query. The queries that run
at the same time divide the reads ahead, and each may have at least one.

A query that needs more object requests than `store.requests_per_second` admits before its
deadline is refused at once with the reason `request_budget`. With the default of 80 requests
per second and the 30-second limit of the gateway, that is about 2,400 indexes that are not
cached for one process, and about 1,200 for each of two replicas. The gateway does not refuse
a query for its requests while the persistent index cache recovers. Select fewer packs with a metric name or a shorter range,
[compact](#window-compaction) the windows, or enlarge the cache.

## Connect stock vmselect

Configure the [stock vmselect Hot/Cold frontend](getting-started.md#connect-the-query-frontend) with
`-replicationFactor=1 -globalReplicationFactor=1 -search.skipSlowReplicas=false
-search.denyPartialResponse=true -search.disableCache=true -dedup.minScrapeInterval=1ms`.
To let vmselect cache query results instead, replace `-search.disableCache=true`
with `-search.cacheTimestampOffset` set to at least `lateness` plus the clock
difference between the frontend and the archiver host plus
`-search.maxQueryDuration`, and read the
[stock result cache](compatibility.md#stock-result-cache) conditions first: a
fully cached query is answered without asking Cold, also during a coverage gap
or an outage, and the cache must be reset after history changes outside the
contract.
The gateway RPC address is a storage node alongside Hot; the archiver's source must
be a separate Hot-only vmselect. Do not export from the combined frontend.

Label/series metadata uses the same validated block search as sample queries.
[LRU caching, shared misses, and near-range reads](reader-validation.md) reduce
repeated object I/O while retaining payload validation and actual sample-time
filtering. The earlier uncached S3 fixture exceeded stock vmselect's default
five-second labels API deadline. The [before/after measurements](metadata-validation.md)
record passing that deadline on their JSON and SQLite fixtures after the reader
changes; their recorded revision does not validate a later VM upgrade. The service E2E harness retains its configurable 30-second default; no
30-second override was needed for these measured final runs.
No metadata-specific index-only shortcut is implemented.

Size the deadline for the deployment's workload and S3 budget; a longer deadline
does not improve throughput. The gateway caps individual requests at 30 seconds,
so increasing the frontend setting further cannot remove that limit. Larger time
ranges or cardinality can still time out. Focused GET-count improvements do not
establish an arbitrary-workload metadata latency guarantee.

## Scheduling and publication

The first archive pass starts immediately. Each pass attempts at most one oldest
eligible window per tenant/source, ordered by coverage end. Successful progress
triggers another pass immediately, allowing catch-up without one fixed sleep per
historical window. Once no progress is made, the worker waits `archive_interval`.
Each failed stream also receives that retry cooldown while healthy streams advance.
It doubles, up to one hour, each time that a window which is exported in several
[groups of series](archive-packs.md#groups-of-series) fails again, because each
attempt can upload many objects. A restart begins with `archive_interval` again.

`archive_timeout` bounds the complete attempt for one stream/window, including
source export, exact oracle comparison, upload/read-back, and publication. Its default
is two minutes. A timeout fails that stream instead of canceling the rest of the pass.
Both durations accept whole milliseconds from 10 ms through 24 hours. Increase a
timeout only while retaining sufficient Hot retention headroom.

The process publishes only after independent raw-data comparison and object
verification. Publication and coverage update are one SQLite transaction per
tenant/source/window. An empty verified window publishes zero pack references.
Nonempty windows rotate into bounded packs between complete blocks, while
retaining one logical window. By default a window is stored in the
[normalized form](archive-packs.md#normalized-windows): one row for each sample
that a query can return. See [archive packing](archive-packs.md) for limits,
cross-pack verification, and the `max_pack_blocks`, `max_block_rows` and
`archive_normalization` settings. Restart resumes from
committed coverage; uploaded but uncommitted objects remain as orphans until
[garbage collection](#garbage-collection) deletes them.

### Archive workers

`service.archive_workers` is the number of windows that a pass exports, verifies
and uploads at the same time, each of another tenant/source stream. It helps a
catalog with many streams, such as the [shards of a source](#sources-with-shards),
to keep up. A single stream is not archived faster. The publications still follow
one after the other. After a publication without a reply, the archiver reads the
catalog state again before the next one, and tries for up to 30 seconds, so that the
finished windows of the other workers are not refused or lost in a short outage of
the catalog. All workers stop when the PostgreSQL lease is lost.

- **Timeout.** `archive_timeout` includes the wait for the publications of other
  workers. The workers also share the source and the cores, so each window takes
  longer than with one worker. Choose the timeout, and the
  [publication allowance](#choosing-the-allowance), from window durations that were
  measured with the configured workers
  (`vmtier_archive_window_duration_seconds`).
- **Memory.** Each worker needs the [memory of one
  window](query-memory.md#components-outside-query-admission). Raise the number in
  steps, and compare the RSS and the peaks with the memory of the host.
  `vmtier_archive_verifier_peak_bytes`, `vmtier_archive_normalizer_peak_bytes` and
  `vmtier_archive_pack_peak_bytes` are the largest sums of all workers.
- **Source.** Each worker sends one request at a time to the source. This adds load
  on the vmselect and on the storage nodes, which also answer dashboards. A vmselect
  that only the archiver uses, with a low `-search.maxConcurrentRequests`, bounds it.
- **S3.** All workers share the [S3 budget](#shared-s3-budget) with the queries, and
  an upload holds its slot until it ends. The workers must be fewer than the
  concurrent requests of one process, which leaves a slot for queries: at most 7 with
  the default of 8. PostgreSQL deployments divide the concurrent requests by
  `max_replicas` first. Many uploads still make queries wait longer; raise
  `max_concurrent_requests` within the limits of the bucket, or use fewer workers.
- **Pass.** Each stream has at most one window in a pass, and a pass ends with its
  last window. Compaction and garbage collection run between passes. Streams of
  about the same size use the workers best.

To see if another worker helps, compare `rate(vmtier_archive_samples_total[1h])`
before and after the change while the archiver catches up. If the rate does not grow,
the source, the cores or S3 are the limit.

## Garbage collection

Before each pack upload, the archiver records the pack's two object keys as
pending in the catalog's object ledger. Publication consumes those records in the
same transaction that makes the window visible. Keys of an attempt that failed,
timed out, or was interrupted stay pending. With `service.orphan_gc_interval` set,
the service claims pending keys older than `service.orphan_gc_min_age` in one
catalog transaction, deletes their objects with ordinary `DeleteObject` requests,
and then removes the records. A pass runs between archive passes, at most once per
interval, and handles at most 4,096 keys; when keys are left, the next pass follows
the next archive pass instead of the interval. A key whose deletion fails stays
claimed and is retried later, behind the keys recorded before its last attempt, so
it does not block the others; the pass counts as failed.

A claimed key can never be published: the publication and the claim are ordered
by the catalog, so an attempt whose keys were claimed fails and retries with fresh
keys. Safety therefore depends on neither clocks nor object listings. The minimum
age only keeps garbage collection from discarding attempts that are still running.
Only keys this catalog recorded are deleted: never a published object, never an
orphan created before the [schema upgrade](sqlite-catalog.md#upgrade-an-earlier-schema).
Another catalog sharing the bucket, such as the one kept for rollback after a
restore, loses nothing to the collection of failed attempts. It does lose the
objects that both catalogs reference once this catalog supersedes them by
[compaction](#window-compaction) or [backfill](operations.md#manual-backfill), or
retires them by [Cold retention](#cold-retention).

A PostgreSQL catalog restored from an online backup, dumped into another schema
or database, or promoted onto a new timeline holds the pending keys of attempts
that the original may still publish. Each pending key records the database
incarnation it was written in (system identifier, WAL timeline, database and
schema), and garbage collection only claims keys of its own incarnation; the
others are counted as `foreign` and never collected. A byte-for-byte copy of the
data directory started on the same timeline keeps the incarnation: do not let such
a copy collect against the original's bucket while the original may still publish.

Deletion needs `DeleteObject` permission on the prefix and counts against the
shared S3 budget. When `store.multipart_threshold_bytes` is enabled (which
requires `service.orphan_gc_interval`), each multipart attempt also records its
S3 `UploadId` in the ledger before uploading part 1; garbage collection aborts
recorded uploads with `AbortMultipartUpload` (requiring `AbortMultipartUpload`
permission on the prefix) before deleting any completed object and never calls
`ListMultipartUploads`. On a versioned bucket `DeleteObject` only adds delete
markers; storage is reclaimed by a lifecycle rule that expires noncurrent
versions. See [ADR 0006](adr/0006-orphan-garbage-collection.md) and
[ADR 0018](adr/0018-s3-multipart-upload.md) for the design.

## Cold retention

With `cold_retention` set, each garbage collection pass first retires the windows
that end at or before `floor((now - cold_retention) / window) * window - window` on
the catalog's clock (the database clock for PostgreSQL), oldest end first across
streams. The extra window tolerates gateways whose clocks lag the catalog's by up to
a window. One catalog transaction removes up to 64 windows, and a pass runs up to 16
of them before collecting; a backlog continues after the next archive pass. Each
transaction records the windows' object keys in the ledger as retired and advances
the streams' starts (`start_ms` in `status`) past them. Garbage collection
deletes the retired objects once they reach `service.orphan_gc_min_age` and at least
10 minutes, which the catalog enforces for every process, counted from after the
retirement committed ([ADR 0014](adr/0014-retired-keys-age-from-commit.md)); a query
that selected a window before its retirement finishes long before that. Nothing is retired until the
boundary passes `coverage_start_ms`, and retirement never passes a stream's coverage
end.

The range below a stream's start is outside the query guarantee, like the range
before `coverage_start_ms`: Cold returns nothing there and queries return whatever
Hot still holds, as VictoriaMetrics does beyond its own retention. A stream's start
never moves back. Lengthening `cold_retention` pauses retirement until the boundary
passes the start again; data already retired is gone. `cold_retention` is each
process's configuration, not catalog state. With PostgreSQL, a replica retires with
its own value in the collection passes it runs as archiver lease holder, and the
retirement itself does not check the lease. The shortest value of any replica
therefore takes effect as soon as that replica runs a pass, and what it retires is
gone for every replica. Give all replicas the same value, change it on all of them
together, review a shorter value as a deletion, and alert when
`vmtier_cold_retention_seconds` differs between the replicas of a catalog. Restoring a catalog backup
older than a retirement does not bring that data back: queries over those windows
fail on the missing objects until the first collection pass retires them again.
Retirement deletes objects that a catalog kept for rollback may still reference;
see [ADR 0007](adr/0007-cold-retention.md) for the design and its consequences.

Cold retention does not change the time contract: `H > L >= 0` and
`R > H + publication_allowance + safety_margin + window`. H, L, window, coverage start, tenants, sources,
and blob location are fixed. Retention is checked before work and before commit.

## Publication allowance

A window becomes eligible for archiving when its end is older than
`archive_age`. Without an allowance, queries require it in Cold from the same
moment, so every query that reaches the window fails, and `/ready` with it, until
the window is published. That is short for a small window, but not for a window
that takes minutes or hours to archive.

With `publication_allowance` queries require the window only that much later. Until
then Hot answers for it, so Hot has to keep data longer:
`R > H + publication_allowance + safety_margin + window`.

**It does not give the archiver more time.** A window must be published within
`R - H - safety_margin - window` after it becomes eligible. After that Hot no
longer holds it safely and the coverage of the stream stops for good. Choose `R`
above the minimum, so that an operator can act after queries begin to fail.

### Choosing the allowance

An interrupted attempt starts again from the beginning of the window of its stream.
The allowance that also covers an outage at the worst moment is the sum of

- the time to archive one window of all streams, with the configured
  [workers](#archive-workers),
- the time to archive that window of the largest stream once more,
- the outage during which queries must not fail, and
- a few `archive_interval`s, for the wait before a pass and after a failure.

For example, with one stream whose 24-hour window takes 2 hours, and an outage of
12 hours, 17 hours are enough. With `H` = 48h and a safety margin of 1h, `R` must then be more
than 90h. Set `service.archive_timeout` (default 2 minutes, at most 24 hours) above
the time for one window of one stream. Otherwise a long window is never published,
whatever the allowance is.

### Monitoring the allowance

`/ready` and `vmtier_ready` do not show a delay before the allowance has ended.
The lag metrics count from the moment that a window is eligible. They are
therefore above zero during every normal archive run.

| Event | Condition for `vmtier_stream_retention_headroom_seconds` |
| --- | --- |
| Queries that reach the missing window begin to fail | at or below `R - H - publication_allowance - window` |
| The coverage of the stream stops for good | at or below `safety_margin` |

Alert when `vmtier_stream_archive_lag_seconds` stays above zero for longer than a
window normally takes, and on the headroom well before the first value. Queries of
new data already fail when `vmtier_coverage_end_ms < vmtier_required_end_ms`.

During the allowance a frontend that reads **only Cold** gets a successful but
incomplete answer for the missing window, because Hot is expected to answer for it.
To check that Cold has caught up, for example after a restore or before Hot is
replaced, wait until every `vmtier_stream_archive_lag_seconds` is 0. `/ready` is
not enough.

### Changing the allowance

The allowance is not part of the catalog contract, so it can change at a restart.

- **Never use it to clear a stream whose headroom is used up.** A longer Hot
  retention does not bring expired samples back. If `R` and the allowance are
  raised after samples of an unpublished window have expired, queries succeed
  without those samples, and the archiver then publishes the incomplete window.
  vmtier cannot detect this, because it does not know the earlier retention.
- To raise the allowance, first raise the retention of Hot itself. Change
  `hot_retention` and `publication_allowance` only if every
  `vmtier_stream_retention_headroom_seconds` was above zero, with the earlier `R`,
  when the new retention of Hot took effect.
- Gateways of one catalog should have the same value. With different values the
  same query can succeed on one gateway and fail on another, and `/serving` keeps
  both behind the load balancer. Compare
  `vmtier_publication_allowance_seconds` between them.
- A release without this setting refuses to start with the key. Upgrade every host
  that reads the configuration before you add it, and remove it before a downgrade.

## Window compaction

Opt-in window compaction merges contiguous published windows within aligned
`compaction_window` spans (for example, 24 hourly windows into one 24h span)
while keeping pack and index format v1 unchanged. This reduces per-window S3
index and range GET fan-out on long-range queries (see
[ADR 0015](adr/0015-window-compaction.md) and
[compaction validation](compaction-validation.md)).

Enable scheduled compaction in `serve` by setting `service.compaction_interval`,
`service.compaction_window` (an exact whole multiple >= 2 of `window`, up to
`720h`), and optionally `service.compaction_min_age` (default `24h`). Scheduled
compaction requires `service.orphan_gc_interval` with
`service.orphan_gc_min_age` of at least `10m` so superseded objects are
reclaimed after in-flight readers finish. On PostgreSQL, compaction runs inside
the archiver leadership loop so only the lease holder compacts.

You can also run a bounded compaction pass on demand:

```sh
.bin/vmtier compact -config serve.json -window 24h -min-age 24h -max-spans 4
```

On SQLite, stop `serve` before running `vmtier compact` (it takes the directory
lock). On PostgreSQL, `vmtier compact` runs online by acquiring and renewing the
fenced archiver lease.

A span that fails does not stop the others, and a stream whose catalog rows
cannot be selected does not stop the other streams. The pass goes on, logs the
errors at its end and counts as failed. Only shutdown, the loss of the archiver
lease and a catalog whose status cannot be read end a pass at once. Each pass in
`serve` starts behind the last span that the previous pass tried and wraps
around, so spans that fail every time delay the others but do not block them,
and every failed span is tried again. After a failed pass, the next one waits
for `service.compaction_interval`, also when more spans are left. Each `vmtier
compact` run starts from the first span: if `-max-spans` or more spans at the
start fail, repair them or raise `-max-spans` (up to 1024) to reach the spans
behind them.

Each compacted span is built from native VictoriaMetrics decimal samples without
lossy float round-tripping, recorded in `pending_objects` before upload, uploaded
over the shared S3 budget, read back and byte-compared, independently decoded and
sample-verified, and then committed in one atomic catalog transaction. Superseded
source pack keys move into `pending_objects` as `retired` (with post-commit
settling on PostgreSQL per [ADR 0014](adr/0014-retired-keys-age-from-commit.md))
and are deleted by garbage collection only after `max(orphan_gc_min_age, 10m)`.

A catalog backup taken before a compaction references the superseded objects.
Once they are deleted, a restore of that backup still succeeds, but queries over
the compacted range fail with `object not found`. Take a new backup after a
compaction, before the superseded objects are deleted, and keep
`service.orphan_gc_min_age` longer than the age of the oldest backup that may be
restored; see [backups, compaction, and backfill](operations.md#backups-compaction-and-backfill).

Two neighboring windows that together hold more than five million stored rows are
not merged; the pass logs a warning and leaves them as they are.

Cold retention retires a compacted span only once its entire interval ends at or
before the retention boundary.
vmtier does not enforce ingestion lateness or shorten Hot retention. Expired source
history, late writes into published windows, backfill, and deletion are not repaired
automatically. An administrator can add late samples that Hot still holds with
[`vmtier backfill`](operations.md#manual-backfill). Missing required Cold coverage makes the relevant query fail.

## Query work admission

`serve` reserves the entire effective
`max_query_bytes` allowance before starting a Cold backend search. The top-level
`query_memory_bytes` setting caps concurrent reservations. Defaults are 128 MiB
per query and 256 MiB shared, permitting two simultaneous searches. An explicit
shared allowance must cover one query and cannot exceed 8 GiB. Increasing
`max_query_bytes` beyond the shared allowance requires an explicit matching change
to `query_memory_bytes`. These are provisional work limits, not a qualified
production memory envelope.

Excess work is refused immediately with a `Cold query memory admission limit
exceeded` error. Admission adds no queue, and the upstream RPC concurrency gate
also has no deliberate queue wait (its existing eight-request ceiling remains).
The S3 queue and rate limits below are unchanged. Reservations cover full
validation and metadata conversion. Sample-query results retain their reservation
until the iterator closes or its deadline expires; cancellation keeps the
reservation until the reader's search returns. Shared cache-miss downloads can
outlive the last waiting query while canceled I/O unwinds; their finite flight
limit is separate from query admission. Client disconnect cannot
immediately cancel every upstream RPC, so the existing 30-second deadline remains
the work bound. All resource refusals fail the query rather than returning partial
results.

`query_memory_bytes` is an **accounted work limit, not a heap or RSS ceiling**:

| Allocation | Accounting and lifetime |
| --- | --- |
| Downloaded index/payload bytes and physical decoded timestamp/value pairs | Charged to the reader's per-query allowance, including cache hits and rows before clipping. A [normalized window](archive-packs.md#normalized-windows) holds no row outside its interval and no replica copy, so its physical rows are its samples |
| Parsed index and validation scratch | A structural estimate for the parsed indexes that the query holds, of the current pack and of the next ones whose blocks are read ahead, is charged to query work, alongside pack/index limits (16 MiB encoded index, 10,000 series, 100,000 blocks by default); decoder scratch and allocator overhead still require measured headroom |
| Materialized sample results | Physical rows, copied native names and block bookkeeping are charged before payload reads; the reservation remains through iterator close/deadline and the gateway also enforces response, block, and series limits |
| Metadata results | Reservation covers conversion; the pinned upstream API returns slices without a serialization-completion callback, so serialization occurs after release under the RPC concurrency limit |
| Immutable cache | Independent `cache_bytes` allowance, up to 256 MiB; shared between admitted queries |
| Shared cache-miss flights | Independently capped at 16 flights without a wait queue; include canceled downloads still unwinding and their transient buffers when measuring combined memory |
| Archive normalizer, verifier and pack buffers | Independent bounded single-window pipeline; not charged to query admission |
| Runtime/HTTP/RPC/SQLite buffers and allocator retention | Additional process memory; observe RSS alongside logical counters |

The metrics `vmtier_query_memory_limit_bytes`, `vmtier_query_work_bytes`, and
`vmtier_query_memory_reserved_bytes` expose this accounting. Resource refusals use
`vmtier_query_limit_refusals_total{reason="memory_admission"}`. Counters and
reservations reset on restart. A smaller shared allowance reduces admitted query
work without changing stored data. See [memory accounting](query-memory.md) for
component formulas, lifetimes, Go heap and archive metrics, and exclusions from
the logical allowance. The small differential fixtures alone do not establish a
combined process-memory envelope.

## Shared S3 budget

SQLite S3 configurations default to:

```json
{
  "requests_per_second": 80,
  "max_concurrent_requests": 8,
  "max_queued_requests": 64
}
```

These fields belong inside `store`. If overriding them, supply all three positive
values. The limiter paces requests without bursts and uses a bounded queue. When requests
wait, those of the query that has sent the fewest go first, so that a query over many
packs does not hold up a short one. At most three requests in a row pass the oldest one
([ADR 0042](adr/0042-order-of-waiting-s3-requests.md)).
Every HTTP attempt, including SDK retries, waits on the same budget. An in-flight
permit remains held until the response body closes. Queue overflow returns an error;
waiting respects the operation's deadline and shutdown cancellation.

The defaults leave headroom under the documented Sakura standard-plan limits, but
have not been qualified against the real service. An archive-plan candidate is
eight requests/s, one concurrent request, and a queue of 64; its performance is
unverified. Check current provider limits before deployment. A dedicated prefix
does not isolate bucket-wide quotas. Other clients or instances sharing the bucket
invalidate the claim that this process controls all requests.

A SQLite service must not run a separate
archive process or independent maintenance client against its bucket.

## Health, metrics, and shutdown

See [operations](operations.md#monitoring) for shared gateway metrics, catalog
capacity accounting, and failure handling.

The HTTP listener has no authentication. `/serving`, `/ready` and `/metrics`
each run one catalog read at a time: requests that arrive during a check share
its result, and scrapes wait for their turn, so HTTP requests cannot use up the
catalog connections that queries need. A scrape that waits 5 seconds for its
turn answers HTTP 503. A failed catalog check answers a fixed
text and logs its error at most once every 10 seconds
([ADR 0020](adr/0020-http-checks-and-source-requests.md)).

`/health` reports process liveness. `/serving` returns 503 while this process
cannot pass the catalog check that every query runs (catalog unreachable, or its
contract or blob locator differs from the configuration); use it for load balancer
health checks. `/ready` returns 503 until every configured stream
has required coverage and catalog checks pass. It does not scrub all S3 payloads or
prove that external ingestion/retention settings match the contract. A stream
missing required coverage makes global readiness fail; another tenant's fully
covered queries can still succeed. Without a
[publication allowance](#publication-allowance), coverage falls behind the required
end each time a window becomes eligible, until that window is published. With one,
this happens only when a window is late by the allowance. `/ready` is a signal
for monitoring and for gating traffic after a restore, not for removing a gateway
from a load balancer: all gateways of a catalog would fail it together. A stopped service can fail Hot-only queries as well because stock
vmselect fans out to both storage nodes and partial responses are disabled.

`/metrics` answers in the Prometheus text format 0.0.4: each metric has a
`# HELP` and a `# TYPE` line (`counter`, `gauge` or `histogram`) before its
samples, and the `_bucket`, `_sum` and `_count` samples of a histogram follow
the name of the histogram ([ADR 0032](adr/0032-metrics-help-and-type.md)). It retains the gateway,
object-I/O, and tenant coverage metrics and adds:

| Metric | Meaning |
| --- | --- |
| `vmtier_archive_passes_total`, `vmtier_archive_failed_passes_total` | Scheduler attempts and passes containing errors |
| `vmtier_archive_committed_windows_total`, `vmtier_archive_samples_total`, `vmtier_archive_bytes_total` | Successful publication work in this process |
| `vmtier_archive_source_samples_total`, `vmtier_archive_stored_samples_total` | Rows that the source exported for the committed windows, and rows that their packs hold. The ratio is the amplification that [normalization](archive-packs.md#normalized-windows) removed; with `archive_normalization: "off"` the stored rows are the exported rows of every block that reaches into its window |
| `vmtier_archive_normalized_windows_total`, `vmtier_archive_normalization_fallbacks_total` | Windows committed in the normalized form, and attempts in which the archiver [did not normalize](archive-packs.md#normalized-windows) a window and archived its exported blocks unchanged. The second counter counts each attempt, also one that fails afterwards and is retried |
| `vmtier_archive_workers` | The configured number of [archive workers](#archive-workers) |
| `vmtier_archive_series_groups_total` | [Groups of series](archive-packs.md#groups-of-series) from which the committed windows were built. Divided by the committed windows, it is one while every window is within the limits of one export |
| `vmtier_archive_last_commit_timestamp_seconds` | Last commit observed by this process; zero before one occurs |
| `vmtier_stream_coverage_end_ms`, `vmtier_stream_archive_lag_seconds`, `vmtier_stream_retention_headroom_seconds` | Coverage and remaining time per tenant/source. Lag counts from the newest eligible window, without `publication_allowance` |
| `vmtier_catalog_generation` | Current persisted generation |
| `vmtier_publication_allowance_seconds`, `vmtier_required_end_ms` | The configured [publication allowance](#publication-allowance), and the end of the range that queries require in Cold now. Alert when the replicas of one catalog report different allowances |
| `vmtier_ready` | Catalog/required coverage readiness, 1 or 0 |
| `vmtier_s3_attempts_total`, `vmtier_s3_waited_requests_total`, `vmtier_s3_wait_seconds_total` | Budget admissions and queue/pacing waits |
| `vmtier_s3_rejected_requests_total`, `vmtier_s3_canceled_requests_total` | Queue refusals and canceled waits |
| `vmtier_s3_in_flight_requests`, `vmtier_s3_queued_requests` | Current budget occupancy |
| `vmtier_build_info{version,commit,go_version,vm_version}` | Constant 1; identifies the running build, as `vmtier version` does |
| `vmtier_query_rpc_requests_total{rpc}`, `vmtier_query_rpc_errors_total{rpc}` | Calls and failed calls of each supported vmselect RPC: `search`, `search_metric_names`, `label_names`, `label_values`. A `search` whose request vmselect cancels (for example a refreshed dashboard) counts as an error. A failure to send the blocks to vmselect is not visible to vmtier and counts as a success: stock vmselect closes the iterator in the same way after a broken connection. `vmtier_query_requests_total` and `vmtier_query_errors_total` sum all supported RPCs |
| `vmtier_query_duration_seconds{rpc}` | Histogram of the duration of each supported RPC. A `search` ends when vmselect closes its iterator, so it includes the transfer of the blocks |
| `vmtier_query_unsupported_rpc_requests_total{rpc}` | Calls of each RPC that the read-only gateway refuses, such as `tsdb_status` or `tenants`; a steady rate means that a client asks Cold for something it cannot answer |
| `vmtier_archive_pass_duration_seconds`, `vmtier_archive_window_duration_seconds` | Histograms of each worker pass (with the compaction and garbage collection that it runs) and of each published window, from the start of its attempt to its commit |
| `vmtier_archive_last_success_timestamp_seconds` | Last archive pass without an error; zero before one. It advances also when no window is due. Only the lease holder runs passes: a PostgreSQL standby keeps zero, so alert on it together with `vmtier_archive_leader == 1` |
| `vmtier_archive_lease_acquisitions_total`, `vmtier_archive_lease_renewal_failures_total`, `vmtier_archive_lease_losses_total`, `vmtier_archive_lease_acquire_errors_total` | PostgreSQL only (zero with SQLite): lease acquisitions; renewals that failed; passes that found the lease lost (the fencing token of this process was no longer current); and acquisitions that failed for a reason other than another holder. Each end of a leadership before shutdown is a renewal failure or a loss. A rising acquisition count on several replicas means that the lease moves between them |
| `vmtier_object_upload_bytes_total` | Object bytes sent, including S3 SDK retries |
| `vmtier_s3_responses_total{class}`, `vmtier_s3_throttled_responses_total` | S3 HTTP attempts, including SDK retries, by `class` (`2xx`, `3xx`, `4xx`, `5xx`, `transport_error`), and responses with status 429 or 503, which ask the client to slow down |
| `vmtier_cold_corrupt_reads_total` | Cold object reads whose bytes are not the recorded object: a SHA-256 or a length other than the catalog or the pack directory records, an object larger than its recorded size, or a directory header that disagrees with the catalog. The query fails; any increase means corrupt or replaced Cold data and needs investigation. A missing object is an error but not counted here |
| `vmtier_go_goroutines`, `vmtier_process_start_time_seconds` | Goroutines that exist now, and the start of this process |
| `vmtier_orphan_gc_enabled` | 1 when `service.orphan_gc_interval` is set |
| `vmtier_orphan_gc_passes_total`, `vmtier_orphan_gc_failed_passes_total` | Garbage collection passes of this process and passes that ended with an error |
| `vmtier_orphan_gc_claimed_objects_total`, `vmtier_orphan_gc_aborted_uploads_total`, `vmtier_orphan_gc_deleted_objects_total` | Keys claimed (including retried claims), active recorded multipart uploads aborted (excluding already-absent `NoSuchUpload`), and objects deleted |
| `vmtier_object_multipart_create_requests_total`, `vmtier_object_multipart_part_requests_total`, `vmtier_object_multipart_complete_requests_total`, `vmtier_object_multipart_abort_requests_total` | S3 multipart upload HTTP attempts (create, part PUTs, complete, abort), including SDK retries; counted separately from single-object `vmtier_object_put_requests_total` and `vmtier_object_delete_requests_total` |
| `vmtier_orphan_gc_last_success_timestamp_seconds` | Last pass without an error; zero before one |
| `vmtier_catalog_unpublished_objects{state}` | Ledger records: `pending` (running or failed attempts), `retired` (windows removed by Cold retention or superseded by window compaction), `deleting` (claimed, deletion unfinished) and, for PostgreSQL, `foreign` (pending keys of another database incarnation, never collected); omitted when the catalog cannot be read |
| `vmtier_catalog_unpublished_object_bytes{state}`, `vmtier_catalog_unpublished_objects_unsized{state}` | Recorded object sizes of those keys and the keys recorded without a size before the schema upgrade; see [capacity accounting](operations.md#service-capacity-and-failure-accounting) |
| `vmtier_cold_retired_windows_total` | Windows this process retired |
| `vmtier_cold_retention_seconds` | `cold_retention` as this process is configured; zero keeps Cold data forever. Alert when the replicas of one catalog report different values |
| `vmtier_compaction_enabled` | 1 when `service.compaction_interval` is set |
| `vmtier_compaction_passes_total`, `vmtier_compaction_failed_passes_total` | Compaction passes of this process and passes that ended with an error |
| `vmtier_compaction_spans_total`, `vmtier_compaction_replaced_windows_total` | Compacted spans committed and source windows replaced |
| `vmtier_compaction_old_packs_total`, `vmtier_compaction_new_packs_total` | Source packs superseded and compacted packs committed |
| `vmtier_compaction_last_success_timestamp_seconds`, `vmtier_compaction_window_seconds` | Last compaction pass without an error (zero before one) and configured `service.compaction_window` |
| `vmtier_catalog_retired_windows`, `vmtier_stream_coverage_start_ms{tenant,source}` | Base windows retired over the catalog's lifetime, and each stream's retained start |
| `vmtier_stream_committed_object_bytes{tenant,source,kind}`, `vmtier_stream_windows{tenant,source}`, `vmtier_stream_packs{tenant,source}`, `vmtier_stream_last_window_packs{tenant,source}` | Committed objects per stream, with the catalog totals in [capacity accounting](operations.md#service-capacity-and-failure-accounting); omitted when the catalog cannot be read |

Counters reset on process restart; persisted coverage does not. Keep these HTTP and
RPC endpoints on a trusted network with suitable access controls/TLS termination.
There is no online mutation or management API.

SIGINT/SIGTERM cancels archive and read work, drains listeners/handlers, and then
releases catalog ownership. The catalog remains locked while any owned work drains.
Published windows survive restart; an interrupted attempt does not advance coverage.

### Troubleshooting

| Symptom | Check |
| --- | --- |
| Startup rejects missing state or an unexpected ID | Confirm the working directory, catalog path, and ID. Initialize only a new deployment; restore missing existing state from backup. |
| State-directory lock error | Stop the current owner before maintenance. Use `/ready` and `/metrics` to observe a running service. |
| Contract or blob locator mismatch | Compare the configured fixed fields with offline `status -config FILE`, which prints the stored contract and blob locator before it reports the difference; do not initialize over existing state. |
| `/health` succeeds but `/ready` returns 503 | Read the response and archive error logs; inspect per-stream lag/headroom metrics. Initial catch-up and an unavailable source can both leave coverage incomplete, and so does each newly eligible window until it is published, unless a [publication allowance](#publication-allowance) covers that time. If `/serving` also returns 503, the catalog check fails: read the `HTTP check failed` warning in the service log. The response does not repeat the error, which can name the database. |
| Metadata or broad queries time out | Check query range/cardinality, S3 budget waits, and the frontend deadline. Larger deadlines do not increase throughput or remove the gateway's 30-second cap. |
| A window exceeds a pack or verifier limit | Use [preflight](preflight.md) on representative data before initialization. Rotation does not remove whole-window or single-record bounds; a bound catalog's window width cannot be edited in place. |
| Queries fail with `memory_admission` | Check `vmtier_query_memory_reserved_bytes` and refusal metrics. The shared budget permits only a bounded number of full per-query reservations; changing it requires workload/memory qualification. |

## Maintenance

Stop `serve` before running `status -config serve.json`, `verify -config serve.json`,
or the catalog backup/restore commands. They acquire the same directory lock and
refuse a live owner. Offline verification uses the same S3 budget and validates
every referenced index, payload, and native block. Plan enough Hot headroom for the
downtime.

Follow the [catalog management guide](sqlite-catalog.md) for backup, restore,
schema upgrade, and migration.

After restoring an older SQLite backup under a new ID, `serve` attempts the missing
suffix from Hot. This succeeds only while that source history is still queryable
outside the safety margin. Source expiry requires an external complete recovery
copy. Restoring metadata alone is not lossless disaster recovery. See
[natural Hot retention validation](retention-validation.md) for the opt-in
real `-retentionPeriod=24h` transition checks; no real-provider or multi-week
production retention claim follows from the local tests.

## Persistent index cache

This experimental service option keeps verified raw JSON and binary indexes
across restarts on one gateway. Every search still plans from the live catalog.
A cached index can eliminate an index GET. Matching blocks absent from RAM
still require range reads. A catalog outage or a missing required object
that cannot be fetched fails the query.

Create a dedicated empty directory owned by the service account with mode
0700. Use a local encrypted volume with a quota, separate from the catalog
and local objects. Avoid symlinks, shared directories and backups. Add
the following top-level member to the service configuration.

```json
{
  "disk_cache": {
    "dir": "/var/cache/vmtier/cold",
    "max_bytes": 68719476736,
    "max_entries": 131072,
    "max_io": 4,
    "max_fills": 2,
    "max_buffer_bytes": 67108864,
    "read_timeout_ms": 100,
    "query_wait_ms": 500,
    "eviction": "lru"
  }
}
```

All fields are required and numbers must be positive. LRU charges file
sizes rounded to allocation units, including pending writes. Filesystem
metadata and journals require additional space. Size max_entries (up to
one million) for the expected number of indexes. At 64 KiB per file the
example reaches its entry limit at 8 GiB. Budget separately for metadata,
OS page cache, RAM cache and query work. Worker buffers use 32–256 MiB
as configured, including at least 16 MiB reserved against writes.

Use max_fills < max_io <= 16. Fills are asynchronous and the file store
serializes publication, dropping contended writes. The first live waiter's
exhausted budget moves a shared probe to one source fetch. query_wait_ms
(up to 5000) limits cumulative disk waiting per search. A read_timeout_ms
(up to 1000) timeout bypasses new disk work for 30 seconds, followed by
one trial at a time. Workers blocked in the filesystem keep their slots.
Recovery runs in the background. The service bypasses disk until ready.

### Monitoring the index cache

When configured, each gateway exposes `vmtier_disk_cache_*` on `/metrics`.
Counters restart with the process even when files survive. The following
names omit the prefix. Existing `vmtier_cache_*` metrics describe RAM.

**Measure reuse.** Count one outcome per shared leader probe. RAM hits and
followers do not add disk lookups. `hits_total` counts accepted verified
indexes. `misses_total` includes absent entries and reads that finish
without an accepted result, including timeouts. `bypasses_total` counts
probes skipped before admission. For the hit fraction among attempted
lookups, use the following per gateway and check bypass rates alongside it.
An idle interval has no defined hit fraction.

```promql
rate(vmtier_disk_cache_hits_total[5m])
/
(rate(vmtier_disk_cache_hits_total[5m]) + rate(vmtier_disk_cache_misses_total[5m]))
```

`read_bytes_total` and `written_bytes_total` count raw index bytes from
accepted hits and reported successful fills. Compare their rates with
object-store index traffic and query latency on the same workload with
disk disabled. Physical I/O also depends on the OS page cache.

**Size for the working set.** Estimate the number of distinct indexes
revisited between scans and sum their individually rounded sizes. Set
`max_entries` and `max_bytes` to cover both, allowing for new publications.
Check inode and volume headroom separately. Compare `entries` with
`entry_limit` and `used_bytes` with `limit_bytes`. Both gauges include
pending files, so adding `reserved_bytes` to `used_bytes` double counts
space. A frozen cache can retain a reservation after failed cleanup.

```promql
rate(vmtier_disk_cache_evictions_by_limit_total[5m])
```

Each LRU removal contributes once to `evictions_total` and once to the
breakdown above. The `limit` label identifies the constraint when selecting
that file. For `entries`, consider raising the entry cap if RAM and inodes
permit. For `bytes`, increase disk capacity if the quota permits. For
`both`, review both settings. A large fill may then need further byte-only
evictions. `evicted_bytes_total` counts the rounded charges released even
if the subsequent write fails. Startup cleanup and corrupt-file removals
are excluded. High turnover with few hits can indicate a one-off scan.

**Diagnose fallback.** Compare rates of `successful_fills_total` and
`dropped_fills_total`. Drops include skipped and unsuccessful writes.
Check `jobs`, `fills` and `buffer_bytes` against `job_limit`, `fill_limit`
and `buffer_limit_bytes` before increasing concurrency. Short bursts and
writer contention can cause drops between scrapes. Watch `wait_seconds_total`,
`budget_exhaustions_total` and `timeouts_total` when tuning latency.

- During startup, follow `recovery_seconds`, `recovery_batches_total` and
  `retries_total`. `stalled=1` means 30 seconds without batch progress
  during a scan. Check volume responsiveness and service logs.
  Ordinary initialization failures retry after 30 seconds, doubling the
  delay up to five minutes. An unsafe directory or file stops retries.
  Correct the ownership, modes or contents and restart the service.
- `active=0` also covers cooldown. Check `trials_total` and
  `recoveries_total` for attempts and successful returns to normal admission.
  `frozen=1` stops writes even if reads remain active.
- Investigate increases in `io_errors_total` (including initialization
  failures) or `corruptions_total`. Check ownership, permissions, free space,
  inodes and volume health. Ensure the source is available before clearing
  the cache. Stop the service, replace only its dedicated cache with an
  empty private directory, then restart and confirm `active=1` and `frozen=0`.

Retired index files can retain sensitive labels indefinitely even though
they are no longer selectable. Stop every replica before disposing of its
dedicated cache. Leave caching disabled if deletion deadlines require a
guaranteed physical purge. See [ADR 0034](adr/0034-persistent-cold-read-cache.md).
