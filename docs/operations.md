# Operations and recovery

This runbook covers shared service behavior and the backend-specific maintenance
boundaries. Start with [getting started](getting-started.md), the
[SQLite service](serve.md), or the [PostgreSQL service](postgres-catalog.md).
For multiple gateways, database failover, and archiver fencing, follow
[HA deployment](ha-deployment.md).

## Deployment requirements

For SQLite, use persistent local catalog storage and one owner for the bucket.
Its directory lock only excludes owners using that directory on the same host.
For PostgreSQL, use a stable writable-primary endpoint, shared S3, and one logical
redundant Cold RPC endpoint. The database lease fences archiver publication; the
operator must separately enforce database-primary fencing and the maximum number
of S3 clients sharing the configured budget. Keep RPC and HTTP listeners on a
trusted network with access controls and TLS termination as appropriate. vmtier
has no catalog HTTP API.

Archive sources must be Hot-only stock vmselect endpoints covering all Hot shards.
Keep tenant IDs, source IDs/URLs, and shard topology stable; tenants and sources
can only be added, with [`catalog add-streams`](serve.md#add-tenants-or-sources). The [shards](serve.md#sources-with-shards)
of a source never change. Enforce the lateness
bound on every ingestion path, measured until the sample is searchable in Hot
([time contract](design.md#data-and-time-contract), [bounded-lateness deployment](bounded-lateness.md)),
before setting `lateness_enforced=true`. Block
mutation APIs at the query frontend. Validate the [time and coverage contract](limits.md)
and run [preflight](preflight.md) before initializing a catalog.

## Maintenance and backup

For SQLite, stop `serve` before inspection, payload verification, import, backup,
or restore.
Use the [offline catalog commands](sqlite-catalog.md); they acquire the same lock
and refuse a live owner. Allow enough Hot retention headroom for downtime and
catch-up. Copy complete backups to another failure domain. Do not copy only the
main file of a live SQLite database: committed state can still be in the WAL.

Restore into a fresh directory with a new catalog ID, preserve the saved contract
and blob locator, and isolate the old owner before restarting. The scheduler
rearchives missing windows only while Hot still retains them. Metadata backups
cannot recover missing object bytes or expired source data. Compare Cold-only
and Hot/Cold boundary queries before cutover; see [recovery evidence](recovery-validation.md)
for the tested scenarios and their limits.

PostgreSQL `status` and `verify` can run online. Reserve an S3 budget share for
verification; it checks the initially observed coverage while archiving can
continue. Use PostgreSQL native backups and WAL/PITR, test restoration, and fence
the old authority before promoting or switching databases. Database replication
is not a backup, and a metadata restore cannot restore missing payloads. For
SQLite-to-PostgreSQL cutover, use the [stopped-writer migration](postgres-migration.md);
a stale SQLite catalog cannot resume after PostgreSQL publication advances.

### Backups, compaction, and backfill

[Window compaction](serve.md#window-compaction) and [manual backfill](#manual-backfill)
replace published objects, and garbage collection later deletes the superseded
ones. A backup taken before the replacement still references them. After the
deletion, restoring that backup succeeds and `status` reports normal coverage,
but every query over a replaced window fails with `object not found`. The
restored service does not archive those windows again, because its coverage
already includes them.

Such a lost range has these consequences and ways out:

- `vmtier backfill` cannot repair it, even while Hot still holds the samples: it
  reads the stored objects first and fails on the missing one.
- Every compaction pass that tries the range fails. This can delay or stop the
  compaction of other ranges, until `cold_retention` retires the lost range.
- While Hot still holds the range, a backup taken before those windows were
  published lets the restored service archive them again, if none of the backup's own
  windows is lost. Otherwise archive again from Hot into a new catalog with a new prefix.
- On a versioned bucket, the deleted objects still exist as noncurrent versions until
  a lifecycle rule expires them. Removing their delete markers with S3 tools should
  bring them back; this was not tested. vmtier has no command for it.
- If none of these applies, vmtier has no procedure that recovers the range.

If you compact or backfill and `service.orphan_gc_interval` is set:

1. Take a new backup after each compaction or backfill, before garbage collection
   deletes the superseded objects. That happens no earlier than
   `max(orphan_gc_min_age, 10m)` after the replacement. With scheduled
   compaction, take backups on a schedule that is shorter than the minimum age.
2. Keep `service.orphan_gc_min_age` longer than the age of the oldest backup that
   may be restored. Count the age until garbage collection stops, so add the time to
   notice a failure and stop the old service. The default is `24h` and the maximum
   is `720h`. For example, with weekly backups and up to two days to react, use more
   than `216h`. Superseded, failed and retired objects then occupy storage for
   that long.
3. Treat a backup older than the minimum age as unusable for windows that were
   replaced after it. Raising the minimum age does not bring back deleted objects,
   and lowering it can invalidate existing backups at the next pass.
4. Before a restore, stop every process that uses the old catalog, and keep them
   stopped: a later collection pass can delete objects that the restored
   catalog references. On SQLite, restore with `catalog restore -check-objects`: it creates the
   catalog only if every referenced object exists, and otherwise names the affected
   time ranges, so that you can try a newer backup
   ([details](sqlite-catalog.md#offline-backup-and-restore)). On PostgreSQL, run `verify`
   after the recovery and before serving; it reads every referenced object and names
   the first window with a missing one. With `cold_retention`, that window can be one
   that expired after the recovery target, which is harmless but hides later windows.
   In that case start one replica without query traffic, wait until garbage
   collection has retired all expired windows (`start_ms` in `status` no longer
   advances from pass to pass), and run `verify` again. If `verify` then still names a
   missing object, choose a later recovery target.

The rule relies on the catalog's clock (the database's with PostgreSQL): a step
forward shortens the wait.

The rule applies to PostgreSQL backups and to the recovery target of a
point-in-time recovery as well. A recovery of PostgreSQL 16 to a time before a
compaction failed in the same way in one manual check. A recovery to a time
before a backfill was not tested; expect the same. `verify` runs online there.

See [ADR 0038](adr/0038-backups-and-superseded-objects.md) for the evidence and the options considered.

## Sakura Object Storage

The deployment requirement assumes conditional PUT is unavailable on Sakura Object Storage; this is not a claim that the public API documentation specifies every conditional-header behavior. vmtier sends no conditional PUT and does not use ETags for correctness.

The adapter sends Content-MD5 in line with the checksum scope in the [official API documentation](https://manual.sakura.ad.jp/cloud/objectstorage/api.html). It independently verifies stored content with read-back GET and SHA-256. The [April 9, 2026 announcement](https://cloud.sakura.ad.jp/news/2026/04/09/objectstorage-checksum/) reports removal of earlier SDK checksum compatibility restrictions; an older AWS SDK is not a deployment requirement.

The documented bucket limits are 100 requests/second and 100 concurrent requests for the [standard plan](https://manual.sakura.ad.jp/cloud/objectstorage/about.html), and 10 requests/second with one concurrent request for the [archive plan](https://manual.sakura.ad.jp/cloud/objectstorage/archiveplan.html). The SQLite `serve` runtime shares one paced budget across archival, reads, metadata, verification, and every SDK retry attempt, defaulting to 80 requests/second, eight in flight, and 64 queued requests. An archive-plan candidate is eight requests/second, one in flight, and 64 queued; it remains unqualified on the actual provider. All clients using the bucket must fit the aggregate provider limits; a dedicated prefix alone does not isolate them.

For PostgreSQL, the configured S3 totals are aggregate budgets divided by
`service.max_replicas`. Include rolling replacements and online `verify` and `audit` runs in
that maximum; static allocation does not discover or exclude extra clients. See
[budget allocation](ha-deployment.md#static-s3-budget-allocation) for rounding, pacing,
and failure behavior.

No actual Sakura bucket or credentials have been used to validate connectivity, SigV4, visibility after PUT, Range GET, multipart upload behavior and quotas (#15), recovery, or performance. The local Moto backend and proxy that rejects conditional requests and removes ETags approximate these API constraints; they are not service certification. See the [SQLite service example](../examples/serve-sakura.json), [service budget metrics](serve.md), and [ADR 0018](adr/0018-s3-multipart-upload.md).

## Monitoring

Liveness reports a running process. Readiness checks configured coverage and retention headroom, but does not prove that actual VM retention and ingestion rules match the configuration. Monitor archive outcomes, last commit, unarchived windows, lag, retention headroom, object requests/bytes/errors, gateway failures, and query-limit rejections.

The gateway exposes `/health`, `/serving`, `/ready`, and `/metrics`. `/serving` returns HTTP 503 only when the catalog check of a query fails; use it for load balancer checks. `/ready` returns HTTP 503 unless contiguous coverage for every tenant and source reaches `floor((now-H-G)/window)*window`, where `G` is the [publication allowance](serve.md#publication-allowance), zero by default. Reading an old catalog successfully is insufficient. A query requiring an unarchived interval fails; a query entirely within previously committed coverage can still work while archival of newer windows is delayed.

| Metric | Meaning |
| --- | --- |
| `vmtier_ready` | Result of catalog and coverage checks. |
| `vmtier_coverage_end_ms{tenant=...}` | Contiguous coverage end across all configured sources. |
| `vmtier_archive_lag_seconds{tenant=...}` | Difference from the end of the newest window that is eligible for archiving. `publication_allowance` does not reduce it. |
| `vmtier_retention_headroom_seconds{tenant=...}` | `coverage_end + R - now`, using configured retention rather than an automatically read VM setting. |
| `vmtier_query_requests_total`, `vmtier_query_errors_total`, `vmtier_blocks_total` | Gateway requests, errors, and returned blocks; metadata uses the same read path. |
| `vmtier_object_get_requests_total`, `vmtier_object_range_requests_total`, `vmtier_object_download_bytes_total`, `vmtier_object_put_requests_total` | Per-process object-store I/O (single-object `PutObject` requests are counted separately from multipart part PUTs). |
| `vmtier_object_multipart_create_requests_total`, `vmtier_object_multipart_part_requests_total`, `vmtier_object_multipart_complete_requests_total`, `vmtier_object_multipart_abort_requests_total` | Per-process S3 multipart upload HTTP attempts (create, part PUTs, complete, abort), including SDK retries. |
| `vmtier_cache_hits_total`, `vmtier_cache_misses_total` | Immutable index and block cache activity. |
| `vmtier_build_info{version,commit,go_version,vm_version}` | Constant 1 identifying the running build; compare `commit` with the release's build record during upgrades. |

Both service backends expose archive metrics
directly; PostgreSQL also exposes `vmtier_archive_leader` for local lease ownership.
Metrics also consult the catalog. Monitor catalog health, persistent-disk capacity
and I/O errors, and backup status separately.

Retention headroom is the finite time until the oldest unarchived sample expires in Hot. The archiver stops earlier, when the headroom has fallen to `safety_margin`. An alert does not extend it. VM can exclude samples through its retention filter even while their physical parts remain on disk, so physical file existence is not extra recovery time.

### Service capacity and failure accounting

Both service backends expose cache, query admission, failed-window, and
committed-object signals. Local catalog file lengths exist for SQLite only: a
PostgreSQL catalog omits `vmtier_catalog_file_bytes`; use PostgreSQL monitoring
for its storage usage. These observations do not list the blob backend:

| Metric | Accounting |
| --- | --- |
| `vmtier_catalog_file_bytes{file="database\|wal\|shared_memory"}` | SQLite only. Apparent local file lengths, including reusable/free pages; not filesystem allocated blocks. WAL and shared-memory files may be absent and then contribute zero. |
| `vmtier_catalog_committed_object_bytes{kind="data\|index"}` | Sum of byte lengths in committed pack descriptors, retained across restart. Excludes unreferenced/failed attempts, other prefixes, provider versions, and provider overhead; this is **not measured bucket usage**. |
| `vmtier_catalog_windows`, `vmtier_catalog_packs` | Committed logical windows (including empty windows) and immutable pack references. |
| `vmtier_stream_committed_object_bytes{tenant,source,kind="data\|index"}`, `vmtier_stream_windows{tenant,source}`, `vmtier_stream_packs{tenant,source}` | The same accounting per stream of the catalog's coverage; the totals above are their sums. A stream without windows reports zero. Use them to see which tenant or source makes the Cold tier grow. Label values come only from the stored contract, so the series are bounded by its tenants and sources. |
| `vmtier_stream_last_window_packs{tenant,source}` | Packs of the newest window of each stream; zero without windows. After [compaction](serve.md#window-compaction) it can be a compacted span, which has the packs of several windows. A window can have at most 1,024. Above that its stream stops, and its coverage with it. Act well before, for example at 700: a stream that grows needs a new catalog with (more) [shards](serve.md#sources-with-shards). |
| `vmtier_catalog_capacity_available` | One only when the current bounded observation succeeds. Capacity gauges are omitted on failure, rather than reporting stale values or false zeroes. |
| `vmtier_cache_used_bytes`, `vmtier_cache_limit_bytes`, `vmtier_cache_entries`, `vmtier_cache_inflight_reads` | Retained immutable raw bytes plus keys and a conservative per-entry bookkeeping allowance; excludes allocator/GC overhead, transient parsed indexes and active-query allocations. In-flight shared reads are bounded separately. |
| `vmtier_query_memory_limit_bytes`, `vmtier_query_work_bytes`, `vmtier_query_memory_reserved_bytes` | Shared admission allowance, reservation per accepted query, and currently reserved work. These are accounting limits, not measurements of process RSS. |
| `vmtier_query_limit_refusals_total{reason=...}` | Resource refusals with a fixed reason vocabulary: `memory_admission`, `shared_reads`, `read_bytes`, `decoded_bytes`, `catalog_plan`, `blocks`, `series`, `response_bytes`, or `request_budget` (the query needs more object requests than the budget admits before its deadline). Other backend failures and cancellations do not masquerade as limit refusals. |
| `vmtier_archive_failed_windows_total{tenant=...,source=...,reason=...}` | Errored attempts for configured tenant/source pairs only; reasons are `error`, `timeout`, `canceled`, and `verification`. `verification` means that the data disagreed (the raw source, the oracle counts or the read-back objects differ from the native export) and takes precedence over a timeout or cancellation; it needs investigation, not only a retry. A retry increments again; skipped/backoff windows do not. Shutdown cancellation is counted if a window was attempted. No timestamp or error-message labels are used. |
| `vmtier_catalog_unpublished_objects{state="pending\|retired\|deleting\|foreign"}` | Object ledger records no window references: pending keys of running or failed attempts, keys of windows retired by Cold retention, keys claimed by garbage collection whose deletion has not finished, and (PostgreSQL) pending keys of another database incarnation, which are never collected. Counts objects. Omitted when the catalog cannot be read. |
| `vmtier_catalog_unpublished_object_bytes{state}`, `vmtier_catalog_unpublished_objects_unsized{state}` | Sum of the object sizes recorded for those keys, and the keys without a size (recorded before SQLite schema 3 or PostgreSQL schema 4). A size is recorded before the upload, so a key whose PUT never ran or whose object is already deleted still counts until garbage collection forgets it. While a state has unsized keys, its byte sum is a lower bound. Omitted with the counts. |
| `vmtier_orphan_gc_*`, `vmtier_object_delete_requests_total`, `vmtier_object_multipart_abort_requests_total` | [Garbage collection](serve.md#garbage-collection) passes, failures, claimed objects, aborted multipart uploads (`vmtier_orphan_gc_aborted_uploads_total`), deleted objects, last success, DELETE attempts, and multipart abort attempts. |

Attempt/refusal counters and cache/admission state start over on process restart;
committed totals are read afresh from the catalog. An errored attempt is not necessarily
a new missing window: failure after commit acknowledgement can leave the window
committed, so interpret failures together with coverage and lag. The ledger's byte
gauges cover only keys vmtier recorded: objects left before the ledger existed or
written by other software are not counted. Garbage collection is opt-in and does
not cover objects left before the ledger existed. Use provider accounting for actual bucket growth and
host monitoring for disk availability and peak RSS. Provider bucket usage minus
the committed and unpublished byte gauges approximates the objects vmtier does
not know (other catalogs, older versions, objects left before the ledger) plus
the unpublished keys without a recorded size. The ledger gauges and the capacity
gauges come from separate read-only transactions: a retirement between them can
leave one scrape counting a window's objects in neither. A steadily growing `pending`
count with garbage collection enabled means attempts fail faster than they are
collected, or that collection fails; check `vmtier_orphan_gc_failed_passes_total`.
Each capacity scrape reads the catalog status and one coverage row per stream,
which holds the stream's committed pack count and lengths
([ADR 0012](adr/0012-stream-totals.md)); a stream's window count follows from its
coverage range. The cost therefore grows with the number of streams, not with the
archived history. Publication and Cold retention update these totals in the
transaction that changes the windows; restore and the PostgreSQL import
recompute them from the packs. The totals never block publication, retention or
a restore. A negative total can only come from a drift; it makes the capacity
gauges unavailable (`vmtier_catalog_capacity_available 0`) until
`catalog upgrade`, run on the current catalog, recomputes the totals in place. The shared five-second scrape context bounds the
observation time. With PostgreSQL, every scraped replica reads the shared
database. The [catalog-capacity report](catalog-capacity-validation.md) records
scrape latency and selection contention for its 87,600-window fixture.
Compare rising failed-window/refusal rates with declining retention headroom
before increasing workloads or resource limits. These signals do not extend the
time available to recover an unarchived suffix.

Catalog capacity totals describe both service backends; failed-window metrics
also describe the active PostgreSQL archiver. The capacity totals are stored in the catalog itself; they do not add
an in-memory catalog mirror.

## Failure and restart behavior

| Failure | Response |
| --- | --- |
| Export timeout, missing source, or interrupted native stream | Do not advance the catalog. Restore the source and retry while Hot can still export the data. |
| Native export truncated at a record boundary, or a missing conflicting-timestamp block | EOF and counts alone do not establish completeness. The independent raw JSON matrix comparison checks every series, timestamp, and value and rejects mismatches. |
| Upload or read-back verification failure | Uncommitted objects are invisible to queries. Retry the archive. |
| Catalog generation conflict | Reload identity, generation, and coverage and reconcile the attempted window. Investigate unintended writers if conflicts persist. Do not replace CAS with an unconditional catalog overwrite. |
| PostgreSQL archiver lease expires or renewal fails | Cancel that owner's archive attempt; committed reads remain available. A successor must acquire a new fencing token before publication. |
| PostgreSQL primary unavailable or endpoint points to a standby | Fail authoritative reads and writes. Restore routing to an eligible writable primary using the deployment's fencing and promotion procedure. |
| Process stops just after commit | Reload the authoritative catalog. Do not infer coverage from the presence or absence of a success log. |
| `stored windows of tenant ... are missing at ...`: the catalog lost a window row inside its committed coverage, or a damaged index hides it | Fail the query ([ADR 0037](adr/0037-selection-requires-complete-coverage.md)). With [shards](serve.md#sources-with-shards), only the queries that read the damaged shard fail; `verify` checks all of them. Stop manual changes of the catalog database. Check the indexes first (PostgreSQL: `REINDEX TABLE` on `windows` after a change of the collation order; SQLite: `PRAGMA integrity_check` on a copy). If the row is gone, restore a catalog backup, then run `verify`. |
| Missing or corrupt object, or GET failure | Fail the query. Restore the original bytes, verify them, and retest; do not replace the failure with an empty result. |
| Hot retention deadline exceeded | Do not commit an empty window as success. Missing data needs another complete recovery copy. |

Published object keys are never reused. A new attempt uses a fresh nonce and keys, so a lost PUT response or generation conflict can leave orphan objects. Every key is recorded in the catalog's object ledger before its upload (and for opt-in multipart uploads above `store.multipart_threshold_bytes`, the S3 `upload_id` is recorded before the first part), so [garbage collection](serve.md#garbage-collection) can abort incomplete uploads and delete these orphans later. Queries read only catalog references. After a lost commit response, reload the authority before deciding what remains to publish. A publication whose keys garbage collection claimed fails with `object key is not a pending upload of this catalog`; the next attempt uses fresh keys.

## Late writes, backfill, and deletion

The `H > L` contract assumes accepted writes arrive before a window is archived. If an older sample is written to Hot afterward, vmtier does not guarantee that it will survive in Cold once Hot retention removes it. A read gateway cannot detect or reject violations on a direct write path.

There are no deltas, automatic overlap re-exports, or tombstones in vmtier. Treat committed windows as immutable: the only change to their samples is the add-only [manual backfill](#manual-backfill) below, for windows that Hot still holds. For a window that Hot no longer holds, or to correct or remove stored samples, rebuild the complete archive under a **new prefix** from an isolated source holding the corrected full history, compare it with the reference, and switch to a new gateway with VM result caching disabled, or with every frontend's [result cache reset](compatibility.md#stock-result-cache). That is a manual migration approach, not a command.

### Manual backfill

`vmtier backfill` adds the samples that an administrator wrote to Hot after their windows were published to those windows ([ADR 0023](adr/0023-manual-backfill.md)). It is an exception path. Ingress must keep enforcing `L`; nothing runs the command automatically.

1. Write the samples to Hot on a path that bypasses the lateness boundary on purpose (for the [example ingress](../examples/ingress/README.md): directly to the private `vminsert`, with `vmstorage` restarted with a `-maxBackfillAge` that admits them). Restore the boundary afterwards.
2. On SQLite, stop `serve`: the command takes the directory lock. On PostgreSQL the command runs online under the archiver lease; while a `serve` replica holds the lease the command fails with a lease error, so stop the archiving replicas or run it while none holds the lease. Gateways keep serving. `-dry-run` takes the same lock or lease.
3. Wait until Hot serves the samples to the archiver's source `vmselect`. The command cannot see a sample that Hot does not serve yet, and stock VictoriaMetrics serves a new series to the export some seconds after it answers ordinary queries for it. Use `-dry-run` (step 4) until `added_samples` is the number that you wrote. A run that was too early is not harmful: it adds what Hot served, and a later run adds the rest. `-dry-run` exports and compares but builds no packs, so a pack bound can still fail the real run.
4. Check, then run, with a range of whole published windows in epoch milliseconds:

   ```sh
   .bin/vmtier backfill -config serve.json -tenant 1:2 -source hot-a -start 1700000000000 -end 1700007200000 -dry-run
   .bin/vmtier backfill -config serve.json -tenant 1:2 -source hot-a -start 1700000000000 -end 1700007200000
   ```

   `-tenant` and `-source` may be omitted when the configuration has one of each. With several sources, run the command for each source that received the samples. The result reports the stored windows of the range (`windows`), those that gained a sample (`replaced_windows`), and `added_samples` and `added_series` (a series that is new in several stored windows counts once for each). After the run, repeat it: `replaced_windows` of 0 confirms that Cold holds everything that Hot serves for the range. The result is printed even when a window failed; the windows before it stay replaced, and repeating the range continues, because a window without new samples is left unchanged.
5. Reset the [stock result cache](compatibility.md#stock-result-cache) of every frontend that has it enabled.

What the command guarantees and refuses:

- It only adds. A stored sample that the source no longer holds stays in Cold. A window for which the source serves another value for a stored timestamp fails with both values and is left unchanged; correction and deletion are unsupported. The value that the source serves is the one that the deduplicator of the catalog contract keeps, as in a first publication: the greatest value of the rows of one timestamp. A second row with a smaller value or a stale marker at a stored timestamp is therefore neither a conflict nor a change, and the command does not report it.
- The source must still hold the whole window, as for a first publication (`hot_retention` and `safety_margin`). An older window is refused.
- The range must lie inside the stream's published range and select whole stored windows. A range that cuts a [compacted span](serve.md#window-compaction) is refused with the span's bounds; select the whole span. One range covers at most 1,024 base windows, and one stored window or span at most 128 MiB of packs and 5,000,000 stored and exported rows together; these bounds have no flag. The stored rows of the window and the exported rows inside it count together, so a window with more than about 2.5 million samples cannot be backfilled, although it can be archived in the [normalized form](archive-packs.md#pack-rotation-and-limits). `archive_timeout` bounds each step separately: the read of the stored window, the export of each base window, and the upload with its commit.
- Each replacement follows the publication protocol (keys recorded before upload, read-back comparison, independent decode, one catalog transaction). The superseded objects are deleted by [garbage collection](serve.md#garbage-collection) no earlier than `max(orphan_gc_min_age, 10m)` after the commit; without garbage collection they remain. A catalog backup taken before the backfill needs them: take a new backup after the run ([backups, compaction, and backfill](#backups-compaction-and-backfill)).

### Audit the series of published windows

The archiver checks each window with the selectors that exported it, so it cannot notice a series that the source leaves out of all of them ([ADR 0039](adr/0039-archive-streams-with-millions-of-series.md)). `vmtier audit` looks for such series in another way. It takes the metric names from the source, lists the series of each name, and compares them with the indexes of the published windows. It changes nothing.

```sh
.bin/vmtier audit -config serve.json -tenant 1:2 -source hot-a -start 1700000000000 -end 1700007200000
```

- Run it while Hot still holds the windows (`hot_retention` and `safety_margin`); an older window is refused. The range must have the bounds of published windows or [compacted spans](serve.md#window-compaction). On SQLite, stop `serve` for the whole audit: the command takes the directory lock, and nothing is archived or read from Cold meanwhile. On PostgreSQL it runs online and needs no lease; it is one more client of the object store and of the source.
- The report has `missing_series` for the range and, for each window, the numbers of series and up to 20 examples (`missing_examples`) with their labels and sample counts. The source lists series for whole UTC days, so the audit counts the samples of every listed series that the window does not have. `listed_without_samples` is the number of those that have no sample in the window; they are not missing.
- The command exits unsuccessfully if a series is missing. Samples that reached Hot after the publication are the usual cause. Use [manual backfill](#manual-backfill) to add them, within its limits. If the samples were not late, report the examples as a defect: the assumption about the source (`A-VM-2` in [properties](properties.md)) can be wrong.
- It also exits unsuccessfully, with `complete` false, if it could not compare every series. It continues with the other metrics and windows, and `problems` gives up to 20 reasons for each window:
  - The source does not list a metric or a series that the window has, for example after a deletion in Hot.
  - It lists 100,000 metric names or more, or fewer than its index statistics count. It cuts such a list without a sign (`-search.maxTagValues` of `vmstorage`). With a value below the default, the audit can miss a cut list when several storage nodes hold different series; do not lower it for an audit.
  - It refuses to list the series of a metric at once (`-search.maxSeries`), and the values of the other labels do not divide them.
  - A metric name is not valid UTF-8. The archiver cannot store such a series.
- An audit ends early if the source fails three times to answer a request. A list has only 5 seconds by default (`-search.maxLabelsAPIDuration` of `vmselect`).
- It compares the series and not their samples: a stored series that lacks samples is not reported. The archiver verifies the samples of each series that it exports. A series that the source leaves out of its own lists too is found by neither.
- For a source with [shards](serve.md#sources-with-shards), give the ID of the source and not that of a shard. The audit compares the lists of the source with all shards together, so every shard must have published the range. [Compaction](serve.md#window-compaction) can merge the windows of a small shard and skip those of a large one: the audit then goes by the shortest windows, and a series of a longer window counts as published in the hours that one of its blocks touches. `shard` of an example is the source ID for its backfill. The audit also reports series that are in a shard whose conditions they do not meet.
- It keeps an entry for each series of a window in memory: about 90 MiB for 3 million series.
- It reads every index of the range, and sends its requests to the source one after another: at least one for each metric name, one for each value of a label that divides a large metric, and two sample counts for each list that has series outside the window. A large metric whose only useful label has a value for each series needs a request for each. Counts for a whole metric read its samples in the window. Audit a few windows first, above all windows shorter than a day, where most series of the day can be outside the window.

Although the gateway rejects delete, write, and administration RPCs, a delete sent through the top-level vmselect can modify Hot before Cold returns an error. Block the read frontend's HTTP mutation APIs at the access-control layer too. Deleting a series only from Hot can make it reappear from Cold. Environments requiring deletion need tombstones or a safe archive rebuild; vmtier does not provide deletion management.

## Retention changes and rollback

vmtier does not shorten Hot retention automatically. Before changing retention, check contiguous coverage for all tenants and sources, query the affected range through Cold alone, exercise failure responses, verify the lateness contract and recovery copies, and assess worst-case archive lag. These checks do not create protection against an unbounded outage.

A longer Hot retention does not bring expired samples back. If an unpublished window lost samples before the change, vmtier cannot detect that afterwards: it archives the window without them, and with a [publication allowance](serve.md#changing-the-allowance) queries succeed without them at once. Raise `hot_retention` only if every stream had positive retention headroom, with the earlier value, when the new retention of Hot took effect.

If Hot still holds the entire history, removing the Cold node restores a Hot-only frontend. If older history is absent from Hot, removing the gateway is not a complete rollback: restore and validate the data in an isolated VM with sufficient retention before switching. Do not restore into an active vmstorage data directory.

## GC, Cold retention, and upgrades

[Garbage collection](serve.md#garbage-collection), when enabled, deletes only objects that the catalog recorded: those of attempts that never published, and those of windows that compaction or backfill replaced or Cold retention retired. It aborts any recorded multipart upload ID before it deletes the object key. It never deletes an object that the catalog still references. A query that selected a window before its replacement or retirement is protected by the minimum wait of 10 minutes described below. It needs `DeleteObject` permission on the prefix (plus `AbortMultipartUpload` when `store.multipart_threshold_bytes` is used); on a versioned bucket, also a lifecycle rule that expires noncurrent versions. When multipart upload is enabled, an S3 lifecycle rule scoped strictly to `AbortIncompleteMultipartUpload` (for example after 7 days) may be added as a complement for zero-part uploads left by a crash before `upload_id` recording commits; never configure a lifecycle rule that can expire or delete completed objects. With PostgreSQL, every replica may enable it; only the archiver lease holder collects. Collecting failed attempts never deletes an object another catalog sharing the bucket references, and a restored or copied PostgreSQL catalog never collects the original's pending keys (they show as `foreign`); see [garbage collection](serve.md#garbage-collection) for the one kind of copy this cannot detect. The objects of windows that Cold retention retired, or that compaction or backfill replaced, are different: a catalog kept for rollback, or restored from an [older backup](#backups-compaction-and-backfill), may still reference them.

[Cold retention](serve.md#cold-retention), when `cold_retention` is set, retires whole windows older than the retention from the catalog and lets garbage collection delete their objects after `service.orphan_gc_min_age`. Opt-in [window compaction](serve.md#window-compaction) replaces aligned published windows with wider format-v1 spans and defers deletion of superseded source objects through the same retired ledger. Without Cold retention the catalog keeps every published window and storage grows with the archived data. Retired data cannot be recovered from a catalog backup, and compacted or backfilled windows only from a [recent enough one](#backups-compaction-and-backfill). Orphans from before the [schema upgrade](sqlite-catalog.md#upgrade-an-earlier-schema) are not collected. An `inspect` result alone is not permission to delete an object, and an S3 lifecycle rule must not delete objects referenced by the current catalog. Durable catalog backups and an active query's in-memory snapshot serve different purposes.

A query that selected a window before its retirement keeps reading the window's objects for at most the gateway's 30-second request cap, and a retired key waits at least 10 minutes by the catalog's clock (database time with PostgreSQL, the host's clock with SQLite) before garbage collection may delete its object. The wait starts after the retirement commits, however long the commit takes ([ADR 0014](adr/0014-retired-keys-age-from-commit.md)). If the catalog's clock steps ahead of a gateway's by more than about 9.5 minutes in between, or a gateway host is suspended while the catalog keeps time, such a query can fail on a missing object. It fails with an error and never returns a shorter result ([`specs/coldread.qnt`](../specs/README.md#counterexamples)). Keep clock synchronization on catalog hosts, and prefer slewing over stepping the clock.

Retirement accounts for readers that may still hold old references through the minimum age; do not approximate it with an arbitrary lifecycle expiration.

Follow the [compatibility upgrade procedure](compatibility.md) for codec, RPC, and reference-version checks. Packs carry revision checks and are not automatically migrated by replacing the binary.

A release with [normalized windows](archive-packs.md#normalized-windows) needs no catalog upgrade and no configuration change: after the restart it stores new windows normalized and does not touch published ones. Watch `vmtier_archive_normalization_fallbacks_total` and `vmtier_archive_normalizer_peak_bytes` during the first passes. To return to the exported form, set `"archive_normalization": "off"` and restart; windows that are already normalized stay readable. The exported form counts every exported row, including replicas and rows outside the window, so it can refuse windows that the normalized form archives, and then the coverage of that stream stops. Run [preflight](preflight.md) on busy windows with `"archive_normalization": "off"` before you set it, and also before a downgrade. Before a downgrade to a release without the setting, remove the key, because that release rejects unknown keys; the same holds for `max_block_rows`. See [upgrade and rollback](adr/0021-lossless-window-normalization.md#upgrade-and-rollback).

### Index encoding and earlier builds

New packs have a [binary index](archive-packs.md#index-encoding) by default. Every command reads both encodings, and published packs keep the index that they were written with, so a catalog from an earlier build needs no change.

A build from before the binary index cannot read one: it fails queries of such a pack, and fails `vmtier compact` and `vmtier verify` on it; it never returns an empty result. If a deployment runs such a build, update every process that reads the catalog (all `serve` replicas, including standby replicas, and every host that runs `vmtier compact` or `vmtier verify`) before any process writes with the new default. If the processes cannot be updated together, set `"archive_index_encoding": "json"` on the processes that archive or compact until all readers are updated.

Watch `vmtier_query_index_reads_total{encoding}` and `vmtier_query_index_decode_seconds_total`, the query error rate and `vmtier_query_limit_refusals_total`. To stop writing binary indexes, set `"archive_index_encoding": "json"` and restart. Packs with a binary index stay readable, and this setting does not convert them.

No command converts a published binary index to JSON. [Window compaction](serve.md#window-compaction) under the JSON setting converts only the spans of two or more windows that it rewrites, and other windows with a binary index leave the catalog only through [Cold retention](serve.md#cold-retention). A catalog with binary indexes therefore cannot go back to a build from before the binary index. To check, list the index keys with `vmtier plan`: a key that ends in `.idx` names a binary index. See [rollout, fallback and compatibility](adr/0022-binary-pack-index.md#rollout-fallback-and-compatibility).
