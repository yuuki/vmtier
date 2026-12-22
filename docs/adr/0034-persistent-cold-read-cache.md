# ADR 0034: Optional persistent Cold index cache

## Status

Proposed for [#86](https://github.com/yuuki/vmtier/issues/86), against
[main at aec6ab9](https://github.com/yuuki/vmtier/tree/aec6ab930fc252aa59ed5c58d227ee6477875866).
An experimental service implementation is available for evaluation.
Stock-VM differential and workload qualification remain outstanding.

## Review

Proceed to a prototype. The [workload replay](../workload-validation.md)
displaced a broad query from 16 MiB of RAM after cycling tenants. Revisiting it
cost two index GETs, two range GETs and 3,203,923 bytes. A restart also empties
the entire RAM cache. Persisting verified bytes could avoid both costs.

Recheck the benefit with today's default binary indexes. In the
[selective index experiment](../selective-index-validation.md)
48 indexes shrank from 329.8 to 88.5 MiB and the warm single-series query took
3 ms with 256 MiB of RAM cache. Neither experiment measured SSD benefit.
Increasing RAM within the existing limit is a useful control. Disk cannot
fix query budget refusals, decoding cost or an unavailable catalog. Keep it
off by default. Target repeated working sets larger than RAM that fit on disk.

## Proposed decision

Persist only complete, immutable pack indexes (binary and JSON) in a
gateway-local LRU. This delivers part of #86. Keep decoded indexes out of
both caches. Leave block caching in RAM and keep readGroup, readRange,
range verification and coalescing unchanged. Publication readback, offline
verification, compaction, backfill, GC and stock vmselect never use this
disk cache. No catalog, pack or wire changes.

A combined range AB cannot satisfy a request for B by exact key when A
happens to be in RAM. Conversely, after restart, separate files A and B
would miss for AB. Index objects have stable boundaries. Revisit payload
storage separately only if measured residual range traffic warrants a
block lookup design independent of RAM grouping. Defer segmented LRU and
TinyLFU until we have traces of index reuse.

### Visibility and identity

Keep admission, tenant checks, CatalogStatus, Repository.Select and coverage
checks for every Cold request, including metadata. Complete the catalog
transaction before any cache or object I/O. Require the selected plan's
catalog ID to match the validated status ID. Use the selected snapshot
even if publication advances generation between status and selection.

Pass a per-request scope through selectedPack to readIndex. For enabled
readers use the same index key for RAM, sharedRead and disk throughout
recovery, service and bypass. Use a distinct index prefix and hex SHA-256
of a versioned tuple of normalized blob locator fields, plan catalog ID,
tenant, source ID, window generation, pack format, index object key,
IndexBytes and IndexSHA256. Encode strings with length prefixes and integers
at fixed widths in big endian. Never put raw paths or credentials in names.

Global generation changes on unrelated writes and can stay unchanged on
retirement. Only selected references permit lookup. Compaction and backfill
select replacements. Earlier requests can finish within their deadline and
even fill late without making old references visible to new requests.
Restore and migration change the catalog ID. Disk contents cannot supply
coverage, a plan or a negative answer.

### Read path and failure semantics

1. Preserve readIndex's work checks and the 16 shared flights with
   independent waiter cancellation. Only the index flight leader in cached
   probes disk, after its RAM recheck. A metadata miss skips filesystem I/O.
   Never hold the RAM or disk metadata mutex over I/O or a worker wait.
2. Pin a resident file and try to reserve a worker and IndexBytes of buffer
   space without waiting. Release the pin if admission fails. In the worker
   require a regular file, exact size and a full read bounded by the current
   descriptor and reader limits (currently at most 16 MiB). Verify against
   the catalog digest on every read. Only the leader may accept the result,
   promote it to RAM and complete the flight. Retain per-query decoding,
   header checks, matching, clipping and work charges on every cache hit.
   A digest-valid but malformed index still fails normal validation.
3. Limit the wait through verification by both the probe timer and each
   request's remaining disk budget below. Use a single atomic handoff so
   a late completion cannot publish data or block on a departed leader.
   Detached workers retain permits, pins and buffers through cleanup.
   If the last waiter cancels, abandon the flight without starting S3.
4. For a miss, saturation, timeout, I/O error or corruption, a live flight
   uses the ordinary GetAtMost path once with existing S3 budgets and
   retries. Invalidate corrupt files before allowing another lookup.
   Require exact length and digest and recheck cancellation before cache
   insertion. After body close, offer a best-effort asynchronous fill.
   Never wait for eviction, writing, rename or cleanup to return source
   bytes. No negative caching.
5. Catalog failure still fails the query. During an S3 outage a disk hit
   supplies only the index. Any required uncached block or unavailable
   index fails the query without partial success. A disk hit may mask
   source index loss until eviction. Keep independent object verification.

### Cumulative wait and shared flights

Give each Cold request (including metadata) one query_wait_ms allowance
across all its packs. Use monotonic elapsed time. Charge each waiter only
for the overlap between its membership and the flight's disk phase, from
submission through verification or fallback. A follower pays from join,
even when it joins a flight already probing. RAM, S3 and time before joining
consume none of this allowance. Request deadlines and cancellation always
apply. The allowance bounds scheduled disk waits, not total query latency.

Under the flight lock, record disk phase start and end and each waiter's
remaining allowance. Wake the leader to recompute the earliest live budget
expiry on join or departure. A canceled waiter leaves independently.
At the first live budget expiry, atomically switch the entire flight to
one shared source fetch if still probing. A zero-budget caller skips new
probes and requests the same switch on joining an existing probe. Recheck
live waiters and deadlines at handoff, including when timer delivery is
late. Once switched, ignore late disk results. Never split the S3 flight.
This can cost other waiters a disk hit during an outage. It keeps source
concurrency bounded and preserves independent cancellation.

For example, 400 sequential 80 ms hits would take 32 seconds despite a
100 ms probe timeout. With a 500 ms allowance, six hits spend 480 ms,
the seventh gets at most 20 ms and later misses go directly to S3.

### Temporary bypass and retry

A read that reaches read_timeout_ms from submission opens a 30-second
cooldown for new probes and fills. A shorter query budget, cancellation,
corruption or lack of permits alone never trips it. Keep the timeout
independent of new joins. Existing jobs remain counted. At cooldown end
admit one trial at a time. Use the next eligible resident read or, for
a miss, an asynchronous fill from an ordinary verified source response.
This allows recovery even if the working set has changed completely.
Other flights bypass. A timely verified hit or successful trial publication
restores admission. No synthetic S3 requests. A trial read uses the normal
probe timeout. A trial fill has a 30-second watchdog and never delays the
caller. Timeout or I/O error restarts cooldown. Cancellation, query budget
expiry, corruption and skipped fills release the trial slot immediately.
Detached jobs still consume permits and buffers. A late fill must finish
accounting for any file it published but cannot restore admission.
Use a state generation so stale completions cannot change newer decisions.
Neither retry nor success may override shutdown or unsafe accounting.

### Proposed configuration and resources

Omit the top-level disk_cache to disable. Example values are experimental.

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

Require all fields, positive integers with checked arithmetic, max_entries
at most one million, max_fills < max_io <= 16, max_buffer_bytes from
32 to 256 MiB, read_timeout_ms at most 1000, query_wait_ms at most 5000
and only lru. Reject invalid settings.
Keep cache_bytes independent, including zero. Size both limits from observed
index sizes. At 64 KiB per index the example reaches its entry limit at
8 GiB. Report which limit caused eviction. Attribute each successful LRU
removal to the constraints still unsatisfied when selecting that victim
(bytes, entries or both). Count its rounded charge even if publication
later fails. These observations leave the persistent index and probe
state machines unchanged.

- Admit disk jobs only under a separate supervisor. No pending job queue.
  Reserve one of max_io slots for each job including its cleanup. At most
  max_fills jobs can write. Leave at least 16 MiB of max_buffer_bytes
  unavailable to fills so one maximum-size read can run even at full
  write admission. Reads may borrow all unused capacity. Count detached
  fills against both limits. Reserve buffer capacity before copying a fill
  into an exact-size owned allocation or allocating a read. Skip if full.
  Include timed-out jobs until completion. On successful transfer the
  read buffer becomes the ordinary flight buffer. Metadata and flight
  buffers are separate from this worker allowance. Measure RSS as well.
- A fill claims its digest exclusively. Skip resident, pending, deleting
  or oversized entries. Round the length up to filesystem allocation units.
  Under the metadata lock plan enough unpinned LRU victims to cover both
  deficits. Limit the search to 64 entries. If insufficient, drop the fill
  without deleting anything. Otherwise mark victims unavailable and grant
  this fill exclusive rights to their freed capacity plus any free space
  it needs. Other admissions cannot spend those credits. Delete outside
  the lock, retaining each charge until close and successful unlink.
  Convert credits to one entry and the rounded byte reservation before
  creating a temporary file. On failure stop eviction, release unused
  claims and restore untouched victims. Already deleted files are lost.
  Count pending reservations, temporary, resident, pinned and deleting
  files exactly once. Use a volume quota for a physical ceiling including
  filesystem overhead. Keep cache storage separate from the catalog volume
  so ENOSPC cannot prevent catalog commits.
- Write a unique temporary file in the same directory, check writes and
  close, atomically rename and publish in memory. On failure clean up and
  retain charges if cleanup fails. Disable further fills on uncertain
  accounting. No durability barrier per fill. Power loss may lose entries.
  Interrupted writes and untrusted filenames never establish validity.

### Ownership, recovery and shutdown

In cmd/vmtier/serve.go start the supervisor in bypass mode. Run initialization
in a single background job. Serve normally through RAM and the object store
while recovering. Require an absolute private local directory (0700, files
0600), disjoint from catalog and blob storage. Use directory-relative
operations without following symlinks. Acquire an exclusive process lock
before mutation. Initialize only an empty dedicated directory under lock.
Sync the version marker and directory before allowing fills, including
on reopen after an interrupted initialization. This one-time barrier
prevents later payloads from surviving without their directory marker.
Refuse unsafe ownership, shared use and unknown markers without cleanup.
No other process may modify the directory while it is owned. If a file
loses its private mode or gains another link, leave it in place and
suspend new fills. Stop pending eviction before the next victim.
Warn and stay in bypass on initialization failure.

Under lock stream the versioned directory in bounded batches. Remove owned
abandoned temporaries. Rebuild a fixed-capacity digest and size table with
cold recency, trimming owned files to both limits as the scan proceeds.
Never allocate from an unchecked file size. Enable only after a complete
scan. After 30 seconds without a completed batch, report stalled recovery
and keep serving in bypass. A slow scan making progress may take longer
than 30 seconds. Never start a second scan while a call is blocked. Resume
on progress. On transient scan failure discard the partial table and
retry from scratch under the lock after 30 seconds, then 60 seconds,
doubling up to five minutes. Stop retries on shutdown or unsafe directory
state. Report elapsed time, batch progress and retries in bypass.

Serialize shutdown with admission and activation. First close admission
permanently, wake waiting leaders to bypass or cancel and stop recovery.
Track every admitted job before releasing the admission lock, including
startup, detached reads and asynchronous fills. Drain through final close
and cleanup before releasing the directory lock. An abandoned shared flight
returning later sees closed admission. If drain exceeds 10 seconds, log it
and retain the lock until actual drain or process exit. Never unlock on a
timer. A successor unable to lock starts in bypass.

Index files contain sensitive labels. Encrypt the volume and exclude it
from backups. Retirement removes visibility immediately for new plans.
Physical copies can remain indefinitely. For disposal stop every replica
and wipe its dedicated cache or destroy its volume key. Leave disabled
where deletion deadlines require automatic purge.

## Acceptance and rollout

1. Register requirements in specs/properties.json before production code.
   Extend coldread.qnt and sharedread.qnt to separate untrusted files from
   verified values and model handoff, timeout, late completion, restart,
   reservations, waiter budgets, cooldown trials and lock ownership.
   Preserve S-READ-4, S-CACHE-1, S-SHARE-1 and S-SHARE-2. Add negative controls for stale references,
   skipped verification and early unlock. Update checks and run
   make test-quint in a separate verification change.
2. Test both catalog backends and encodings under the race detector.
   Cover changed IDs and locators, tenants, exact limits, eviction under
   pins, shrink, short writes, ENOSPC, corruption and crashes around rename.
   Stall recovery, reads, writes and cleanup independently. Assert bounded
   workers and bytes, live S3 fallback, follower cancellation isolation,
   no late promotion and no second owner during shutdown. Use a fake clock
   for the 400-pack case, a late zero-budget join, departure of the earliest
   waiter, simultaneous timeout and completion, and a stale trial finishing
   after a successful retry. Test recovery with only new keys.
   Exercise a scan exceeding 30 seconds, stalled
   recovery, saturated fill buffers and competing evictions with pinned
   victims. Assert one logical fetch per identical cold flight. After fills
   finish and recovery succeeds, an isolated repeat with resident indexes,
   timely probes, sufficient cumulative budget and available workers must
   make zero index GETs. Assert range GETs still occur for cold blocks.
3. Disable stock result caching and deny partial responses. Compare exact
   samples and metadata with stock VM before and after compaction, backfill
   and retention over the retained interval. Keep stale files present and
   test an old in-flight plan separately. Test catalog outage, index-only
   hits during S3 outage with warm versus cold blocks, and one missing index.
4. Preserve vmtier_cache_* semantics. Under vmtier_disk_cache_ expose hits
   and misses per leader probe, bypasses, timeouts, dropped fills, I/O
   errors, corruption, bytes read/written, evictions, recovery, state,
   entries, charged and reserved bytes, buffer usage, jobs, limits,
   cumulative wait, exhausted budgets, trial outcomes and state transitions.
   Use bounded operation and reason labels only.
5. Replay identical packs with RAM only, larger RAM and RAM plus disk.
   Include repeated long queries, cold start, warm restart, point queries
   mixed with scans larger than disk and both OS page-cache states.
   Report index GETs and bytes separately from ranges, retries, p50/p95/p99,
   disk allocation, writes, recovery, RSS and page-cache usage. Also pair
   runs under the same total memory limit including disk metadata, worker
   buffers and charged OS page cache. Hold query limits and concurrency
   fixed, reduce RAM cache capacity to fit, and report actual peaks,
   refusals and timeouts. Report infeasible configurations explicitly.
   Show this comparison separately from the equal-RAM-cache gate. Record
   hardware, concurrency and limits. Proposed prototype gate over five
   paired runs using median per-run results against equal RAM cache_bytes:
   reduce index GETs and index bytes by at least 50% on a repeated working
   set larger than RAM that fits disk, with mixed point p95 and p99 each
   increasing by at most 10%. Report failures and variation. Keep opt-in
   regardless of outcome.
