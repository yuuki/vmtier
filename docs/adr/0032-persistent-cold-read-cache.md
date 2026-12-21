# ADR 0032: Optional persistent Cold read cache

## Status

Proposed for [#86](https://github.com/yuuki/vmtier/issues/86), against
[main at aec6ab9](https://github.com/yuuki/vmtier/tree/aec6ab930fc252aa59ed5c58d227ee6477875866).
This is a design for evaluation. No configuration or metrics below ship yet.

## Review

Proceed to a prototype. The [workload replay](../workload-validation.md)
displaced a broad query from 16 MiB of RAM after cycling tenants. Revisiting it
cost two index GETs, two range GETs and 3,203,923 bytes. A restart also empties
the entire RAM cache. Persisting verified bytes could avoid both costs.

Recheck the benefit with today's default binary indexes. In the
[selective index experiment](https://github.com/yuuki/vmtier/blob/aec6ab9/docs/selective-index-validation.md)
48 indexes shrank from 329.8 to 88.5 MiB and the warm single-series query took
3 ms with 256 MiB of RAM cache. Neither experiment measured SSD benefit.
Increasing RAM within the existing limit is a useful control. Disk cannot
fix query budget refusals, decoding cost or an unavailable catalog. Keep it
off by default. Target repeated working sets larger than RAM that fit on disk.

## Decision proposed

Add a disposable, single-owner cache to the service's Cold reader only.
Leave the BlobStore, publication readback, offline verification, compaction,
backfill, GC and stock vmselect result cache untouched. In particular, a
verification read must still reach the object store. No catalog, pack or
RPC changes are required.

### Authority and identity

1. Keep admission, tenant checks, CatalogStatus, Repository.Select and coverage
   checks on the existing request path, including metadata. Finish the catalog
   transaction before file or object I/O. Fail on a plan ID different from
   the validated status ID. A newer generation in the same catalog can be
   legitimate. Use the selected snapshot throughout the request.
2. Carry plan ID, normalized blob locator, tenant, source and window generation
   from the plan and validated status through selectedPack to the reader.
   With disk enabled, namespace RAM entries and shared reads consistently too.
   Hash a versioned, length-prefixed encoding of this scope, pack format,
   object kind, immutable key, object size and object SHA-256. Append the
   actual offset and length and, for data, the ordered block boundaries and
   expected SHA-256 values from the verified index. Use fixed-width integers
   and the hex SHA-256 of this encoding as the file name. Never use credentials
   or raw object paths. Use the original block identities for RAM entries.
3. A publication elsewhere need not invalidate an unchanged window. The global
   generation alone cannot detect retirement. A new plan after compaction or
   backfill selects the replacement. A retired window supplies no reference.
   An earlier plan can finish within the existing request deadline, even if
   its fill lands late. Restore or migration changes the catalog ID. No disk
   listing can create a plan, establish coverage or answer a negative lookup.

### Read and fill

- Keep readGroup's RAM-only lookahead and adjacent-range limit. Inside
  cached and readRange, the sharedRead leader rechecks RAM, then probes disk
  once for the complete index (JSON or binary) or exact combined range.
  Preserve the 16-flight limit, independent waiter cancellation and drain
  accounting. Never hold the RAM mutex across I/O.
- Bound reads by the trusted descriptor and current reader limits before
  allocation. Require exact file size and full reads. Check the index digest
  against PackRef, or every original block digest against the selected index,
  before promoting any bytes or completing the flight. Run the usual per-query
  header checks, selection, native decoding, clipping and work accounting
  on hits. A valid digest with invalid format still fails normal validation.
- Missing, incompatible, truncated or corrupt files are misses. Invalidate
  bad entries and retry through the ordinary bounded GetAtMost or GetRange
  path once per flight, with the existing SDK retry and body-close budget.
  Release disk permits before S3 and close S3 bodies before filling disk.
  Validate the entire response as above before RAM insertion or disk fill.
  No negative caching. Check cancellation between stages.
- A valid complete hit can serve during an S3 outage with a live catalog.
  Any required miss that cannot be fetched fails the query without partial
  success. Cache hits can mask object loss until eviction. Keep independent
  object verification in operations.
- Exact ranges avoid a file per tiny block and extra S3 calls for fragmented
  misses. For example, a stored range AB misses for B alone or when A is
  already in RAM and only B is requested. Measure this lost reuse and
  duplicate storage. If mixed traces suffer, evaluate indexing block offsets
  inside packed files before committing to a more complex format.

### Configuration and bounds

Proposed top-level example for internal/config, with illustrative sizes.

```json
{
  "disk_cache": {
    "dir": "/var/cache/vmtier/cold",
    "max_bytes": 68719476736,
    "max_entries": 131072,
    "max_io": 4,
    "max_fills": 2,
    "eviction": "lru"
  }
}
```

Omission disables disk. Require all fields when enabled, a dedicated absolute
local path disjoint from catalog and object storage, positive bounded integers,
checked arithmetic, max_fills <= max_io <= 16 and eviction in {lru, slru}.
Cap max_entries at one million for the prototype and measure metadata RSS.
Keep cache_bytes independent, including zero. Reject malformed settings.
Open once in cmd/vmtier/serve.go and close after draining readers.

- Use a private 0700 directory, 0600 files, exclusive process lock and
  directory-relative operations without following symlinks. Reject unsafe
  ownership, overlapping paths or shared use. Never clean an unrecognized
  directory. On ordinary device unavailability start with disk bypassed
  and a warning. Expose degraded state. Retry initialization on restart.
- Under a short metadata lock reserve one entry and the payload rounded up
  to filesystem allocation units before creating a file. Charge committed,
  pinned, deleting and temporary files exactly once. Evict unpinned victims
  before admission and release charges only after close and successful
  removal. Skip oversized or unreservable fills. Use a dedicated volume or
  quota for a physical ceiling including filesystem metadata and journals.
- Acquire I/O and fill permits without queuing. Saturation bypasses reads
  or drops fills. One temporary file per fill, one writer per digest.
  Initially fill inline in the shared flight with its verified buffer.
  Keep stuck operations counted until they return. Local filesystem calls
  may outlast cancellation. Waiters retain their deadlines, but stalled
  flights can exhaust admission. Measure tail latency and inject stalls.
- Write a unique temporary file in the same directory, check writes and
  close, then atomically rename and publish in memory. On failure remove
  the temporary file, retain charges for cleanup failures and stop new
  fills if accounting is uncertain. ENOSPC or a failed fill cannot turn
  verified source bytes into a data error. No durability barrier per fill.
  A power loss can discard entries. Every reuse checks the bytes again.
- Use a versioned directory marker and bounded, streaming startup scan under
  the lock. Remove owned abandoned temporaries, rebuild a fixed-size digest
  and size table from final names, and trim to both limits before enabling.
  Do not trust file sizes for allocations. Bypass on incomplete recovery.
  Restart with cold recency. LRU evicts by last access. Segmented LRU puts
  new entries in probation, promotes on reuse, demotes the oldest protected
  entries above 80% of bytes and evicts probation first.
- Retired bytes may persist indefinitely on an idle disk. Encrypt the volume,
  exclude it from backups and wipe the dedicated cache while stopped on
  every replica when physical cleanup is required. Use encrypted volume key
  destruction for secure disposal. Leave disabled for strict deletion
  deadlines until an enforceable purge mechanism exists.

## Acceptance and rollout

1. Before implementation, register persistence and restart requirements in
   specs/properties.json. Extend coldread.qnt and sharedread.qnt with stale
   disk state, corruption, restart, late fills and bounded reservations.
   Preserve S-READ-4, S-CACHE-1 and S-SHARE-2. Model untrusted files separately
   from verified cache values. Add witnesses for serving a retired reference
   and skipping revalidation, update checks and run make test-quint in a
   separate verification change before writing production code.
2. Test both catalog backends and index encodings. Exercise exact limits,
   changed locators and IDs, tenant isolation, concurrent followers, final
   cancellation, eviction while pinned, restart around rename, shrink,
   short writes, ENOSPC, corruption and unavailable storage under the race
   detector. Assert one logical fetch per identical cold flight and zero
   object reads after restart for a fully resident identical plan.
3. With stock vmselect result caching disabled and partial responses denied,
   compare exact samples and metadata with the stock baseline before and
   after compaction, backfill and retention using the expected retained
   interval. Keep old files present. Test an in-flight old plan separately.
   Assert explicit failure on catalog outage even when warm, success on
   complete hits during S3 outage and failure on a single required miss.
4. Keep vmtier_cache_* semantics. Add vmtier_disk_cache_ counters for hits,
   misses, bypasses, bytes read/written, evictions, corruptions and I/O
   errors by bounded operation, plus gauges for active state, entries,
   charged/reserved bytes, limits and active I/O. Count probes per leader.
   Never label by tenant, path, digest or object key.
5. Replay identical packs and traces with RAM only, larger RAM, RAM plus
   indexes on disk, then indexes and ranges with LRU and segmented LRU.
   Include cold, warm, process restart, OS page-cache effects, a repeated
   long scan, and hot points interleaved with scans exceeding disk capacity.
   Report per workload GETs, ranges, retries, S3 bytes, p50/p95/p99 latency,
   disk allocation and writes, recovery time, RSS and page-cache usage.
   Record hardware, concurrency, limits and repeated-run variation.
   Require exact results and bounded resources first. Advance range caching
   only if it saves requests and bytes beyond indexes alone on representative
   replays without a material point-query latency regression. Publish the
   tradeoff before choosing a policy or recommending sizes.
