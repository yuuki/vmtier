# Query and archive memory accounting

`query_memory_bytes` is a shared admission allowance for logical query work. It
is **not** a heap or RSS limit. The defaults remain 128 MiB per query
(`max_query_bytes`) and 256 MiB shared: at most two full reservations. Excess work
fails immediately with `memory_admission`; there is no memory-admission queue.
Regex compilation happens after admission. The stock RPC server separately caps
active requests at eight with no queue wait.

A reservation survives backend errors until the backend unwinds, and survives a
successful block search until its iterator closes or its deadline/service context
expires. Metadata methods release after constructing their complete response;
the upstream RPC API then owns serialization. This leaves at most eight RPC
response buffers outside the two reservations. It does not justify a claim that
all process memory is covered by the shared allowance.

These limits and component metrics apply per process to both service backends.
PostgreSQL replicas have independent caches and query-memory allowances;
`service.max_replicas` divides S3 admission, not these memory budgets.

## Reader work model

The reader charges these components before reading selected payloads, on both
cache hits and misses:

| Component | Charge and lifetime |
| --- | --- |
| Encoded indexes and selected payload | Cumulative byte lengths over the complete query, including indexes of packs whose labels do not match. An index that is read ahead is charged when its read starts. The payload of a later pack is charged when its blocks are selected ahead. If the query then needs the bytes, it gives up its work ahead before it fails. A query whose indexes alone exceed the limit fails before the first read |
| Gaps between selected blocks | The bytes that the current range reads between selected blocks, at most 256 KiB for each gap, and those of the ranges that are read ahead. They are charged only while the range is held, and all gaps of a query together are at most `max_query_bytes`. Without room the query reads the blocks with more requests, and does not fail |
| Parsed index | Only the directories of the current pack and of the next packs whose blocks the query already selected: 256-byte base, 128 bytes per series slice capacity, native-name capacity, 128-byte map base plus 96 bytes per label and label strings, 128 bytes per block slice capacity plus checksum strings |
| Decoded samples | 32 bytes per selected physical row, before clipping/deduplication; this allows for portable timestamp/value arrays and retained VM timestamp/value arrays |
| Result/selection bookkeeping | Twice the native-name length plus 512 bytes per selected block, including every repeated name across blocks |

The limit applies to cumulative read, sample and result charges **plus the
parsed directories that the query holds**: the current one, and those of the next
packs, fewer than 8, whose blocks are read ahead. The charge of a directory is
released when the query has read the blocks of its pack. An unrelated directory from an earlier hour is not counted as retained
memory when reading the next hour. Cumulative index I/O still bounds 24-hour
selectors even if they select only one series.

The directory estimate is structural accounting, not a Go allocator measurement.
An index is capped at 16 MiB encoded before parsing and validated afterward; JSON
decoder scratch, temporary maps during validation and allocator size classes
remain outside this estimate. At most one such parse is active per admitted
query. The plan is outside the estimate too: a query that lists its metric names
can use all of its plan limit, because its pack limit counts only the
[packs that remain](serve.md#packs-that-a-query-reads).
Queries also have independent plan (up to 16 MiB), block (100,000), series
(100,000) and serialized response (128 MiB) limits. Result names must be charged
per block: a long name stored once in a directory can otherwise be copied into
thousands of tiny result blocks.

All selected checksums, native blocks and completeness checks still finish before
the RPC success prefix. A budget failure returns no partial result. Accounting
does not change catalog authority or S3 request admission.

## Components outside query admission

| Component | Existing bound and accounting |
| --- | --- |
| Immutable cache | Configured `cache_bytes` (zero disables it; maximum 256 MiB). Every entry owns its raw bytes and charges key bytes plus 256 bytes of bookkeeping. Parsed indexes are not cached. Evictions do not immediately reclaim references held by active callers. |
| Shared reads | At most 16 flights, each with a store response capped at 64 MiB; normal index validation caps accepted indexes at 16 MiB and coalesced payload ranges at 4 MiB, with the gaps between their blocks. The count includes canceled flights until their backend unwinds. `io.ReadAll` growth, flight bookkeeping and cached copies are additional transient allocation. |
| Archive pack | One active pack, and for a window that is [divided into groups](archive-packs.md#groups-of-series) up to two more that wait, each default 64 MiB payload and 16 MiB index bounds, plus the parsed directory and an upload readback buffer. In the exported form the whole native stream is capped at 128 MiB. |
| Archive normalizer | With the default [normalized form](archive-packs.md#normalized-windows): the encoded native blocks, clipped to the window as they arrive and retained until the export ends (at most the 128 MiB input cap; the export itself can have 4 GiB); then the normalized blocks, which replace the exported blocks series by series and are retained until the window is known to fit (at most the input cap as well); and, for the one series that is being deduplicated, 40 bytes for each of its rows inside the window. A single series can have 5,000,000 rows inside the window and then needs about 190 MiB for a short time. These caps count encoded bytes, not the heap: many series with few samples need several times as much for block and series structures. The normalizer stops retaining input when the window has more series than normalized blocks can fit in the input cap (about 699,000). Not used with `archive_normalization: "off"`. |
| Archive verifier | At most 5,000,000 rows per export by default, of a stream window or of one [group of its series](archive-packs.md#groups-of-series): deduplicated samples of a normalized window, and physical rows, including replicas, of the exported form. The verifier retains the rows of the packs: the samples of a normalized window, or every physical row inside the window in the exported form. Timestamp/value pairs occupy 16 bytes per slice element; slice capacity, keys/maps and a temporary per-series deduplication pair of arrays add memory. Raw JSON verification streams rows, with a 128 MiB response cap; reordered fields may buffer one bounded series. |
| Archive concurrency | `serve` processes one stream window at a time by default. With `service.archive_workers`, each worker has the archive pack, normalizer and verifier rows above for itself. Archive and query traffic share the same blob instance and S3 request budget. |
| Runtime and protocol | Go stacks, GC reserve, codec/JSON scratch, regex state, HTTP/TLS/SDK buffers, SQLite C allocations, OS mappings, catalog snapshots and upstream RPC serialization need measured headroom. |

The independent bounds deliberately do not sum to 256 MiB. Retention of backing
slices, dead objects awaiting GC, retries and canceled work can overlap. RSS must
be sampled under the actual combined workload before choosing a host/container
limit. A measured peak is evidence for that workload, not a proof for every
valid input.

## Observability

All counters and peaks reset on process restart. No query strings, timestamps or
unbounded error text are metric labels.

| Metric | Meaning |
| --- | --- |
| `vmtier_query_memory_reserved_bytes` | Current fixed admission reservations, not allocation |
| `vmtier_query_read_bytes_total` | Logical encoded index/payload bytes charged across completed searches, including failed searches and cache hits; actual transport bytes use `vmtier_object_download_bytes_total` |
| `vmtier_query_decoded_bytes_total` | Charged physical-row work at 32 bytes per row |
| `vmtier_query_result_estimate_bytes_total` | Charged copied-name and block bookkeeping estimates |
| `vmtier_query_index_estimate_peak_bytes` | Largest observed estimate of one directory: a whole parsed JSON index, or the selection and the kept series of a [binary index](archive-packs.md#index-encoding) |
| `vmtier_query_index_reads_total{encoding}` | Pack directories that searches read, by `encoding` (`json` or `binary`), including reads that the cache answered |
| `vmtier_query_index_decode_seconds_total{encoding}` | Time that searches spent on directories, without object reads. For `json` it is the decode of the whole directory. For `binary` it also includes the selection of series, because the reader decodes only the series that it selects |
| `vmtier_query_work_peak_bytes` | Highest single-query logical charge observed; an index that itself causes refusal can exceed the limit |
| `vmtier_cache_used_bytes`, `vmtier_cache_evictions_total` | Retained cache accounting and actual LRU eviction count |
| `vmtier_archive_verifier_bytes`, `vmtier_archive_verifier_peak_bytes` | Retained sample slice capacities at 16 bytes per element, two key copies/native-name bytes, 256 bytes per series for maps/slice headers, and temporary per-series dedup arrays; observed during service archiving |
| `vmtier_archive_normalizer_bytes`, `vmtier_archive_normalizer_peak_bytes` | An estimate: retained exported blocks (capacity plus 32 bytes each), retained normalized blocks (capacity plus 192 bytes each), 256 bytes plus the key and twice the name bytes for each series with a row inside the window, and 40 bytes for each row of the series that is being deduplicated. The scratch memory of the one block that is encoded and verified is not counted. Zero with `archive_normalization: "off"` |
| `vmtier_archive_pack_bytes`, `vmtier_archive_pack_peak_bytes` | Payload/index backing capacities, structural parsed index estimate and readback capacity around pack upload, and the packs of a divided window that wait; excludes in-progress builder scratch |
| `vmtier_go_heap_objects_bytes` | Go runtime heap object bytes, including objects not yet collected |
| `vmtier_go_heap_alloc_bytes_total` | Cumulative Go heap allocations; its delta measures allocation traffic, not retained memory |
| `vmtier_go_memory_total_bytes` | Total memory mapped by the Go runtime |
| `vmtier_go_heap_released_bytes` | Heap memory released to the OS; subtract from Go runtime total for an approximate runtime-managed footprint, not RSS |

Go metrics use `runtime/metrics.Read`, without forcing GC. Measure process RSS
externally (for example `/proc/PID/status`) and record sampling intervals, PID
changes, cold/warm phases, simultaneous archive progress, cache evictions and
refusal/recovery. Sum contemporaneous process samples to report the combined
vmtier/Hot/reference footprint; summing each process's independent historical
peak can overstate concurrent memory. SQLite and other C/OS allocations explain
part of the difference between Go runtime memory and RSS.

## Validation and default selection

Focused tests cover repeated long names across tiny blocks, rejection before
payload I/O, exact byte-budget boundaries, cache eviction accounting, matcher
admission ordering, and success/failure cleanup of archive component gauges.
Existing tests retain cancellation/deadline/iterator reservation checks and
complete-result failure behavior. Stock-VM differential and combined workload
measurements are required alongside these tests.

The [combined workload measurements](workload-validation.md) retain the 128/256 MiB
work defaults with a 16 MiB cache. The larger 10,000-series target was refused;
the scoped 5,000-series fixture passed concurrent archive/query/cache pressure
with 255.117 MiB sampled vmtier peak RSS. No default was raised to make it fit.
That figure depends on physical block sizes and the measured workload, and is
not a recommended container limit. Configure cache separately and retain margin
above observed RSS for workload variation. The implementation supplies bounded
logical work and component evidence, not a universal process-memory guarantee.
