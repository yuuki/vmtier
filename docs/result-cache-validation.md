# Stock result cache validation

The [result cache harness](../scripts/e2e_result_cache.py) runs unmodified stock
VictoriaMetrics `v1.156.0-cluster` with the top-level vmselect's rollup result
cache enabled, and compares every answer with a reference whose vmselect
disables the cache. It is the executed evidence for
[ADR 0019](adr/0019-stock-result-cache.md) and the
[stock result cache](compatibility.md#stock-result-cache) conditions (#49).

## Fixture and frontends

Two tenants, one source, 16 metric series per tenant, 30-second samples over
five hours (17,654 samples), one-hour windows, `lateness` 30 minutes, 1 ms
deduplication, SQLite catalog, local object store, gateway block cache off. The
series include special values, stale markers, duplicate timestamps, absent
labels, a counter reset and millisecond boundary samples.

| Process | Result cache | Storage nodes |
| --- | --- | --- |
| Reference vmselect | disabled | reference cluster with every sample |
| Cached frontend | enabled, `-search.cacheTimestampOffset=30m` | Hot and the gateway |
| Fresh frontend | disabled | Hot and the gateway |
| Short-offset frontend (last stage only) | enabled, `-search.cacheTimestampOffset=1s` | Hot and the gateway |

The cached frontend is one process for the whole run, apart from one clean
restart that reloads its saved cache. Range queries use the 30 expressions of
the differential fixture over four intervals at a 60-second step, and a second
family at a 120-second step whose end grows between stages, so that the cache
holds only a prefix. Instant queries use `sum_over_time`, `count_over_time`,
`max_over_time` and `min_over_time` with a 4-hour window. All comparisons are
exact.

## Stages and results

Both recorded runs passed every stage with the same counts: 1,740 range
comparisons of the cached frontend (1,020 of them also on the fresh frontend)
and 32 instant comparisons.

| Stage | State behind the frontends | Cached frontend |
| --- | --- | --- |
| Fill, then repeat | Three windows archived; the fourth is Hot-only | 240 comparisons per pass; the repeat is 224 full hits and 16 misses |
| Gateway stopped | No Cold node | 27 of 30 cached answers served and equal; a new query fails (HTTP 503) |
| Fourth window published | Coverage advanced by a real wall-clock boundary | 240 comparisons, 224 full hits; 60 longer-range comparisons, 52 partial hits |
| Restored catalog, coverage gap | Older backup restored under a new ID, held one window short | A new query fails twice with `unarchived required interval` (HTTP 422), both attempts are misses, cache entries unchanged; an uncached tail fails the same way; 27 of 30 cached answers served and equal |
| Restored catalog caught up | Missing window re-archived from Hot | The query that failed is a miss that equals the reference; 240 comparisons, 224 full hits |
| Object outage | Every object unavailable | A new query fails twice with `object not found`, cache entries unchanged; 27 of 30 cached answers served and equal; afterwards the failed query is a miss that equals the reference |
| Hot history drop | Hot recreated without the archived samples | 240 comparisons, 224 full hits; 60 longer-range comparisons, 52 partial hits |
| Frontend restart | Cache loaded from `-cacheDataPath` | 240 comparisons, 224 full hits |
| Late sample | A series written 10 to 12 minutes late | Offset 30m and the fresh frontend equal the reference (2 series); offset 1s returns 1 series; offset 1s with `nocache=1` equals the reference |

The 16 misses in a repeated pass are the two selectors that match no series:
stock vmselect does not store an empty series list, so it evaluates them again.
For the same reason exactly three of the 30 expressions fail instead of being
served during an outage: those two selectors, and the `@` expression, whose
instant read is not cached. The harness requires these exact counts and this
exact set. It also requires every instant query after the first stage to use
the stored value (8 partial hits per stage). In each of the three outages the
fresh frontend is checked with one query that needs Cold, and it fails.

## What this establishes

- Answers cached while a window was Hot-only equal a new evaluation after the
  window is published, after a catalog restore has re-archived it, and after
  Hot no longer holds it.
- A failed query (stopped gateway, coverage gap, object error) leaves nothing
  in the cache.
- A fully cached answer is served without asking Cold. This is the changed
  behaviour that ADR 0019 accepts, not a difference in values.
- A `-search.cacheTimestampOffset` far below `lateness` produces a stale answer
  for a sample the lateness contract allows. The late-sample stage does not
  show that the documented offset is sufficient: with a 30-minute offset
  nothing that recent is stored at all.

## Limits

- Loopback processes, SQLite and a local object store; no real provider. The
  PostgreSQL archiver failover and admission refusals were not executed; ADR
  0019 gives the argument for them.
- The Hot history drop recreates Hot; it is not natural VM retention expiry.
  Cold retention and compaction were not run with the cache enabled.
- The 30 expressions contain no rollup that uses the sample after a point
  (`integrate`, for example). For those, stock vmselect alone returns another
  value from the cache than without it (ADR 0019), so they cannot be compared
  with a cache-disabled reference.
- Instant `avg_over_time` with a window of 3 hours or more is left out: with
  the cache enabled stock vmselect returns it without the metric name, with or
  without Cold. `rate` and `increase` instant rollups are left out for the
  stock inexactness at counter resets.
- The fixture is small. Nothing here measures the latency or the hit ratio of a
  real dashboard workload.
- For these recorded runs the stock binaries were built from the Go module
  `github.com/VictoriaMetrics/VictoriaMetrics@v1.156.0-cluster` (the version
  `go.sum` pins) with `-mod=mod`, because the source archive host that
  `scripts/build-vm.sh` downloads from was not reachable from the executing
  environment. The binary hashes in the reports therefore differ from a
  `make stock` build. Hosted CI runs the suite with the `make stock` binaries.

## Raw results

- [`results/result-cache/local.json`](results/result-cache/local.json): one
  vmstorage per cluster.
- [`results/result-cache/replicated.json`](results/result-cache/replicated.json):
  two vmstorage nodes per cluster, vminsert replication factor 2.

Reproduce with the commands in [testing](testing.md#stock-result-cache).
