# ADR 0019: The stock vmselect result cache is supported under stated conditions

## Status

Accepted (#49). It changes documentation, the stock-VM harnesses and CI. The
vmtier binary, the catalog, the pack format and the RPC surface are unchanged.

## Context

The top-level stock vmselect had to run with `-search.disableCache=true`, so
every repeated dashboard query read Hot and Cold again. Consistency with the
cache enabled was outside the contract because nobody had analysed or tested it.

At the pinned release (`app/vmselect/promql/rollup_result_cache.go`, `eval.go`)
the cache works as follows.

- It stores the output of a rollup over a series selector, keyed by tenant,
  expression, window, step and enforced filters. The key does not name the
  storage nodes.
- A range query stores a point with timestamp `T` only when
  `T <= now - step - cacheTimestampOffset` on the frontend's clock. A later
  query reads the stored prefix and asks the storage nodes only for the rest.
- An instant query whose window is at least
  `-search.minWindowForInstantRollupOptimization` (3 hours) stores the value at
  `now - cacheTimestampOffset` or earlier, and answers a later time from that
  value and two short reads at the edges of the window.
- A stored value is treated as final. Nothing invalidates it except
  `/internal/resetRollupResultCache`, `-search.resetRollupResultCacheOnStartup`
  and eviction. A clean stop saves the cache under `-cacheDataPath` and the
  next start loads it.
- A result is stored only after its evaluation succeeded and was not partial.
  An empty series list is never stored.

## Decision

The result cache may be enabled on the top-level vmselect. Disabling it remains
supported and remains what the examples show. An operator who enables it accepts
the three conditions and the one change of behaviour below.

1. **Offset.** `-search.cacheTimestampOffset >= L + d`, where `L` is vmtier's
   `lateness` and `d` bounds how far the frontend's clock can run ahead of the
   archiver host's clock. The stock default is 5 minutes.
2. **Partial responses stay denied.** `-search.denyPartialResponse=true` and
   the other required flags are unchanged.
3. **Reset after history changes outside the contract.** The operator resets
   the cache (or starts the frontend with
   `-search.resetRollupResultCacheOnStartup`) after a late write beyond `L`, a
   backfill, a deletion, a Hot restored from an older state, a recovery that
   could not catch up every window, and a switch of the frontend to another
   catalog, prefix or Hot cluster.

**Changed behaviour: a cached answer does not ask Cold.** A query that the
cache answers completely sends no RPC to Hot or Cold. During a coverage gap, a
stopped gateway, an unavailable catalog, an object error or an admission
refusal, such a query still succeeds, with the values computed when the data
was complete. A query, or the part of a query, that the cache does not hold
fails as before. With the cache disabled, or with `nocache=1` on a request,
every query asks Cold.

### Why the values stay equal

For a timestamp `T` that the cache holds, the set of samples at or before `T`
that the frontend can read is already final when it is stored:

- Under the lateness contract ([ADR 0010](0010-lateness-until-searchable.md))
  every sample with timestamp `t` is searchable in Hot by `t + L` on the
  archiver's clock. Condition 1 makes the frontend wait at least that long.
- A window is exported after `H > L`, so Cold receives exactly the samples that
  Hot serves for it. Publication adds samples that Hot already serves, and the
  frontend removes the duplicates at 1 ms. The union does not change when a
  window is published, compacted, re-archived under a restored catalog, or
  published by another archiver after a failover.
- When Hot retention removes a window, Cold still holds the same samples.

Failures cannot enter the cache: with partial responses denied, an error from
any storage node fails the evaluation before the store, whatever the reason
(coverage gap, catalog or object error, timeout, admission refusal).

The harness `scripts/e2e_result_cache.py` checks this against a reference with
the cache disabled ([report](../result-cache-validation.md)). It also shows that
condition 1 is necessary: a sample that arrives 12 minutes late under a
30-minute bound is missing from the answer of a frontend with a 1-second offset.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Keep the cache forbidden | The analysis and the differential find no difference in values under the contract; the cost is a full Hot and Cold read for every repeated query |
| Require the cache to be enabled | A cached answer hides a coverage gap or an outage for the ranges it holds; some deployments need every query to check the catalog |
| Have the gateway reset the frontend's cache when a publication, restore or retirement happens | Published data does not change the union, so there is nothing to invalidate; it would also make vmtier call an administrative API of every frontend |
| Make vmtier verify the frontend's flags | The gateway sees only storage RPCs; a stock vmselect does not send its flags |

## Consequences

- "Missing, corrupt or timed-out Cold data is an error, never an empty result"
  still holds: a cached answer is a complete earlier result, not an empty or
  partial one. "Check catalog availability on every query" holds for every
  query that reaches the gateway; with the cache enabled, fully cached queries
  do not reach it. `/ready` and the `vmtier_*` metrics, not query success,
  show a coverage gap.
- A cached answer can outlive the data: after Cold retention retires a window,
  or after Hot retention removes history that was never archived, the frontend
  can still serve the stored result until it is evicted or reset. Stock
  VictoriaMetrics behaves the same way for its own retention.
- Each frontend has its own cache. Two frontends can differ only in whether a
  query fails during an outage, not in values.
- Stock side effects of enabling the cache are unrelated to Cold: range queries
  with 50 or more points have `start` and `end` aligned to `step`, and long
  instant rollups use the stored-value arithmetic above (for `avg_over_time`
  the result loses the metric name; `rate` and `increase` can differ at counter
  resets, VictoriaMetrics issue 10098).
- The harness covers SQLite on a local object store. PostgreSQL archiver
  failover and admission refusals are covered by the argument above, not by an
  executed case.
