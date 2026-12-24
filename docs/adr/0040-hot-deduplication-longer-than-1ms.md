# ADR 0040: Hot clusters that deduplicate at a longer interval

## Status

Proposed. The deduplication itself needs no code change. Until the differential
suite of the last section is in the repository, the supported interval stays 1 ms
everywhere. A stream with many series also needs
[ADR 0039](0039-archive-streams-with-millions-of-series.md): at `1m` a full block
spans 5.7 days, and an export returns whole blocks, so one window still holds
only about 305 series with two replicas.

## Context

vmtier requires `-dedup.minScrapeInterval=1ms` for the source and for the
vmselect that serves queries. Hot clusters often use the scrape interval, such
as `1m`, and storage nodes have already removed samples of their history with
it. Going back to 1 ms increases the disk use of Hot and does not restore those
samples.

[ADR 0021](0021-lossless-window-normalization.md) says that an interval longer
than 1 ms "selects one row for a whole time bucket and is not independent of
grouping". The second half is wrong at the pinned revision. For an interval `I`,
`storage.DeduplicateSamples` divides time into fixed buckets `(kI - I, kI]` and
keeps the row with the latest timestamp of each bucket; among rows with that
timestamp it keeps the greatest value, and a stale marker only if there is no
number. This is a maximum under a total preorder, so the result does not depend
on order or grouping, with the exception of the sign of a zero that ADR 0021
describes. For any rows `A` and `B`:

    dedup_I(dedup_I(A) ∪ B) = dedup_I(A ∪ B)
    dedup_I(dedup_1ms(A))   = dedup_I(A)

## Decision

Keep the 1 ms contract for what is archived, and allow a longer interval where
queries are answered.

| Process | `-dedup.minScrapeInterval` |
| --- | --- |
| vmstorage of Hot | `I`, for example `1m` |
| A vmselect that only the archiver uses | `1ms` |
| The vmselect of queries over Hot and Cold | `I` |

- The archiver then sees the rows that Hot holds at that moment, and stores and
  verifies all of them. For any progress of the merges in Hot, they include the
  row that `I` keeps for each bucket.
- The query vmselect applies `I` to the rows of Hot and Cold together. A bucket
  that crosses a window boundary, or that both sides hold, gives the row that
  Hot alone would give.
- The pack format, the catalog contract, compaction and backfill keep their 1 ms
  semantics and do not change.
- The archiver's vmselect needs all other flags that
  [compatibility](../compatibility.md) requires, above all
  `-replicationFactor=1` and no partial responses. The contract holds a
  fingerprint of its URL, so the URL is chosen before `catalog init`.
- `I` is a whole multiple of 1 ms, and the interval of the storage nodes divides
  the interval of the query vmselect. The simplest rule is to use the same value.

### Limits

- **Query ranges that end inside a bucket.** vmselect cuts rows to the range
  before it deduplicates, so the last bucket of such a range depends on what the
  storage nodes have already removed. A Hot cluster alone changes its answer in
  the same way when it merges. With Cold, the answer stays as it was when the
  window was archived.
- **A merge between the requests for one window** can remove a row that the export
  returned, and the verification then fails. The window is retried. This should
  be rare for months that the storage nodes have finished merging, and it never
  publishes wrong data.
- **Rows that Hot has not removed yet are archived too**, which costs space and
  query work. Age does not remove them: stock VictoriaMetrics starts a final
  deduplication of a past month only if a part was written with a shorter interval
  than the present one. In a cluster that always used `I`, rows in overlapping
  parts can stay. Preflight shows the ratio, and a forced merge of a closed month
  removes them.
- **Values of extreme range in one series.** When storage nodes merge blocks whose
  decimal scales are far apart, they drop low digits, so Hot can change a value
  after it was archived. This also happens at 1 ms. It needs values of about
  1e-10 and 1e+10 in one series.
- **The result cache.** With the stock cache, an instant query over 3 hours or more
  combines cached parts, and for `I` above 1 ms it can count one sample too many,
  with or without Cold. The [conditions](0019-stock-result-cache.md) of the cache
  were argued for 1 ms, so it stays disabled until they are checked for `I`.
- **Exports without deduplication** (`/api/v1/export/native`, and
  `reduce_mem_usage=1`) return the stored rows of Hot and Cold, as ADR 0021 says.
- vmtier cannot check these flags. A wrong flag on the archiver's vmselect fails
  the verification when Hot holds rows that it hides. **A wrong flag on the query
  vmselect is silent:** at 1 ms, `count_over_time(m[5m])` over samples that are not
  merged returned 20 instead of 5. The present documentation tells operators to
  set 1 ms there. A deployment needs a check with a known count.

## Evidence

Runs on 2026-12-24 with the code of `v0.1.0-rc.8` and stock
`v1.156.0-cluster`, by hand; no test in the repository repeats them yet.

- 3,000 random sets of rows through the pinned merge code, `I` = 1 minute, with
  stale markers, conflicts, rows 1 ms from bucket edges and up to 21,000 rows. Cold
  held a 1 ms copy from before the merges. Hot and Cold together gave the
  timestamps and values of Hot alone in every set. With values of extreme range,
  the timestamps still agreed, and 353 comparisons differed in a value because of
  the lost digits described above.
- A forced merge during a verification failed that attempt, and the next attempts
  succeeded.
- End to end: two Hot storage nodes at `1m` with samples every 15 seconds, 42 hours in
  6-hour windows. An unmodified vmtier archived them through a 1 ms vmselect once
  before and once after a forced merge, without a failure. The query vmselect
  used `1m`:

| Compared with Hot at the time of archiving | Ranges that end on a minute | Other ranges |
| --- | ---: | ---: |
| Cold only | 0 of 120 differ | 0 of 120 differ |
| Hot and Cold | 0 of 120 differ | 0 of 120 differ |

  After the merge, Hot alone differed from its own earlier answers in 92 of the
  120 other ranges and in none that ended on a minute. Cold data from before the
  merge differed from Hot after it in the same numbers. This run had integer
  values, no stale markers, the same rows on both replicas and no result cache.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Store only the rows that `I` keeps, with `I` in the catalog contract | Smaller only for data that Hot has not merged; backfill could no longer only add samples; needs a contract change |
| Require 1 ms in Hot | Costs disk in Hot and does not restore removed samples |

## Before this is supported

- Add the property to `specs/properties.json` with a proof that the
  deduplication is a maximum for every `I`, and a test of the pinned function.
- Add the run above to the stock-VM differential suites, with 24-hour windows, a
  month boundary, stale markers, mixed scales, replicas that miss different
  samples, and a merge between two windows and between the requests of one window.
- Correct ADR 0021 and the query flags in `docs/compatibility.md`, `docs/serve.md`,
  `docs/getting-started.md` and `docs/design.md`, and add the comparison of the
  function for `I` to the upgrade procedure.
