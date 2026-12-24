# ADR 0040: Hot clusters that deduplicate at a longer interval

## Status

Proposed. No code change is needed. Until the differential suite of the last
section is in the repository, the supported interval stays 1 ms everywhere.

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
- **Rows that Hot has not removed yet are archived too.** An archive age above
  one month avoids most of them, because the storage nodes finish deduplication
  of past months in the background.
- vmtier cannot check these flags. A wrong flag on the archiver's vmselect fails
  the verification when Hot holds rows that it hides.

## Evidence

One run on 2026-12-24 with the code of `v0.1.0-rc.8` and stock
`v1.156.0-cluster`, by hand; no test in the repository repeats it yet.

- 400,000 random sets of rows, with conflicts, stale markers, rows on bucket and
  window edges and random merge progress, `I` = 1 minute: no difference between
  grouped and direct deduplication, and none between Hot with Cold and Hot alone
  for ranges that end on a bucket edge.
- Two Hot storage nodes at `1m` with samples every 15 seconds, 42 hours in
  6-hour windows. An unmodified vmtier archived them through a 1 ms vmselect once
  before and once after a forced merge, without a failure. The query vmselect
  used `1m`:

| Compared with Hot at the time of archiving | Ranges that end on a minute | Other ranges |
| --- | ---: | ---: |
| Cold only | 0 of 120 differ | 0 of 120 differ |
| Hot and Cold | 0 of 120 differ | 0 of 120 differ |

  After the merge, Hot alone differed from its own earlier answers in 92 of the
  120 other ranges and in none that ended on a minute. Cold data from before the
  merge differed from Hot after it in the same numbers.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Store only the rows that `I` keeps, with `I` in the catalog contract | Smaller only for data that Hot has not merged; backfill could no longer only add samples; needs a contract change |
| Require 1 ms in Hot | Costs disk in Hot and does not restore removed samples |

## Before this is supported

- Add the property to `specs/properties.json` with a proof that the
  deduplication is a maximum for every `I`, and a test of the pinned function.
- Add the run above to the stock-VM differential suites, with a merge between two
  windows and between the requests of one window.
- Correct ADR 0021, `docs/compatibility.md` and `docs/design.md`, and add the
  comparison of the function for `I` to the upgrade procedure.
