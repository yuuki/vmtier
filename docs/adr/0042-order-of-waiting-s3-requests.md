# ADR 0042: Order of S3 requests that wait for the budget

## Status

Accepted (#179). It changes the statement of [design](../design.md) that a queue in
the order of arrival is sufficient and that no priority is needed.

## Context

All S3 requests of a process share one budget: a rate, a number of requests in
flight, and a queue. Until now the queue was served in the order of arrival.

Since [ADR 0039](0039-archive-streams-with-millions-of-series.md) (item 6) a query
reads its indexes and blocks ahead. A query over many packs then keeps several
requests in the queue all the time and can use the whole rate. A short query that
runs beside it gets only its part of the rate, and ends later than before.

## Decision

When the budget can admit a queued request, it admits one of the query that has sent
the fewest requests so far, and the older one of two equal ones.

1. **What is counted.** Each HTTP attempt that the budget admits, retries included,
   counts for every query that waits for the read then, so also for one that joined it.
   If it counted only for the query that started the read, a read that two long queries
   share would have the place of a short one. Reads from a cache do not count.
   Apart from shared reads, a query keeps the order of arrival, which is the order in which the query
   needs the objects.
2. **Shared reads.** If several queries wait for one read, the one with the fewest
   requests decides its place. This also holds for a query that joins the read while
   its request is in the queue. A query that stops waiting still counts for the
   place of that read, which can only give it an earlier turn.
3. **Bound of the wait.** At most three requests can pass the oldest one. Then the
   oldest one goes. The passes belong to that request: the next oldest one starts with
   none, also if the oldest one was canceled. So a request that finds `k` others in the
   queue is admitted after at most `4k + 3` others. At least each fourth admission goes
   to the oldest request. The queries with many requests, and the requests without a
   query, divide these admissions: no single query has a quarter of the rate for itself.
4. **Requests without a query**, such as those of the archiver, the compactor and the
   collector, are never passed when they are the oldest, and never pass others.
   They are not placed before queries, so that catching up with the archive does not
   hold up queries more than before. The bound of item 3 holds for them too.
5. **Canceled requests.** A request whose context has ended gets no admission from
   another one, and leaves the queue itself.
6. **Limits stay.** The rate, the requests in flight and the length of the queue do
   not change, and neither does the estimate that refuses a query (it does not
   depend on who sends the requests). A request still never enters past a queue
   that is not empty.

The oldest waiting request holds the timer for the rate, and admits the request
whose turn it is. The choice can change while requests wait, because a query joins a
read. If the chosen request held the timer, such a change could leave nobody awake.

## Measurements

A test server that needs 20 ms for each request, 80 requests/s, medians of three
runs. Real S3 was not measured. The long queries read 160 packs each with cached
indexes, the short one has no index in the cache. Times of the short query in
milliseconds:

| In flight | Long queries | Packs of the short query | Blocks not read ahead (before #178) | Order of arrival (#178) | This decision |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 0 | 1 | 43 | 43 | 43 |
| 8 | 0 | 5 | 172 | 147 | 147 |
| 8 | 0 | 20 | 587 | 530 | 526 |
| 8 | 1 | 1 | 61 | 100 | 49 |
| 8 | 1 | 5 | 220 | 306 | 199 |
| 8 | 1 | 20 | 800 | 1,083 | 752 |
| 8 | 3 | 1 | 99 | 100 | 50 |
| 8 | 3 | 5 | 513 | 515 | 261 |
| 8 | 3 | 20 | 2,062 | 2,061 | 1,785 |
| 32 | 0 | 1 | 43 | 43 | 43 |
| 32 | 0 | 5 | 172 | 139 | 139 |
| 32 | 0 | 20 | 634 | 528 | 527 |
| 32 | 1 | 1 | 48 | 176 | 60 |
| 32 | 1 | 5 | 217 | 382 | 192 |
| 32 | 1 | 20 | 797 | 1,181 | 751 |
| 32 | 3 | 1 | 100 | 177 | 49 |
| 32 | 3 | 5 | 358 | 595 | 233 |
| 32 | 3 | 20 | 1,336 | 2,072 | 1,786 |

A long query of 160 packs alone takes 2.1 s, and beside the short one of 20 packs 2.6 s,
both with this order and with the order of arrival (3.4 s and 3.8 s before #178).

A short query of 20 packs beside three long ones, with 32 requests in flight, is still
slower than before the blocks were read ahead. It soon has sent as many requests as the
long ones, and then all four share the rate. The difference between 48 and 60 ms for one
pack is within the spread of the runs.

Two or three long queries that read the same packs share many reads. Without an index in
the cache, the short query of 20 packs takes 0.80 s beside them, and 1.03 to 1.07 s in the
order of arrival. Counting a request only for the query that started the read made it
worse than the order of arrival: 1.3 to 1.55 s. With cached indexes the long queries read
different blocks most of the time, and the short query takes 1.05 s as in the order of
arrival.

## Alternatives

- **Requests that a query waits for before reads ahead** was the proposal of #179. A
  prototype did not reach the goal: the short query of 20 packs beside one long query
  took 1,111 ms instead of 1,083 ms. A long query always waits for one read too, so
  the two queries still alternate.
- **Pass the oldest request only once in a row** gives the oldest half of the rate: a
  prototype took 893 ms in the same case, against 755 ms with three.
- **No bound** lets a sequence of short queries hold up a long one, or an archiver,
  without end.
- **Fewer reads ahead while other queries run** leaves a part of the rate unused and
  slows down all queries. The reads ahead are divided between the queries already.
- **Count bytes** instead of requests would match the cost of a transfer. The limit
  that the store sets is a number of requests.

## Consequences

- While short queries keep arriving, all long queries together can fall to a quarter of
  the rate. Two long ones then have an eighth each, and one that sends its requests one
  after another has less.
- A request of the archiver can wait up to four times as long as in the order of arrival,
  if short queries keep arriving and long ones wait before it. With 80 requests/s that is
  below a second for 17 requests before it. With 2 requests/s it is 32 s, which is more
  than the timeout of 30 s for one S3 operation.
- The counts start at zero for each query. A new long query passes one that has run for
  some time until both have sent as many.
- The order holds within one process. Replicas divide the rate and do not know the
  queries of each other.

## Verification

`specs/s3budget.qnt` states the order (`FewestRequestsFirst`) and the bound
(`WaitIsBounded`), with counts of their own, for every reachable state of three instances:
one with joins and an attempt without a query, one with two permits and a retry, and one
with five attempts, in which an attempt behind another one waits as long as the bound
allows. In all of them the oldest attempt can be passed once instead of three times. Nine
variants break one part of the rule each, and the checks find each of them. `NoOvertaking`
stays, and says that an arriving request never enters past the queue.

The Go code is tested against a separate statement of the rule, with random arrivals,
joins and cancellations (`TestBudgetFollowsTheRule`).
