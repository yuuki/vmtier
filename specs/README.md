# Quint models of the read path, shared resources and the object life cycle

The models in this directory make the safety rules of the Cold read path, of
the per-process shared resources and of the life cycle of archive objects
checkable by machine. They do not copy the
implementation: each keeps only the state and the steps that decide a safety
property, and states which steps it treats as atomic and why. `make
test-quint` checks them; CI runs the same target.

They complement the models in [`spec/`](../spec/README.md):

| Where | Tool | What it covers |
|---|---|---|
| [`spec/VmtierPublication.tla`](../spec/VmtierPublication.tla) | TLA+, TLC | The archiver lease and fencing token, the upload, the publication transaction, the object ledger, garbage collection and retirement of unpublished and retired keys |
| [`spec/lean`](../spec/lean/VmtierTiming.lean) | Lean | The arithmetic of the timing contract: `validateTime`, `RequiredEnd`, `RetentionBoundary`, the gateway's coverage check; and that a decision tree puts each series into exactly one group |
| `specs/*.qnt` (here) | Quint, Apalache, TLC | Readers against publication, retirement and garbage collection; the S3 request budget; shared reads and the immutable cache; query admission and result iterators; the life cycle of an archive object, call by call |
| [`spec/veil`](../spec/veil/README.md) | Veil (Lean, SMT) | An inductive invariant of the object life cycle for any number of keys |

[`properties.json`](properties.json) lists every property of all of these once,
with its code and tests ([rendered](../docs/properties.md)).
[Verification](../docs/verification.md) describes how `lifecycle.qnt` is
connected to the code: its traces are replayed against the code, and recorded
runs of the code are checked against it.

The TLA+ model lists "Readers" among the things it does not model, and ADR 0007
argues their safety in prose. The rules in `AGENTS.md` about the cache, the S3
budget, query work and errors for missing data had no formal model. These are
the gaps the Quint models address. The publication checks run separately
with `make test-tla`.

## The models

| Model | Code | Rules it checks |
|---|---|---|
| [`coldread.qnt`](coldread.qnt) | `cold.Reader.Search`, `selectPacks`, `cached`, `readRange`; `Repository.Select`, `RetireWindows`, `ClaimUnpublishedObjects` (`internal/catalog`); `archive.Collector.RunPass` | "Missing, corrupt or timed-out Cold data is an error, never an empty result; check catalog availability on every query, even with a warm cache"; ADR 0007's argument that a query holding an older plan finishes before its retired objects are deleted |
| [`sharedread.qnt`](sharedread.qnt) | `Reader.cached`, `Reader.sharedRead`, `cacheGet`, `cachePut` (`internal/cold/cache.go`), `Reader.tryFlight`, `packSearch.takeAhead` (`internal/cold/ahead.go`) | "Caches hold only immutable, checksum-verified bytes"; one caller's timeout never fails another caller's read; a canceled caller starts no read; reads ahead leave shared reads for the other calls (ADR 0039) |
| [`readahead.qnt`](readahead.qnt) | `Reader.Search`, `packSearch.readPack` (`internal/cold/reader.go`), `packSearch.workAhead`, `selectAhead`, `startRanges`, `exceeds` (`internal/cold/ahead.go`) | A query that reads its next packs ahead ends as one that takes one pack after another: with success, the same refusal for its bytes or its number of blocks, or the same damaged pack (ADR 0039) |
| [`admission.qnt`](admission.qnt) | `queryMemory`, `queryLease` (`internal/gateway/admission.go`); `API.search`, `API.InitSearch`, `iterator` (`internal/gateway/gateway.go`); the stock server's `processSearch` (`lib/vmselectapi/server.go`) | "Query work is reserved before backend work and released with the iterator"; a deadline or cancellation during streaming never reaches the client as a shorter success |
| [`groups.qnt`](groups.qnt) | `buildVerifiedPacks` (`internal/archive/groups.go`); `stageVerifiedPacks` (`internal/archive/pipeline.go`) | "Export, verify (oracle and counts), PUT, ... then one catalog transaction" for a window that is exported in groups of series (ADR 0039): it is published only with the verified packs of every group |
| [`workers.qnt`](workers.qnt) | `Archiver.RunPass`, `archivePass` (`internal/archive/sqlite.go`) | "After an ambiguous commit, reload coverage first"; one attempt for each stream; the retention check after the wait for a publication; no attempt after a lost lease (ADR 0039) |
| [`lifecycle.qnt`](lifecycle.qnt) | `Archiver.RunPass`, `uploadPack`, `Compactor.RunPass`, `Backfiller.Run` (`internal/archive`); `PublishWindow`, `RecordPendingObjects`, `ClaimUnpublishedObjects`, `ForgetDeletedObjects`, `DeferClaimedObjects`, `RetireWindows`, `CompactWindows`, `BackfillWindow`, `RecordMultipartUpload` (`internal/catalog`); `Collector.RunPass`; `S3.PutRecorded`, `S3.AbortMultipartUpload` (`internal/objectstore`) | "export, verify, PUT, read back and compare bytes, then one catalog transaction"; "a failed attempt leaves at most unreferenced orphans and never advances coverage"; "Record every object key in the catalog's ledger before its PUT; publication consumes the records, and garbage collection deletes only keys it claimed" |
| [`s3budget.qnt`](s3budget.qnt) | `requestBudget`, `budgetTransport`, `budgetBody` (`internal/objectstore/budget.go`) | "All S3 attempts (SDK retries too) share one per-process budget, a permit held until the body closes"; the concurrency, queue and pacing limits; the estimate that refuses a query (ADR 0039) is a lower bound; the order of the queue (ADR 0042) |

### State, steps and concurrency

**coldread.** State: the catalog (each stream's coverage end and retained
start, the published windows with their keys, the object ledger, an open
retirement transaction), the object store, the cache, a collector's claimed
key, the gateway clock `now` and the catalog clock `now + skew`, and per query
its range, begin time, deadline, plan and the objects read so far. Steps:
publication; a retirement's begin and commit; a compaction's or a manual
backfill's begin and commit (one replacement transaction, ADR 0015 and
ADR 0023); settling a retired key; the
collector's claim, delete, forget and abandon; a query's begin, plan (one step,
or two reads without a snapshot), object reads, success and timeout; the clock
ticks, catalog clock jumps, catalog outages, storage faults and cache
evictions. Every step of every actor can interleave with every other.

**workers.** State: per worker its step and its stream, the generation and the
coverage that the pass knows, the flag that asks for a reload, the publication lock,
the catalog's generation, coverage and lease, a clock and the number of the pass.
Steps: an attempt starts (with a reload if one is needed), its export and upload
end or fail, the worker gets the lock, reads the catalog again or fails to, checks
the coverage and the time, publishes and gets a reply or none; another process
commits, and can move a stream, the lease expires,
the pass ends and the next one starts, and the clock ticks. It has no objects and
no ledger: [`lifecycle.qnt`](lifecycle.qnt) has two concurrent attempts on one
catalog in `lifecycle_two_archivers`.

**sharedread.** State: callers (idle, missed the cache, waiting for an
abandoned flight to drain, counted on a flight, leaving, returned), each
caller's context, the flights (key, waiter count, canceled, done, in the map,
result) and the cache. Steps: the cache lookup, a read ahead (join, start or skip),
one iteration of the shared
read loop, the flight's read, a waiter's select returning, its deferred
decrement, context cancellation, eviction and the next call.

**readahead.** State: the limit, the charged bytes, the pack whose turn it is, and
for each pack its sizes, its damage and how far the query is with it (index being
read, held, damaged; blocks selected; range read). Steps: start to read an index, its
arrival or refusal by the request queue, select blocks ahead, start a range, select in
turn, and finish the turn. A pack has one range. The order of the result and the
refusal for the request budget are tested, not modeled.

**admission.** State: the reserved bytes and, per request, its phase, whether
it holds a reservation, the request context, the server's RPC context (live,
canceled by the client, or past its deadline), the iterator's error and lease,
the blocks delivered and whether the `AfterFunc` is armed. Steps: reserve, the
backend returning, the `AfterFunc` callback, `NextBlock`, the server's answer
after the last `NextBlock`, a failed write, `MustClose`, the request deadline,
the end of the RPC context and the next request.

**groups.** State: the leaves of the tree of the stream, the groups of the
attempt that are left, the packs of the verified groups, uploaded or waiting, the group that is being
exported with the packs that it emitted, and the packs of the published window.
A pack is the set of series that it holds. Steps: starting a group, a pack of
the export, the verification of the group, a split of the group into any two
nonempty parts, the merge of two groups, the join of two packs of verified groups
into one, the upload of a pack that waited for it, the end of the attempt with or without the loss of the tree, and
the publication. One worker builds a window, so nothing runs concurrently.

**lifecycle.** State: the catalog (generation, coverage, retained start,
published windows and compacted spans, each with the late samples that it
holds), the object of every key (absent, good, bad), the ledger record of
every key (none, pending, retired, deleting) with the order of the record
times, each archiver's program counter and attempt, the collector's claimed
keys, the compactor's and the backfiller's program counter with the windows
that the pass selected, the late samples of the source, and the counters that
bound attempts, claims, faults and crashes. Steps: one per call of the code
on the catalog or the store (the header of the model lists them), each with an
outcome (success, failure, a lost reply, a damaged upload), a crash of each
process, and an administrator's late write to the source. With multipart
uploads ([ADR 0026](../docs/adr/0026-multipart-uploads-in-the-lifecycle-model.md))
the state also has the parts of every open upload and the keys whose ledger
record holds an upload ID, and the index of an attempt is uploaded with one
step for each request: the creation, the record of the upload ID, two parts,
the completion, and the abort after an error or by the collector
(`lifecycle_multipart`, `lifecycle_multipart_compact`). With the archiver
lease ([ADR 0027](../docs/adr/0027-archiver-lease-in-the-lifecycle-model.md))
it has the lease row, the token that each archiver process holds, the calls
that acquire, renew and release the lease, and the moment at which the lease
expires (`lifecycle_lease`, `lifecycle_lease_compact`). Compaction and
backfill run in separate small instances (`lifecycle_compact`,
`lifecycle_compact_two_faults`, `lifecycle_compact_three`,
`lifecycle_compact_resume` (two buckets: the position from which a compactor's
next pass searches, and the second `Select` of the part before it),
`lifecycle_backfill`, `lifecycle_backfill_span`, `lifecycle_replace`), so that
the main instance keeps its size. `make test-quint` runs each check on a copy
of the file with the modules of its instance only, and checks the witnesses
of these instances, of the two with multipart uploads and of the two with
the lease by their kept traces (one witness of the lease, which the sampling
does not reach, on TLC). `WindowsAppendOnly`, a property of steps, is an invariant over a
history variable here; the model says why it is as strong. Unlike the other
models, this one is also a test model: `scripts/spectrace.py` turns its traces
into schedules that `TestLifecycleTraces` replays against the code.

**s3budget.** State: per attempt its program counter (idle, waiting on a
generation of `b.changed` and possibly a pacing timer, holding a permit, body
open, done) and context, the queries that wait for it, the requests that each query
has sent, the in-flight and queued counters, the queue in the order of arrival, how
often the oldest attempt was passed, the
generation of `b.changed`, the pacing deadline and the clock. Steps: the start
of `acquire`, a wake-up with the next loop iteration, the base round trip,
`Body.Close`, a second `Close`, cancellation, a query that joins a queued attempt, an
SDK retry, an estimate and a clock tick.

### External dependencies

| Dependency | How the models treat it |
|---|---|
| Object store (S3 or a directory) | A key maps to absent, its verified bytes, or corrupt bytes. A GET either returns the stored bytes or fails, also when it overlaps a deletion. Storage faults outside vmtier lose or corrupt any object at any time. |
| Catalog (SQLite or PostgreSQL) | One serializable database. Each transaction is one step, except a retirement, whose begin and commit are separate steps because PostgreSQL queries keep selecting the window until the commit. The catalog may be unavailable at any time. The publication protocol is the TLA+ model's subject and is taken as given here (see below). |
| Clocks | The gateway measures deadlines on its monotonic clock; the catalog ages ledger records on its wall clock (`clock_timestamp()` or `time.Now()`). Both advance at the same rate unless a check allows the catalog clock to jump ahead. |
| AWS SDK | Each HTTP attempt, retries included, goes through `budgetTransport.RoundTrip`; a retry is a new attempt. The SDK closes an attempt's response body before it starts the next attempt (the vendored `service/s3` deserializers close it within each attempt), and callers close every body they get. |
| Stock vmselect server | `processSearch` calls `NextBlock` until it returns false, then answers: the end marker if its RPC context was canceled, an error if that context passed its deadline, otherwise `Error()`. A failed write ends the RPC with an error. `MustClose` is deferred. |
| vmselect client | After the end marker it checks its own context and fails a request it canceled (`app/vmselect/netstorage`, VM v1.156.0-cluster). `admission.qnt` states this as `CLIENT_CHECKS_CONTEXT`. |
| Go runtime | Mutex critical sections are atomic; `context` cancellation is monotone; `sync.Once` runs at most once; a `select` with several ready cases picks any. |

### Faults, timeouts, retries and races

| Fault | Where it is modeled |
|---|---|
| A query's deadline passes during planning, reading or streaming | coldread `expire`; admission `deadline` (also service shutdown) |
| A caller or client cancels | sharedread `cancel`, admission `rpcEnd` (canceled or past the RPC deadline), s3budget `cancel` |
| A request, read or write fails | s3budget `transmit` (error, no body); sharedread `complete` (store error, corrupt bytes); admission `backend` (failure) and `writeFails` |
| An SDK retry | s3budget `retry` |
| The catalog is unavailable | coldread `catalogFlip` |
| A retirement commits late | coldread `retireBegin` and `retireCommit` are separate steps with any steps, ticks included, in between |
| A process stops after a retirement commits, before it settles the keys | coldread `settle` happens at any later time (in the code, in the next claim) |
| An object is lost or corrupted outside vmtier | coldread `storageFault` |
| A window row is lost or shortened outside vmtier while the coverage stays | coldread `catalogFault`, only in the `coldread_damaged_catalog*` checks |
| The collector crashes or a deletion fails | coldread `gcAbandon` (the key stays claimed) |
| The catalog clock steps ahead of the gateway's | coldread `jump`, only in the `coldread_clock_jump*` checks |
| Cache eviction | coldread and sharedread `evict` |
| Races | every step interleaves; in particular retirement, settling and deletion against plans in use, a new caller joining a flight its last waiter is leaving, a caller whose context ends while it waits for an abandoned flight, an `AfterFunc` against `NextBlock` and `MustClose`, and cancellation against admission and wake-ups |

## What is atomic

Each model's header comment lists its steps and the argument for each merged
step. In short:

- **coldread**: one catalog transaction (publish, claim, forget, settle); a
  retirement as two steps, its begin (it reads the clock and records the
  window) and its commit, with publication waiting in between (the catalog
  state row lock) but queries not; one `Repository.Select` (one read snapshot:
  REPEATABLE READ on PostgreSQL, one read transaction on SQLite); one object
  read with its checksum check and `cachePut`; one `DeleteObject`. A retirement
  that rolls back is omitted: no property can tell it from one that never
  began. On SQLite, no query runs between a retirement's begin and commit, so
  its behaviors are a subset.
- **sharedread**: each critical section of `cache.mu`, with the caller's
  context checked at the start of each iteration under the lock (a context that
  ends right after the check is the cancel step that follows). A waiter's
  select returning and its deferred decrement are separate steps, because a new
  caller may join in between. A flight's read, from the cache recheck to
  `cachePut`, is one step: only the flight's own context decides between its
  outcomes, and only a departing last waiter cancels it.
- **readahead**: each step of the query, which is one goroutine. Only the end of a
  read happens outside it.
- **admission**: `queryMemory.reserve` (the CompareAndSwap loop) is one step; the
  variant `admission_check_then_add` splits it. Each critical section of
  `it.mu`, the `AfterFunc` callback, the server's answer, a failed write and
  each context event are steps. An `AfterFunc` callback that already started
  when `MustClose` stops it still runs, but its close finds no lease and
  changes nothing, so it is omitted.
- **workers**: each critical section of the pass's lock is divided at each call of
  the catalog and at the retention check. A commit whose reply is lost is in the
  catalog before the next reload reads it; one that lands later is the commit of
  another process. The code also takes the lock to start an attempt without a
  reload, which the model does not require.
- **s3budget**: each critical section of `b.mu`. A wake-up merges the select
  returning with the next loop iteration under `b.mu`. This is sound because the
  loop reads the state again and every condition the select waits for
  (its own admission, a closed channel, a done context, a fired timer) stays true once
  true. An admission by the oldest attempt gives the permit in that step already. So an
  interleaving in which other steps run between the select and the lock is the
  same as one in which the wake-up happens later.

## Properties

Safety invariants (checked in every reachable state). Some hold by the model's
construction: they restate a fact of the code that the model builds in rather
than a property it could violate. The table marks them; they guard against a
future edit of the model, not of the code.

| Model | Property | Meaning |
|---|---|---|
| coldread | `SuccessBeforeDeadline` | The time recorded at success is at or after the query began and strictly before its deadline. Later ticks leave that time unchanged. |
| coldread | `SuccessMatchesPlan` | A successful query returned the verified content of every window in its plan and nothing else. |
| coldread | `PlanComplete` | A plan holds every window of its range between the start and the coverage end it reports. |
| coldread | `SuccessFresh` | A successful query includes every window of its range that was published when it began and is still published. |
| coldread | `SuccessPlannedFromCatalog` | A successful query planned from the available catalog during the query, never from an earlier plan. |
| coldread | `CacheVerified` | The cache holds only verified bytes. |
| coldread | `CatalogContiguous`, `GcSparesPublished`, `PublishedObjectsExist` | By construction: they restate what the TLA+ model checks about the catalog and garbage collection (only a retirement puts a key in the ledger, and keys are never reused). `CatalogContiguous` is not checked in the `coldread_damaged_catalog*` configurations, whose `catalogFault` breaks it on purpose. |
| sharedread | `LiveWaitersNotCanceled` | A caller counted on a flight never sits on a canceled flight. |
| sharedread | `NoSpuriousCancellation` | No caller receives the flight's cancellation error. |
| sharedread | `NoReadForCanceledCaller` | A caller whose context ended never starts a backend read. |
| sharedread | `WaitersCounted`, `OneFlightPerKey`, `FlightsBounded` | The waiter count is exact; misses of one key share one flight; backend reads, abandoned ones included, stay within `maxSharedReads`. |
| sharedread | `CacheVerified`, `ReturnedDataVerified` | The cache and every returned byte string are verified. |
| readahead | `SameOutcome` | The query ends as `sequential` says, a function that takes one pack after another. |
| readahead | `ChargesMatch`, `ChargesWithinLimit` | The counter is the sum of what the packs hold, and stays within the limit. |
| readahead | `GapRoomKept` | Blocks and ranges of later packs leave the range of the current pack its room for gaps. Indexes that are only read ahead can take that room, as before. |
| admission | `UsedMatchesReservations`, `UsedWithinLimit` | The pool counts exactly the reservations held and never exceeds its limit. |
| groups | `EverySeriesPublishedOnce` | A published window has every series, and each in one pack only. |
| groups | `TreeDividesSeries`, `AttemptAccountsForEverySeries` | The groups divide the series after every split; the kept packs and the groups that are left have every series once. |
| workers | `OneAttemptPerStream` | No stream has two attempts at a time, also across the end of a pass. |
| workers | `FinishedWorkIsNotWasted` | The catalog refuses a publication only after another process changed it, or without the lease. |
| workers | `PublishedWithinRetention` | A window is committed within the margin of a retention check that ran after the wait for the lock. |
| workers | `NoStartAfterLeaseLoss` | No attempt starts after one found the lease lost. |
| admission | `FinishedReleased` | A refused, failed or closed request holds no reservation. |
| admission | `NoTruncatedSuccess` | Every response the client accepts as complete carries every block. |
| admission | `BackendReserved`, `NoBlockAfterRelease`, `ReleaseOnce` | By construction: the backend runs only after `reserve` succeeded (`API.search` reserves before it calls the backend), and the iterator drops its blocks and releases in one step under `it.mu`. |
| lifecycle | `PublishedObjectsDurable` | Every key of a published window names an object that holds the verified bytes. |
| lifecycle | `PublishedKeysUnrecorded`, `CollectorSparesPublished` | A published key has no ledger record, and the collector never holds one for deletion. |
| lifecycle | `CoverageContiguous`, `GenerationCounts` | The published windows and spans partition the range from the retained start to the coverage end; the generation counts the publications and the replacements, each once. |
| lifecycle | `WindowsAppendOnly`, `ReplacementsKeepSamples` | A published window leaves only by retirement, by a compaction's wider span or by a backfill's window of the same bounds; no replacement loses a stored sample. |
| lifecycle | `StoredObjectsAccounted` | Every stored object is published, recorded in the ledger, or a stray (an upload that landed after its key was claimed). |
| lifecycle | `MonotoneFencing`, `TokensUnique` | No publication or compaction commits after one made with a newer fencing token; a token is handed to one owner only. |
| lifecycle | `MultipartUploadsAccounted`, `CollectedUploadsLeaveNothing` | A multipart upload that holds parts has a ledger record with its upload ID, so the collector aborts it; once the collector forgot the key of an upload, no object is stored under it. |
| s3budget | `InFlightMatchesPermits`, `InFlightBounded`, `ReleaseOnce` | The in-flight counter counts exactly the permits held, within the bound, each released once. |
| s3budget | `OpenBodiesHoldPermits` | Every open response body has a permit in the budget's holdings map, even with no other attempts in flight. |
| s3budget | `ConnectionsBounded` | Requests in flight plus open response bodies never exceed `maxInFlight`. This bounds HTTP exchanges in progress, not idle pooled connections or work the server still does for an abandoned request. |
| s3budget | `NoOvertaking`, `PacingRespected` | An arriving attempt is never admitted past a queue; no two admissions less than the pacing interval apart. |
| s3budget | `FewestRequestsFirst` | An admission from the queue goes to the query that has sent the fewest requests, the older attempt first, unless the oldest attempt keeps its turn: it belongs to no query, or `MAX_PASSES` others passed it (ADR 0042). |
| s3budget | `WaitIsBounded` | An attempt that finds k others in the queue is admitted after at most `k * (MAX_PASSES + 1) + MAX_PASSES` others. |
| s3budget | `EstimateIsLowerBound` | The n-th admission after an estimate is not earlier than the estimate says. |
| s3budget | `NoLostWakeup` | The queue head is never blocked on the current `b.changed` without a timer while a permit is free. |
| s3budget | `QueueConsistent`, `PermitsBelongToLiveAttempts` | By construction: the queue holds exactly the blocked attempts, and only a running request or an open body holds a permit. That SDK retries share the budget is also built in: a retry can only start a new `acquire`, as every attempt goes through the one `budgetTransport` of the process's HTTP client. |

`Safety` in each model is the conjunction of its invariants.

A timing property, `PlanObjectsReadable` in coldread: while a query may still
read, every object of its plan that no outside fault touched still exists. It
holds when the request cap is at most the retired keys' minimum age, a retired
key ages from after its retirement commits, and the catalog's clock does not
jump ahead of the gateway's by more than the difference.

Reachability witnesses: each model also states, as an invariant, that some
situation never happens (`Never…`). The checker must refute each with a trace.
This shows that the situations the safety properties are about are reachable,
so the properties do not hold only because the model cannot get there. They
include a rejection, a canceled queued attempt, a paced wait, an admitted SDK
retry, a shared flight, an abandoned flight, a refusal, a client cancellation
answered with the end marker, a failed write, a deadline in the middle of a
stream, a plan taken while its window was being retired, a settled key, a
retired object deleted, a success after its window was retired, and every kind
of query error.

The `NeverSuccessAfterRetirement` witness observes a plan missing a window
from the catalog **at the success step**. The control instance
`coldread_retire_only_after_success` forbids that transition. TLC must then
find no violation of the witness, while still reaching a completed query
whose plan later loses a window (`NeverRetiredInCompletedPlan`). This
distinguishes the two event orders even when their final catalogs agree.

## Checks

[`checks.json`](checks.json) lists every check with its expected outcome:
`pass`, `violation` (a variant that removes one mechanism must be caught by the
property it protects) or `reachable` (a witness). Each check runs on one or
more backends, and the results mean different things:

| Backend | Command | A pass means |
|---|---|---|
| `simulate` | `quint run` | No sampled random execution violated the property. This is **not** a proof: with 2,000 executions of 40 steps it did not find the known counterexamples of `coldread_clock_jump` or `coldread_cap_exceeds_age`. |
| `apalache` | `quint verify` | No execution of up to the given number of steps violates the property (bounded model checking). |
| `tlc` | `quint verify --backend tlc` | No reachable state of the finite instance violates the property (exhaustive model checking of that instance). |

Historical results for commit `a05a5a3` (four cores, 2,000 random executions
of 40 steps each). They predate the direct deadline and permit checks and the
retirement order control. See the CI logs for the current state counts.

| Check | Expected | Simulation | Apalache (bounded) | TLC (exhaustive) |
|---|---|---|---|---|
| `s3budget_impl` `Safety` | pass | no violation | no violation up to 4 steps | 19,944,289 distinct states, no violation |
| `sharedread_impl` `Safety` | pass | no violation | no violation up to 4 steps | 8,990,780 distinct states, no violation |
| `sharedread_ahead` `Safety` (added with ADR 0039) | pass | | not run | 6,170,900 distinct states, no violation |
| `readahead_impl` `Safety` (added with ADR 0039) | pass | | not run | 8,394,880 distinct states, no violation |
| `s3budget_estimate` `Safety` (added with ADR 0039) | pass | | not run | 8,640,638 distinct states, no violation |
| `s3budget_queries` `Safety` (added with ADR 0042) | pass | | not run | 30,752,312 distinct states, no violation |
| `s3budget_queries_two_permits` `Safety` (added with ADR 0042) | pass | | not run | 31,480,515 distinct states, no violation |
| `s3budget_queries_wait` `Safety` (added with ADR 0042) | pass | | not run | 13,040,110 distinct states, no violation |
| `admission_impl` `Safety` | pass | no violation | no violation up to 4 steps | 8,874,941 distinct states, no violation |
| `groups_impl` `Safety` | pass | no violation | not run | 10,971 distinct states, no violation |
| `workers_impl` `Safety` | pass | no violation | not run | 17,272,823 distinct states, no violation |
| `coldread_impl` `Safety`, `PlanObjectsReadable` | pass | no violation | no violation up to 6 steps | 31,370,162 distinct states, no violation |
| `coldread_impl_streams` `Safety`, `PlanObjectsReadable` | pass | no violation | not run | 2,310,660 distinct states, no violation |
| `coldread_compact_impl` `Safety`, `PlanObjectsReadable` | pass | no violation | not run | 12,900,281 distinct states, no violation |
| `coldread_compact_record_before_commit` `PlanObjectsReadable` | violation | | | counterexample (101,687 distinct states): aging superseded keys before commit breaks pre-compaction readers |
| `coldread_backfill_impl` `Safety`, `PlanObjectsReadable` | pass | no violation | not run | 32,212,343 distinct states, no violation |
| `coldread_backfill_record_before_commit` `PlanObjectsReadable` | violation | | | counterexample (116,876 distinct states): aging superseded keys before commit breaks readers of the replaced window |
| `coldread_clock_jump` `Safety` | pass | | | 10,777,645 distinct states, no violation |
| `coldread_clock_jump` `PlanObjectsReadable` | violation | | | counterexample (see below) |
| `coldread_clock_jump_within_margin` `PlanObjectsReadable` | pass | | | 5,262,546 distinct states, no violation |
| `coldread_no_snapshot_code_order` `PlanComplete` | pass | | | 2,974,582 distinct states, no violation |
| `coldread_damaged_catalog` the five query properties (all of `Safety` that is about a query) | pass | no violation | not run | 3,738,232 distinct states, no violation |
| `coldread_damaged_catalog_streams` the same | pass | no violation | not run | 1,354,480 distinct states, no violation |
| `coldread_damaged_catalog_unchecked` `PlanComplete`, `SuccessFresh` | violation | | | counterexamples (753 and 2,356 distinct states): the query succeeds without the lost window |
| 25 variants that remove a mechanism (26 checks; later ones are in `specs/checks.json`) | violation | | 3 of them also found by Apalache | each property catches its variant |
| `admission_client_ignores_cancel` `NoTruncatedSuccess` | violation | | | counterexample: the client's own check is needed |
| 32 witnesses (later ones are in `specs/checks.json`) | reachable | | | each situation is reachable |

Apalache's bounded checks are shallow, and some do not reach the situation
their property is about: deleting a retired object takes at least 10 steps
(depth 6 in coldread), abandoning a flight 5 (depth 4 in sharedread), and the
shortest counterexamples of the budget's notification variants 5 or 6 (depth 4
in s3budget). A deeper bound took more than ten minutes per check.
Apalache adds a second, independent translation of the models (Quint to
Apalache directly, instead of Quint to TLA+ to TLC); the exhaustive TLC runs
carry the results.

The instances are small: four budget attempts with two permits and a queue of
two (with queries, three to five attempts, of which one can pass the oldest one); two callers, two keys and room for one flight; three requests with a pool
for two; one stream of two windows (two streams of one window in
`coldread_impl_streams`), one query that runs twice, a request cap of 2 ticks
and a retired minimum age of 3 ticks. The time units are scaled; only their
order matters. Each implementation configuration uses the same sizes as its
variants, or larger.

## Counterexamples

**Defects found in the code, now fixed.** The first version of these models
missed two steps of the code; an adversarial review of the models found them,
and the corrected models show the defects as counterexamples of variants that
keep the old code's behavior:

- `coldread_record_before_commit`, property `PlanObjectsReadable`, without any
  clock jump. Trace: a retirement begins and reads the catalog's clock; a query
  begins and selects a plan that still holds the window, since the retirement
  has not committed; two ticks pass before the commit; the key, recorded with
  the time read at the begin, reaches its minimum age one tick after the commit;
  garbage collection claims it and deletes the object; the query, still before
  its deadline, finds it gone. In the code, `RetireWindows` on PostgreSQL
  recorded `clock_timestamp()` at the `INSERT`, while queries kept seeing the
  window until the commit. The fix ([ADR 0014](../docs/adr/0014-retired-keys-age-from-commit.md))
  records the keys unsettled and settles them after the commit; the
  implementation configuration has no such trace.
- `sharedread_ctx_checked_once`, property `NoReadForCanceledCaller`. Trace: a
  caller finds an abandoned flight and waits for it to drain; its own context
  ends; the flight finishes; the caller's select takes the flight's case, and
  the loop starts a new backend read for a caller that has already given up,
  holding a shared-read slot. In the code, `sharedRead` checked the context only
  before its loop. It now checks it on every iteration under the lock.

Neither defect returned wrong data: the first made a query fail on a missing
object, the second could make a live caller be refused.

**Outside the timing assumption: `coldread_clock_jump`.** With the catalog's
clock allowed to jump ahead of the gateway's by 2 ticks, TLC finds a trace for
`PlanObjectsReadable`: a query plans a window; the window is retired and its key
settled; one gateway tick passes while the catalog's clock jumps 2 ticks; by the
catalog's clock the key is `MinRetiredObjectAge` old, so the collector claims it
and deletes the object; the query, still before its deadline, needs it. The age
is measured by `ClaimUnpublishedObjects` on the catalog's wall clock, while the
request deadline runs on the gateway's monotonic clock (`context.WithDeadline` in
`API.search`). A forward step of the catalog host's wall clock, or a gateway
host suspended while the catalog kept time, shortens the age as the gateway
sees it. In the same configuration `Safety` holds (exhaustive TLC): the read
fails with `objectstore.ErrNotFound`, and the query fails. With a jump of at
most `MinRetiredObjectAge` minus the request cap (`coldread_clock_jump_within_margin`,
9.5 minutes in the code's units) `PlanObjectsReadable` holds.
`TestRetirementTraceCatalogClockJump` (`internal/catalog`) replays the catalog
part of the trace against SQLite and PostgreSQL: select, retire, no claim
without the jump, the claim after it, the deletion, and the failing read. That
`Search` turns the failing read into a query error is what
`TestReaderCorruptionAndAbsentObjectsFailClosed` checks.

**About the client: `admission_client_ignores_cancel`.** The stock server ends a
response with the end marker after the client canceled, however many blocks it
sent. A client that took that marker as a complete result would accept a
shorter one (`NoTruncatedSuccess` fails in 5 steps). The vmselect client checks
its own context after the marker and fails the request; the implementation
configuration assumes that client.

**In the variants.** Each variant removes one mechanism; the counterexample
shows what it protects. The Go tests named here, and in `checks.json`, fail
when the mechanism is removed from the code: each was run against the code with
that change, except the two `coldread_stale_plan` tests, which check the rule's
observable behavior because the code keeps no earlier plan that a change could
reuse.

| Variant | Property | Trace in short | Code that prevents it | Test that fails without it |
|---|---|---|---|---|
| `s3budget_no_notify_on_cancel` | `NoLostWakeup` | A paced head waiter is canceled and leaves without waking the waiter behind it, which then sits on the current `b.changed` with a free permit. | `notifyLocked` in the cancellation path of `requestBudget.acquire` | `TestBudgetTraceCanceledHeadWakesNextWaiter` |
| `s3budget_no_notify_on_admit` | `NoLostWakeup` | A paced head is admitted from the queue; the next waiter becomes the head with a free permit but is never woken. | `notifyLocked` after a queued admission | `TestBudgetTraceQueuedAdmissionWakesNextWaiter` |
| `s3budget_release_on_return` | `OpenBodiesHoldPermits` | The first response body is open without a permit. | `budgetBody` releases only on `Close` | `TestBudgetTransportHoldsPermitUntilBodyClose` |
| `s3budget_release_on_return` | `ConnectionsBounded` | Permits released when `RoundTrip` returns let three bodies be open with two permits. | `budgetBody` holds the permit until `Close` | `TestBudgetTransportHoldsPermitUntilBodyClose` |
| `s3budget_fast_path_ignores_queue` | `NoOvertaking` | One attempt waits for its pacing timer at the head of the queue; the timer fires, and before the head runs, a new attempt is admitted by the fast path. | `len(b.queue) == 0` in the fast path | none: forcing a new attempt into that window needs a scheduling hook |
| `s3budget_release_every_close` | `InFlightMatchesPermits` | A second `Close` releases again and the counter drops below the permits held. | `sync.Once` in `admitLocked` | `TestRequestBudgetCancellationAndQueueOverflow` (`release()` twice) |
| `s3budget_no_pacing` | `PacingRespected` | Two attempts are admitted in the same tick. | `admitLocked` sets `b.next` | `TestRequestBudgetFIFOAndPacing` |
| `s3budget_estimate_one_more` | `EstimateIsLowerBound` | An idle budget admits a request at once, but the estimate says one interval later. | `n-1` intervals in `requestBudget.earliest` | `TestEarliestRequestIsALowerBound` |
| `s3budget_arrival_order` | `FewestRequestsFirst` | The oldest attempt goes, although a query with fewer requests waits. | `turnLocked` | `TestBudgetAdmitsQueryWithFewestRequestsFirst` |
| `s3budget_unlimited_passes` | `WaitIsBounded` | Two attempts of a query with fewer requests pass the oldest one. | `maxPasses` in `turnLocked` | `TestBudgetPassesOldestRequestThreeTimes` |
| `s3budget_wait_unlimited` | `WaitBehindOthersIsBounded` | The same, for an attempt that waits behind the oldest one. | `maxPasses` in `turnLocked` | `TestBudgetPassesOldestRequestThreeTimes` |
| `s3budget_queries_pass_others` | `FewestRequestsFirst` | An attempt of a query passes the oldest one, which belongs to no query. | `owners == nil` in `turnLocked` | `TestBudgetKeepsTurnOfRequestWithoutQuery` |
| `s3budget_ignore_joined` | `FewestRequestsFirst` | A query with few requests joins an attempt, which keeps the place of the query that sent it. | `RequestOwners.fewest`, `sharedRead.join` | `TestBudgetCountsQueryThatJoins` |
| `s3budget_charge_first` | `FewestRequestsFirst` | An admission does not count for a query that joined, which then has a better place than it should. | `RequestOwners.count` | `TestBudgetCountsSharedReadForEveryQuery` |
| `s3budget_admit_canceled` | `FewestRequestsFirst` | The oldest attempt admits one whose context has ended. | `ended` in `turnLocked` | `TestBudgetSkipsCanceledRequest` |
| `s3budget_keep_passes` | `FewestRequestsFirst` | The oldest attempt is passed and canceled; the next one goes before a query with fewer requests. | `passed` of each waiter | `TestBudgetPassesEndWithCanceledRequest` |
| `s3budget_no_timer_after_pass` | `NoLostWakeup` | Another attempt passes the oldest one, which then waits without a timer beside a free permit. | the interval that `admitDueLocked` returns | `TestBudgetOldestWaitsForTimerAfterPass` |
| `sharedread_join_abandoned` | `NoSpuriousCancellation` | The last waiter leaves and cancels the flight; a new caller joins it and receives the cancellation error. | `flight.waiters == 0` sends the caller to wait for the drain | `TestSharedReadTraceAbandonedFlightIsNotJoined` |
| `sharedread_cancel_on_every_leave` | `LiveWaitersNotCanceled` | A caller joins while the creator is leaving; the creator's departure cancels the read the joiner still waits for. | Only `waiters == 0` cancels | `TestSharedReadCancellationAndFailureDoNotPoisonRetry/leader-cancel` |
| `sharedread_cache_before_verify` | `CacheVerified` | Corrupt bytes enter the cache before the checksum comparison. | `pack.Sum` before `cachePut` | `TestCacheChecksumIdentityAndCorruption` |
| `sharedread_ctx_checked_once` | `NoReadForCanceledCaller` | See above. | The context check on every iteration | `TestSharedReadTraceCanceledWaiterStartsNoRead` |
| `sharedread_ahead_unbounded` | `AheadLeavesRoom` | Two reads ahead use both flights, and a call that needs its result is refused. | The limit in `Reader.tryFlight` | `TestReadsAheadLeaveSharedReads` |
| `sharedread_ahead_join_abandoned` | `NoSpuriousCancellation` | A read ahead joins a read that its last waiter canceled; its query receives the cancellation error. | `flight.waiters == 0` in `Reader.tryFlight` starts nothing | `TestReadAheadStartsOnlyWhatItMay` |
| `readahead_no_yield` | `SameOutcome` | An index that is read ahead leaves no room for the current pack, and the query is refused. | `packSearch.exceeds` gives up the work ahead | `TestWorkAheadKeepsTheOutcome` |
| `readahead_fail_at_once` | `SameOutcome` | The index of a later pack is damaged, and the query reports it before it finished the current pack. | `packWork.err` waits for the turn of its pack | `TestLaterFailureWaitsForItsTurn` |
| `readahead_takes_gap_room` | `GapRoomKept` | A later pack is selected in the last room, and the current range cannot pass over a gap. | The margins in `packSearch.exceeds` and `startRanges` | `TestWorkAheadLeavesRoomForGaps` |
| `readahead_blocks_fail_at_once` | `SameOutcome` | The blocks of a later pack are damaged, and the query reports it before it finished the current pack. | `packSearch.nextGroup` takes the ranges in their order | `TestLaterBlockFailureWaitsForItsTurn` |
| `readahead_omits_current` | `SameOutcome` | A later pack is selected while the blocks of the current one are not counted, and the query exceeds the most blocks. | `packSearch.pending` has them until they are in the result | `TestWorkAheadCountsEveryBlock` |
| `admission_check_then_add` | `UsedWithinLimit` | Two requests read the same `used` and both add. | The CompareAndSwap loop in `queryMemory.reserve` | `TestAdmissionTraceConcurrentReservationsStayWithinLimit`: a stress test that catches it in every run with the race detector (`make race`, `make check`, CI) and in about 2 of 10 runs without |
| `admission_leak_on_error` | `FinishedReleased` | A failed backend search keeps its reservation. | The deferred `reserved.close()` in `API.search` | `TestAdmissionErrorAndCancellationRelease` |
| `admission_close_drops_error` | `NoTruncatedSuccess` | The deadline fires after the backend returned; the `AfterFunc` drops the blocks without an error and the server reports a shorter result as success. | `iterator.close` records `lease.ctx.Err()` | `TestAdmissionIteratorDeadlineReleasesAbandonedResults` |
| `coldread_no_finish_deadline` | `SuccessBeforeDeadline` | A query selects an empty plan, reaches its deadline and returns success. | The final `ctx.Err()` in `Reader.Search` | `TestReaderCanceledAfterEmptyPlan` ends the context just after selection. |
| `coldread_no_catalog_floor` | `PlanObjectsReadable` | A collector configured with a short `orphan_gc_min_age` (a replica without `cold_retention`) deletes a retired object while a query still reads it. | `retiredAge` in `ClaimUnpublishedObjects` | `TestRetireWindows` |
| `coldread_record_before_commit` | `PlanObjectsReadable` | See above. | Unsettled retired keys, settled after the commit (`RetireWindows`, `ClaimUnpublishedObjects`) | `TestPostgresRetirementSettlesKeysAfterItsCommit`, `TestRetiredKeysAgeFromAfterTheCommit` |
| `coldread_cap_exceeds_age` | `PlanObjectsReadable` | A request cap longer than the retired minimum age. | `MaxRequestDuration` is not configurable (30 s); `MinRetiredObjectAge` is 10 minutes | none (constants) |
| `coldread_windows_before_coverage` | `PlanComplete` | Without a snapshot, `Select` reads the windows, a publication commits, then `Select` reads the coverage: the plan claims a window it lacks. | `Select` runs in one read snapshot, and reads the coverage first: `coldread_no_snapshot_code_order` shows that this order alone keeps `PlanComplete` | none (database isolation) |
| `coldread_stale_plan` | `SuccessPlannedFromCatalog` | A query reuses the last plan while the catalog is down. | `CatalogStatus` and `Select` on every query | `TestSQLiteReaderWarmCacheStillRequiresAuthority`, `TestCatalogOutageFailsClosedEvenWithWarmBlobCache` (the observable rule: a warm-cache query fails when the catalog is unavailable) |
| `coldread_damaged_catalog_unchecked` | `PlanComplete`, `SuccessFresh` | A window row disappears outside vmtier while the coverage stays; the query succeeds without it. The code before [ADR 0037](../docs/adr/0037-selection-requires-complete-coverage.md). | `planReader.checkCoverage` in `Select` | `TestSelectRefusesMissingWindows`, `TestReaderRefusesMissingWindows` |
| `coldread_missing_as_empty` | `SuccessMatchesPlan` | A missing object is skipped and the query succeeds without its window. | `ErrNotFound` is returned as an error | `TestReaderCorruptionAndAbsentObjectsFailClosed` |
| `coldread_no_checksum` | `CacheVerified` | Corrupt bytes are used and cached. | Checksum checks in `cached` and `readRange` | `TestCacheChecksumIdentityAndCorruption` |

## Model versus implementation

A passing check shows that the **model** satisfies its properties. It does not
show that the **code** behaves like the model. The link between them is:

- the mapping above and in each model's header, reviewed by hand and by an
  adversarial review that compared each step with the code;
- the Go tests that replay counterexample traces against the code, each shown to
  fail when the mechanism its variant removes is removed from the code;
- the switches in each model: the implementation configuration turns on
  exactly the mechanisms the code has.

For `coldread`, `sharedread`, `admission` and `s3budget`, nothing generates
the models from the code or the code from the models, and no trace of the code
is checked against a model. A change to the code listed above needs a matching
change to the model.

For `lifecycle` the link is tested in both directions
([Verification](../docs/verification.md)): sampled traces of the model are
replayed against the code and the states compared after every step, and
recorded simulated runs of the code are checked to be executions of the model.
Both are tests of sampled executions on the SQLite catalog and the directory
store, or for multipart uploads the real S3 client against an S3 endpoint in
memory, or for the lease a PostgreSQL catalog, not a proof that the code
refines the model.

## Assumptions and what is not verified

Assumptions the models rely on:

- The publication protocol is correct as the TLA+ model checks it: each
  publication is atomic, coverage is contiguous, and published keys name
  immutable verified objects (`CoverageContiguous`, `ReferencedObjectsVerified`,
  `ReferencedObjectsImmutable`). coldread publishes atomically under fresh keys
  and omits failed attempts' pending keys, which no plan references.
- `Repository.Select` reads one snapshot. PostgreSQL's REPEATABLE READ and an
  SQLite read transaction provide it across the coverage read, the two-query
  straddle seek plus range scan in `selectWindows`, and pack loading; no test
  forces a concurrent compaction or publication into the middle of a `Select`.
  Without compaction, the code's read order alone keeps `PlanComplete`
  (`coldread_no_snapshot_code_order`); with compaction, snapshot isolation is
  strictly required because a compaction between the straddle seek and range
  scan would otherwise miss the newly widened span.
- The catalog's wall clock and the gateway's monotonic clock advance at the same
  rate, and the catalog's clock does not step ahead by more than
  `MinRetiredObjectAge` minus the request cap.
- Object reads either return the stored bytes or fail; S3 offers read-after-write
  consistency for new keys.
- The AWS SDK closes an attempt's body before the next attempt, callers close
  every body, and each SDK retry is a new `RoundTrip`.
- The vmselect client fails a request it canceled, also when the server ended
  the response with its end marker.
- Mutex critical sections are atomic. `sync.Once` and `context` behave as
  documented. In coldread the clock reaching the deadline represents
  cancellation becoming observable to `ctx.Err()`. The success step models
  the final context check. Timer delivery lag and the time from that check
  to delivery of the response are outside this model.

Not verified:

- **Liveness.** No model checks that something eventually happens: that a queued
  S3 attempt is eventually admitted, that a query eventually ends, or that
  garbage collection eventually deletes. `NoLostWakeup` is a safety property
  that rules out the lost wakeups that would block the queue.
- **Larger instances.** TLC covers every state of the small instances above.
  Behaviors that need more actors or longer runs are covered only as far as
  these instances generalize.
- **The metadata RPCs** `SearchMetricNames`, `LabelNames` and `LabelValues`, which
  hold a reservation without an iterator and release it with a deferred close;
  they were reviewed by reading, not modeled.
- **Byte-level limits.** Read, decoded, response and plan byte limits, series and
  block limits, and pack and index formats are not modeled; the Go tests and
  fuzz targets cover them.
- **`catalog backup` and `catalog restore`**, migration and
  copies of a PostgreSQL catalog sharing a bucket (ADR 0006's incarnations),
  PostgreSQL failover, and the SQLite directory lock.
- **Hot storage, ingress and the timing arithmetic**, which `spec/lean` covers.
- **In `lifecycle`:** collector passes of several batches (the model ends a
  pass after one claim), a failed or lost retirement, empty windows, windows of several packs, several streams,
  the lease together with the collector, Cold retention, backfill, a fault
  of a replacement or a process that stops; a multipart upload of the
  payload or of more than two parts, a part that S3 accepts after an abort,
  the retries of the S3 client, a multipart upload of the backfiller and a
  multipart compaction with retirement (no instance has them; the simulation
  does), readers (`coldread`), a compaction pass of several spans, the search
  position of the compactor among several streams, a backfill
  of several stored windows in one run, and the samples of a window other
  than one late sample for each base window. The age that a key must reach
  before a claim is only an order here: `coldread` checks the timing.

## Running

```sh
make test-quint                     # every check in checks.json
make test-quint QUINT_ONLY=s3budget # the checks of matching modules
python3 scripts/quint.py specs/checks.json --java java --quint-home .cache/quint \
  --apalache-version 0.62.4 --apalache-sha256 <digest> --backend tlc --only coldread_impl
```

The runner installs the Quint version that `package-lock.json` pins (`npm ci`),
downloads the pinned Apalache release into `.cache/quint`, checks its SHA-256
digest (and the jar's on every run), and needs Node.js 20 or later and Java 17
or later. Each run gets its own Apalache server port and a time limit
(`--timeout`, 30 minutes by default). Simulation uses Quint's TypeScript
evaluator and a fixed seed, so a run is reproducible. Counterexample traces
print with this command, run from this directory after `make test-quint`
installed the tools (with `QUINT_HOME` set, Quint uses the checked Apalache
instead of downloading one):

```sh
QUINT_HOME=../.cache/quint node_modules/.bin/quint verify --backend tlc \
  --main <module> <file> --invariant <property>
```
