# Quint models of the read path and shared resources

The models in this directory make the safety rules of the Cold read path and
of the per-process shared resources checkable by machine. They do not copy the
implementation: each keeps only the state and the steps that decide a safety
property, and states which steps it treats as atomic and why. `make
test-quint` checks them; CI runs the same target.

They complement the models in [`spec/`](../spec/README.md):

| Where | Tool | What it covers |
|---|---|---|
| [`spec/VmtierPublication.tla`](../spec/VmtierPublication.tla) | TLA+, TLC | The archiver lease and fencing token, the upload, the publication transaction, the object ledger, garbage collection and retirement of unpublished and retired keys |
| [`spec/lean`](../spec/lean/VmtierTiming.lean) | Lean | The arithmetic of the timing contract: `validateTime`, `RequiredEnd`, `RetentionBoundary`, the gateway's coverage check |
| `specs/*.qnt` (here) | Quint, Apalache, TLC | Readers against publication, retirement and garbage collection; the S3 request budget; shared reads and the immutable cache; query admission and result iterators |

The TLA+ model lists "Readers" among the things it does not model, and ADR 0007
argues their safety in prose. The rules in `AGENTS.md` about the cache, the S3
budget, query work and errors for missing data had no formal model. These are
the gaps the Quint models close. Nothing in `spec/` changes: its invariants stay
as they are and `make test-tla` still checks them.

## The models

| Model | Code | Rules it checks |
|---|---|---|
| [`coldread.qnt`](coldread.qnt) | `cold.Reader.Search`, `selectPacks`, `cached`, `readRange`; `Repository.Select`, `RetireWindows`, `ClaimUnpublishedObjects` (`internal/catalog`); `archive.Collector.RunPass` | "Missing, corrupt or timed-out Cold data is an error, never an empty result; check catalog availability on every query, even with a warm cache"; ADR 0007's argument that a query holding an older plan finishes before its retired objects are deleted |
| [`sharedread.qnt`](sharedread.qnt) | `Reader.cached`, `Reader.sharedRead`, `cacheGet`, `cachePut` (`internal/cold/cache.go`) | "Caches hold only immutable, checksum-verified bytes"; one caller's timeout never fails another caller's read |
| [`admission.qnt`](admission.qnt) | `queryMemory`, `queryLease` (`internal/gateway/admission.go`); `API.search`, `API.InitSearch`, `iterator` (`internal/gateway/gateway.go`) | "Query work is reserved before backend work and released with the iterator"; a timeout during streaming is an error, never a shorter success |
| [`s3budget.qnt`](s3budget.qnt) | `requestBudget`, `budgetTransport`, `budgetBody` (`internal/objectstore/budget.go`) | "All S3 attempts (SDK retries too) share one per-process budget, a permit held until the body closes" |

### State, steps and concurrency

**coldread.** State: the catalog (each stream's coverage end and retained
start, the published windows with their keys, the object ledger), the object
store, the cache, a collector's claimed key, the gateway clock `now` and the
catalog clock `now + skew`, and per query its range, begin time, deadline,
plan and the objects read so far. Steps: publication, retirement, the
collector's claim, delete, forget and abandon, a query's begin, plan, object
reads, success and timeout, and the environment's clock ticks, catalog clock
jumps, catalog outages, storage faults and cache evictions. Every step of every
actor can interleave with every other.

**sharedread.** State: callers (idle, missed the cache, waiting for an
abandoned flight to drain, counted on a flight, leaving, returned), each
caller's context, the flights (key, waiter count, canceled, done, in the map,
result) and the cache. Steps: the cache lookup, one iteration of the shared
read loop, the flight's read, a waiter's select returning, its deferred
decrement, context cancellation, eviction and the next call.

**admission.** State: the reserved bytes and, per request, its phase, whether
it holds a reservation, its request and RPC contexts, the iterator's error and
lease, the blocks delivered and whether the `AfterFunc` is armed. Steps:
reserve, the backend returning, the `AfterFunc` callback, `NextBlock`, the
server reading `Error()`, `MustClose`, the deadline, RPC cancellation and the
next request.

**s3budget.** State: per attempt its program counter (idle, waiting on a
generation of `b.changed` and possibly a pacing timer, holding a permit, body
open, done) and context, the in-flight and queued counters, the FIFO queue, the
generation of `b.changed`, the pacing deadline and the clock. Steps: the start
of `acquire`, a wake-up with the next loop iteration, the base round trip,
`Body.Close`, a second `Close`, cancellation, an SDK retry and a clock tick.

### External dependencies

| Dependency | How the models treat it |
|---|---|
| Object store (S3 or a directory) | A key maps to absent, its verified bytes, or corrupt bytes. A GET either returns the stored bytes or fails, also when it overlaps a deletion. Storage faults outside vmtier lose or corrupt any object at any time. |
| Catalog (SQLite or PostgreSQL) | One serializable database. Each transaction is one step. It may be unavailable at any time. The publication protocol inside it is the TLA+ model's subject and is taken as given here (see below). |
| Clocks | The gateway measures deadlines on its monotonic clock; the catalog ages ledger records on its wall clock (`clock_timestamp()` or `time.Now()`). Both advance at the same rate unless a check allows the catalog clock to jump ahead. |
| AWS SDK | Each HTTP attempt, retries included, goes through `budgetTransport.RoundTrip`; a retry is a new attempt. The SDK and the callers eventually close every response body. |
| Stock vmselect | Calls `NextBlock` until it returns false, reads `Error()` to choose between a success and an error response, then calls `MustClose`. |
| Go runtime | Mutex critical sections are atomic; `context` cancellation is monotone; `sync.Once` runs at most once. |

### Faults, timeouts, retries and races

| Fault | Where it is modeled |
|---|---|
| A query's deadline passes during planning, reading or streaming | coldread `expire`; admission `deadline` (also service shutdown) |
| A caller cancels | sharedread `cancel`, admission `rpcCancel`, s3budget `cancel` |
| A request or read fails | s3budget `transmit` (error, no body); sharedread `complete` (store error, corrupt bytes); admission `backend` (failure) |
| An SDK retry | s3budget `retry` |
| The catalog is unavailable | coldread `catalogFlip` |
| An object is lost or corrupted outside vmtier | coldread `storageFault` |
| The collector crashes or a deletion fails | coldread `gcAbandon` (the key stays claimed) |
| The catalog clock steps ahead of the gateway's | coldread `jump`, only in `coldread_clock_jump` |
| Cache eviction | coldread and sharedread `evict` |
| Races | every step interleaves; in particular retirement and deletion against plans in use, a new caller joining a flight its last waiter is leaving, an `AfterFunc` against `NextBlock` and `MustClose`, and cancellation against admission and wake-ups |

## What is atomic

Each model's header comment lists its steps. In short:

- **coldread**: one catalog transaction (publish, retire, claim, forget), one
  `Repository.Select` (one read snapshot: REPEATABLE READ on PostgreSQL, one
  read transaction on SQLite), one object read with its checksum check and
  `cachePut`, one `DeleteObject`. The variant `coldread_windows_before_coverage`
  splits `Select` into two reads to show why the snapshot matters.
- **sharedread**: each critical section of `cache.mu`. A waiter's select
  returning and its deferred decrement are separate steps, because a new caller
  may join in between. A flight's read, from the cache recheck to `cachePut`, is
  one step: only the flight's own context decides between its outcomes, and only
  a departing last waiter cancels it.
- **admission**: `queryMemory.reserve` (the CompareAndSwap loop) is one step; the
  variant `admission_check_then_add` splits it. Each critical section of
  `it.mu`, the `AfterFunc` callback and each context cancellation are steps.
- **s3budget**: each critical section of `b.mu`. A wake-up merges the select
  returning with the next loop iteration under `b.mu`. This is sound because every
  condition the select waits for (a closed channel, a done context, a fired
  timer) stays true once true: an interleaving in which other steps run between
  the select and the lock is the same as one in which the wake-up happens later.

## Properties

Safety invariants (checked in every reachable state):

| Model | Property | Meaning |
|---|---|---|
| coldread | `SuccessMatchesPlan` | A successful query returned the verified content of every window in its plan and nothing else. |
| coldread | `PlanComplete` | A plan holds every window of its range between the start and the coverage end it reports. |
| coldread | `SuccessFresh` | A successful query includes every window of its range that was published when it began and is still published. |
| coldread | `CacheVerified` | The cache holds only verified bytes. |
| coldread | `GcSparesPublished`, `PublishedObjectsExist` | Garbage collection never claims or deletes a published object. |
| coldread | `CatalogContiguous` | The catalog shape the model assumes from the TLA+ model holds. |
| sharedread | `LiveWaitersNotCanceled` | A caller counted on a flight never sits on a canceled flight. |
| sharedread | `NoSpuriousCancellation` | No caller receives the flight's cancellation error. |
| sharedread | `WaitersCounted`, `OneFlightPerKey`, `FlightsBounded` | The waiter count is exact; misses of one key share one flight; backend reads, abandoned ones included, stay within `maxSharedReads`. |
| sharedread | `CacheVerified`, `ReturnedDataVerified` | The cache and every returned byte string are verified. |
| admission | `UsedMatchesReservations`, `UsedWithinLimit`, `ReleaseOnce` | The pool counts exactly the reservations held and never exceeds its limit. |
| admission | `BackendReserved`, `FinishedReleased` | Backend work runs only under a reservation; a refused, failed or closed request holds none. |
| admission | `NoTruncatedSuccess`, `NoBlockAfterRelease` | A success response carries every block; no block is produced after its reservation was released. |
| s3budget | `InFlightMatchesPermits`, `InFlightBounded`, `ReleaseOnce`, `PermitsBelongToLiveAttempts` | The in-flight counter counts exactly the permits held, within the bound, each released once. |
| s3budget | `ConnectionsBounded` | Requests on the wire plus open bodies never exceed `maxInFlight`. |
| s3budget | `QueueConsistent`, `NoOvertaking` | The queue holds exactly the blocked attempts, within its bound, in FIFO order. |
| s3budget | `NoLostWakeup` | The queue head is never blocked on the current `b.changed` without a timer while a permit is free. |

`Safety` in each model is the conjunction of its invariants.

A timing property, `PlanObjectsReadable` in coldread: while a query may still
read, every object of its plan that no outside fault touched still exists. It
holds under two assumptions: the request cap is at most the retired keys'
minimum age, and the catalog's clock does not jump ahead of the gateway's.

Reachability witnesses: each model also states, as an invariant, that some
situation never happens (`Never…`). The checker must refute each with a trace.
This shows that the situations the safety properties are about (a rejection, a
canceled queued attempt, a shared flight, an abandoned flight, a refusal, a
deadline in the middle of a stream, a retired object deleted, a success after
its window was retired, every kind of query error) are reachable, so the
properties do not hold only because the model cannot get there.

## Checks

[`checks.json`](checks.json) lists every check with its expected outcome:
`pass`, `violation` (a variant that removes one mechanism of the implementation
must be caught by the property it protects) or `reachable` (a witness). Each
check runs on one or more backends, and the results mean different things:

| Backend | Command | A pass means |
|---|---|---|
| `simulate` | `quint run` | No sampled random execution violated the property. This is **not** a proof. |
| `apalache` | `quint verify` | No execution of up to the given number of steps violates the property (bounded model checking). |
| `tlc` | `quint verify --backend tlc` | No reachable state of the finite instance violates the property (exhaustive model checking of that instance). |

Results at the time of writing (four cores; simulation: 2,000 random
executions of 40 steps each):

| Check | Expected | Simulation | Apalache (bounded) | TLC (exhaustive) |
|---|---|---|---|---|
| `s3budget_impl` `Safety` | pass | no violation | no violation up to 4 steps | 7,172,535 distinct states, no violation |
| `sharedread_impl` `Safety` | pass | no violation | no violation up to 4 steps | 3,051,972 distinct states, no violation |
| `admission_impl` `Safety` | pass | no violation | no violation up to 4 steps | 7,065,856 distinct states, no violation |
| `coldread_impl` `Safety`, `PlanObjectsReadable` | pass | no violation | no violation up to 6 steps | 8,423,542 distinct states, no violation |
| `coldread_impl_streams` `Safety`, `PlanObjectsReadable` | pass | no violation | no violation up to 6 steps | not run: did not finish within 15 minutes |
| `coldread_clock_jump` `Safety` | pass | no violation | no violation up to 6 steps | not run |
| `coldread_clock_jump` `PlanObjectsReadable` | violation | | | counterexample (see below) |
| 17 variants | violation | | 3 of them also with Apalache | each property catches its variant |
| 24 witnesses | reachable | | | each situation is reachable |

Apalache's bounded checks are shallow: a deeper bound took more than ten
minutes per check (5 steps of `s3budget_impl` took about 5 minutes). For the
finite instances that TLC finishes, its exhaustive result is the stronger one;
Apalache adds a second, independent translation of the same model (Quint to
Apalache directly, instead of Quint to TLA+ to TLC). The two bounded-only
configurations are the weakest checks here.

The instances are small: four budget attempts with two permits and a queue of
two; two callers, two keys and room for one flight; three requests with a pool
for two; one stream of two windows (or two streams in the bounded check), one
query that runs twice, a request cap of 2 ticks and a retired minimum age of 3
ticks. The time units are scaled; only their order matters. Each instance
contains the counterexamples of all its variants, and the implementation
configuration uses the same sizes as its variants.

## Counterexamples

**In the implementation configurations: none.** No check of an
implementation configuration found a violation on any backend.

**Outside the timing assumption: `coldread_clock_jump`.** With the catalog's
clock allowed to jump ahead of the gateway's by 2 ticks, TLC finds this trace
for `PlanObjectsReadable`:

1. A window is published under key 1.
2. A query begins (deadline 2 ticks later) and selects a plan holding key 1.
3. Cold retention retires the window and records key 1 as retired at catalog
   time `t`.
4. One gateway tick passes; the catalog's clock jumps 2 ticks.
5. By the catalog's clock key 1 is now `MinRetiredObjectAge` old: the
   collector claims it and deletes its object.
6. The query, still before its deadline, needs key 1, which is gone.

In the code: ADR 0007 relies on `catalog.MinRetiredObjectAge` (10 minutes)
exceeding the gateway's fixed 30-second request cap (`gateway.Limits`
default `MaxRequestDuration`). The age is measured by `ClaimUnpublishedObjects`
on the catalog's wall clock (`clock_timestamp()` in PostgreSQL,
`SQLite.now`, which is `time.Now`), while the request deadline runs on the
gateway's monotonic clock (`context.WithDeadline` in `API.search`). A forward
step of the catalog host's wall clock, or a gateway host suspended while the
catalog kept time, shortens the age as the gateway sees it. The consequence is
an error, not wrong data: `Safety` still holds in the same configuration, the
read fails with `objectstore.ErrNotFound`, and `Search` returns it as an error.
`TestRetirementTraceCatalogClockJump` (`internal/catalog`) replays the trace
against SQLite and PostgreSQL. The model therefore confirms the implementation
under a stated assumption, which these docs now name: the catalog's clock must
not step ahead of a gateway's by more than `MinRetiredObjectAge` minus the
request cap (9.5 minutes) between a retirement and the end of a query that
selected the window before it.

**In the variants.** Each variant removes one mechanism; the counterexample
shows what it protects. The traces map onto the code as follows, and the Go
tests named in `checks.json` replay them against the implementation.

| Variant | Property | Trace in short | Code that prevents it | Test that replays it |
|---|---|---|---|---|
| `s3budget_no_notify_on_cancel` | `NoLostWakeup` | A paced head waiter is canceled and leaves without waking the waiter behind it, which then sits on the current `b.changed` with a free permit. | `notifyLocked` in the cancellation path of `requestBudget.acquire` | `TestBudgetTraceCanceledHeadWakesNextWaiter` (new) |
| `s3budget_no_notify_on_admit` | `NoLostWakeup` | A paced head is admitted from the queue; the next waiter becomes the head with a free permit but is never woken. | `notifyLocked` after a queued admission | `TestBudgetTraceQueuedAdmissionWakesNextWaiter` (new) |
| `s3budget_release_on_return` | `ConnectionsBounded` | Permits released when `RoundTrip` returns let three bodies be open with two permits. | `budgetBody` holds the permit until `Close` | `TestBudgetTransportHoldsPermitUntilBodyClose` |
| `s3budget_fast_path_ignores_queue` | `NoOvertaking` | A release wakes the queued head; before the head takes `b.mu`, a new attempt is admitted. | `len(b.queue) == 0` in the fast path | none: forcing a new attempt into that window needs a scheduling hook |
| `s3budget_release_every_close` | `InFlightMatchesPermits` | A second `Close` releases again and the counter drops below the permits held. | `sync.Once` in `admitLocked` and `budgetBody.Close` | `TestRequestBudgetCancellationAndQueueOverflow` (`release()` twice) |
| `sharedread_join_abandoned` | `NoSpuriousCancellation` | The last waiter leaves and cancels the flight; a new caller joins it and receives the cancellation error. | `flight.waiters == 0` sends the caller to wait for the drain | `TestCanceledSharedReadDrainsBeforeNewCallerRetries` |
| `sharedread_cancel_on_every_leave` | `LiveWaitersNotCanceled` | A caller joins while the creator is leaving; the creator's departure cancels the read the joiner still waits for. | Only `waiters == 0` cancels | `TestSharedReadCancellationAndFailureDoNotPoisonRetry/leader-cancel` |
| `sharedread_cache_before_verify` | `CacheVerified` | Corrupt bytes enter the cache before the checksum comparison. | `pack.Sum` before `cachePut` | `TestCacheChecksumIdentityAndCorruption` |
| `admission_check_then_add` | `UsedWithinLimit` | Two requests read the same `used` and both add. | The CompareAndSwap loop in `queryMemory.reserve` | `TestAdmissionTraceConcurrentReservationsStayWithinLimit` (new; a stress test, so it reaches the race with high probability, not with certainty) |
| `admission_leak_on_error` | `FinishedReleased` | A failed backend search keeps its reservation. | The deferred `reserved.close()` in `API.search` | `TestAdmissionErrorAndCancellationRelease` |
| `admission_close_drops_error` | `NoTruncatedSuccess` | The deadline fires after the backend returned; the `AfterFunc` drops the blocks without an error and the server reports a shorter result as success. | `iterator.close` records `lease.ctx.Err()` | `TestAdmissionIteratorDeadlineReleasesAbandonedResults` |
| `coldread_no_catalog_floor` | `PlanObjectsReadable` | A collector configured with a short `orphan_gc_min_age` (a replica without `cold_retention`) deletes a retired object while a query still reads it. | `retiredAge` in `ClaimUnpublishedObjects` | `TestRetireWindows` |
| `coldread_cap_exceeds_age` | `PlanObjectsReadable` | A request cap longer than the retired minimum age. | `MaxRequestDuration` is not configurable (30 s); `MinRetiredObjectAge` is 10 minutes | none (a constant) |
| `coldread_windows_before_coverage` | `PlanComplete` | `Select` reads the windows, a publication commits, then `Select` reads the coverage: the plan claims a window it lacks. | `Select` runs in one read snapshot | none (database isolation; see below) |
| `coldread_stale_plan` | `SuccessFresh` | A query reuses the last plan while the catalog is down and misses a window published since. | `CatalogStatus` and `Select` on every query | `TestSQLiteReaderWarmCacheStillRequiresAuthority`, `TestCatalogOutageFailsClosedEvenWithWarmBlobCache` |
| `coldread_missing_as_empty` | `SuccessMatchesPlan` | A missing object is skipped and the query succeeds without its window. | `ErrNotFound` is returned as an error | `TestReaderCorruptionAndAbsentObjectsFailClosed` |
| `coldread_no_checksum` | `CacheVerified` | Corrupt bytes are used and cached. | Checksum checks in `cached` and `readRange` | `TestReaderCorruptionAndAbsentObjectsFailClosed` |

The new tests were also run against the code with the mechanism removed: the
two budget tests fail without the corresponding `notifyLocked`, and the
reservation test fails when the CompareAndSwap is replaced by a check, a
`runtime.Gosched()` and an add. So they detect the defect the model describes.

## Model versus implementation

A passing check shows that the **model** satisfies its properties. It does not
show that the **code** behaves like the model. The link between them is:

- the mapping above and in each model's header, reviewed by hand;
- the Go tests that replay the counterexample traces against the code, which
  show that the code does not have the defect of each variant and does have the
  behavior of the clock-jump trace;
- the switches in each model: the implementation configuration turns on
  exactly the mechanisms the code has.

Nothing generates the models from the code or the code from the models, and no
trace of the code is checked against a model at run time. A change to the code
listed above needs a matching change to the model.

## Assumptions and what is not verified

Assumptions the models rely on:

- The publication protocol is correct as the TLA+ model checks it: each
  publication is atomic, coverage is contiguous, and published keys name
  immutable verified objects (`CoverageContiguous`, `ReferencedObjectsVerified`,
  `ReferencedObjectsImmutable`). coldread publishes atomically under fresh keys
  and omits failed attempts' pending keys, which no plan references.
- `Repository.Select` reads one snapshot. PostgreSQL's REPEATABLE READ and an
  SQLite read transaction provide it; no test forces a concurrent publication
  into the middle of a `Select`.
- The catalog's wall clock and the gateway's monotonic clock advance at the same
  rate, and the catalog's clock does not step ahead by more than
  `MinRetiredObjectAge` minus the request cap.
- Object reads either return the stored bytes or fail; S3 offers read-after-write
  consistency for new keys.
- The AWS SDK and every caller close response bodies; each SDK retry is a new
  `RoundTrip`.
- Mutex critical sections are atomic; `sync.Once` and `context` behave as
  documented.

Not verified:

- **Liveness.** No model checks that something eventually happens: that a queued
  S3 attempt is eventually admitted, that a query eventually ends, or that
  garbage collection eventually deletes. `NoLostWakeup` is a safety property
  that rules out the lost wakeups that would block the queue.
- **Larger instances.** TLC covers every state of the small instances above;
  Apalache covers bounded runs of the two-stream reader. Behaviors that need
  more actors or longer runs are covered only as far as these instances
  generalize.
- **Byte-level limits.** Read, decoded, response and plan byte limits, series and
  block limits, and pack and index formats are not modeled; the Go tests and
  fuzz targets cover them.
- **The legacy JSON v2 catalog**, `catalog-backup`/`catalog-restore`, migration and
  copies of a PostgreSQL catalog sharing a bucket (ADR 0006's incarnations),
  PostgreSQL failover, and the SQLite directory lock.
- **Hot storage, ingress and the timing arithmetic**, which `spec/lean` covers.

## Running

```sh
make test-quint                     # every check in checks.json
make test-quint QUINT_ONLY=s3budget # the checks of matching modules
python3 scripts/quint.py specs/checks.json --java java --quint-home .cache/quint \
  --apalache-version 0.62.4 --apalache-sha256 <digest> --backend tlc --only coldread_impl
```

The runner installs the Quint version that `package-lock.json` pins (`npm ci`),
downloads the pinned Apalache release into `.cache/quint`, checks its SHA-256
digest, and needs Node.js 20 or later and Java 17 or later. Simulation uses
Quint's TypeScript evaluator and a fixed seed, so a run is reproducible.
Counterexample traces print with `quint verify --backend tlc --main <module>
<file> --invariant <property>` from this directory.
