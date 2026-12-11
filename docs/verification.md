# Verification

This page describes how vmtier checks, by machine, that a change keeps its
safety properties: which methods exist, what each one establishes and what it
does not, how to run them, and how to act on a failure. The list of
properties is the [property registry](properties.md).

The aim is not to use formal methods. The aim is that a change which loses
data, breaks consistency, races, or fails to recover from a crash is rejected
by a check that names the property it breaks.

## The loop

```
requirement -> formal model -> model checked by a tool -> code
   -> code checked against the model -> faults and interleavings explored
   -> counterexample -> fix -> CI accepts or rejects
```

Nothing guarantees that this loop ends. What it guarantees is that a change
which does not meet the stated checks is not accepted.

## What existed, and what it did not cover

| Existing | Tool | Covers | Did not cover |
| --- | --- | --- | --- |
| [`spec/VmtierPublication.tla`](../spec/README.md) | TLA+, TLC | The PostgreSQL lease and fencing token, upload and read back, the publication transaction, the ledger, garbage collection, retirement, compaction, backfill, multipart uploads | The code: no execution of the code was compared with the model |
| [`spec/lean`](../spec/lean/VmtierTiming.lean) | Lean | The arithmetic of the timing contract (`validateTime`, `RequiredEnd`, `RetentionBoundary`) | Clocks and processes |
| [`specs/*.qnt`](../specs/README.md) | Quint, Apalache, TLC | Readers against retirement and garbage collection, the S3 budget, shared reads and the cache, query admission | The write path (left to TLA+); the code, except through hand-written tests that replay one counterexample each |
| Go tests, fuzz targets | `go test` | Chosen executions: injected PUT faults, a crash at four hook points, ambiguous commits, decoders | Interleavings of the collector with an attempt, except one; crashes at arbitrary calls; lost replies of ledger calls |
| `scripts/e2e*.py` | real processes, stock VM, Moto | Whole-system behavior, restart during an export, PostgreSQL faults | Systematic exploration; needs the stock VM build |

The gap was the link between model and code on the write path. Every model
could pass while the code published a damaged object or the collector deleted
a published one. The methods below close that gap for the life cycle of
archive objects.

## Methods and what a result means

| Method | Direction | A pass means | It does not mean |
| --- | --- | --- | --- |
| Model checking, TLC (`make test-quint`, `make test-tla`) | model only | No reachable state of the finite instance violates the property | Anything about larger instances or the code |
| Model checking, Apalache | model only | No execution up to the step bound violates it | Anything beyond the bound |
| Simulation of a model (`quint run`) | model only | No sampled execution violated it | A proof of anything |
| Lean proof (`make test-lean`) | arithmetic | The theorem holds; the Lean kernel checked the proof | That the code computes the same expression |
| Veil (`make test-veil`) | model only, any number of keys | For a relational abstraction of the life-cycle model, each of the 300 conditions "the invariant holds initially" and "this step keeps this clause" is a Lean theorem that the kernel checked; the invariant contains the safety clauses | That the abstraction matches the Quint model or the code (argued by hand in [`spec/veil`](../spec/veil/README.md)); the final induction over reachable states is not one Lean theorem; coverage and generation are not in that model |
| Model-based test (`make test-mbt`) | model to code | On each sampled trace of the model, the code took every step and showed the model's state after each | That the code follows the model on other traces |
| Deterministic simulation (`make test-dst`) | code only | On each seed, the code kept the safety properties after every step, under the faults and crashes of that seed | That it keeps them on other schedules |
| Trace validation (`make test-trace-validation`) | code to model | Each recorded run of the code is an execution of the model, state by state | That unrecorded runs are |
| Crash test with a real process (`go test -run TestLifecycleProcessCrash`) | code only | After SIGKILL at each listed point, the catalog and the store open, the properties hold and recovery completes | Durability across a power loss |
| Mutation testing (`make test-mutation`) | the checks themselves | Each listed defect makes a suite fail and name the expected property | That unlisted defects are detected |

"Verified" in this repository means the first five rows: a tool checked a
formal statement. The other rows are tests of sampled or chosen executions,
and are called "tested".

## The path for the object life cycle

The first complete path takes one property, **S-OBJ-1
PublishedObjectsDurable**: every object that a published window references
exists and holds the verified bytes. The properties S-OBJ-2, S-OBJ-3, S-GC-1,
S-COV-1 and S-COV-2 ride the same path.

1. **Model.** [`specs/lifecycle.qnt`](../specs/lifecycle.qnt) has one step
   for every call of the code on the catalog or the object store, each with
   an outcome (`ok`, `fail`, `lost`, `torn`, `partial`), and a crash of each
   process. TLC checks its invariants on finite instances, with variants that
   must fail and witnesses that must be reachable
   ([`specs/checks.json`](../specs/checks.json)).
2. **Model to code.** `scripts/spectrace.py generate` samples traces of the
   model. `TestLifecycleTraces` replays each against the real `Archiver`,
   `Collector` and `RetireWindows`, on a real SQLite catalog and a real
   directory store.
3. **Code under faults.** `TestLifecycleSimulation` runs the same processes
   under schedules, faults and crashes that a seed chooses.
4. **Code to model.** `scripts/spectrace.py validate` checks that recorded
   simulated runs are executions of the model.
5. **Real crashes.** `TestLifecycleProcessCrash` kills a child process.
6. **The checks themselves.** `scripts/mutate.py` applies each defect of
   [`specs/mutants.json`](../specs/mutants.json) and requires a named failure.
7. **Any number of keys.** [`spec/veil`](../spec/veil/README.md) proves an
   inductive invariant that contains the property, for unbounded sets of keys
   and attempts, and rejects two broken variants.

### How the code runs under control

[`internal/simtest`](../internal/simtest/sim.go) gives each simulated process
wrappers of the real catalog and the real store. A call on a wrapper stops
until the test grants it an outcome:

| Outcome | Effect |
| --- | --- |
| `ok` | The real call runs and its result is returned |
| `fail` | The call does not run; an error is returned |
| `lost` | The real call runs; if it succeeded, an error is returned (a lost reply, an ambiguous commit) |
| `torn` | A PUT stores the first half of the bytes and returns success |
| `partial` | A PUT stores the first half of the bytes and returns an error |
| timeout | The clock passes the attempt's deadline while a call waits: the call returns the deadline's error without effect |
| crash | The pending call and every later call of the process return an error without effect; the test discards the process and later starts a new one |

The tests run inside a `testing/synctest` bubble. Its clock is virtual: the
test advances it by 15 minutes before every step, so ledger ages, retry
delays and timeouts are decided by the test and never by the machine's
speed. `synctest.Wait` tells the scheduler that every process is blocked at
its next call or has returned, so exactly one process runs at a time. The
source is served in process, and attempt keys come from a counter so that
they sort in the order of their creation. No production code was changed for
this: the wrappers implement `catalog.Repository` and
`objectstore.BlobStore`.

### The abstraction function

`lifecycleWorld.observe` (`internal/archive/lifecycle_world_test.go`) maps
the code's state to the model's:

| Model | Observed in the code |
| --- | --- |
| `generation`, `coverage`, `start` | `Repository.Status`: the generation; coverage end and start as window indexes |
| `windows` | `Repository.Select` over the whole range: each window's pack, by its keys |
| `objects[k]` | The files of the store directory: `Good` when the bytes are the ones handed to the PUT, `Bad` otherwise, absent when there is no file |
| `ledger[k]`, the order of `at` | The rows of `pending_objects`, read through a second read-only connection: state and the order of `created_ms` |
| `arch[a].pc` | The call that the archiver waits to make (`RecordPendingObjects` is `ALoaded`, and so on); idle when its pass returned |
| `gc.pc`, the next key, `deleted`, `failed` | The call that the collector waits to make and its arguments |
| key `2a-1`, `2a` | The index and payload keys of the a-th attempt that read the catalog |

Not everything is compared, and the model and the code need not agree on
what is internal:

- **Internal steps (stuttering).** The export from the source and its
  verification run between two calls without a step of the model. They touch
  neither the catalog nor the store.
- **Unobservable state.** The collector's lists of deleted and failed keys
  are compared only when the code shows them, as the arguments of
  `ForgetDeletedObjects` and `DeferClaimedObjects`. The ghost variables
  `forgotten` and `strays` are not compared.
- **Choices of the code.** The order in which the collector deletes claimed
  keys is the catalog's (`ORDER BY created_ms, object_key`). The model states
  that order, so the code's choice is checked, not assumed.
- **Time.** The model has an order of record times and no clock. The test
  picks the collector's `MinAge` so that a claim takes exactly the records
  that the model's claim takes.

### Failure reports

A failed run prints, for example:

```
=== VERIFICATION FAILURE (deterministic simulation) ===
property:  S-OBJ-1 PublishedObjectsDurable
detail:    window [946659600000,946663200000): payload tenants/... (key 2) does not hold the published bytes
seed:      7 (windows=2 batch=4 archivers=1 faults=25% crashes=4%)
trace:     .cache/verify/failures/dst-7.json
step:      9: archPublish who=1 outcome=ok
observed abstract state (code):  {"generation":1,"coverage":1,...}
steps taken:
   1 archLoad who=1 outcome=ok
   ...
calls of the code, in order:
  archiver-1 Status -> ok
  ...
reproduce: VMTIER_DST_SEED=7 VMTIER_DST_STEPS=60 go test -mod=vendor ./internal/archive -run 'TestLifecycleSimulation$' -count=1
```

A model-based test also prints the model's expected state and the path of
the trace file. To act on a failure:

1. Run the `reproduce` command. The same seed or trace gives the same run.
2. Read the steps and the calls to find the first step where the code and the
   property part. Decide from the requirement and the ADRs whether the code
   or the model is wrong; do not edit the model to match the code.
3. Keep the failure: with `VMTIER_VERIFY_ARTIFACTS` set (the `make` targets
   set it to `.cache/verify/failures`), the steps taken are written as a trace
   file. Copy it to `internal/archive/testdata/lifecycle/` with a name that
   says what it shows. `TestLifecycleTraces` then replays it on every
   `go test`, and `scripts/test_spectrace.py` checks that it is well formed.

## Commands

| Command | What it runs | Needs |
| --- | --- | --- |
| `go test ./internal/archive -run '^TestLifecycle'` | The kept traces, 40 fixed simulation seeds, the determinism check, the crash tests | Go |
| `make test-properties` | The references of the property registry | Python |
| `make test-mbt` | Fresh traces of three model instances (`MBT_SEED`, `MBT_TRACES`, `MBT_STEPS`), replayed with the kept ones | Go, Node.js 20+ |
| `make test-dst` | `DST_SEEDS` seeds from `DST_BASE`, `DST_STEPS` steps each | Go |
| `make test-trace-validation` | `TV_SEEDS` simulated runs checked against the model | Go, Node.js 20+ |
| `make test-mutation` | Every mutant of `specs/mutants.json` | Go |
| `make test-quint QUINT_SPEC=lifecycle.qnt` | The model's checks | Node.js 20+, Java 17+ |
| `make test-veil` | The inductive invariant | elan |
| `make verify` | `test-properties`, `test-mbt`, `test-trace-validation`, `test-mutation` | all of the above but Java and elan |
| `make verify-deep` | The same with 1,000 traces per instance, 5,000 seeds of 120 steps, 20 validated runs | the same |

One seed: `VMTIER_DST_SEED=7 go test ./internal/archive -run 'TestLifecycleSimulation$'`.
One trace file: `python3 scripts/spectrace.py validate path/to/trace.json`.
A trace that reaches a situation: `python3 scripts/spectrace.py generate --main lifecycle_impl --witness NeverStray --out DIR`.
One mutant: `python3 scripts/mutate.py --only no-read-back`.

## Mutants

A check that exists is not a check that detects. Each mutant below is a
deliberate defect in the Go code. `scripts/mutate.py` applies it with a build
overlay, so the working tree is never changed, and requires that a suite
fails with a report that names one of the expected properties. A mutant that
does not compile, a panic or a timeout is an error of the run, never a
detection. The model has a variant for the same defect where one exists
(`specs/checks.json`), which a model invariant must catch.

| Mutant | Defect | Model variant | Model-based test | Simulation |
| --- | --- | --- | --- | --- |
| `no-read-back` | uploadPack does not compare the bytes that it reads back. | `lifecycle_no_read_back` | detected, R-LIFE-1 | detected, S-OBJ-1 |
| `record-after-put` | uploadPack records the keys in the ledger after both PUTs instead of before the first. | `lifecycle_record_after_put` | detected, R-LIFE-1 | detected, S-OBJ-3 |
| `swallow-put-error` | uploadPack ignores the error of the payload PUT. The read back still stops the attempt, so no safety property fails; only the comparison with the model sees the extra calls. | none | detected, R-LIFE-1 | passes (not required) |
| `reuse-attempt-keys` | Every attempt of a window uses the same object keys instead of fresh ones. | none | detected, R-LIFE-1 | passes (not required) |
| `claim-without-mark` | A claim returns keys without moving them to deleting, so a claimed key can still be published. | `lifecycle_claim_without_mark` | detected, R-LIFE-1 | detected, S-OBJ-1 |
| `publish-claimed-keys` | Publication consumes a ledger record in any state, so it publishes keys that the collector has claimed. | `lifecycle_publish_claimed_keys` | detected, R-LIFE-1 | detected, S-OBJ-1 |
| `publish-keeps-records` | Publication leaves the ledger records of the keys that it publishes. | `lifecycle_publish_keeps_records` | detected, S-OBJ-2 | detected, S-OBJ-2 |
| `no-generation-check` | PublishWindow does not compare the expected generation and the coverage end. | `lifecycle_no_generation_check` | detected, S-COV-1 | detected, S-COV-1 |
| `forget-undeleted` | The collector forgets every claimed key, also those whose deletion failed. | `lifecycle_forget_undeleted` | detected, R-LIFE-1 | detected, S-OBJ-3 |
| `swallow-delete-error` | The collector treats a failed deletion as done. | `lifecycle_forget_undeleted` | detected, R-LIFE-1 | detected, S-OBJ-3 |
| `retire-unrecorded` | A retirement removes the window without recording its keys as retired. | `lifecycle_retire_unrecorded` | detected, S-OBJ-3 | detected, S-OBJ-3 |
| `claim-skips-claimed` | A claim does not return the keys that an earlier pass claimed and did not forget, so the objects of a collector that crashed are never deleted. | none | detected, R-LIFE-1 | passes (not required) |

All 12 mutants are detected (2 min 36 s for the run). The table is the output of `make test-mutation` on the commit that added this page.

Two mutants show what each method is for. `swallow-put-error` breaks no
safety property, because the read back still stops the attempt; only the
comparison with the model sees that the code made calls that the model does
not allow. `claim-skips-claimed` breaks a liveness property (L-GC-1) that no
tool checks; the model-based test detects it because the model says which
keys a claim returns.

Mutation testing found gaps in this work's own first set of kept traces:
three mutants survived the model-based test until witnesses for a caught bad
object, a repeated claim and a stale publication were added to the model, and
their traces to the kept ones.

## Simulation and real crashes

The simulation and the crash tests check different things and neither
replaces the other.

| | Simulation | Crash test with a real process |
| --- | --- | --- |
| A crash is | The process's memory discarded at a call, inside one test process | SIGKILL of a child process |
| Crash points | Every call, chosen by the seed | Seven named points |
| Shows | No schedule of calls, faults and crashes that it ran breaks a property | The files that a killed process left can be opened, hold the properties, and recovery completes |
| Does not show | That a real process death leaves the files as the simulation assumes | Other crash points; power loss |

`scripts/e2e_recovery.py` and `scripts/e2e_serve.py` stop the whole service
binary during an export and restart it; they need the stock VM build and run
in the `mvp` CI job.

### What the simulation does not control

- **Schedule points are the calls** on the catalog and the store. Code between
  two calls of one process runs without interruption. A data race inside one
  process is the Go race detector's subject (`make test-race`), not the
  simulation's.
- **The catalog and the store are real.** A simulated crash never tears a
  file write, loses an fsync or corrupts the SQLite file. The order of two
  calls is the order that the test grants, never the order of a real network.
- **The Go runtime is not controlled.** Map iteration order and goroutines
  inside one call are the runtime's. `TestLifecycleSimulationIsDeterministic`
  checks that a seed gives the same calls, arguments, results and states
  twice; it cannot show that for every seed.
- **A fixed seed alone is not what makes this deterministic.** The seed
  decides the schedule because the test, not the runtime, decides which
  process makes the next call and what it returns.

## CI

The cost of a check decides where it runs. Times are from this repository's
development machine (four cores); the numbers under "measured" are in the
[results](#results) below.

| When | Check | Job |
| --- | --- | --- |
| Every pull request | Unit tests with the race detector, including the kept traces, 40 simulation seeds, the determinism check and the crash tests | `mvp` |
| | Static analysis | `lint`, `security` |
| | Model checking of every Quint model and the TLA+ model; Lean proofs | `quint`, `tla`, `lean` |
| | The inductive invariant of the life cycle for any number of keys | `veil` |
| | Registry, 60 fresh traces per model instance with a fixed seed, 3 validated runs, all mutants | `verify` |
| Weekly, and on demand | 1,000 traces per instance and 5,000 simulation seeds of 120 steps, with seeds derived from the run number; 20 validated runs; all mutants | `verify` (`make verify-deep`) |
| | Longer fuzzing | `fuzz` |
| Before a release | The kept regression traces and crash tests; `make verify` with 300 traces; 2,000 simulation seeds; the life-cycle model's checks | `verification` in `release.yml`, required by `publish` |
| | Recovery, S3 (Moto) and PostgreSQL suites with the packaged binary | `qualify` in `release.yml` |

A failed `verify` job uploads `.cache/verify/failures/` as an artifact. The
trace files in it are the input of step 3 under
[Failure reports](#failure-reports).

The release suites use Moto, an S3 emulator, behind a proxy that rejects the
requests a strict provider rejects. No CI job talks to a real object storage
provider.

### Making the checks an outside condition

The checks only bind a change when the change cannot switch them off. These
are repository settings, which this page can only recommend:

- Protect `main`: require a pull request, and require the status checks
  `lint`, `fuzz`, `tla`, `quint` (all five models), `lean`, `veil`, `verify`, `mvp`
  and `release-check` to pass on the merge commit.
- Require review by a code owner for `.github/workflows/`, `Makefile`,
  `specs/`, `spec/`, `scripts/quint.py`, `scripts/tlc.py`,
  `scripts/spectrace.py`, `scripts/mutate.py`, `scripts/properties.py`,
  `internal/simtest/` and `internal/archive/lifecycle_*_test.go`
  (a `CODEOWNERS` file). A change that weakens a check then needs a person
  who is not its author.
- Do not let the account that an agent uses bypass branch protection or
  approve its own pull requests.
- Keep verification conditions in their own commits (`AGENTS.md`), so that a
  reviewer sees a changed invariant, expectation, bound, seed set or mutant
  on its own.

Two checks already resist quiet weakening. A removed or weakened invariant
check in the Go tests makes mutants survive, which fails `make
test-mutation`. A property, test or mutant that is renamed or removed without
its registry entry fails `make test-properties`.

## Results

Measured on the commit that added this page, on a four-core machine. Times
are wall-clock.

| Check | Result | Time |
| --- | --- | --- |
| `make test-quint QUINT_SPEC=lifecycle.qnt` | 29 of 29 checks as expected. `lifecycle_impl` `Safety`: no violation in 8,688,477 distinct states (TLC, exhaustive for the instance); `lifecycle_two_archivers`: 444,451 states; `lifecycle_batch_one`: 91,274 states; 13 witnesses reached; 10 variants each caught by their property; 1 variant passes as expected | 21 min (of which 12.7 min for `lifecycle_impl` `Safety`) |
| `make test-veil` | 300 of 300 conditions proved; 300 theorems checked by the Lean kernel; both broken variants rejected | 3 min 53 s (first build of Veil: about 8.5 min more) |
| `go test ./internal/archive -run '^TestLifecycle'` | 13 kept traces, 40 simulation seeds, determinism for 3 seeds, 7 crash points: pass | 5 s (21 s with `-race`) |
| `make test-mbt` (60 traces per instance, seed `0x5eed`) | 180 fresh traces and 13 kept ones replayed: no difference from the model | 16 s |
| `make test-mbt MBT_TRACES=1000` | 3,000 fresh traces replayed: no difference | 117 s |
| `make test-dst` (400 seeds of 60 steps) | no property violated | 34 s |
| `make test-dst DST_SEEDS=2000 DST_STEPS=120` | no property violated | 271 s |
| `make test-trace-validation` (3 runs of 60 steps) | every run is an execution of the model | 63 s |
| `make test-mutation` | 12 of 12 mutants detected by a named property | 2 min 36 s |
| `make test-properties` | 30 properties, 13 assumptions: every reference exists | under 1 s |

In the 40 fixed simulation seeds, 418 calls failed or lost their reply, 11
calls timed out, 44 processes crashed and 31 windows were published.

Checks of the checks, done by hand once:

- Three tampered copies of a recorded trace (a changed state, a removed step,
  a changed outcome) were each rejected by `spectrace.py validate`, at the
  right step.
- Each crash test asserts what the killed process left (objects, ledger
  records, generation), which shows that the process stopped where the test
  names it.

No defect was found in the code. The checks found two defects in this work
itself: the wrong expectation described in
[ADR 0024](adr/0024-lifecycle-verification-path.md), found by TLC, and the
gaps in the first kept traces, found by the mutants.

`make verify-deep` was not run as a whole on this commit; its parts above
were, with fewer simulation seeds (2,000 instead of 5,000).

## Limits

### Trusted, not checked

- The Go compiler, runtime and `testing/synctest`; SQLite and the
  `mattn/go-sqlite3` binding; the file system.
- Quint's simulator and its translation to TLA+; Apalache; TLC; the Lean
  kernel; for Veil, its translation of the model text into Lean definitions
  and the prebuilt Veil library (the solver is not trusted there: its proofs
  are rebuilt and checked by the kernel, see
  [`spec/veil`](../spec/veil/README.md)).
- The test code itself: the abstraction function, the wrappers of
  `internal/simtest`, `scripts/spectrace.py` (both conversions),
  `scripts/mutate.py` and `scripts/properties.py`. The mutants check that the
  Go checks detect defects; `scripts/test_*.py` test the scripts; a tampered
  trace is rejected by `validate` (tested by hand, see the results).
- The mapping from the model's steps to the code's calls
  (`stepNameOf` in `lifecycle_world_test.go`), which a person wrote.

### Not covered by the life-cycle path

- **PostgreSQL.** The simulation runs the SQLite catalog. The PostgreSQL
  ledger and publication are separate code (`internal/catalog/postgres*.go`)
  with their own tests and the TLA+ model; none of the mutants is in it.
- **S3 and multipart uploads.** The simulated store is the directory store
  without multipart upload. The S3 store's retries and the budget are not on
  this path.
- **Compaction, backfill, several streams, several packs per window, empty
  windows.** The model has none of them.
- **Readers.** The race of garbage collection against a query is modeled in
  `coldread.qnt` (S-READ-5) and tested by hand-written tests; the simulation
  does not run `cold.Reader` yet.
- **Timeouts of single requests.** The simulation passes the deadline of a
  whole attempt. It has no per-request timeout and no retry inside the
  store client, because the directory store has none.
- **Liveness.** No model states fairness. L-ARCH-1, L-GC-1 and L-READ-1 are
  unverified; tests show progress only on the runs they make.
- **Refinement.** R-LIFE-1 is tested on sampled and recorded executions. It
  is not proved. A proof that the Go code refines the model would need the
  code's I/O and SQL in a proof assistant; see the roadmap.
- **Larger instances.** TLC covers the instances in `specs/lifecycle.qnt`
  (at most two windows, three attempts, two faults, one crash). The Veil
  model removes the bounds for its relational abstraction only, and nothing
  checks that this abstraction covers the Quint model.

### Residual risks

- A defect that needs a schedule point inside a call (for example inside one
  SQLite transaction, or between the two statements of one) is invisible to
  the simulation.
- A defect of the PostgreSQL catalog that the SQLite catalog does not share.
- A storage provider that violates A-STORE-1 (returns other bytes as a
  success for a fresh key): the read back and the checksums are the only
  defense, and they are tested with the directory store and Moto only.
- Power loss, a torn SQLite page, or a file system that acknowledges an fsync
  it did not perform.
- A wrong abstraction function or step mapping that hides a difference. The
  mutants bound this risk for the listed defects only.

## Roadmap

In order of expected value for the cost:

1. **Readers in the simulation.** Run `cold.Reader` queries as a process and
   check S-READ-1 and S-READ-5 against `coldread.qnt` traces: the race of
   garbage collection with a read is the next most costly failure.
2. **The PostgreSQL catalog in the same harness.** The wrappers take any
   `catalog.Repository`; the ledger observation needs the PostgreSQL table
   names. Run it in the `mvp` job, which has a database. Then add the lease
   as a process and replay TLC traces of the TLA+ model's lease steps.
3. **Compaction and backfill** as steps of the life-cycle model, with their
   mutants.
4. **S3 behavior**: per-request timeouts and retries; an in-memory S3 with multipart uploads behind the budget transport.
5. **Trace validation of real runs.** Record the same events from a test
   deployment: each catalog transaction already has a total order (the
   generation and the ledger's record times are written in it), and each
   object request can log its start and end. The validator must then accept
   any order of two overlapping requests instead of the recorded one, which
   needs the model's steps as predicates over a partial order. Event logging
   would be off by default and would log keys and states only, never sample
   data. Not started.
6. **Refinement proofs for local logic only.** Candidates are pure functions
   with a formal statement already at hand: `validateTime`, `RequiredEnd`
   and `RetentionBoundary` against `spec/lean`. Extracting Go to a proof
   assistant is worth it only if the function stays pure and small; the I/O
   and SQL code is not a candidate, and no code should be rewritten only to
   make it provable.
7. **Liveness.** State fairness in the life-cycle model and check L-ARCH-1
   and L-GC-1 with TLC on small instances.
