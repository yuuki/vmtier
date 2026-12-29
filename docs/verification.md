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
| [`spec/VmtierPublication.tla`](../spec/README.md) | TLA+, TLC | The PostgreSQL lease and fencing token, upload and read back, the publication transaction, the ledger, garbage collection, retirement, compaction, backfill, multipart uploads | The code: no execution of the code was compared with the model. Compaction, backfill, multipart uploads and the lease are now also in the life-cycle model, which the code runs against |
| [`spec/lean`](../spec/lean/VmtierTiming.lean) | Lean | The arithmetic of the timing contract (`validateTime`, `RequiredEnd`, `RetentionBoundary`), and that a decision tree puts each series into exactly one group and that a query leaves out only groups and packs without a series that has its known label values (`VmtierGroups.lean`) | Clocks and processes; how the source evaluates a selector; that every series that a query matches has the known values |
| [`specs/*.qnt`](../specs/README.md) | Quint, Apalache, TLC | Readers against retirement and garbage collection, the S3 budget, shared reads and the cache, query admission, windows built from groups of series, the workers of an archive pass | The write path (left to TLA+); the code, except through hand-written tests that replay one counterexample each |
| Go tests, fuzz targets | `go test` | Chosen executions: injected PUT faults, a crash at four hook points, ambiguous commits, decoders | Interleavings of the collector with an attempt, except one; crashes at arbitrary calls; lost replies of ledger calls |
| `scripts/e2e*.py` | real processes, stock VM, Moto | Whole-system behavior, restart during an export, PostgreSQL faults | Systematic exploration; needs the stock VM build |

This table describes the state before the path below. Compaction and
backfill joined the path later
([ADR 0025](adr/0025-compaction-and-backfill-in-the-lifecycle-model.md)),
multipart uploads after them
([ADR 0026](adr/0026-multipart-uploads-in-the-lifecycle-model.md)), and the
archiver lease last
([ADR 0027](adr/0027-archiver-lease-in-the-lifecycle-model.md));
they are still in the TLA+ model too.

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
| Trace validation against TLA+ (`make test-specular`, `make test-specular-traces`) | code to model | Each recorded run of the code is a behavior of `spec/VmtierPublication.tla`, as far as the projection observes it ([specular.md](specular.md)) | That unrecorded runs are; anything about what the projection does not show |
| Mutation testing (`make test-mutation`) | the checks themselves | Each listed defect makes a suite fail and name the expected property | That unlisted defects are detected |

"Verified" in this repository means rows 1, 2, 4 and 5: a tool checked a
formal statement exhaustively for an instance, up to a bound, or by proof. The
registry calls that status `checked`. The simulation of a model and every row
from the model-based test on are tests of sampled or chosen executions, and
are called "tested".

## The path for the object life cycle

The first complete path takes one property, **S-OBJ-1
PublishedObjectsDurable**: every object that a published window references
exists and holds the verified bytes. The properties S-OBJ-2, S-OBJ-3, S-GC-1,
S-COV-1 and S-COV-2 ride the same path, with compaction and backfill
S-COV-3 WindowsAppendOnly and S-COV-4 ReplacementsKeepSamples, and with
multipart uploads S-OBJ-5 MultipartUploadsAccounted and S-OBJ-6
CollectedUploadsLeaveNothing, and with the archiver lease of the PostgreSQL
catalog S-LEASE-1 MonotoneFencing and S-LEASE-2 TokensUnique.

1. **Model.** [`specs/lifecycle.qnt`](../specs/lifecycle.qnt) has one step
   for every call of the code on the catalog or the object store, each with
   an outcome (`ok`, `fail`, `lost`, `torn`, `partial`), and a crash of each
   process. TLC checks its invariants on finite instances, with variants that
   must fail and witnesses that must be reachable
   ([`specs/checks.json`](../specs/checks.json)).
2. **Model to code.** `scripts/spectrace.py generate` samples traces of the
   model. `TestLifecycleTraces` replays each against the real `Archiver`,
   `Collector`, `RetireWindows`, `Compactor` and `Backfiller`, on a real
   SQLite catalog and a real directory store. A trace of an instance with
   multipart uploads runs on an S3 endpoint in memory instead, which every
   process reaches through its own real S3 client (`objectstore.S3`). A
   trace of an instance with the archiver lease runs on a real PostgreSQL
   catalog.
3. **Code under faults.** `TestLifecycleSimulation` runs the same processes
   under schedules, faults and crashes that a seed chooses, and
   `TestLifecycleSimulationMultipart` does the same on the S3 endpoint and
   `TestLifecycleSimulationLease` on the PostgreSQL catalog.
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
| `torn` | A PUT stores damaged bytes and returns success. The damage is the first half of the bytes, or the same length with one byte changed |
| `partial` | A PUT stores damaged bytes in the same way and returns an error |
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

**The S3 endpoint.** For multipart uploads the store is
[`simtest.S3`](../internal/simtest/s3.go), an S3 endpoint in memory with
objects and multipart uploads. Every process has a real `objectstore.S3`
client, and every HTTP request of a client is one call: it stops before it
reaches the endpoint until the test grants it an outcome. `fail` sends
nothing, `lost` drops the answer of a request that the endpoint accepted, and
`torn` makes a PUT or a completion store damaged bytes. The client is
configured with one attempt for each request and with the smallest multipart
threshold that it accepts, 5 MiB. The fixture of these runs has 44 more
series with a label of 60,000 bytes each, so that the index of every pack has
about 6 MB and is uploaded in two parts; the payload stays one PUT.
`objectstore.NewS3` takes `http.DefaultTransport` as its transport, and the
test puts the endpoint in its place while it makes a client; no test of the
package runs in parallel.

**The PostgreSQL catalog and the lease.** For the archiver lease the catalog
is a real `catalog.Postgres` in a schema of its own, with the directory
store. Two archiver processes of the test make the calls `AcquireLease`,
`RenewLease` and `ReleaseLease` through a wrapper
([`simtest.Leases`](../internal/simtest/lease.go)), each with one owner name.
Every pass of an archiver, and a compaction pass under the lease of one, gets
the view of the catalog for the lease that its process holds
(`Postgres.Fenced`). The lease has a time to live of one hour on the
database's real clock; the step `leaseExpire` moves its expiry into the past
with one SQL statement of the test, which is the moment at which the clock
passes it. A process acquires and releases only when none of its passes is
in flight, and after a renewal that failed it starts no pass and releases
its lease, as the service's loop does. After every lease call the test reads
the row: it compares the change with S-LEASE-4, and a call that met no
injected fault with what the model's step gives (the error, the row, and the
time to live, which the model does not have). After every commit of a
publication or a compaction it reads the row for S-LEASE-3. These runs have
no collector and no Cold retention: the PostgreSQL ledger takes its record
times from the database's clock, which the test does not control. Without
`VMTIER_TEST_POSTGRES_DSN`, `TestLifecycleSimulationLease` and the lease
traces of `TestLifecycleTraces` are skipped, and the determinism check logs
that it leaves the lease out; the `make` targets of this path start a
temporary server when the variable is not set
([`scripts/with_postgres.py`](../scripts/with_postgres.py)), and fail when
they cannot.

One thing differs from the other calls of the S3 endpoint. The client gives the abort that
follows a failed request five seconds. A step of the test is 15 minutes of
virtual time after the previous one, so an abort that ended with its deadline
could never be granted. The endpoint lets an abort wait for its grant
whatever its context says: it stands for a request that was sent in time and
answered late, and the endpoint's state after it is the state after an abort
in time. A simulated timeout fails a waiting abort.

### The abstraction function

`lifecycleWorld.observe` (`internal/archive/lifecycle_world_test.go`) maps
the code's state to the model's:

| Model | Observed in the code |
| --- | --- |
| `generation`, `coverage`, `start` | `Repository.Status`: the generation; coverage end and start as window indexes |
| `windows`: `lo`, `hi`, `att` | `Repository.Select` over the whole range: the bounds of each window or compacted span as base window indexes, and the attempt of its pack, by its keys |
| `windows`: `fill` | The pack of each window, read and decoded as a reader does: the base windows whose late sample it holds |
| `late` | The late samples that the test wrote to the source (the test's own record) |
| `objects[k]` | The files of the store directory, or the objects of the S3 endpoint: `Good` when the bytes are the ones handed to the PUT (for a multipart upload, the bytes of its parts in the order of the requests), `Bad` otherwise, absent when there is no object |
| `mpu[k]` | The open multipart uploads of the S3 endpoint: the number of parts of the upload for the key; none when the endpoint has no upload for it |
| `uploads` | The keys whose row of `pending_objects` holds an upload ID |
| `lease` | The row of `archive_lease`, read by the test: the archiver whose owner name it has, its token, and whether its expiry is after the database's clock |
| `held[a]` | The token of the lease that the test's archiver process a got back from an acquisition and has not given up |
| `arch[a].mp`, `comp.mp`, `bf.mp` | The request of the multipart upload that the process waits to make: the record of the upload ID is `MCreated`, the first part `MRecorded`, the second `MPart1`, the completion `MParts`, the abort `MFailed` |
| `ledger[k]`, the order of `at` | The rows of `pending_objects`, read through a second read-only connection: state and the order of `created_ms` |
| `arch[a].pc` | The call that the archiver waits to make (`RecordPendingObjects` is `ALoaded`, and so on); idle when its pass returned |
| `gc.pc`, the next key, `deleted`, `failed` | The call that the collector waits to make and its arguments |
| `comp.pc`, `bf.pc`, the next source key | The call that the compactor or the backfiller waits to make; while it reads its sources, the key that the call names |
| `resume[a]` | The search position that the compactor of the process keeps between its passes (`Compactor.resume`), as a base window index: 0 when it has none, and also when the position excludes nothing (at or before the retained start, or behind the last bucket that the instance can complete) |
| key `2a-1`, `2a` | The index and payload keys of the a-th attempt. An archiver takes its attempt when it has read the catalog; a compactor or a backfiller when it has read its last source object. In both cases the code then draws the nonce of the keys, so the keys sort by attempt in the model and in the code |

Not everything is compared, and the model and the code need not agree on
what is internal:

- **Internal steps (stuttering).** The export from the source and its
  verification, the merge of a compaction and the merge of a backfill with
  its export run between two calls without a step of the model. They touch
  neither the catalog nor the store.
- **Unobservable state.** The collector's lists of deleted and failed keys
  are compared only when the code shows them, as the arguments of
  `ForgetDeletedObjects` and `DeferClaimedObjects`. The ghost variables
  `forgotten`, `strays`, `replacements` and `lost`, the history variables of
  the step properties, and the windows that a compactor or a backfiller
  selected are not compared.
- **Samples.** The model has one late sample for each base window. The tests
  compare which windows hold it, and check on the code's own state that
  every sample of a pack (its series, its timestamp and its value) is still
  in Cold after each step, and that a compacted span lies in one bucket of
  the compaction window.
- **Choices of the code.** The order in which the collector deletes claimed
  keys is the catalog's (`ORDER BY created_ms, object_key`). The model states
  that order, so the code's choice is checked, not assumed.
- **Record times on PostgreSQL.** The PostgreSQL ledger stamps every key at
  its own statement, so the order of the record times is not the model's
  (the two keys of one attempt can differ). The runs with the lease have no
  collector, and their order of record times is not compared.
- **Time.** The model has an order of record times and no clock. The test
  picks the collector's `MinAge` so that a claim takes exactly the records
  that the model's claim takes.

### Failure reports

A failed run prints, for example:

```
=== VERIFICATION FAILURE (deterministic simulation) ===
property:  S-OBJ-1 PublishedObjectsDurable
detail:    window [946659600000,946663200000): payload tenants/... (key 2) does not hold the published bytes
seed:      7 (windows=2 batch=4 archivers=1 faults=25% crashes=4% timeouts=0% store outage: 0 steps from step 12)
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
3. Keep the failure as a regression. How depends on where it came from:
   - **A simulation seed.** Add the seed to `lifecycleRegressionSeeds` in
     `internal/archive/lifecycle_dst_test.go`, with what it showed (to
     `lifecycleMultipartRegressionSeeds` for a run on the S3 endpoint, to
     `lifecycleLeaseRegressionSeeds` for a run with the lease). The seed
     then runs with every `go test`. Do not copy the saved trace of a
     simulation failure to `testdata`: it holds the steps that the defective
     code took, the corrected code may refuse one of them, and the replay
     then fails for good.
   - **A trace of the model** (a model-based test). The trace is an execution
     of the model, so the corrected code must follow it. Copy the trace file
     that the test replayed to `internal/archive/testdata/lifecycle/` under a
     name that says what it shows. If it came from `make test-mbt`, it is in
     `.cache/verify/mbt-traces/`.
   - **A situation that no kept trace reaches.** Add a witness for it to
     `specs/lifecycle.qnt` and `specs/checks.json`, and run
     `make lifecycle-witnesses`.

With `VMTIER_VERIFY_ARTIFACTS` set (the `make` targets set it to
`.cache/verify/failures`), a failed run writes its steps as a trace file,
the refused step included. Replaying that file with `VMTIER_MBT_TRACES` on
the same code shows the failure again; it is evidence for the report, not a
regression test.

## Commands

| Command | What it runs | Needs |
| --- | --- | --- |
| `go test ./internal/archive -run '^TestLifecycle'` | The kept traces, 40 fixed simulation seeds and the regression seeds, 2 seeds on the S3 endpoint (1 under the race detector), the determinism check, the crash tests. With `VMTIER_TEST_POSTGRES_DSN` also the 10 kept traces of the lease, 10 seeds with the lease and the determinism check with the lease; without it these are skipped | Go with cgo, after `make bootstrap` (as every Go test of this repository) |
| `make test-properties` | The references of the property registry | Python |
| `make test-mbt` | Fresh traces of eleven model instances (`MBT_SEED`, `MBT_TRACES`, `MBT_STEPS`; the four with compaction or backfill, the two with the lease and the two with multipart uploads are sampled with `sampleStep` and `MBT_REPLACE_STEPS`, the last two a third as often), replayed with the kept ones. Quint keeps every sampled trace in memory until its run ends, so its Node.js process gets a heap of `MBT_NODE_HEAP` MB (12,288): with `MBT_TRACES=1000`, `lifecycle_replace` needs about 5 GB and stopped at the default limit of about 4 GB in the weekly run of 2026-12-17. The replay has a timeout of `MBT_TIMEOUT` (60 minutes): at 1,000 traces per instance it took 19 minutes, more than the default of `go test` | Go, Node.js 20+, PostgreSQL |
| `make test-dst` | `DST_SEEDS` seeds from `DST_BASE`, `DST_STEPS` steps each, a twentieth as many seeds on the S3 endpoint and a quarter as many on PostgreSQL with the lease | Go, PostgreSQL |
| `make test-trace-validation` | The simulated runs of `TV_SEEDS` seeds, one run on the S3 endpoint for every twenty seeds and one with the lease for every four (at least one of each), checked against the model | Go, Node.js 20+, PostgreSQL |
| `make test-mutation` | Every mutant of `specs/mutants.json` | Go, PostgreSQL |
| `make test-quint QUINT_SPEC=lifecycle.qnt` | The model's checks | Node.js 20+, Java 17+ |
| `make test-veil` | The inductive invariant | elan |
| `make verify` | `test-properties`, `test-mbt`, `test-trace-validation`, `test-mutation` | all of the above but Java and elan |
| `make test-specular` | The derived TLA+ module, the kept traces checked against `spec/VmtierPublication.tla`, and kept traces with a defect written into them, which must be rejected ([specular.md](specular.md)) | Java 11+ |
| `make test-specular-traces` | The simulated runs of `SPECULAR_SEEDS` seeds, checked against `spec/VmtierPublication.tla` | Go, PostgreSQL, Java 11+ |
| `make test-specular-mutants` | The failing run of every mutant, checked against `spec/VmtierPublication.tla`; each must get the verdict of `spec/specular/mutants.json` | Go, PostgreSQL, Java 11+ |
| `make verify-deep` | The same with 1,000 traces per instance (333 for the two with multipart uploads), 5,000 seeds of 120 steps, 250 seeds on the S3 endpoint and 1,250 with the lease, and the runs of 20 seeds validated (46 runs: 40 on SQLite, 1 on the S3 endpoint, 5 with the lease) | the same |

"PostgreSQL" in the last column: a database in `VMTIER_TEST_POSTGRES_DSN`, or
a local PostgreSQL installation or docker, from which the target starts a
temporary server.

One seed: `VMTIER_DST_SEED=7 go test ./internal/archive -run 'TestLifecycleSimulation$'`
(`TestLifecycleSimulationMultipart$` for the run on the S3 endpoint,
`TestLifecycleSimulationLease$` with `VMTIER_TEST_POSTGRES_DSN` for the run
with the lease).
One trace file: `python3 scripts/spectrace.py validate path/to/trace.json`.
A trace that reaches a situation: `python3 scripts/spectrace.py generate --main lifecycle_impl --witness NeverStray --out DIR`
(add `--step sampleStep --steps 60` for a situation that needs a compaction or a backfill).
One mutant: `python3 scripts/mutate.py --only no-read-back`.

## Mutants

A check that exists is not a check that detects. Each mutant below is a
deliberate defect in the Go code. `scripts/mutate.py` applies it with a build
overlay, so the working tree is never changed. For each suite that the
manifest names for a mutant, the suite must fail with a report that names
exactly the property given there; a failure for another reason is not
accepted in its place. A mutant that does not compile, a panic or a timeout
is an error of the run, never a detection. The model has a variant for the
same defect where one exists (`specs/checks.json`), which a model invariant
must catch.

The model-based suite of this run replays only the kept traces, and the
simulation suite runs the 40 fixed seeds, each once without and once with
compaction and backfill. A third suite runs 12 fixed seeds (23 to 34) of the simulation
on the S3 endpoint; it is slow, so it runs only on the mutants that expect a
detection of it (the last table of this section).

| Mutant | Defect | Model variant | Model-based test | Simulation |
| --- | --- | --- | --- | --- |
| `no-read-back-payload` | uploadPack does not compare the payload that it reads back. | `lifecycle_no_read_back` | must name R-LIFE-1: does | must name S-OBJ-1: does |
| `no-read-back-index` | uploadPack does not compare the index that it reads back. | `lifecycle_no_read_back` | must name R-LIFE-1: does | must name S-OBJ-1: does |
| `read-back-length-only` | uploadPack compares only the lengths of the objects that it reads back. | `lifecycle_no_read_back` | must name R-LIFE-1: does | must name S-OBJ-1: does |
| `swallow-record-error` | uploadPack ignores a failure to record the keys in the ledger and uploads anyway. | `lifecycle_record_after_put` | must name R-LIFE-1: does | must name S-OBJ-3: does |
| `record-after-put` | uploadPack records the keys in the ledger after both PUTs instead of before the first. | `lifecycle_record_after_put` | must name R-LIFE-1: does | must name S-OBJ-3: does |
| `swallow-put-error` | uploadPack ignores the error of the payload PUT. The read back still stops the attempt, so no safety property fails; only the comparison with the model sees the extra calls. | none | must name R-LIFE-1: does | passes (nothing required) |
| `reuse-attempt-keys` | Every attempt of a window uses the same object keys instead of fresh ones. | none (`lifecycle_reused_keys` also removes the catalog's refusal of a known key, which this mutant keeps) | must name R-LIFE-1: does | fails, names L-ARCH-1 (nothing required) |
| `claim-without-mark` | A claim returns keys without moving them to deleting, so a claimed key can still be published. | `lifecycle_claim_without_mark` | must name R-LIFE-1: does | must name S-GC-1: does |
| `publish-claimed-keys` | Publication consumes a ledger record in any state, so it publishes keys that the collector has claimed. | `lifecycle_publish_claimed_keys` | must name R-LIFE-1: does | must name S-GC-1: does |
| `publish-keeps-records` | Publication leaves the ledger records of the keys that it publishes. | `lifecycle_publish_keeps_records` | must name S-OBJ-2: does | must name S-OBJ-2: does |
| `no-generation-check` | PublishWindow does not compare the expected generation and the coverage end. | `lifecycle_no_generation_check` | must name S-COV-1: does | fails, names S-COV-1 (nothing required) |
| `forget-undeleted` | The collector forgets every claimed key, also those whose deletion failed. | `lifecycle_forget_undeleted` | must name R-LIFE-1: does | must name S-OBJ-3: does |
| `swallow-delete-error` | The collector treats a failed deletion as done. | `lifecycle_forget_undeleted` | must name R-LIFE-1: does | must name S-OBJ-3: does |
| `retire-unrecorded` | A retirement removes the window without recording its keys as retired. | `lifecycle_retire_unrecorded` | must name S-OBJ-3: does | must name S-OBJ-3: does |
| `claim-skips-claimed` | A claim does not return the keys that an earlier pass claimed and did not forget, so the objects of a collector that crashed are never deleted. | none | must name R-LIFE-1: does | must name L-GC-1: does |
| `publish-always-fails` | PublishWindow refuses every publication. | none | must name R-LIFE-1: does | must name L-ARCH-1: does |
| `claim-skips-pending` | A claim never takes a pending key, so the objects of failed attempts are never deleted. | none | must name R-LIFE-1: does | must name L-GC-1: does |
| `retire-does-nothing` | A retirement reports success without retiring a window. | none | must name R-LIFE-1: does | must name R-LIFE-1: does |
| `compact-unrecorded` | A compaction or a backfill removes the superseded windows without recording their keys as retired. | `lifecycle_compact_unrecorded` | must name S-OBJ-3: does | must name S-OBJ-3: does |
| `replace-keeps-records` | A compaction or a backfill commits without requiring and consuming the pending records of its new keys. | `lifecycle_replace_keeps_records` | must name S-OBJ-2: does | must name S-OBJ-2: does |
| `replace-uncounted` | A compaction or a backfill commits without advancing the catalog generation. | `lifecycle_replace_uncounted` | must name S-COV-2: does | must name S-COV-2: does |
| `backfill-changes-bounds` | `BackfillWindow` accepts any single stored window that starts in its range: it compares neither the bounds nor the digest. | `lifecycle_backfill_changes_bounds` | must name S-COV-3: does | must name S-COV-3: does |
| `compact-ignores-digests` | `CompactWindows` compares only the bounds of the stored windows with its plan, not their digests. | `lifecycle_compact_stale_sources` | must name S-COV-4: does | passes (nothing required) |
| `compact-first-window-only` | The compactor merges only the first source window of a span; its own verification compares the new pack with what it loaded and passes. | none | must name R-LIFE-1: does | must name S-COV-4: does |
| `compact-merges-nothing` | A compaction pass selects its candidates and then merges none of them. | none | must name R-LIFE-1: does | must name L-REPL-1: does |
| `compact-forgets-position` | The compactor does not keep its search position after a candidate: every pass takes the first bucket again, so one that fails every time hides the later ones. | none | must name R-LIFE-1: does | passes (nothing required) |
| `compact-never-wraps` | A resumed compaction pass does not search the part of the stream before its position: a bucket whose compaction failed is never tried again. | none | must name R-LIFE-1: does | must name L-REPL-1: does |
| `compact-misaligned-buckets` | The compactor aligns its buckets on the retained start of the stream instead of the coverage origin. | none | passes (nothing required) | must name R-LIFE-1: does |
| `compact-changes-values` | The compactor changes the value of every sample that it merges; its own verification compares with what it changed. | none | must name S-COV-4: does | must name S-COV-4: does |
| `compact-swallows-commit-error` | The compactor ignores the error of `CompactWindows`. | none | must name R-LIFE-1: does | must name R-LIFE-1: does |
| `backfill-changes-stored-values` | A backfill changes the value of every stored sample and does not check that the stored samples are in the new packs. | `lifecycle_backfill_drops_stored` | must name S-COV-4: does | must name S-COV-4: does |
| `backfill-exports-first-base-window` | A backfill of a compacted span exports only its first base window. | none | must name R-LIFE-1: does | must name L-REPL-1: does |
| `replace-records-superseded-pending` | A replacement records the superseded keys as pending instead of retired. | none | must name S-OBJ-3: does | must name S-OBJ-3: does |

The mutants of multipart uploads. The simulation suite of the table above
runs on the directory store, which has no multipart upload: it passes on
each of these mutants, and nothing is required of it.

| Mutant | Defect | Model variant | Model-based test | Simulation on the S3 endpoint |
| --- | --- | --- | --- | --- |
| `multipart-parts-before-record` | `putMultipart` uploads the parts without the record of the upload ID in the ledger. | `lifecycle_multipart_unrecorded` | must name R-LIFE-1: does | must name S-OBJ-5: does |
| `record-upload-on-claimed-key` | `RecordMultipartUpload` accepts a key that the collector has claimed. The claim returned no upload ID for it, so the collector deletes and forgets the key without an abort. | `lifecycle_multipart_record_claimed` | must name R-LIFE-1: does | must name S-OBJ-5: does |
| `collector-skips-abort` | The collector deletes the object of a claimed key and forgets the key without the abort of its recorded upload. | `lifecycle_multipart_no_abort` | must name R-LIFE-1: does | must name S-OBJ-5: does |
| `collector-deletes-before-abort` | The collector deletes the object of a claimed key before it aborts the recorded upload. | `lifecycle_multipart_delete_first` | must name R-LIFE-1: does | must name S-OBJ-6: does |
| `collector-ignores-abort-error` | The collector treats a failed abort of a recorded upload as done. | none | must name R-LIFE-1: does | must name S-OBJ-5: does |
| `defer-clears-upload-id` | `DeferClaimedObjects` clears the upload ID of a key whose abort or deletion failed. | none | passes (nothing required) | must name S-OBJ-5: does |
| `multipart-no-abort-after-error` | `putMultipart` returns the error of a failed request without the abort of its upload. | none | must name R-LIFE-1: does | not run (nothing required) |
| `multipart-swallows-completion-error` | `putMultipart` ignores the error of the completion and reports the upload as stored. | none | must name R-LIFE-1: does | not run (nothing required) |
| `multipart-repeats-first-part` | `putMultipart` sends the first bytes of the object as every part. | none | must name R-LIFE-1: does | not run (nothing required); it fails and names L-ARCH-1 after 219 s, because every attempt of every run then fails |

The mutants of the archiver lease, in `internal/catalog/postgres*.go`. The
fourth suite runs 40 fixed seeds of the simulation on PostgreSQL, on the
mutants that expect a detection of it; the other two simulation suites do
not run that code.

| Mutant | Defect | Model variant | Model-based test | Simulation on PostgreSQL |
| --- | --- | --- | --- | --- |
| `publish-without-lease-check` | The fenced view's `PublishWindow` passes a lease that `validateLease` accepts without a check: a publication does not check the lease and its token. | `lifecycle_lease_no_fencing` | must name S-LEASE-3: does | must name S-LEASE-3: does |
| `compact-without-lease-check` | `compactWindowsTx` ignores the result of its three lease checks. | `lifecycle_lease_compact_no_fencing` | must name S-LEASE-3: does | must name S-LEASE-1: does |
| `lease-token-reused` | `AcquireLease` hands out the token of the expired lease again. | `lifecycle_lease_reused_token` | must name S-LEASE-2: does | must name S-LEASE-2: does |
| `lease-ignores-expiry` | The lease check of a commit ignores the expiry. | none | must name S-LEASE-3: does | must name S-LEASE-3: does |
| `lease-acquire-steals` | `AcquireLease` takes a live lease of another owner. | `lifecycle_lease_steals` | must name S-LEASE-4: does | must name S-LEASE-4: does |
| `lease-release-by-anyone` | `ReleaseLease` clears the row also after another process took the lease over. | none | must name S-LEASE-4: does | must name S-LEASE-4: does |
| `lease-renew-revives` | `RenewLease` extends a lease that has expired. | none | must name S-LEASE-4: does | must name S-LEASE-4: does |
| `lease-retry-extends` | `AcquireLease` extends the live lease of the same owner. | none (the model has no time to live) | must name R-LIFE-1: does | must name R-LIFE-1: does |
| `lease-renew-keeps-expiry` | `RenewLease` reports success and does not extend the expiry. | none | must name R-LIFE-1: does | must name R-LIFE-1: does |
| `lease-ttl-in-seconds` | `AcquireLease` takes the time to live in seconds. | none | must name R-LIFE-1: does | must name R-LIFE-1: does |

The mutants of the groups of series (`specs/groups.qnt`). A window of the simulations and
of the kept traces has one series and is never split, so nothing is required of
those suites. A fifth suite archives one window of five series from a source that
refuses to verify more than one series at a time, and divided windows with a wrong
value, a wrong count or a missing series, and windows whose groups are merged.

| Mutant | Defect | Model variant | Test of the groups |
| --- | --- | --- | --- |
| `publish-with-group-left` | `windowGroups.build` ends after the second group and reports a complete window. | `groups_partial` | must name S-GROUP-2: does |
| `split-loses-part` | A split puts only its first part in the place of the group. | `groups_lose_part` | must name S-GROUP-2: does |
| `split-keeps-packs` | The packs that a group uploaded before it was split are published with those of its parts. | `groups_keep_split_packs` | must name S-GROUP-2: does |
| `merge-verified-group` | A group that is left is merged with the group that was verified last. | `groups_merge_verified` | must name S-GROUP-2: does |
| `merge-other-node` | Two groups are merged although they are not the sides of one node. | none | must name S-GROUP-2: does |
| `join-unverified-pack` | A pack of a group is joined before the group is verified, so a split leaves it in the joined pack. | `groups_join_unverified` | must name S-GROUP-2: does |
| `join-keeps-part` | A pack that was joined is also published on its own. | `groups_join_keeps_part` | must name S-GROUP-2: does |
| `publish-without-waiting-pack` | The window is published although the upload of the last shared pack failed. | `groups_publish_waiting` | must name S-GROUP-2: does |
| `join-swallows-upload-error` | The archiver goes on although the upload of a full shared pack failed. | `groups_publish_waiting` | must name S-GROUP-2: does |
| `group-raw-check-skipped` | The raw comparison is left out for a group of a divided window. | none | must name S-GROUP-2: does |
| `group-counts-skipped` | The sample counts are not compared for a group of a divided window. | none | must name S-GROUP-2: does |

The mutants of the shards of a source. A sixth suite archives one window of a source with
four shards, opens the catalog with another tree and without the shards, and runs
queries that leave out some of the shards.

| Mutant | Defect | Model variant | Test of the shards |
| --- | --- | --- | --- |
| `shard-without-conditions` | The first group of a shard has every series of the source, not only those of the shard. | none | must name S-SHARD-1: does |
| `shard-tree-not-compared` | Neither the comparison of two contracts nor the fingerprint of a shard covers the tree. Each of them alone refuses another tree. | none | must name S-SHARD-1: does |
| `shard-of-first-alternative` | Only the first alternative of a query decides which shards it reads. | none | must name S-SHARD-2: does |
| `shard-of-first-value` | The first known value of a label decides on which side of a node all of them are. | none | must name S-SHARD-2: does |

The mutants of the workers of a pass (`specs/workers.qnt`). The simulations and the
kept traces have one worker, so nothing is required of those suites. Another suite runs
passes with several workers whose exports overlap.

| Mutant | Defect | Model variant | Test of the workers |
| --- | --- | --- | --- |
| `worker-publishes-without-reload` | A worker publishes its finished window with the generation of the pass after the reply of another publication was lost. | `workers_no_reload` | must name S-WORK-1: does |
| `workers-publish-together` | Workers publish at the same time, with the same generation. | `workers_concurrent_publish` | must name S-WORK-1: does |
| `worker-checks-time-before-its-turn` | The retention check runs before the export only, and not after a finished window has waited for its publication. | `workers_check_before_wait` | must name S-WORK-2: does |
| `worker-goes-on-without-lease` | The pass goes on with the other streams after a worker found the lease lost. | `workers_go_on_without_lease` | must name S-WORK-3: does |
| `pass-ends-before-its-workers` | RunPass returns when the first of its workers has ended. | `workers_no_drain` | must name S-WORK-4: does |
| `worker-hides-lease-loss` | A lease that is lost while a window is built counts as a failure of that stream only. | `workers_go_on_without_lease` | must name S-WORK-3: does |

The mutants of the metric names of packs. Another suite archives a source whose packs
have different names and runs queries that leave out some of them.

| Mutant | Defect | Model variant | Test of the names |
| --- | --- | --- | --- |
| `names-of-first-series` | The recorded range of a pack has only the name of its first series. | none | must name S-READ-6: does |
| `names-end-excluded` | A pack is left out for the largest name of its range. | none | must name S-READ-6: does |
| `names-of-known-alternatives` | An alternative that does not list its names is ignored. | none | must name S-READ-6: does |

The mutants of the reads ahead and of the request budget. Two suites run concurrent
queries with reads ahead and queries near the limit of the budget (`reads`), and compare
the estimate with the admissions of the budget (`budget`).

| Mutant | Defect | Model variant | Test |
| --- | --- | --- | --- |
| `reads-ahead-use-every-slot` | A read ahead starts while any shared read is free. | `sharedread_ahead_unbounded` | `reads` must name S-SHARE-3: does |
| `read-ahead-joins-canceled-read` | A read ahead joins a read that its last waiter canceled. | `sharedread_ahead_join_abandoned` | `reads` must name S-SHARE-1: does |
| `cached-index-counts-as-request` | The estimate counts the indexes that are cached too. | none | `reads` must name S-BUD-3: does |
| `estimate-one-interval-more` | The estimate waits one pacing interval before the first request too. | `s3budget_estimate_one_more` | `budget` must name S-BUD-3: does |
| `estimate-adds-up-held-gaps` | The estimate of the requests takes the gaps of all ranges from the room of one range. | none | `reads` must name S-BUD-3: does |

The mutants of the work ahead of a query. A suite compares queries that read the blocks of
their next packs ahead with queries that take one pack after another (`ahead`).

| Mutant | Defect | Model variant | Test |
| --- | --- | --- | --- |
| `work-ahead-is-not-given-up` | A query is refused for its limit while its work ahead uses it. | `readahead_no_yield` | `ahead` must name S-READ-7: does |
| `work-ahead-takes-gap-room` | A later pack is selected ahead without room for the gaps of a range. | `readahead_takes_gap_room` | `ahead` must name S-READ-7: does |
| `later-failure-ends-query` | A query reports the failure of a later pack at once. | `readahead_fail_at_once` | `ahead` must name S-READ-7: does |
| `later-block-failure-ends-query` | A query reports the failure of the blocks of a later pack at once. | `readahead_blocks_fail_at_once` | `ahead` must name S-READ-7: does |
| `work-ahead-omits-current-blocks` | A later pack is selected without counting the blocks of the pack that the query reads. | `readahead_omits_current` | `ahead` must name S-READ-7: does |
| `refusal-ahead-is-final` | A query is refused for a later pack that did not fit ahead of its turn. | none | `ahead` must name S-READ-7: does |
| `work-ahead-tightens-estimate` | The estimate of the requests counts the room that the work ahead of the query holds. | none | `reads` must name S-BUD-3: does |
| `one-query-takes-every-read-ahead` | A query starts reads ahead without regard to the other queries. | none | `reads` must name S-SHARE-3: does |

The mutants of the order of requests that wait for the S3 budget
([ADR 0042](adr/0042-order-of-waiting-s3-requests.md)).

| Mutant | Defect | Model variant | Test |
| --- | --- | --- | --- |
| `waiting-requests-in-order-of-arrival` | Waiting requests go in the order of arrival, whatever their queries have sent. | `s3budget_arrival_order` | `budget` and `reads` must name S-BUD-2: do |
| `oldest-request-passed-forever` | Requests of queries with fewer requests pass the oldest one without a limit. | `s3budget_unlimited_passes` | `budget` must name S-BUD-4: does |
| `query-passes-request-without-query` | Requests of queries pass one of the archiver that is the oldest. | `s3budget_queries_pass_others` | `budget` must name S-BUD-2: does |
| `joined-read-keeps-its-turn` | A read ahead of a long query keeps its place when a short query begins to wait for it. | `s3budget_ignore_joined` | `reads` must name S-BUD-2: does |
| `first-query-decides-turn` | Only the query that started a read decides its place in the queue. | `s3budget_ignore_joined` | `budget` and `reads` must name S-BUD-2: do |
| `shared-read-counts-for-one-query` | A request counts only for the query that started the read, and not for the others that wait for it. | `s3budget_charge_first` | `budget` and `reads` must name S-BUD-2: do |
| `oldest-request-without-timer` | The oldest request sets no timer after another one passed it. | `s3budget_no_timer_after_pass` | `budget` must name S-BUD-2: does |
| `canceled-request-gets-admission` | A request whose context has ended is chosen, and uses a part of the rate. | `s3budget_admit_canceled` | `budget` must name S-BUD-2: does |
| `passes-outlive-canceled-request` | The passes of a canceled oldest request count for the next one. | `s3budget_keep_passes` | `budget` must name S-BUD-2: does |
| `cancellation-loses-permit` | A request that is canceled just after its admission returns without its permit. | none | `budget` must name S-BUD-1: does |

All 99 mutants are detected through the property that the manifest names for each suite. The tables are the output of `make test-mutation` on the code of the commit that last changed this section.

How to read the table:

- The model-based test mostly names R-LIFE-1. It stops at the first step
  where the code leaves the model, which comes before the safety property
  breaks. The simulation has no model in the loop and names the safety or
  progress property.
- `swallow-put-error` and `reuse-attempt-keys` break no property that the
  simulation checks: the read back still stops the attempt. Only the
  comparison with the model sees them.
- `no-generation-check` passes the simulation: with one stream the replay
  check and the coverage check of `PublishWindow` refuse almost every stale
  publication, and the 40 seeds do not reach the rest. A kept trace does.
- `compact-ignores-digests` passes the simulation. It needs a backfill to
  commit between the selection and the commit of a compaction of the same
  windows. The 40 seeds do not reach that order; the kept trace of the
  witness `NeverStaleCompactionRefused` does. The opposite order, which
  `backfill-changes-bounds` needs, was not reached either before every seed
  had a run with compaction under faults; now the simulation detects that
  mutant, and the manifest requires it.
- The lease mutants first named R-LIFE-1 in the model-based test and, except
  two, were not required of the simulation on PostgreSQL. A review showed
  why that was too little: S-LEASE-1 and S-LEASE-2 see a lease defect only
  when a commit follows one with a newer token or a token has two owners.
  The tests now check S-LEASE-3 at every commit and S-LEASE-4 at every lease
  call, and compare each lease call with the model's step. These checks come
  before the comparison with the model's state, so the model-based test now
  names them, and the manifest's expectations for six lease mutants changed
  with them (commit "test: require the lease mutants on PostgreSQL"). No
  mutant that was detected is undetected now.
- `publish-without-lease-check` names S-LEASE-3, not S-LEASE-1, in the
  simulation: a commit after the lease expired comes before a commit after
  a successor's. `compact-without-lease-check` keeps the check of S-LEASE-1
  required: the simulation must name that property for it.
- `lease-retry-extends`, `lease-renew-keeps-expiry` and
  `lease-ttl-in-seconds` change only the expiry time. They were among the
  defects of a review that passed every suite; the tests now read the time
  to live after each lease call.
- Lease defects that still pass every suite: a lease check, a renewal or a
  release that compares the owner and not the token; one of the three lease
  checks of a transaction removed; a lease change that does not lock the
  catalog state. [Limits](#limits) says why.
- The model-based column of the multipart mutants says nothing about
  S-OBJ-5 in the Go tests: with the check of S-OBJ-5 removed from the test
  code, the replay still fails at R-LIFE-1. Only the suite on the S3
  endpoint needs that check (a reviewer removed it: two of three required
  detections then named L-GC-1 and one mutant passed).
- The seeds of the suite on the S3 endpoint were chosen after a review: in
  seeds 1 to 12 no abort of the collector failed while an upload held
  parts, and `collector-ignores-abort-error` and `defer-clears-upload-id`
  passed. Seeds 23 to 34 have three such aborts and a completion between
  the collector's two calls. `make test-dst` with its default runs seeds 1
  to 20 there, so it does not detect these two mutants; the kept trace of
  the witness `NeverCollectorAbortFailed` detects the first.
- `defer-clears-upload-id` passes the replay of the kept traces: the trace
  of `NeverAbortedOnSecondPass` does not go through a deferral that takes
  effect.
- `multipart-no-abort-after-error` and `multipart-swallows-completion-error`
  break no safety property: the collector aborts the upload that the client
  left, and the read back stops an attempt whose completion failed. Only the
  comparison with the model sees them. The S3 suite is not required of them
  and does not run on them.
- `compact-misaligned-buckets` passes the replay of the kept traces: it needs
  a retirement before a compaction on three or more windows, and no kept
  trace has that. The simulation detects it through the check that a span
  lies in one bucket.
- `compact-forgets-position` breaks no property of the simulation: its
  recovery has no fault, so the compactor merges the first bucket and then
  reaches the later ones without a position. The comparison with the model
  detects it. A bucket that fails every time is the subject of
  `internal/archive/compact_search_test.go`.
- `compact-unrecorded`, `replace-keeps-records` and `replace-uncounted`
  change the transaction that compaction and backfill share
  (`replaceWindows`). The suites do not say which of the two processes
  detected one. `backfill-changes-bounds` changes the check of
  `BackfillWindow` alone and `compact-ignores-digests` the check of
  `CompactWindows` alone; the PostgreSQL catalog uses the same two
  functions, and the suites with the lease run its `CompactWindows` but not
  its `BackfillWindow`.
- `backfill-changes-bounds` removes two guards at once: the comparison of
  the bounds and the comparison of the digest. The digest covers the bounds,
  so a mutant that removes only one of the two passes every suite: the
  comparison of the bounds is redundant, and with one backfiller the
  comparison of the digest alone is needed only when the bounds differ.
- For each of S-OBJ-1, S-OBJ-2, S-OBJ-3, S-GC-1, S-COV-1, S-COV-2, S-COV-3,
  S-COV-4, L-ARCH-1, L-GC-1 and L-REPL-1, removing every check of it from the
  Go tests makes a required detection fail. Parts of some checks have no
  mutant: that the retained start never moves back (S-COV-3), that a late
  sample is backfilled (the backfill half of L-REPL-1), and the simulation's
  check of S-COV-3, which no mutant fails.
- `no-generation-check` fails the simulation as it did before compaction and
  backfill were added: the first run of every seed is the run that the seed
  had then.
- The kept traces decide what the model-based suite detects, and they depend
  on the seeds of the sampling. When the traces were regenerated for
  compaction and backfill, `swallow-put-error` survived: no kept trace had a
  payload upload that ends with an error any more. This run found it. The
  situation is now a witness (`NeverPayloadPutError`), so a trace for it is
  always kept.

What this run does not show: defects outside the list. An adversarial review
of this work found defects that the first twelve mutants hid: a read back
that compares only lengths, a failed ledger record followed by the uploads, a
publication that always fails, and each half of the read back on its own. The
test code was corrected and these are now mutants. The same review found
defect classes that the path still cannot see; they are under
[Limits](#limits).

## The TLA+ model against the code

`spec/VmtierPublication.tla` was compared with no execution of the code: the
code runs against `specs/lifecycle.qnt`. Since
[ADR 0031](adr/0031-specular-and-tla-trace-validation.md) the runs that the
simulation records, and the kept traces, are also checked against the TLA+
model: `scripts/specular_trace.py` projects each observed state onto the
model's variables, and TLC searches for a behavior of the canonical `Next`
that passes through them
([`spec/specular`](../spec/specular/README.md)). The first runs exposed two gaps.
PR #130 added batch collection and separate replacement selection and
recording to the canonical model. The derived module retains witnesses
for both behaviors. [specular.md](specular.md)
has the commands, the results, the limits, and how a run of
[Specular](https://github.com/specular-org/Specular) with coding agents
starts from the same files.

## TLA+ configurations and their Quint counterparts

Compaction and backfill are stated in `spec/VmtierPublication.tla` and, since
[ADR 0025](adr/0025-compaction-and-backfill-in-the-lifecycle-model.md), in
`specs/lifecycle.qnt`; multipart uploads since
[ADR 0026](adr/0026-multipart-uploads-in-the-lifecycle-model.md). Nothing was
removed from the TLA+ model. This table says, for each of its
configurations, what the Quint model has in its place. The instances
`lifecycle_lease…` have two processes under the lease
([ADR 0027](adr/0027-archiver-lease-in-the-lifecycle-model.md)); all others
have one catalog owner and no lease. The code runs against the Quint
instances, which it does not against TLA+. "Yes" in the last column means
that the Quint check fails for the same defect; it does not mean the same
bounds.

| TLA+ configuration | Expected there | Quint counterpart | The same reason? |
| --- | --- | --- | --- |
| `VmtierPublication_CompactUnrecorded.cfg` | `StoredObjectsAccounted` violated | `lifecycle_compact_unrecorded`: `StoredObjectsAccounted` violated | Yes: a compaction that does not record the superseded source keys leaves their objects without a record |
| `VmtierPublication_BackfillUnrecorded.cfg` | `StoredObjectsAccounted` violated | `lifecycle_backfill_unrecorded`: `StoredObjectsAccounted` violated | Yes: the same for the one window that a backfill replaces |
| `VmtierPublication_BackfillSpanReached.cfg` | `NeverBackfillsCompactedSpan` violated (a witness) | `lifecycle_replace`: `NeverBackfillsCompactedSpan` reachable | Yes: the bounds reach a backfill of a compacted span |
| `VmtierPublication_CompactNoFencing.cfg` | `MonotoneFencing` violated | `lifecycle_lease_compact_no_fencing`: `MonotoneFencing` and `CommitsUnderLease` violated | In part. The TLA+ switch removes the lease check of publication and of compaction together, so its counterexample may be a stale publication. The Quint variant removes the check of compaction only: a process whose lease another one took over compacts after its successor published |
| `VmtierPublication_NoExpiry.cfg` | `PublicationAuthorized` violated | `CommitsUnderLease` | The TLA+ variant drops only the expiry check. The Quint no-fencing variant drops the entire lease check. |
| `VmtierPublication_NoDigest.cfg` | `ReplayMatchesDigest` violated | None | TLA+ allows an explicit retry after a lost reply. The Quint archiver reloads on its next pass. |
| `VmtierPublication_NoFencing.cfg` | `MonotoneFencing` violated | `lifecycle_lease_no_fencing`: `MonotoneFencing` and `CommitsUnderLease` violated | Yes: without the lease check, a process whose lease another one took over publishes after its successor. The Quint variant has two attempts and no fault; the TLA+ configuration three attempts |
| `VmtierPublication_NoFencingCatalog.cfg` | pass | `lifecycle_lease_no_fencing`: `CatalogConsistent` | In part: without the lease check the catalog stays consistent (objects, records, coverage, generation, append-only windows, immutable objects). The TLA+ configuration has two streams, three attempts and one lost reply; the Quint variant has one stream, two attempts and no fault |
| `VmtierPublication.cfg`, `VmtierPublication_TwoWindows.cfg` | pass | `lifecycle_lease`: `Safety` | In part: two processes under the lease, two windows of one stream, three attempts, one fault of any kind, no process that stops. The TLA+ configurations have a clock with a time to live, four attempts, two lost replies, an attempt abandoned at any point, two streams in the first, and Cold retention in the second; the Quint instance has an expiry step, one stream and no retention |
| `VmtierPublication_Compact.cfg` | pass | `lifecycle_compact` and `lifecycle_lease_compact`: `Safety` | In part: the first has compaction against publication, retirement and, in addition, the collector; the second has two archivers under the lease and compaction under the lease of one, without retirement, a fault or a lost reply. The Quint model has one compaction pass at a time for both processes; in TLA+ each process has its own, so a stale compaction against the successor's compaction is in TLA+ only |
| `VmtierPublication_CompactReplay.cfg` | pass | `lifecycle_compact`: `Safety`, with the witnesses `NeverLostCompaction` and `NeverCompactionRerunAfterLostReply` | In part: a lost reply of the commit. The TLA+ archiver may send the same compaction again; the code never does, so the Quint model has the next pass instead |
| `VmtierPublication_Backfill.cfg` | pass | `lifecycle_backfill`: `Safety` | In part: one catalog owner and one window. The TLA+ configuration has two windows and two archivers under the lease, and a backfill needs the lease there; a backfill under the lease, with a takeover, is in TLA+ only |
| `VmtierPublication_BackfillReplay.cfg` | pass | `lifecycle_backfill`: `Safety`, with the witness `NeverBackfillRerunAfterLostReply` | In part, as for `CompactReplay.cfg`; one window instead of two |
| `VmtierPublication_BackfillSpan.cfg` | pass | `lifecycle_replace` and `lifecycle_backfill_span`: `Safety` | In part: two publications, their compaction and a backfill of the span, without retirement. The TLA+ configuration also has a lost reply, an attempt abandoned at any point and a collector without a bound on its claims; the Quint instances have no fault and no crash, and one claim or none. A backfill of a span after an interrupted replacement or a lost reply is in no Quint instance |
| `VmtierPublication_MultipartUnrecorded.cfg` | `MultipartUploadsAccounted` violated | `lifecycle_multipart_unrecorded`: `MultipartUploadsAccounted` violated | Yes: parts uploaded without the record of the upload ID are parts that no ledger record names |
| `VmtierPublication_Multipart.cfg` | pass | `lifecycle_multipart`: `Safety` | In part: a multipart upload against the collector, crashes and Cold retention. The TLA+ configuration has two archivers under a lease and two windows, a collector without a bound on its claims and an attempt abandoned at any point; the Quint instance has one archiver and one window, two claims, one crash and two faults, and in addition failed and lost requests, a damaged completion and an abort that fails. In TLA+ an attempt uploads its one object either in parts or with one PUT; in Quint the index is always uploaded in parts and the payload never |
| `VmtierPublication_MultipartCompact.cfg` | pass | `lifecycle_multipart_compact`: `Safety` | In part: multipart uploads of the archiver and of the compactor, with one fault (a lost reply among them), one crash and one claim. The TLA+ configuration has three attempts under a lease and no collector |

The properties of the TLA+ model for these subjects:

| TLA+ property | In `specs/lifecycle.qnt` |
| --- | --- |
| `CoverageContiguous`, `PublishedKeysUnrecorded`, `StoredObjectsAccounted`, `ReferencedObjectsVerified` | `CoverageContiguous`, `PublishedKeysUnrecorded`, `StoredObjectsAccounted`, `PublishedObjectsDurable`, with spans |
| `GenerationCounts` (a lower bound with compaction) | `GenerationCounts` (an equality: publications plus replacements) |
| `WindowsAppendOnly` (a property of every step) | `WindowsAppendOnly` (an invariant over a history variable that every step sets; as strong for the model's steps, see the model's comment). It does not cover the generation and the fencing token of a window row, which the Quint window does not have |
| `ReferencedObjectsImmutable` (a property of every step) | `ReferencedObjectsImmutable` (S-OBJ-4; an invariant over a history variable that every step sets, as `WindowsAppendOnly`: no step changes the object of a key that was published before it). `PublishedObjectsDurable` already implies it for a key that stays published; the variant `lifecycle_retire_deletes_objects` breaks this property alone |
| `MultipartUploadsAccounted` | `MultipartUploadsAccounted`. The TLA+ model has one step for all parts of an upload, and no request has a failed outcome there (the record of the upload ID can be refused or lose its reply, and an abort is possible in every phase); the Quint model has one step for each of two parts, and each request can fail or lose its reply |
| `MonotoneFencing`, `TokensUnique` | `MonotoneFencing` (an invariant over history variables that every commit sets, as `WindowsAppendOnly`; it compares the tokens of commits in their order, where the TLA+ model also compares the tokens of the window rows) and `TokensUnique` |
| `PublicationAuthorized` | `CommitsUnderLease` (S-LEASE-3) records the lease at each commit. TLA+ also checks acknowledged publication replays. |
| `ReplayMatchesDigest` | No equivalent replay acknowledgment in the life-cycle model. |
| Not stated | `LeaseExclusive` (S-LEASE-4) checks changes to the lease row. |

`VmtierPublication_TwoCollectors.cfg` checks two independent collectors
with overlapping batches. The Quint and Veil life-cycle models both
forget a batch but have only one collector.

The six configurations about the ledger, the collector, retention and the
read back have their counterparts in the instances and variants of the first
path, all without the lease:

| TLA+ configuration | Expected there | Quint counterpart | The same reason? |
| --- | --- | --- | --- |
| `VmtierPublication_Collect.cfg`, `VmtierPublication_RetainCollect.cfg` | pass | `lifecycle_impl`, `lifecycle_two_archivers`, `lifecycle_batch_one`: `Safety` | In part: the collector, Cold retention and abandoned attempts with one catalog owner. The TLA+ configurations have two archivers under the lease (and check `MonotoneFencing` and `TokensUnique`) together with the collector; that combination is in TLA+ only |
| `VmtierPublication_NoPendingCheck.cfg` | violation | `lifecycle_publish_claimed_keys` | Yes |
| `VmtierPublication_RetireUnrecorded.cfg` | violation | `lifecycle_retire_unrecorded` | Yes |
| `VmtierPublication_NoReadBack.cfg` | violation | `lifecycle_no_read_back` | Yes |
| `VmtierPublication_ReusedKeys.cfg` | `ReferencedObjectsVerified` violated | `lifecycle_reused_keys`: `PublishedObjectsDurable` and `ReferencedObjectsImmutable` violated | Yes: with keys derived from the window, two archivers take the same window, one publishes it, and the upload of the other overwrites the published objects. The TLA+ configuration has no ledger, whose record refuses a known key; the Quint variant keeps the ledger and removes that refusal (`RECORD_REFUSES_KNOWN`), and has no collector. With the refusal, as in the code and in the Go mutant `reuse-attempt-keys`, the second attempt of a window fails at its record: that mutant is detected through R-LIFE-1 |

What only the TLA+ model has, from its configurations and the two models:

- The lease together with the collector, Cold retention, multipart uploads,
  a backfill, abandoned attempts or two lost replies.
- A clock with a time to live, and a renewal that extends the expiry. (The
  Go tests of this path compare the time to live after each lease call; the
  Quint model has an expiry step.)
- The service's leadership states (`StepDown`, and a process that drains
  after it was refused a commit). The Quint model has the drain after a
  failed renewal and the release after it.
- The clause of `MonotoneFencing` about the tokens of the window rows.
- Two streams.
- The same compaction or backfill sent twice, and a compaction pass for
  each process.
- A collector without a bound on its claims.

The TLA+ model stays for these
([ADR 0029](adr/0029-tla-model-stays.md)).

Variants of the Quint model for compaction, backfill, multipart uploads and
the lease that have no TLA+ configuration:
`lifecycle_lease_reused_token` (`TokensUnique`), `lifecycle_lease_steals`
(`LeaseExclusive`, a property that the TLA+ model does not state),
`lifecycle_multipart_record_claimed` and `lifecycle_multipart_no_abort`
(`MultipartUploadsAccounted`), `lifecycle_multipart_delete_first`
(`CollectedUploadsLeaveNothing`, a property that the TLA+ model does not
state),
`lifecycle_replace_keeps_records` (`PublishedKeysUnrecorded`),
`lifecycle_backfill_changes_bounds` (`WindowsAppendOnly`,
`CoverageContiguous`), `lifecycle_compact_stale_sources`
(`ReplacementsKeepSamples`) and `lifecycle_replace_uncounted`
(`GenerationCounts`).

## Simulation and real crashes

The simulation and the crash tests check different things and neither
replaces the other.

| | Simulation | Crash test with a real process |
| --- | --- | --- |
| A crash is | The process's memory discarded at a call, inside one test process | SIGKILL of a child process |
| Processes | The archiver, the collector and Cold retention; in the second run of every seed also the compactor, the backfiller and late writes to the source; for a twentieth as many seeds a run with all of them on the S3 endpoint, and for a quarter as many a run of two archivers and the compactor under the lease of a PostgreSQL catalog | The archiver and the collector |
| Crash points | Every call, chosen by the seed. The runs with the lease have no crash and no attempt deadline | Seven named points |
| Progress | Every run ends with a recovery without faults: every window must then be published, every complete bucket compacted and every late sample backfilled (the runs with those processes), and the ledger empty (not checked in the runs with the lease, which have no collector) | Recovery by new processes must publish every window and leave nothing but published objects |
| Shows | No schedule of calls, faults and crashes that it ran breaks a property | The files that a killed process left can be opened, hold the properties, and recovery completes |
| Does not show | That a real process death leaves the files as the simulation assumes | Other crash points; power loss |

`scripts/e2e_recovery.py` and `scripts/e2e_serve.py` stop the whole service
binary during an export and restart it; they need the stock VM build and run
in the `e2e` CI matrix.

### Persistent index differential tests

After `make build stock`, run these additional SQLite cases with empty work
directories. The S3 cases use the Moto version in `scripts/requirements-e2e.txt`.

```sh
python3 scripts/e2e_serve.py --disk-cache --backend local --workdir .cache/disk-local
python3 scripts/e2e_serve.py --disk-cache --backend s3 --replicas 2 --pack-max-blocks 4 --workdir .cache/disk-binary
python3 scripts/e2e_serve.py --disk-cache --backend s3 --replicas 2 --pack-max-blocks 4 --index-encoding json --workdir .cache/disk-json
```

The service report separates the first read after restart from the repeat.
With RAM disabled, both must hit disk, issue no full GET and read cold blocks
by range. The outage cases check a warm response, a selector answered by
indexes alone, an unavailable block and a missing index. The fixture moves
one file out of the disposable cache during the outage. It also tracks
superseded indexes across compaction and backfill. The Go test
`TestDiskIndexInFlightBackfill` replaces a selected window before the disk
probe. `TestPersistentIndexReader` checks refusal after catalog closure.

Count the three reported query phases separately from metadata measurements
and the two full Cold exports after backfill. These are comparisons across
configurations, including Hot queries. The stock recovery and normalization
suites use their own configurations. These runs do not measure SSD performance
or exercise natural retention expiry.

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
  runs nine seeds twice in one process, each without and with compaction and
  backfill, one of them on the S3 endpoint (not under the race detector) and,
  when a database is set, each with the lease, and compares the calls, the object
  keys, the uploaded bytes, the virtual times, the results and the states.
  It cannot show the same for every seed, and it does not compare the
  arguments of catalog calls beyond the keys.
- **What a set of runs must reach.** A run that commits no compaction, or
  meets no multipart upload, checks nothing about them. The simulation
  fails when 20 or more runs with compaction and backfill commit no
  replacement before their recovery, and when 20 or more runs on the S3
  endpoint have no completed upload, no abort by a client or no abort by the
  collector of an upload that held parts, and when 20 or more runs with the
  lease have no second token, no commit that the lease check refused, no
  commit, or no release of a live lease after a failed renewal. Fewer runs
  are not judged: the unit tests (2 runs on the S3 endpoint, 10 with the
  lease), the mutation suite on the S3 endpoint (12) and trace validation
  (1 of each) are below the threshold; `make test-dst` (20 on the S3
  endpoint, 100 with the lease) and the mutation suite on PostgreSQL (40) are
  at or above it.
- **A fixed seed alone is not what makes this deterministic.** The seed
  decides the schedule because the test, not the runtime, decides which
  process makes the next call and what it returns.

## CI

The cost of a check decides where it runs. The measured times are under
[Results](#results).

| When | Check | Job |
| --- | --- | --- |
| Every pull request | Unit tests with the race detector, including the kept traces, 40 simulation seeds, 1 seed on the S3 endpoint, the determinism check and the crash tests; the job has a PostgreSQL service, so also the kept traces of the lease, 10 seeds with the lease and the determinism check with the lease | `go-tests` |
| | Static analysis | `lint`; the `security` workflow |
| | Lean proofs of the timing contract and of the groups of series | `lean` |
| | Registry, 60 fresh traces per model instance with a fixed seed (20 for the two with multipart uploads), 8 validated runs. The runner starts a temporary PostgreSQL server from its installation or a container | `verify` |
| A pull request or push that changes their inputs | Model checking of the changed Quint models and of the TLA+ model | `quint`, `tla` |
| | The inductive invariant of the life cycle for any number of keys | `veil` |
| | All mutants. Each runner starts a temporary PostgreSQL server from its installation or a container | both `mutation` jobs |
| Weekly, and on demand | Every Quint model, the TLA+ model and the inductive invariant, whatever changed | `quint`, `tla`, `veil` |
| | 1,000 traces per instance and 5,000 simulation seeds of 120 steps, with seeds derived from the run number, 250 seeds on the S3 endpoint and 1,250 with the lease; the runs of 20 seeds validated (46 runs); all mutants | `verify` (`make verify-deep`) |
| Weekly | Longer fuzzing | `fuzz` |
| Before a release | The kept regression traces and crash tests; `make verify-traces` with 300 traces; no model check, mutant or large simulation | `verification` in `release.yml`, required by `publish` |
| | Recovery, S3 (Moto) and PostgreSQL suites with the packaged binary | `qualify` in `release.yml` |

A model check reads only its model, its runner and the pinned tools, so a
change to other files gives the same result again. On a pull request or a
push, the `changes` job runs `scripts/ci_changes.py` on the changed files and
selects the jobs that they can affect
([ADR 0032](adr/0032-ci-jobs-by-changed-inputs.md)):

| Job | Runs when one of these changes |
| --- | --- |
| `tla` | `spec/*.tla`, `spec/*.cfg`, `scripts/tlc.py` |
| `quint`, one model | that model's `specs/*.qnt`; for `lifecycle.qnt` also the kept traces in `internal/archive/testdata/lifecycle/` |
| `quint`, every model | `specs/checks.json`, `specs/package.json`, `specs/package-lock.json`, `scripts/quint.py`, `scripts/shard.py`, `scripts/spectrace.py`, a `.qnt` file that the matrix does not name |
| `veil` | `spec/veil/` |
| `mutation` | any file except documentation (`docs/`, `*.md`), `spec/`, `specs/*.qnt` and `specs/checks.json` |
| all of them | `.github/workflows/ci.yml`, `Makefile`, `scripts/ci_changes.py` |

Every job is selected on the weekly run, on a run on demand, for a new
branch, and when the changed files cannot be determined. A push of a tag
selects `mutation` but no model check
([ADR 0036](adr/0036-no-model-checks-on-release-tags.md)). A job that is
not selected is skipped. `Model and mutant checks` gives one result for
these jobs: it fails when the selection or a selected job did not pass. No
job checks that a change to the code comes with the change to the model that
`AGENTS.md` asks for; the model checks never did, because they do not read
the code. `verify` and the kept traces in `go-tests` compare the life-cycle
model with the code on every pull request. A failure that comes from
outside the repository (a download of a pinned tool, a runner image) now
shows on the weekly run or on the next change to a model.

On pull requests and pushes, `make verify-traces` runs the registry, model
traces and trace validation in parallel with two jobs running
`make test-mutation`. Each mutation job checks the unchanged code first, when the mutants are selected.
The two reports are in `verification-mutation-1` and `verification-mutation-2`.
The scheduled and manual runs keep the full mutation report in `verification`.

The Quint matrix splits `lifecycle.qnt` four ways and `coldread.qnt` three
ways. Shard I/N takes every Nth entry of the selected manifest starting
at entry I, counting from one. Each Quint check keeps all its backends.
For example, run `make test-quint QUINT_SPEC=lifecycle.qnt QUINT_SHARD=2/4`
or `make test-mutation MUTATION_SHARD=1/2`. Omit the shard to run all entries.
The local `make verify` target still runs both traces and mutations.

The model checks of `lifecycle.qnt` run on a copy of the file with the
modules of one instance each, and the 16 witnesses of compaction and backfill
are checked by their kept traces instead of a search
([ADR 0025](adr/0025-compaction-and-backfill-in-the-lifecycle-model.md)):
with every instance in one file and every witness on TLC the job passed its
limit of 45 minutes. With multipart uploads the job had 78 checks: one of its two runs for a
commit took 32 minutes and the other was stopped at 45. With the lease it has 97. A check of a few
hundred states takes 17 seconds, most of it the start of Quint and of the
Java machine, so `scripts/quint.py` now runs two checks at the same time
(`QUINT_JOBS`); the checks and their results are the same. The `verification` job of `release.yml` has a limit of 60
minutes for the kept traces, the crash tests and
`make verify-traces MBT_TRACES=300`. It runs no model check
([ADR 0036](adr/0036-no-model-checks-on-release-tags.md)), no mutant and no
large simulation
([ADR 0037](adr/0037-shorter-release-verification.md)).

The lease adds to each of these. On the pull request that added it, with 92
model checks and 47 mutants, the jobs took: `quint (lifecycle.qnt)` 28 and
31 minutes (limit 45), `verify` 16 minutes (limit 30; it found a PostgreSQL
installation or docker on the runner), and `mvp` 26 and 29 minutes (limit
35; it now also runs the lease traces, 10 seeds with the lease and the
determinism check with the lease). The times with the 97 checks and 50
mutants of the review are in the pull request, not here. The release job
gains 500 runs with the lease, 600 traces of the two lease instances and
the lease mutants, and `verify-deep` 1,250 runs with the lease and 2,000
lease traces; neither has run with them, and the release job was already
estimated above its limit.

A failed `verify` job uploads `.cache/verify/failures/` (the steps of each
failed run) and `.cache/verify/dst-traces/` (the recorded runs that the model
was asked about) as an artifact. The fresh model
traces of a failed model-based test are not uploaded: its report gives the
seed and the counts to generate them again with `make test-mbt`.

The release suites use Moto, an S3 emulator, behind a proxy that rejects the
requests a strict provider rejects. No CI job talks to a real object storage
provider.

### Making the checks an outside condition

The checks only bind a change when the change cannot switch them off. These
are repository settings, which this page can only recommend:

- Protect `main`: require a pull request, and require the status checks
  `lint`, `fuzz`, `lean`, `verify`, `Model and mutant checks`,
  `Go and E2E checks` and `release-check` to pass on the merge commit.
  `Model and mutant checks` stands for `tla`, `quint`, `veil` and
  `mutation`: do not require those by name, because a job that is not
  selected reports no result under the name of its matrix entry.
- Require review by a code owner for `.github/workflows/`, `Makefile`,
  `specs/`, `spec/`, `scripts/ci_changes.py`, `scripts/quint.py`, `scripts/tlc.py`,
  `scripts/spectrace.py`, `scripts/mutate.py`, `scripts/properties.py`,
  `internal/simtest/` and `internal/archive/lifecycle_*_test.go`
  (a `CODEOWNERS` file). A change that weakens a check then needs a person
  who is not its author.
- Do not let the account that an agent uses bypass branch protection or
  approve its own pull requests.
- Keep verification conditions in their own commits (`AGENTS.md`), so that a
  reviewer sees a changed invariant, expectation, bound, seed set or mutant
  on its own.

Two checks resist some quiet weakening. A removed check of a property that a
mutant requires (see [Mutants](#mutants)) fails `make test-mutation`; a check
that no mutant requires can be removed without that. A property, test or
mutant that is renamed or removed without its registry entry fails `make
test-properties`.

## Results

All measurements are from one four-core machine, and times are wall-clock.
The first part is the measurement of the change that added compaction and
backfill; it was not repeated as a whole afterwards.
[Multipart uploads](#multipart-uploads) below is the measurement of the
change that added them, and says what changed in the numbers of this part.

### Compaction and backfill

| Check | Result | Time |
| --- | --- | --- |
| `make test-quint QUINT_SPEC=lifecycle.qnt` | 61 of 61 checks as expected. `Safety`, no violation (TLC, exhaustive for each instance): `lifecycle_impl` 8,832,868 distinct states; `lifecycle_two_archivers` 444,935; `lifecycle_batch_one` 91,310; `lifecycle_compact` 561,761; `lifecycle_compact_two_faults` 2,192,799; `lifecycle_compact_three` 899,151; `lifecycle_backfill` 1,651,571; `lifecycle_backfill_span` 28,088; `lifecycle_replace` 1,242,133. 32 witnesses reached; 18 violation checks each caught by their property; 2 variants pass as expected | 33 min for the whole run on this machine, 10 min of it for `lifecycle_impl` `Safety`; 24 min in the `quint (lifecycle.qnt)` CI job, whose limit is 45 |
| `make test-veil` | Not run for this change: `spec/veil` is unchanged and does not have the new steps. The result of the run before it: 300 of 300 conditions proved; 300 theorems checked by the Lean kernel; both broken variants rejected | 4 to 7.5 min in three runs (first build of Veil: about 8 min more) |
| `go test ./internal/archive -run '^TestLifecycle'` | 32 kept traces, 40 simulation seeds each without and with compaction and backfill and with its recovery, determinism for 9 seeds in both forms, 7 crash points: pass | 29 s |
| `go test -race ./internal/archive ./internal/catalog ./internal/simtest` | pass | 164 s for `internal/archive` |
| `make test-mbt` (60 traces per instance, seed `0x5eed`) | 360 fresh traces of six instances (355 distinct step sequences) and the kept ones replayed: no difference from the model. Of the 180 traces of the three instances with compaction and backfill, 17 commit a compaction (5 of the 60 of `lifecycle_compact`, 12 of `lifecycle_replace`), 81 commit a backfill, 6 commit both and 12 lose the reply of a commit | 81 s |
| `make test-dst` (400 seeds of 60 steps, each in both forms) | no property violated; every run recovers | 196 s |
| `make test-dst DST_SEEDS=2000 DST_STEPS=120` (4,000 runs) | no property violated; every run recovers | 1,257 s |
| `make test-trace-validation` (3 seeds, 6 runs) | every run, its recovery included, is an execution of the model and keeps the model's invariants | 129 s |
| `scripts/spectrace.py validate` of both runs of seeds 1 to 12 | 24 of 24 runs are executions of the model | 378 s |
| `make test-mutation` | 31 of 31 mutants detected through the named property | 568 s, two mutants at a time; the whole `verify` CI job, with this and the three rows above it at their defaults, took 12 to 24 min in four runs before the mutants ran two at a time (limit 30) |
| `make test-properties` | 32 properties, 13 assumptions: every reference exists | under 1 s |

Several of these ran while other checks used the machine, so the times are
upper bounds for it. `make test-mbt MBT_TRACES=1000` and `make verify-deep`
were not run for this change.

In the 40 fixed simulation seeds (80 runs): 9,928 steps; 785 calls failed,
lost their reply or stored a damaged upload; 66 calls timed out; 158
processes crashed. After the recovery of each run, all 197 windows were
published. The 40 runs with compaction and backfill committed 87
replacements, 10 of them before the recovery, that is, while faults and
crashes were possible. In those runs the compactor and the backfiller made
1,238 calls after their reads of the catalog; 48 of these were failed or
lost, 17 passes crashed, and one commit lost its reply. Most replacements
still commit in the recovery.

Checks of the checks, done by hand:

- Tampered copies of a recorded trace (a changed state, a removed step, a
  changed outcome, two swapped steps) were each rejected by `spectrace.py
  validate` at the right step. A trace without steps or without observed
  states is refused. After the validation was changed to one definition for
  each step, four tampered copies of a run with a compaction (the state after
  the commit changed, a step of the upload removed, an outcome changed, the
  final state changed) were each rejected at the right step, with the right
  one of the two reasons.
- The model of the commit before compaction and backfill, checked again with
  the same tools, gives 8,832,868, 444,935 and 91,310 states for the three
  instances that existed: the same numbers as the model after it. The numbers
  444,451 and 91,274 that this section gave before were older than that
  model.
- Each crash test asserts what the killed process left (objects, ledger
  records, generation), which shows that the process stopped where the test
  names it.
- Three reviewers without the author's context attacked the test code, the
  model and scripts, and these documents. Their confirmed findings are fixed
  or listed under [Limits](#limits).

No defect was found in the code, also not by the checks of compaction and
backfill. Three reviewers without the author's context then attacked the
test code, the model and scripts, and these documents. One applied 34
defects to the code: 23 passed the suites as they were, because the
simulation committed every compaction in its recovery, compared timestamps
only, and never looked at the bucket of a span or at the record of a
superseded key. After the corrections, 12 of the 14 that are in scope fail a
suite, and six of them are mutants now. The reviewers also found that the
model's invariant about samples said nothing about a backfill in any
instance, that two witnesses could be reached by another situation than the
one they name, a wrong count in this section, and that the `quint` CI job
passed its time limit; each is corrected or listed under [Limits](#limits).
The validation of recorded runs then rejected a run of the code (a late
write under a stale attempt of a second archiver, see the model's
`lateWrite`): the code was right and the model too generous.

The checks of compaction and backfill had found defects in the test code and the kept traces before:
an expectation of one retired window where the retirement of a span returns
its base windows; a validation whose time grew faster than the length of a
run; and a mutant that the regenerated kept traces no longer detected (see
[Mutants](#mutants)). The checks and the review of the first path found defects in
this work itself: a wrong expectation about a model variant, found by TLC
([ADR 0024](adr/0024-lifecycle-verification-path.md)); kept traces that
missed three mutants; test code that hid a leak after a failed ledger record;
damage that a length check could not tell from the object; no check of
progress; and two witnesses that did not show what their names say.

`make verify-deep` was not run as a whole; its parts above were, with fewer
simulation seeds (2,000 instead of 5,000) and without the 1,000 traces for
each instance.

### Multipart uploads

These are the measurements of the change that added multipart
uploads ([ADR 0026](adr/0026-multipart-uploads-in-the-lifecycle-model.md)),
on the same machine. The checks of the table above were run again and gave
the same results where the row below does not say otherwise.

| Check | Result | Time |
| --- | --- | --- |
| `make test-quint QUINT_SPEC=lifecycle.qnt` | 78 of 78 checks as expected. The nine instances above have the same numbers of states as before. `Safety`, no violation (TLC, exhaustive): `lifecycle_multipart` 842,309 distinct states; `lifecycle_multipart_compact` 470,069. 43 witnesses reached (the 11 new ones by their kept traces); 22 violation checks each caught by their property: `MultipartUploadsAccounted` for 3 new ones and `CollectedUploadsLeaveNothing` for 1 | 33 min one check at a time, 24 min with two at a time (`QUINT_JOBS`, the default now) |
| `go test ./internal/archive -run '^TestLifecycle'` | 43 kept traces, 40 simulation seeds in both forms, 2 seeds on the S3 endpoint, determinism for 9 seeds in both forms and for one on the S3 endpoint, 7 crash points: pass | 37 s |
| `go test -race ./internal/archive ./internal/simtest` | pass, with 1 seed on the S3 endpoint | 206 s for `internal/archive` (the limit of `go test` for one package is 10 min); 201 s after the corrections of the review |
| `make test-mbt` (seed `0x5eed`) | 400 fresh traces of eight instances and the kept ones replayed: no difference from the model. Of the 40 traces of the two instances with multipart uploads (40 distinct step sequences, 1,451 steps), 23 publish a window whose index was uploaded in parts, 12 have an abort by the client, 3 an abort by the collector, 9 a request of an upload that fails, and 1 commits a compaction | 46 s for the replay |
| `make test-dst` (400 seeds of 60 steps in both forms, and 20 seeds on the S3 endpoint) | no property violated; every run recovers | 253 s |
| `TestLifecycleSimulationMultipart` with `VMTIER_DST_SEEDS=2000` (100 runs) | no property violated; every run recovers. Before the recoveries: 294 uploads completed, 224 aborted by their client, 132 aborted by the collector (76 of them held parts), 178 requests or records refused because the collector had the key or had aborted the upload, and 12 compactions or backfills committed | 372 s |
| `make test-trace-validation` (3 seeds: 6 runs and 1 run on the S3 endpoint) | every run, its recovery included, is an execution of the model and keeps the model's invariants; the run on the S3 endpoint has 261 steps | within the 1,004 s of `make verify` below |
| `scripts/spectrace.py validate` of the runs of seeds 3 to 8 on the S3 endpoint | 6 of 6 runs are executions of the model (153 to 230 steps; they were recorded when a run had half its present steps) | 5 min |
| `make test-mutation` | 40 of 40 mutants detected through the named property, in every suite that the manifest requires (37 before the corrections of the review) | the suites took 1,282 s in sum before the corrections; two mutants run at a time, and the wall-clock time is within the 1,004 s of `make verify` below |
| `make verify` | the four parts pass | 1,004 s; 968 s after the corrections of the review |
| `make test-properties` | 33 properties, 14 assumptions: every reference exists | under 1 s |

The simulation rows were measured before the corrections of the review,
which changed the test code and not the schedules; `make verify` and the
race tests were run again after them. `make test-veil`, `make verify-deep` and `make test-dst DST_SEEDS=2000
DST_STEPS=120` were not run for the change that added multipart uploads.

Three reviewers without the author's context then attacked the test code,
the model and scripts, and the documents of this change. One applied 23
defects to the code of the multipart path; 10 passed a suite that should
have failed. What was corrected:

- A collector that deletes before it aborts passed the simulation, because
  the test counted the object that a completion then stores as a late
  orphan. S-OBJ-6 CollectedUploadsLeaveNothing is new, in the model (with a
  variant) and in the tests, with a mutant.
- No kept trace and none of the 12 seeds of the mutation suite had a failed
  abort of the collector. Two witnesses, two mutants and other seeds for the
  suite.
- The simulated clients had no key prefix, so an abort that drops the prefix
  passed; they have one now. An abort made with a context that had already
  ended passed; the endpoint now sends no such abort, and the simulated
  timeout requires the abort.
- The registry accepted S-OBJ-5 as model-checked through instances without
  multipart uploads, and as simulated through the simulation without them;
  `scripts/spectrace.py validate` accepted an `mpu` field that was not
  numbers. Each is closed, with a test.
- Four witnesses were weaker than their comments, and several statements of
  this page were stale.

Still passing, and not corrected: a skipped read back of a multipart index
(the 12 seeds have one damaged completion and it is not published; the
replay of the kept traces detects the mutant), the `upload_id IS NULL` guard
of `RecordMultipartUpload` (one upload for each key here), and defects that
need a retry of the client.

No defect was found in the code by the checks of multipart uploads. The first runs on the S3 endpoint failed
for a defect of the test code: the simulated timeout did not expect that the
abort of a multipart upload outlives the deadline of its attempt. The race
detector then showed that the tests of the package took more than ten
minutes, the limit of `go test`, so the unit tests run one seed on the S3
endpoint under the race detector and two without it.

The weekly model-based test of 2026-12 found a defect of the model (seed 357,
trace 16 of `lifecycle_multipart`). The model let the collector's abort of an
upload that was gone end as `lost`, against its own definition of `lost` (a
call that took effect). The code, which takes NoSuchUpload as success
(ADR 0018), deleted the object. The model now requires the effect for a lost
abort, as for every other lost reply, and the witness
`NeverCollectorAbortFoundNoUpload` keeps the situation
([ADR 0026](adr/0026-multipart-uploads-in-the-lifecycle-model.md),
amendment).

### The archiver lease

The measurements of the change that added the archiver lease
([ADR 0027](adr/0027-archiver-lease-in-the-lifecycle-model.md)), on the same
machine, with PostgreSQL 16 on the loopback interface.

| Check | Result | Time |
| --- | --- | --- |
| `make test-quint QUINT_SPEC=lifecycle.qnt` | 97 of 97 checks as expected. The eleven instances above have the same numbers of states as before. `Safety`, no violation (TLC, exhaustive): `lifecycle_lease` 515,101 distinct states; `lifecycle_lease_compact` 98,795. `CatalogConsistent` holds on `lifecycle_lease_no_fencing` (10,399 states). 53 witnesses reached (9 of the 10 for the lease by their kept traces, `NeverFencedAfterSuccessor` by TLC); 28 violation checks each caught by their property: for the lease, `MonotoneFencing` 2, `CommitsUnderLease` 2, `LeaseExclusive` 1 and `TokensUnique` 1 | 23 min, two checks at a time |
| `go test -race ./internal/archive ./internal/simtest ./internal/catalog` with a database | pass, with 52 kept traces (9 of them with the lease) and 10 seeds with the lease | 3 min 56 s for the three packages |
| `make verify`, without `VMTIER_TEST_POSTGRES_DSN` | the four parts pass; the targets started their own PostgreSQL servers. 520 fresh traces of ten instances and the 52 kept ones: no difference from the model. 8 recorded runs are executions of the model: 6 on SQLite, 1 on the S3 endpoint (261 steps) and 1 with the lease (153 steps). 50 of 50 mutants detected through the named property, in every suite that the manifest requires | 18 min |
| `TestLifecycleSimulationLease` with `VMTIER_DST_SEEDS=800` (200 runs) | no property violated; every run recovers. Before the recoveries: 1,876 tokens above the first handed out, 869 publications or compactions refused for the lease alone, 292 committed, 2,868 acquisitions refused because another process held the lease, 67 releases of a live lease after a failed renewal | 227 s |
| `scripts/spectrace.py validate` of the runs of seeds 1 to 12 with the lease | 12 of 12 runs are executions of the model | under 10 min |
| `make test-properties` | 35 properties, 14 assumptions: every reference exists | under 1 s |

`make test-dst`, `make test-veil` and `make verify-deep` were not run for
this change. The numbers above are of the model and the tests after the
review below; the first version of the lease stage had 477,325 and 83,243
states and 92 checks.

No defect was found in the code by the checks of the lease. These things
were found on the way:

- The model rejected the third recorded run. A process had lost its lease
  with a compaction in flight, acquired a new one, and released that one
  while the compaction still ran. The service never does that: its loop
  waits for the archive work to end before it acquires again. The model and
  the tests now require a drained process for an acquisition and a release.
- The first replay of a kept trace on PostgreSQL differed from the model in
  the order of the record times: PostgreSQL stamps the two keys of one
  attempt at their own statements. We judge it no defect (see
  [ADR 0027](adr/0027-archiver-lease-in-the-lifecycle-model.md)); the runs
  with the lease do not compare that order.
- A review by three agents, each without the context of the change:
  - The model forbade a call that the service always makes. After a failed
    renewal the service keeps its lease, drains and releases it; the model
    dropped the token at the failed renewal. The model was wrong and was
    corrected.
  - `MonotoneFencing` and `TokensUnique` caught one of nine changes to the
    lease in the model, and 17 of 26 defects in the lease code passed both
    Go suites. The model and the tests now also check S-LEASE-3 and
    S-LEASE-4, the tests compare every lease call with the model's step and
    read the time to live, and the manifest requires the lease mutants of
    the simulation on PostgreSQL. What still passes is under
    [Limits](#limits).
  - The kept trace of `NeverPublishedUnderTwoTokens` had no commit under the
    first token; the witness now requires one.
  - The lease traces reported a pass without a database (a skip inside the
    bubble of `synctest`); they now report a skip.
  - `scripts/properties.py` accepted S-LEASE-1 with an instance that has no
    lease; it now requires one with the lease.
  - The temporary PostgreSQL server had trust authentication on the loopback
    interface, and a terminated run left it behind. It now listens on a
    Unix socket in a private directory only.
  - Two checks of `make test-quint` that start at the same time could both
    fail to create Apalache's output directory (a failed CI job showed it);
    the script creates it first.

### Object immutability and fresh keys

The measurements of the change that stated S-OBJ-4 in the life-cycle model
and added the variant with reused keys
([ADR 0029](adr/0029-tla-model-stays.md)), on the same machine.

| Check | Result | Time |
| --- | --- | --- |
| `make test-quint QUINT_SPEC=lifecycle.qnt` | 101 of 101 checks as expected. `Safety` now includes `ReferencedObjectsImmutable`; the thirteen instances that pass it have the same numbers of states as before. `lifecycle_reused_keys` violates `PublishedObjectsDurable` and `ReferencedObjectsImmutable` (TLC, about 500 states each). `lifecycle_retire_deletes_objects` violates `ReferencedObjectsImmutable`, and `PublishedObjectsDurable` holds on it (441,072 states, exhaustive) | 28 min, two checks at a time, with other work on the machine |
| `make verify`, without `VMTIER_TEST_POSTGRES_DSN` | the four parts pass, with 50 of 50 mutants detected, on the model before the correction after the review. On the corrected model `make test-mbt` and `make test-trace-validation` were run again: 520 fresh traces and the 52 kept ones show no difference, and 8 recorded runs are executions of the model. The mutants change Go code, which this change does not touch | 25 min; 6 min for the two parts run again |

No Go test changed. The Go tests have no check of S-OBJ-4 of their own; the
registry says why.

A review by an agent without the context of the change found that the first
version of the variant failed for another reason than the TLA+
configuration: its counterexample recorded a published key again, which
`RecordPendingObjects` refuses ("object key is already recorded") and the
model's record step did not. The model lacked that refusal; the code and the
TLA+ model have it. The model now has it (`RECORD_REFUSES_KNOWN`; with fresh
keys it never happens, so no instance changes), and the variant removes it
on purpose, as the TLA+ configuration removes the ledger. The same review
found that no check showed a defect that only `ReferencedObjectsImmutable`
sees; `lifecycle_retire_deletes_objects` is that check.

### The search position of the compactor

The measurements of the change that added the search position to the
life-cycle model and to the tests (issue #149), on a machine with four cores.

| Check | Result | Time |
| --- | --- | --- |
| `make test-quint QUINT_SPEC=lifecycle.qnt` | 109 of 109 checks as expected, and `NeverExpiredLeaseRefused`, which came later, in a run of the 21 checks of the lease instances. `lifecycle_compact_resume` has 7,080,408 distinct states (TLC, exhaustive), and `Safety` holds. `lifecycle_compact` has 564,046 (561,761 before) and `lifecycle_compact_two_faults` 2,207,360 (2,192,799 before) | 51 min, two checks at a time; 4 min |
| `make verify`, without `VMTIER_TEST_POSTGRES_DSN` | the four parts pass: 580 fresh traces of eleven instances and the 58 kept ones show no difference, 8 recorded runs are executions of the model, and 52 of 52 mutants are detected | 23 min |
| `make test-dst` (400 seeds, 20 on the S3 endpoint, 100 with the lease) | pass | 4 min 29 s |
| `make test-specular`, `make test-specular-traces`, `make test-specular-mutants` | pass; the canonical TLA+ model accepts the kept traces and the recorded runs, and all 52 mutants get their recorded verdict | 4 min, 2 min, 22 min |

The two instances grew because a failed `compSelect` now has a second
outcome, `slow`, and the model's state holds the last call. Without that
outcome both have exactly the earlier number of states: a stream with one
bucket has no position that makes a difference.

No defect was found in the code. The regenerated kept traces first missed
two lease mutants, `lease-ignores-expiry` and `lease-retry-extends`. The
witness `NeverExpiredLeaseRefused` and the seed of `NeverReleased` in
`specs/checks.json` bring the two situations back.

What did not change, and why:

- `spec/VmtierPublication.tla`: `StartCompact` takes any contiguous span of
  two or more windows, so it already allows every choice that a position can
  make. The position only orders the work, and that model has no liveness
  property.
- `spec/specular`: the trace validation does not project `compSelect` or the
  position. Only the verdicts of the two new mutants were added.
- `spec/veil` has no compaction.
- `specs/properties.json`: no new property. R-LIFE-1 compares the position,
  and L-REPL-1 requires that every complete bucket is merged; their notes
  name the new mutants.

## Limits

### Reload after an ambiguous publication

`specs/workers.qnt` states the rule "after an ambiguous commit, reload coverage
first" as S-WORK-1. No trace of that model is replayed against the code: the tests of
the workers and six mutants connect them. `specs/lifecycle.qnt` has a pass with one
stream, and the TLA+ model allows an archiver to start another attempt with stale
coverage, so neither of them, nor the simulations and the trace validation, can
detect a missing reload.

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

- **PostgreSQL.** The PostgreSQL catalog is on the path for the archiver
  lease only: two archiver processes, their publications and a compaction
  under the lease. The collector, Cold retention, backfill, multipart
  uploads and the settling of superseded keys after a compaction (ADR 0014,
  `coldread.qnt`) run on SQLite or not at all: the PostgreSQL ledger takes
  its record times from the database's clock, which the tests do not
  control. The PostgreSQL forms of the ledger calls, of `RetireWindows` and
  of `BackfillWindow` are separate code with their own tests and no mutant.
- **The lease.** The tests drive the three lease calls themselves. The
  loop of the service that acquires, renews, drains and releases
  (`runArchiveLeadership` in `cmd/vmtier/postgres_service.go`) is not on the
  path; the model and the tests state its two rules as conditions of their
  steps: a process acquires and releases only when its passes have ended,
  and after a failed renewal it starts no pass and releases. Its own tests
  cover the loop (`TestArchiveLeaseFailureAndShutdownDrainBeforeRelease` in
  `cmd/vmtier`), and `TestPostgresLeaseExpiresDuringPublication` and
  `TestPostgresLeaseRenewalReleaseAndConcurrentAcquisition` in
  `internal/catalog` cover an expiry by real time and two acquisitions at
  the same time, which this path does not have. Under these rules a process
  never has a pass under an older token of its own, so the comparison of the
  token in `validateLease`, `RenewLease` and `ReleaseLease` cannot decide
  anything here: a change that drops it, and keeps the comparison of the
  owner, passes every suite (a reviewer tried three such changes). The
  expiry is a step of the test between two calls, never inside a
  publication or compaction transaction, so the three lease checks of one
  transaction are one check for this path, and the lock that lease changes
  take on the catalog state is not exercised. The lease uses the database's
  clock, so clock skew between processes does not apply. Two processes
  only. Every archiver process keeps one owner name: a process that stops
  while it holds the lease and returns with a new name is not on the path,
  and neither is a failover of the database. The runs with the lease have
  no crash, no attempt deadline, no collector, no retention and no backfill;
  `scripts/spectrace.py validate` refuses a recorded run with the lease that
  has such a step.
- **S3.** The S3 endpoint of the tests is a model of S3 written for this
  path (A-STORE-3); no run of the path talks to an S3 service. It accepts no
  part after an abort, where a provider may accept one whose request
  overlapped the abort. The client makes one attempt for each request, so
  its retries are not on the path, and neither is the request budget. Only
  the index is uploaded in parts, always in two; the payload is one PUT. An
  upload without a part is outside S-OBJ-5: one stays after a creation whose
  reply was lost, or after a failed record of the upload ID whose abort
  failed too, or after a process that stopped before the record, and vmtier
  never aborts it (the witness `NeverEmptyUploadLeft`;
  [operations](operations.md) names the bucket lifecycle rule for it, in
  its paragraph on garbage collection). No model instance has a multipart
  upload of the backfiller, and none has a multipart compaction with
  retirement: those steps are reached only by the simulation on the S3
  endpoint and its validated runs, so they are tested and not model-checked.
  A real process is never killed during a multipart upload: the crash tests
  run on the directory store. Upload IDs in the ledger of a restored or
  migrated catalog are not on the path. The
  abort that follows a failed request has a deadline of five seconds in the
  client and none in the tests. The PostgreSQL ledger's record of an upload
  ID is not on the path.
- **Several streams, several tenants, several packs per window, empty
  windows, catalog upgrade, backup, restore and migration.** The model has
  none of them.
- **Parts of compaction.** A pass compacts one span (`MaxSpans: 1`), so the
  loop over several spans never runs and nothing compares its `More` result.
  The search position is on the path for one stream: a compactor lives until
  its process stops or its lease ends, a pass starts behind the last
  candidate of the one before, and it selects the part before the position
  second. What the position does with several streams is not on the path:
  the order of the streams, and that a search that failed for too long
  goes on with the stream behind the one that failed (with one stream, it
  goes back to the start). `internal/archive/compact_search_test.go` and
  `compact_failure_test.go` in the same directory test that (issue #141).
  The subdivision
  of a span at the sample limit, the skip list, `MinAge` (every window is old
  enough), the input size limit and empty source windows are not on the
  path. The compaction window is two base windows.
- **Parts of backfill.** A run names the bounds of one stored window, so the
  loop over the windows of a range, a range that cuts a span and a range
  outside the published one never run. A source that holds another value for
  a stored sample (`ErrBackfillConflict`), a source that no longer holds a
  stored sample, a dry run and the retention check of `validateTime` are not
  on the path; `internal/archive/backfill_test.go` tests them.
- **A replacement under a replacement.** The simulation rarely lets a
  compaction and a backfill of the same windows overlap (see
  [Mutants](#mutants)). The model checks every such order for its instances,
  and two kept traces replay one each; the simulation adds little there.
- **How the simulation chooses for compaction and backfill.** Every seed has
  a second run with the two processes, with one window more and twice the
  steps. A compaction pass is offered at every step and three times as often
  when a bucket is complete; a retirement is offered at one step in four,
  because a retirement at every step leaves no bucket complete. A backfill
  is started only for a window that has a late sample in the source; a late
  sample is written only to a published, retained window, at most two before
  the recovery, and then one for every retained base window. The compactor
  is one process until a crash stops it or its lease ends, as in `serve`. Of
  what it keeps between passes, the search position is exercised and the
  skip list is not. The recovery keeps the compactor and its position. Most
  replacements still commit in the
  recovery, which has no fault; the test fails when a run of twenty or more
  seeds commits none before it (see [Results](#results) for the counts).
- **What the simulation checks without the model.** It follows the calls
  that the code makes. That a pass makes the right calls in the right order
  is checked by the replay of model traces and by the validation of recorded
  runs, which a pull request does for three seeds; the simulation alone
  checks the properties on the state, that a pass returns the error of its
  commit, and that a span lies in one bucket.
- **Reads that return wrong bytes.** A read of a source object and a read
  back fail or succeed; they never return damaged bytes. A damaged upload is
  stored damaged, and the read back finds it.
- **The kept traces of the replacement witnesses** hold few faults in the
  upload of a replacement pack: the witnesses `NeverCompactionReadBackCaught`
  and `NeverCompactionRecordError` are the two that require one.
- **The same call twice.** A pass never repeats a call, so the branch of
  `replaceWindows` that accepts a replay with the same digest never runs
  here. The path checks what the code does after a lost reply: the pass ends,
  the replacement counts once, and the next pass finds nothing to do. The
  catalog's unit tests call the transaction twice.
- **Samples.** The fixture has one series with three samples in each base
  window, and late samples with new timestamps. The model has the late
  samples only, and its invariant about them constrains a replacement only in
  `lifecycle_replace` and `lifecycle_backfill_span`. The model's variant in
  which a backfill drops the stored samples has no Go mutant: the fixture's
  source always holds what Cold stores.
- **Collector passes of several batches.** The model and the tests give the
  collector one batch for each pass (`MaxBatches: 1`). The code's loop over
  batches, with the keys whose deletion already failed in the pass and its
  early exits, never runs here: two mutants of that loop pass every suite.
  `internal/archive/gc_test.go` tests it with chosen executions.
- **Ages and clocks.** The test advances the clock by 15 minutes before every
  step and chooses the collector's `MinAge`, so that the code claims what the
  model claims. A defect in how an age is compared, such as ignoring
  `MinRetiredObjectAge`, passes the simulation; a wrong `LIMIT` of a
  retirement passes too, because the test retires one window at a time.
  `coldread.qnt` and the catalog tests cover the ages.
- **Checks of `PublishWindow` that one stream makes redundant.** The
  generation check alone, the coverage check alone, the digest comparison of
  a replayed publication, and the claim's refusal of a published key can each
  be removed without failing the path. The catalog's unit tests detect each.
- **Faults that are never injected.** A part of a multipart upload never
  stores damaged bytes (a completion and a PUT do). The source never fails or disagrees
  with the export. A retirement never fails or loses its reply. Reading the
  catalog (`archLoad`, `compLoad`, `compSelect`, `bfLoad`, `bfSelect`) and
  reading a source object fail but never lose a reply or return damaged
  bytes.
- **Sampling.** The model-based traces are samples of Quint's random
  simulator from eleven small instances (at most six attempts, two faults
  and one crash); they are not coverage-guided, and rare outcomes are thin
  (in 60 traces of the main instance: four torn uploads and one partial).
  The traces of the four instances with compaction or backfill, of the two
  with multipart uploads and of the two with the lease, and every kept trace, are sampled with `sampleStep`, which takes seven steps in
  eight from a list of calls that succeed and a few chosen faults (a lost
  commit, a failed record, a damaged upload, a retirement under a
  compaction): they reach deep situations and under-sample other faults.
  The kept traces depend on the pinned Quint version and their seeds;
  `scripts/test_spectrace.py` checks that each exists, not that it is the
  one the current model gives.
- **Content of a window.** The path checks that a published object exists,
  has the recorded checksum and length, decodes, and holds the fixture's
  number of samples. That it holds the right samples is the subject of the
  archive tests against the source.
- **Late orphans.** S-OBJ-3 allows an upload that lands after its key was
  claimed. If the collector has already forgotten the key, the object stays
  for good and no record names it (the witness `NeverStrayAfterForget`). Only
  the age that a claim asks for (`service.orphan_gc_min_age`) prevents it.
- **Readers.** The race of garbage collection against a query is modeled in
  `coldread.qnt` (S-READ-5) and tested by hand-written tests; the simulation
  does not run `cold.Reader` yet.
- **Timeouts of single requests.** The simulation passes the deadline of a
  whole attempt. It has no per-request timeout and no retry inside the
  store client: the directory store has none, and on the S3 endpoint the
  client's request timeout is set so that no step reaches it and the client
  makes one attempt.
- **Liveness.** No model states fairness. L-ARCH-1 and L-GC-1 are tested by
  the recovery that ends each simulated run and by the crash tests; L-READ-1
  is unverified.
- **Refinement.** R-LIFE-1 is tested on sampled and recorded executions. It
  is not proved. A proof that the Go code refines the model would need the
  code's I/O and SQL in a proof assistant; see the roadmap.
- **Larger instances.** TLC covers the instances in `specs/lifecycle.qnt`
  (at most two windows, four attempts, two faults, one crash; one compaction
  bucket; one late sample), and `lifecycle_compact_resume` with four windows,
  two compaction buckets and six attempts, without the collector, retirement
  and backfill. The Veil model removes the bounds for its
  relational abstraction only, and nothing checks that this abstraction
  covers the Quint model: a change to `lifecycle.qnt` does not fail `make
  test-veil`. The Veil model has no compaction, no backfill, no multipart
  upload and no lease: its steps are the ones of the model before ADR 0025,
  and S-COV-3, S-COV-4, S-OBJ-5, S-OBJ-6 and S-LEASE-1 to S-LEASE-4 are not
  in its invariant.
- **Platforms.** The tests run on Linux with cgo (SQLite, `flock`).

### Residual risks

- A defect that needs a schedule point inside a call (for example inside one
  SQLite transaction, or between the two statements of one) is invisible to
  the simulation.
- A defect of the PostgreSQL catalog that the SQLite catalog does not share,
  in the code that the lease runs do not reach: the ledger calls of the
  collector, `RetireWindows` and `BackfillWindow`.
- A storage provider that violates A-STORE-1 (returns other bytes as a
  success for a fresh key): the read back and the checksums are the only
  defense, and they are tested with the directory store, the S3 endpoint of the tests and
  Moto only.
- Power loss, a torn SQLite page, or a file system that acknowledges an fsync
  it did not perform.
- A wrong abstraction function or step mapping that hides a difference. The
  mutants bound this risk for the listed defects only.

## Roadmap

In order of expected value for the cost:

1. **Readers in the simulation.** Run `cold.Reader` queries as a process and
   check S-READ-1 and S-READ-5 against `coldread.qnt` traces: the race of
   garbage collection with a read is the next most costly failure.
2. **The rest of the PostgreSQL catalog in the same harness.** The lease,
   the publication and a compaction run on it now. The collector and Cold
   retention need control of the database's clock; the service's leadership
   loop has its own tests in `cmd/vmtier` and is not driven by this harness.
3. **What only the TLA+ model has.** Compaction, backfill, multipart
   uploads and the lease are steps of the life-cycle model now (issue #96),
   and the TLA+ model stays for the combinations in the list "What only the
   TLA+ model has" under
   [its configurations](#tla-configurations-and-their-quint-counterparts)
   ([ADR 0029](adr/0029-tla-model-stays.md)). Each item of that list is a
   possible addition to the Quint model. A compaction pass of several spans and a backfill of several
   windows are smaller additions to the present model.
4. **S3 behavior**: per-request timeouts and retries of the client, and the budget transport, on the in-memory S3 endpoint of `internal/simtest`.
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
