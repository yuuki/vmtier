# The Lean model of the object life cycle

[`spec/lean/Lifecycle`](../spec/lean/Lifecycle/Model.lean) is a model of the
life of an archive object: recorded, uploaded, read back, published, replaced,
retired, collected, with failed calls, lost replies, damaged uploads, crashes
and the archiver lease. This page says what is proved about it, how it is
connected to the Go code, and what neither covers.
[ADR 0043](adr/0043-lean-model-of-the-object-life-cycle.md) has the decision;
[Verification](verification.md) describes the tests around it.

**A theorem here is about the model, not about the Go code.** No tool proves
that the code follows the model. Recorded runs of the code are replayed in the
model, and runs of the model in the code. That is testing: it covers the runs
that were recorded or sampled, and no others.

## The parts

| File | Content |
| --- | --- |
| `Model.lean` | `step cfg s a : Option State`: the only transition function. `none` means that the action is not possible. `Config` has one switch for each mechanism of the code |
| `Properties.lean` | The definitions of the properties, and which switches the theorems need |
| `Theorems.lean` | What is proved. Read this file first |
| `Proofs/` | The inductive invariant and its lemmas, one file for each subject |
| `Counterexamples.lean` | For each mechanism, a run without it that breaks a property |
| `Witnesses.lean` | Runs in which the conditions of the theorems are met |
| `Check/` | The checker: finite instances, search, sampling, traces, replay. It uses `step` and the definitions of the properties, and no theorem |
| `../Main.lean` | The command `lifecycle` |

`scripts/test_lean_model.py` checks the layers: the model imports nothing, the
checker imports no proof, no theorem imports the checker, and there is one
definition of `step`.

## What is proved

For every configuration with the mechanisms of the code, and for any number of
windows, attempts, keys, archiver processes, faults, crashes, lost replies,
claims and late samples, any size of a compaction span and of a claim, and with
or without compaction, backfill, retention, multipart uploads and the lease:

| Property | Theorem | About |
| --- | --- | --- |
| S-OBJ-1 to S-OBJ-3, S-OBJ-5, S-OBJ-6 | `PublishedObjectsDurable.holds`, `PublishedKeysUnrecorded.holds`, `StoredObjectsAccounted.holds`, `MultipartUploadsAccounted.holds`, `CollectedUploadsLeaveNothing.holds` | every reachable state |
| S-OBJ-4 | `ReferencedObjectsImmutable.holds` | every step |
| S-GC-1 | `CollectorSparesPublished.holds` | every reachable state |
| S-COV-1, S-COV-2 | `CoverageContiguous.holds`, `GenerationCounts.holds` | every reachable state |
| S-COV-3, S-COV-4 | `WindowsAppendOnly.holds`, `ReplacementsKeepSamples.holds` | every step |
| S-LEASE-1 | `MonotoneFencing.holds`; `commitTokens_sorted` states it for the list of commits of a whole run, without a history variable | every step; every run |
| S-LEASE-2 | `TokensUnique.holds` | every reachable state |
| S-LEASE-3, S-LEASE-4 | `CommitsUnderLease.holds`, `LeaseExclusive.holds` | every step |
| none | `next_window_publishable`: without the lease, from every reachable state a crash of the archiver and then calls that succeed publish the next window | every reachable state |

The last theorem says that the model has no dead end. It is not liveness: it
says that the window can be published, not that it will be.

**The conditions.** `Config.Implementation` lists the 24 mechanisms that the
theorems need. The code has two more: a record refuses a key that is known, and
a claim refuses a key that is published. No theorem needs them, so each is a
second barrier behind fresh keys and behind the consumed ledger records.

**No empty theorem.** `Counterexamples.lean` has a run for every `violation`
check of [`specs/checks.json`](../specs/checks.json), 31 in all, and at least one
for each property. `Witnesses.lean` has runs of the implementation in which
windows are published while the collector works, an upload is a late orphan, a
compaction replaces a backfilled window, parts of a crashed upload stay, and a
predecessor's commit is refused. The kernel evaluates these runs with `step`.

**What the proofs rest on.** The Lean kernel, and the axioms `propext`,
`Classical.choice` and `Quot.sound`. `make test-lean` builds with warnings as
errors, so `sorry` fails. Then `lake check` exports every declaration, replays
it through the kernel and refuses any other axiom, such as the one of
`native_decide`. Neither needs a network after the installation, a solver or an
AI.

## How the model is connected to the code

| Direction | What happens | Command |
| --- | --- | --- |
| Code to model | The simulation tests record every call of the real archiver, collector, compactor, backfiller, catalog and store with its outcome, and the state that the test observes after it. `lifecycle replay` takes each call with `step`. It fails when `step` gives `none`, when an observed field differs, or when a property breaks | `make test-trace-validation` |
| Model to code | `lifecycle generate` samples runs of eleven instances. `TestLifecycleTraces` makes the code take them and compares the state after each step | `make test-mbt` |
| Model to code, kept | One run for each situation that must be reachable, committed in `internal/archive/testdata/lifecycle` and replayed by every `go test` | `make lifecycle-witnesses` writes missing ones |

The first lines of `Model.lean` map each action to its Go function.
[The abstraction function](verification.md#the-abstraction-function) maps the
observed state. `differences` in `Check/Trace.lean` decides which fields are
compared.

The replay never repairs the state of the model: after a step it goes on from
what `step` gave, not from what the code showed. A trace with an unknown field,
a missing field, no archiver or no step is refused.

`lifecycle controls` tests the replay itself. It takes every kept trace and
damages it at every step: a wrong value in each observed field, or a call left
out. The replay must refuse each of these about 23,000 traces.

## The environment that the model assumes

- **Atomic calls.** One action is one catalog transaction or one object
  request. What happens inside a transaction is not modeled (A-CAT-1).
- **The store.** A successful PUT stores the bytes or damaged bytes, and a read
  back compares them (A-STORE-1 to A-STORE-3). A good object does not decay. A
  read fails or returns what is stored.
- **Fresh keys.** An attempt number is never used twice (A-KEY-1).
- **The order of the ledger's record times** is modeled, clocks are not. The
  lease expires at any moment (`leaseExpire`), with no time to live.
- **One lease row**, one collector, one compactor and one backfiller, one
  stream. A crash loses the memory of one process and nothing that is stored.

The assumptions have their full text in the
[registry](properties.md#assumptions-about-the-environment).

## Out of scope

The content of packs beyond good or damaged and the late samples of a window;
several streams and tenants; several packs for one window; empty windows; clocks
and ages; readers ([`coldread.qnt`](../specs/coldread.qnt)); the request budget;
upgrades, backup and migration; the settling of superseded keys on PostgreSQL.
A backfill commits without a lease check in this model, so the theorems say
nothing about a backfill under the lease, which the TLA+ model has.
[Limits](verification.md#limits) lists what the tests do not reach.

## Defects found

None in the implementation. Every recorded run that was replayed is a run of the
model, and the code followed every sampled and kept run. The differences that
came up during the work were elsewhere:

| What differed | What was wrong |
| --- | --- |
| Three damaged traces were accepted by the replay | The test of the replay: it left out a call although the next call belonged to a new attempt after a crash, and such a trace is a real run. The test was corrected, not the replay |
| 8,753 states instead of 10,399 in `lifecycle_lease_no_fencing` | Nothing: the two models count differently ([below](#comparison-with-the-quint-model)) |
| The list of mechanisms that the theorems require had two that no proof uses | The list. They were removed from it, so the theorems say more |

A difference that appears later is kept as [Failure reports](verification.md#failure-reports)
says: a seed, a trace or a test, and a run in `Counterexamples.lean` when a variant
of the model shows it.

## The finite checks

`lifecycle check specs/checks.json` searches every reachable state of each
instance within its bounds. It is the Quint model's list with the same bounds
and expectations. The theorems already cover every `pass`; the search is a check
of the model and of the definitions. A claim's threshold is an arbitrary number
in the model, and the search tries one for each difference that it can make.

## Comparison with the Quint model

The Quint model (`specs/lifecycle.qnt`, last in the commit before its removal)
and this model were compared on the same instances, bounds and properties before
the Quint model was removed.

**States.** The number of distinct states that TLC and `lifecycle count` find,
with the search run to its end:

| Instance | TLC | Lean |
| --- | --- | --- |
| `lifecycle_impl` | 8,832,868 | 8,832,868 |
| `lifecycle_two_archivers` | 444,935 | 444,935 |
| `lifecycle_batch_one` | 91,310 | 91,310 |
| `lifecycle_compact` | 564,046 | 564,046 |
| `lifecycle_compact_two_faults` | 2,207,360 | 2,207,360 |
| `lifecycle_compact_three` | 899,151 | 899,151 |
| `lifecycle_compact_resume` | 7,080,408 | 7,080,408 |
| `lifecycle_backfill` | 1,651,571 | 1,651,571 |
| `lifecycle_backfill_span` | 28,088 | 28,088 |
| `lifecycle_replace` | 1,242,133 | 1,242,133 |
| `lifecycle_multipart` | 832,473 | 832,473 |
| `lifecycle_multipart_compact` | 469,475 | 469,475 |
| `lifecycle_lease` | 513,747 | 513,747 |
| `lifecycle_lease_compact` | 98,795 | 98,795 |
| `lifecycle_publish_keeps_records` | 629 | 629 |
| `lifecycle_compact_stale_sources` | 5,258 | 5,258 |
| `lifecycle_retire_deletes_objects` | 441,072 | 441,072 |
| `lifecycle_lease_no_fencing` | 10,399 | 8,753 |

The last row differs for a known reason. The Quint model kept six booleans in
its state that remember for ever that a step broke a property; the Lean model
looks at the step itself. In this variant, which breaks two of them on purpose,
the booleans divide states that are otherwise equal. With the six booleans added
to the count, the Lean search finds 10,399. In every other instance above both
ways to count give the same number or the property is never broken.

**What the numbers say.** TLC's states contain the last call, its process and its
outcome, so equal numbers mean as many pairs of a last call and a state. They do
not prove that the two sets are equal. The checks below look at the sets.

**Verdicts.** All 108 checks of `specs/checks.json` have the same answer: what
passes, which variant breaks which property, which situations can be reached.

**Traces.** 60 traces sampled from the Lean model, four to ten for each of the
eleven instances, were accepted by the Quint model with every observed field (the
order of the record times is not observed with the lease). The 58
traces that the Quint model gave are runs of the Lean model with every observed
field, and reach their situations. They are still the kept traces.

**What was gained.** The properties of a step are now stated about the step, not
about a boolean in the state. `NeverFencedAfterSuccessor`, which the sampling of
the Quint model did not reach in 17 minutes, has a kept trace, which the code
follows. The 108 checks take about four minutes
on each of two runners with four cores (at most 4 GB of memory); with Quint and TLC
92 of them took 28 and 31 minutes on two runners in CI.

**What Veil had.** The invariant of `spec/veil` had six safety clauses about
uploads, publication, retirement and the collector. They are S-OBJ-1, S-OBJ-2,
S-OBJ-3 and S-GC-1 here, for a model that also has compaction, backfill,
multipart uploads and the lease. Its two broken variants are
`lifecycle_no_read_back` and `lifecycle_publish_claimed_keys`. Its abstraction
also allowed steps that the code does not take: a retirement of any window, not
only the oldest, the PUTs of an attempt in any order, and a claim of any set of
keys. Those are gone with it. The new theorems hold for the steps that the code
takes.

## What is not migrated

Nothing below lost a check. In order of value for the cost:

1. **Liveness** (L-ARCH-1, L-GC-1). No model ever stated fairness. The
   simulation tests a recovery at the end of every run. A proof needs a
   fairness condition for the calls and a measure that decreases.
2. **What only [`VmtierPublication.tla`](../spec/README.md) has**: the lease with
   the collector, retention, multipart uploads or a backfill; a clock; two
   streams; a commit that is sent again; two collectors. The first of these is
   small here, because the model has all the parts and only the tests keep them
   apart: a lease check in `bfCommit` and its theorem.
3. **The other Quint models** (`coldread`, `sharedread`, `readahead`,
   `admission`, `groups`, `workers`, `s3budget`). `coldread` is the next one worth
   a proof: it is about the same objects, and its time arithmetic is already in
   `VmtierTiming.lean`.

Each needs the same steps: the model and the theorems, the same finite
instances with equal numbers of states, and only then the removal.

## Changing the model

1. Decide from the requirement and the ADRs what changes. Never change the
   model only because the code differs.
2. Change `Model.lean`, and `Properties.lean` if the requirement is new. A new
   mechanism gets a switch, a variant in `Check/Instances.lean`, a `violation`
   check in `specs/checks.json`, and its run in `Counterexamples.lean`:
   `lifecycle find INSTANCE PROPERTY --lean` prints it.
3. `make test-lean` shows which clause of the invariant a step no longer keeps.
   When a proof fails, look for a counterexample with `lifecycle find` before
   you change the proof. A wrong clause of the invariant may change; a property
   may not become weaker.
4. `make test-lifecycle`, then `make verify`.
