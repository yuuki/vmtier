# Derived models for Specular and for trace validation

This directory holds what is derived from the canonical TLA+ model
[`spec/VmtierPublication.tla`](../VmtierPublication.tla) for
[Specular](../../docs/specular.md) and for the trace validation of the Go
code against that model. The canonical module and its configurations are
never edited from here: every module below `EXTENDS` it, and
`scripts/specular.py` copies it byte for byte into its work directories.

| File | What it is |
| --- | --- |
| [`VmtierPublicationImpl.tla`](VmtierPublicationImpl.tla) | Reachability witnesses for two canonical behaviors (D-1 and D-2) |
| `VmtierPublicationImpl_*.cfg` | TLC configurations of it: the canonical invariants, two witnesses and three negative controls. `make specular-model` |
| [`VmtierPublicationTrace.tla`](VmtierPublicationTrace.tla) | Trace validation: asks TLC for a behavior of the model that passes through the states that a run of the code observed. `make test-specular`, `make test-specular-traces` |
| [`guidance.md`](guidance.md) | The guidance of every Specular run: goal, scope, the questions to answer, what the supplied files are, and the rules for changing a model |
| [`mutants.json`](mutants.json) | The verdict of the trace validation on the failing run of every deliberate defect of `specs/mutants.json`. `make test-specular-mutants` |

## Canonical behavior and regression witnesses

PR #130 moved both behaviors identified by the first trace checks into
`VmtierPublication`. The two derived modules now extend it independently.
`VmtierPublicationImpl` takes every canonical step and only records an
observation for the second witness. Neither module adds a transition.
The following witnesses must fail under their existing bounds.

| Original gap | Regression witness |
| --- | --- |
| D-1, seed 2 with compaction and backfill, call 71 | `NeverBatchForgetsStored` fails when `GcForget` forgets a batch of at least two successful deletes and a late PUT has restored one of the objects. The keys come from the same collector's `deleted` set. |
| D-2, the same run, call 114 | `NeverStartsStale` fails when `RecordReplacement` records a key after its selected source digests have changed. `recordedStale` tracks the transition from `selected` to `staged` so a retirement after recording cannot satisfy the witness. |

`_Collect`, `_RetainCollect`, `_Multipart` and `_CompactReplay` check the
canonical properties. `_NoPendingCheck`, `_RetireUnrecorded` and
`_CompactUnrecorded` must still catch their respective defects.
All results are limited to the finite configurations checked by TLC.

## Trace validation

A recorded run (`internal/simtest/trace.go`, written by
`TestLifecycleSimulation`, `TestLifecycleSimulationMultipart` and
`TestLifecycleSimulationLease`, and the kept traces of
`internal/archive/testdata/lifecycle`) has one step for every call of the
code and the state that the test observed after it.
[`scripts/specular_trace.py`](../../scripts/specular_trace.py) projects each
state onto the variables of `VmtierPublication`, and
`VmtierPublicationTrace` asks TLC for a behavior of the canonical `Next`
whose projection passes through the observations in order.

### The projection

| Code (state of `specs/lifecycle.qnt`) | Model |
| --- | --- |
| `generation`, `coverage`, `start` | `gen`, `coverage[s]`, `origin[s]` of the one stream |
| A published window `[lo, hi)` of attempt `a` | A row of `windows` with `idx = lo`, `end = hi` and the key of `a`. `token` and `gen` of the row are not observed |
| The two ledger records of attempt `a` (index `2a-1`, payload `2a`) | `ledger[k]`: `pending` or `retired` when both records are; `none` when both are gone; else `deleting` (the collector can claim or forget one record of a pair, and the pair can then no longer be published) |
| The two objects of attempt `a` | `objects[k]`, through the index: absent until the index is stored; then the verified span when both objects are good and `Corrupt` otherwise. While the key is `deleting` only "present" or "absent" is compared, because the collector deletes the two objects one by one |
| Parts of the index's multipart upload, the recorded upload ID | `mpu[k]` (`none`, `created`, `parts`), `ledgerUpload[k]` |
| The lease row and the tokens held | `lease.owner`, `lease.token`, the predicate `Live`, `held` |
| The program counter of each process | `stage[p].key`: zero while idle or selecting sources, then the recorded key |
| The collector's list of deleted keys | The pending `ForgetDeletedObjects` call must cover all remaining ledger rows of a pair for its model key to appear in `gcdel`. These keys must be in `gc[1].deleted` |

For example, in seed 3 of the base simulation, call 45 forgets index 1
and both objects 7 and 8. Deletion of payload 2 failed. The first attempt
therefore stays `deleting` while the second leaves the ledger, even though
a late PUT restored index 7. Counting index deletes alone would require
the model to forget both attempts. Regenerate NDJSON exported before this
change from the original recordings to use the pair projection.

Attempts get the keys 1, 2, ... of the model in the order in which the
ledger first holds them. The archivers of the model are numbers: an
archiver process of the run is the archiver of the same number. On a run
with the lease, the compactor is the archiver that holds the lease for the
pass.

A run on the SQLite catalog has no lease. Its archiver, its compactor and
its backfiller are three archivers of the model with
`FencePublication = FALSE`, as in `VmtierPublication_NoFencingCatalog.cfg`:
each becomes a leader before the first observed change. The lease
properties (`MonotoneFencing`, `PublicationAuthorized`,
`ReplayMatchesDigest`) are checked on runs with the lease only.

### The search

One call of the code can be several steps of the model, and steps of the
model that the code does not show can be anywhere. Between two observations
the model may take any number of steps as long as every observed component
has its value of the observation before or of the observation after.

The search uses only canonical steps. The trace has one collector.
The separate `TwoCollectors` configuration covers overlapping collectors.
When no observation contains a `deleting` row, the trace configuration
omits GC. The first claim would have to create such a row. Both `Matches`
and `Between` exclude that transition, so enumerating every possible batch
would yield no successors. A partial claim of an index and payload pair
already projects to `deleting` and keeps GC enabled.

The following restrictions reduce the search. They may exclude a valid
behavior, so inspect a rejection before attributing it to the code.

- A key enters a batch when its ledger state, object or multipart state
  changes across the two observations, or the next observation lists it
  in the pending forget call. Only the trace configuration overrides
  `Claimable` with `TraceClaimable`, which filters the canonical
  `Base!Claimable` before enumerating subsets. A batch is a subset of
  the filtered keys exactly when every member passes this test.
- A selected plan must have a possible future replacement record by the
  same process. A selection has no key yet and can span observations,
  including the retirement of its sources.
- An idle archiver reads the catalog state (`LoadStatus`) only immediately
  before `StartAttempt`. Replacement selection reads `windows` directly
  and never consumes the local coverage snapshot.
- On a run without the lease, the archivers become leaders in the order of
  their numbers and without a lost reply.

### What a result means

- **accepted**: TLC found a behavior of the model whose observed variables
  equal the run's after every call, and no canonical invariant or action
  property failed on any state that it explored on the way. This is a test
  of one recorded run. It is not a proof about the code, and it says
  nothing about runs that were not recorded.
- **rejected at call n**: the restricted search found no behavior reaching
  the state after call n. Compare the two printed observations and check
  the search restrictions and projection before attributing the mismatch
  to the code or the model.
- **violates P**: a behavior that follows the run breaks the canonical
  property P.

### What it does not check

- Variables that the code does not show are not compared: the fencing token
  and the generation of a published row, `retired`, `strays`, `granted`,
  the database clock, and which archiver read which state.
- The payload object on its own. A payload that is stored without its index
  is "absent" for the model; `specs/lifecycle.qnt` has both objects.
- Liveness. A run in which the code never makes progress is accepted.
- Sample contents. The model gives every pack of a span the same content.
- The bounds of each check are those of the run: its number of attempts,
  windows, tokens and lost replies.
- The projection and the test code are trusted, as in
  [docs/verification.md](../../docs/verification.md#trusted-not-checked).
  The negative controls (`scripts/specular.py controls`) and the mutants
  check that defects are rejected.
