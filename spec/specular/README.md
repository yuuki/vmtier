# Derived models for Specular and for trace validation

This directory holds what is derived from the canonical TLA+ model
[`spec/VmtierPublication.tla`](../VmtierPublication.tla) for
[Specular](../../docs/specular.md) and for the trace validation of the Go
code against that model. The canonical module and its configurations are
never edited from here: every module below `EXTENDS` it, and
`scripts/specular.py` copies it byte for byte into its work directories.

| File | What it is |
| --- | --- |
| [`VmtierPublicationImpl.tla`](VmtierPublicationImpl.tla) | The canonical model with two added steps of the code (D-1, D-2 below) |
| `VmtierPublicationImpl_*.cfg` | TLC configurations of it: the canonical invariants, two witnesses and three negative controls. `make specular-model` |
| [`VmtierPublicationTrace.tla`](VmtierPublicationTrace.tla) | Trace validation: asks TLC for a behavior of the model that passes through the states that a run of the code observed. `make test-specular`, `make test-specular-traces` |
| [`guidance.md`](guidance.md) | The guidance of every Specular run: goal, scope, the questions to answer, what the supplied files are, and the rules for changing a model |
| [`mutants.json`](mutants.json) | The verdict of the trace validation on the failing run of every deliberate defect of `specs/mutants.json`. `make test-specular-mutants` |

## Differences from the canonical model

Every difference has an identifier, a reason and the evidence that it is not
a weaker check. Nothing of the canonical model is removed, guarded or
bounded: its `Init`, its `Next`, every invariant and every action property
are used as they are. A new difference needs a new row here, a witness that
reaches the added behavior, and negative controls that still fail
(AGENTS.md, "Verification rules"); it goes in its own commit.

| Id | Difference | Reason | Evidence |
| --- | --- | --- | --- |
| D-1 | `BatchForget(k)`: the collector forgets a key that it deleted earlier and still holds as deleting, without deleting it again. A history variable `deleted` holds the keys that the collector deleted and has not forgotten | The canonical collector holds one key at a time. `Collector.RunPass` (`internal/archive/gc.go`) deletes the objects of a whole batch and forgets them in one call. A late PUT that lands between the deletion of a key and that call, while the collector deletes another key, leaves an object under a forgotten key. The canonical model has no behavior for it. Found by trace validation: seed 2 of `TestLifecycleSimulation`, run with compaction and backfill, call 71 | `VmtierPublicationImpl_Collect.cfg`, `_RetainCollect.cfg`, `_Multipart.cfg`, `_CompactReplay.cfg` pass with every canonical property. `_Reached.cfg` shows that the step is reached with an object under the key (`NeverBatchForgetsStored` violated) |
| D-2 | `StaleStart(p, s)`: a compactor or a backfiller records a fresh key for an attempt that can no longer commit | `StartCompact` and `StartBackfill` select the source windows and record the key in one step. `Compactor.RunPass` and `Backfiller.Run` select, read the source objects, and record afterwards. A retirement or a replacement in between leaves a recorded key whose expected digests name windows that are gone. Found by trace validation: the same run, call 114 (`bfRecord` after the only window was retired) | The same four configurations. `_StaleReached.cfg` shows that the step is reached (`NeverStartsStale` violated) |

`_NoPendingCheck.cfg`, `_RetireUnrecorded.cfg` and `_CompactUnrecorded.cfg`
are negative controls: the defects of the canonical configurations of the
same names are still caught with the added steps.

What the evidence means: TLC explored every reachable state of each
configuration. That is a result for those finite instances (two archivers,
one or two streams, at most four attempts), and not for larger ones. Both
differences are abstraction gaps of the model, and neither is a defect of
the code: in both, the added behavior ends in a state that the canonical
model also reaches (an orphan object that is in `strays`; a pending key that
garbage collection claims).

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
| The program counter of each process | `stage[p]`: no attempt, or the key of the attempt in progress |
| The collector's list of deleted keys | The keys that `BatchForget` may forget (D-1) |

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

The search is first made with the canonical steps alone, and then with D-1
and D-2. The result names which of the two accepted the run.

Two restrictions make the search finite in practice. They only leave out
behaviors of the model, so an accepted run is a behavior of the model with
or without them; a run could be rejected because of them.

- An idle archiver reads the catalog state (`LoadStatus`) only immediately
  before its next attempt.
- On a run without the lease, the archivers become leaders in the order of
  their numbers and without a lost reply.

### What a result means

- **accepted**: TLC found a behavior of the model whose observed variables
  equal the run's after every call, and no canonical invariant or action
  property failed on any state that it explored on the way. This is a test
  of one recorded run. It is not a proof about the code, and it says
  nothing about runs that were not recorded.
- **rejected at call n**: no behavior of the model shows the state after
  call n. The code or the model is wrong, the model has no step for what
  the code did, or the projection is wrong. Find which from the two states
  that the command prints.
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
