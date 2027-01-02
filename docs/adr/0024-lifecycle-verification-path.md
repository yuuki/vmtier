# ADR 0024: A verification path from the life-cycle model to the code

## Status

Accepted. [ADR 0025](0025-compaction-and-backfill-in-the-lifecycle-model.md)
adds compaction and backfill to the model and to the path, which the text
below still lists as outside it. `make verify`, `make test-dst` and `make test-veil` run the path; CI
runs it in the `verify`, `quint`, `veil` and `mvp` jobs, and the release
workflow in its `verification` job. [Verification](../verification.md) is the
operating guide. [ADR 0043](0043-lean-model-of-the-object-life-cycle.md) replaces
the Quint and the Veil model with one Lean model; where this ADR and ADR 0025 to
0027 name `specs/lifecycle.qnt`, `spec/veil` or `scripts/spectrace.py`, read
`spec/lean/Lifecycle`. The rest of the path is unchanged.

## Context

The models in `spec/` and `specs/` check the publication protocol, the read path
and the shared resources ([ADR 0013](0013-quint-models.md)). They check models.
Their link to the code was a mapping reviewed by hand and a few Go tests that
replay one counterexample each. Nothing checked that an execution of the code
is an execution of a model, and nothing explored crashes and lost replies of
the real archiver and collector systematically. A change made by a coding
agent could keep every model green and still break the code.

The rule with the highest cost of failure is the one about published objects:
a window that the catalog publishes must reference objects that exist and hold
the verified bytes, whatever fails, retries or is collected meanwhile.

## Decision

- **A test model of the object life cycle, `specs/lifecycle.qnt`.** Each step
  is one call of the Go code on the catalog or the object store: the ledger
  record, the two uploads, the two reads back, the publication, the
  retirement, and the collector's claim, deletions, forget and defer. Each
  call ends as success, failure, a lost reply or a damaged upload, and each
  process may crash at any step. Its invariants are the safety properties of
  the life cycle. It is checked like the other Quint models, with variants
  that must fail and witnesses that must be reachable.
- **This does not replace the TLA+ model.** ADR 0013 chose not to port
  `spec/VmtierPublication.tla` to Quint, and that still holds: the TLA+ model
  keeps the lease, the fencing token, multipart uploads, compaction and
  backfill. The life-cycle model exists for a different purpose: its traces
  drive the code, so its steps follow the code's calls, which the TLA+ model's
  steps do not. Five of its invariants restate TLA+ invariants for a single
  catalog owner; the property registry names both statements under one
  identifier.
- **Model-based tests.** `scripts/spectrace.py generate` turns Quint traces
  into trace files. `TestLifecycleTraces` replays them against the real
  `Archiver`, `Collector` and `RetireWindows` on a real SQLite catalog and a
  real directory store, and compares the observed state with the model's
  after every step. The traces that reach each witness are kept in
  `internal/archive/testdata/lifecycle` and run with every `go test`.
- **Deterministic simulation.** `internal/simtest` stops every call of a
  process on the catalog and the store until the test grants it an outcome,
  inside a `testing/synctest` bubble with a virtual clock. A seed decides the
  schedule, the faults and the crashes. `TestLifecycleSimulation` checks the
  safety properties on the catalog, the ledger and the store after every
  step. Production code is unchanged; only the test helpers were added.
- **Trace validation.** A simulated run is recorded in the same trace format,
  and `scripts/spectrace.py validate` asks Quint whether the model allows the
  sequence and reaches the observed states. The order of a trace is the order
  in which the calls took effect, never an order of timestamps.
- **Crash tests with a real process.** `TestLifecycleProcessCrash` kills a
  child process with SIGKILL at chosen points and checks the state and the
  recovery. The simulation discards memory; this test shows that the files a
  killed process left can be opened and repaired.
- **Mutation testing.** `specs/mutants.json` lists deliberate defects in the
  Go code. `scripts/mutate.py` applies each with a build overlay and requires
  a failure that names a property. A build error, a panic or a timeout never
  counts as a detection.
- **A property registry.** `specs/properties.json` lists every property once,
  with its formal statements, code, tests and assumptions.
  `scripts/properties.py` checks every reference and renders
  `docs/properties.md`.
- **Veil for the inductive invariant.** `spec/veil` states the life cycle over
  unbounded sets of keys and attempts and proves an inductive invariant that
  contains the published-object property. Veil rebuilds the solver's proofs
  as Lean proofs, so each of the 300 conditions is a theorem that the Lean
  kernel checked. That the relational model is a correct abstraction of the
  Quint model is argued by hand.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Drive the code from TLC traces of the TLA+ model | Its steps are not the code's calls (one `Put` step, no read back steps, lease steps that SQLite has not), so a replay needs a second mapping that is itself unchecked |
| A Go reference model as the test oracle | A second statement of the protocol to keep equal to the Quint model; Quint already executes the model |
| Random fault injection without a controlled schedule | A failure is not reproducible, and rare interleavings of the collector with an attempt are reached only by chance |
| A fake catalog and a fake store in the simulation | The checks would then cover the fakes; the SQLite catalog's transactions are the mechanism under test |
| A clock interface in production code | `testing/synctest` gives a virtual clock without changing the code |
| Refinement proof of the Go code in a proof assistant | The code under test is I/O and SQL; no tool at hand proves that without rewriting it. Revisit for pure, local logic only |

## Consequences

A change to the ledger, the upload, the publication, the retirement or the
collector that breaks a life-cycle property fails a named check with a seed, a
trace and a command that reproduces it. The mutants show which defects the
checks detect; a mutant that survives fails the run.

The first model-checking run corrected an expectation of this work. A variant
in which publication leaves the ledger records was expected to keep published
objects safe, because a claim refuses to return a published key. TLC found the
counterexample: a claim taken before the publication. The variants are now
split into a publication that accepts claimed keys (unsafe) and one that only
keeps the records (safe for objects, and caught by another invariant).

An adversarial review then found that the first mutants overstated what the
tests detect: the test code marked a key as recorded before the call
succeeded, damaged uploads were always shorter, and the simulation had no
check of progress. These were corrected, the defects became mutants, and each
suite must now name one given property for a mutant. What the path still
cannot see is listed in `docs/verification.md`.

The path covers one stream, one pack per window, one collector batch for each
pass, the SQLite catalog and the directory store. PostgreSQL, S3 and multipart uploads, compaction, backfill
and readers are outside it; `docs/verification.md` lists them with the other
limits. The model and the test helpers must change together with the code they
describe: a new call on the catalog or the store in the archiver or the
collector is a step that the model does not have, and the tests fail until the
model has it.

The verification adds Node.js to the tools that `make verify` needs, and about
twenty minutes of model checking to the `quint` CI job for the new model.
