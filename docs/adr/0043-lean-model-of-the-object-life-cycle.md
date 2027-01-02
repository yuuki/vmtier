# ADR 0043: The object life cycle is modeled and proved in Lean

## Status

Accepted. It replaces the Quint model of [ADR 0024](0024-lifecycle-verification-path.md)
and the Veil model; the path of that ADR (traces in both directions,
simulation, mutants) stays. It changes nothing in
[ADR 0029](0029-tla-model-stays.md): the TLA+ model stays.

## Context

The life cycle of archive objects had two models. `specs/lifecycle.qnt` ran
against the code, and TLC checked it for instances of at most four windows
and six attempts. `spec/veil` had an inductive invariant without these
bounds, but for an abstraction without compaction, backfill, multipart
uploads, the lease, coverage and generation. Nothing checked that the second
covered the first, and the code never ran against the second. Veil also brought
a solver, a prebuilt library that Lean does not check again, and a build of four
to seven minutes. Its result was 300 theorems about single steps, without one
about reachable states.

[CCF](https://github.com/microsoft/CCF) had a similar pair of specifications
and replaced its TLA+ ones with one executable transition system in Lean: the
theorems, the replay of recorded traces and the checks use the same function.

## Decision

- **One model.** `spec/lean/Lifecycle/Model.lean` has
  `step : Config → State → Action → Option State`. The proofs, the finite
  checks, the sampler and the replay of recorded runs import it, and there is
  no second transition function. It is plain Lean: no Veil, no Mathlib, no
  library of our own for transition systems.
- **Layers.** The model, the definitions of the properties, the proofs and the
  checker are separate. The model imports nothing. The checker imports no
  proof and no theorem imports the checker.
  `scripts/test_lean_model.py` checks this.
- **Theorems without bounds.** Every safety property of the life cycle is a
  theorem for every number of windows, attempts, keys, processes, faults and
  crashes. Each has a run of a variant that breaks it and runs in which its
  conditions are met, which the kernel evaluates.
- **The finite checks stay.** Their list, their expectations and their bounds
  in `specs/checks.json` are the ones of the Quint model. Only the tool
  changed. They are not needed for the theorems. They check the model: that
  the variants fail, that the situations can be reached, and that an instance
  has the states that it had.
- **Migration by comparison.** The Quint model was removed after both models
  had the same numbers of states in every instance that holds, the same
  verdict on every check, and accepted each other's traces
  ([results](../lean-verification.md#comparison-with-the-quint-model)).
- **What is not moved stays.** The TLA+ model, its configurations and
  Specular, and the other Quint models, keep running unchanged.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Keep the Quint model next to the Lean model | Two models of one thing that must be changed together. Quint adds nothing that the comparison did not show to be in the Lean model |
| Extend the Veil model | Its language is relational, the code cannot run against it, and the solver and its proof reconstruction are a large part to maintain |
| Only the finite checks in Lean | They say nothing above the bounds, which is the gap that Veil was for |
| Only the theorems | A theorem does not show that the model can reach the situations that matter, and the kept traces need a source |
| `native_decide` for the counterexamples | It trusts the compiler and adds an axiom. The kernel evaluates each run in well under a second |
| Move the TLA+ model in the same step | It has a clock, two streams, the lease together with the collector, and replayed commits. Each needs new state in the model and a comparison of its own ([what is next](../lean-verification.md#what-is-not-migrated)) |

## Consequences

- A change to the life cycle now changes a proof too. The invariant is split
  by subject (`Lifecycle/Proofs`), so that a change of one call touches one file.
- Liveness is not proved, as before: L-ARCH-1 and L-GC-1 stay tested. There is
  one theorem that the next window can always be published.
- A theorem about the model is not a theorem about the Go code. The link stays
  the replay of recorded runs and of sampled traces, and it is tested.
- CI needs elan in the `verify` job and in the release verification, and no
  longer needs Node.js there.
