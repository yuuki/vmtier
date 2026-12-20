# ADR 0031: Specular on the existing TLA+ model, and trace validation against it

## Status

Accepted.

## Context

`spec/VmtierPublication.tla` is checked by TLC, but the Go code never ran
against it ([ADR 0029](0029-tla-model-stays.md)): the code runs against
`specs/lifecycle.qnt`, and the TLA+ model alone has the lease together with
the collector, Cold retention, multipart uploads and backfill. A model that
no execution of the code is compared with can drift from the code without
any check failing.

[Specular](https://github.com/specular-org/Specular) finds bugs in system
code with coding agents: they write or adopt a TLA+ model, model-check it,
validate recorded runs of the code against it and reproduce violations as
tests. With `--byom` it starts from a model that the project supplies. Its
agents run without permission prompts, take hours, and are billed by the
agent's provider.

## Decision

- **The canonical model is not changed and not copied by hand.** Derived
  modules live in `spec/specular/` and `EXTENDS` the canonical module.
  `scripts/specular.py byom` writes the directory that Specular takes: byte
  copies with a manifest of SHA-256 digests. `spec/specular/README.md` lists
  every difference of a derived module with an identifier, its reason and
  its evidence.
- **Trace validation against the TLA+ model needs no agent.**
  `spec/specular/VmtierPublicationTrace.tla` and `scripts/specular_trace.py`
  check the runs that the existing simulation tests record
  (`internal/simtest`) against the canonical `Next`. No production code is
  instrumented and no new harness is written: the recorded traces, the kept
  witnesses and the mutants of `specs/mutants.json` are reused.
- **A run that the canonical model rejects is not repaired by weakening.**
  The search is made with the canonical steps first. A step of the code
  that the model lacks is added only to the derived module
  `VmtierPublicationImpl`, with a witness that reaches it and with the
  canonical invariants and negative controls model-checked again
  (`make specular-model`).
- **Runs with agents are explicit.** `make specular-run`,
  `specular-baseline` and `specular-diff` refuse to start without
  `SPECULAR_AI=1`. No target of `make check`, `make verify` or the CI
  workflows starts an agent or needs a login. Specular is pinned to a
  release by version and SHA-256 digest (`Makefile`), installed into
  `.cache/`, and keeps its runs outside the checkout.
- **A model that a Specular run changed is audited by a script** before
  anyone adopts it: `scripts/specular.py audit` reports every changed file
  and fails when an invariant, a property, a step of `Next`, a bound or an
  expected outcome is gone or an `ASSUME` was added.

## Consequences

- The TLA+ model is now compared with executions of the code: 52 kept
  traces on every `make test-specular`, and fresh simulated runs with
  `make test-specular-traces`. This is testing of recorded runs, not a
  proof about the code.
- Two abstraction gaps of the TLA+ model were found by the first runs and
  are recorded as D-1 and D-2. The canonical model keeps its coarser steps;
  whether to move the two steps into it is a separate decision with its own
  commit ([docs/specular.md](../specular.md)).
- The projection from the code's state to the model's is new trusted code.
  Negative controls and the mutant verdicts (`spec/specular/mutants.json`)
  check that it rejects defects, and they show which defects it cannot see.
- The workflows are not changed by this ADR. A maintainer adds the job for
  `make test-specular` (Java only, about two minutes) outside the agent.
