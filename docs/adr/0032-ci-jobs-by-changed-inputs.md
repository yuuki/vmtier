# ADR 0032: CI jobs by changed inputs

## Context

Every push and pull request ran all 27 jobs of the `test` workflow. In three
runs on `main` on 2026-12-20 and 2026-12-21 the jobs used about 190 runner
minutes each. The model checks used about 117 of them: `quint` 94 (ten
runners), `tla` 7 to 11, `veil` 8 to 12 and `lean` under one. The two
`mutation` jobs used 22 and `verify` 5 to 8.

`tla`, `quint` and `veil` read only a model, its runner and the pinned
tools. They do not read the Go code, so a change to the code alone gives the
result of the last run again. Of the last 50 commits, 12 changed a Quint
model or its runner, 6 the TLA+ model and 4 the Veil model; 16 of the 27
commits that changed Go code changed no model. The mutants
(`specs/mutants.json`) read the Go code and its tests, not the models: the
Go tests name the files of `specs/` only in comments.

## Decision

On a push or a pull request, run a job only when the changed files can
alter its result. `scripts/ci_changes.py` maps the changed files to the
jobs, and [verification](../verification.md#ci) lists the mapping.

- `tla`, `veil` and each model of `quint` run when their model, their runner
  or the pinned tool changes. A change to one Quint model runs the runners
  of that model only.
- `mutation` runs unless the change touches only documentation and models.
- `lean` always runs: it takes 20 seconds. `verify` always runs: it is the
  check that compares the life-cycle model with the code.
- Every job runs on the weekly run, on a run on demand, for a tag or a new
  branch, after a change to the workflow, the `Makefile` or the selecting
  script, and when the changed files cannot be determined.
- `Model and mutant checks` reports one result for the selected jobs.

No check, backend, bound, seed, expectation or mutant changes. The matrix
of `quint` moves from the workflow to `scripts/ci_changes.py`;
`scripts/test_ci_changes.py` checks that the full matrix runs every check of
`specs/checks.json` with every backend once, and that the workflow takes its
conditions from the script.

## Consequences

A pull request that changes only Go code uses about 70 runner minutes
instead of 190, and one that changes only documentation about 50.

A failure with a cause outside the repository, such as the download of a
pinned tool or a new runner image, shows on the weekly run or on the next
change to a model, not on the next push. The weekly run therefore has to
stay green: its `verify` job failed on 2026-12-17, when Node.js ran out of
memory in `make test-mbt MBT_TRACES=1000`. This decision does not repair
that.

The mapping is a list of inputs that a person keeps. A new input of a
runner that is missing from the list lets a change skip its check until the
weekly run. A `.qnt` file that the matrix does not name selects every model,
and the test fails until the matrix names it.

A required status check must name `Model and mutant checks`, not `tla`,
`quint`, `veil` or `mutation`.

The release workflow is unchanged: `verification` in `release.yml` runs its
checks for every release.
