# ADR 0036: No model checks on a release tag

## Context

The `verification` job of `release.yml` ran the checks of
`specs/lifecycle.qnt` after `make verify` and the simulation, with a limit of
60 minutes. The run for `v0.1.0-rc.6` passed that limit during the model
checks, so nothing was released. A push of a tag also started every model
check of the `test` workflow.

A model check reads only its model, its runner and the pinned tools
([ADR 0032](0032-ci-jobs-by-changed-inputs.md)). A run on a tag repeats the
result of an earlier run on the same files.

## Decision

A push of a tag runs no model check:

- `verification` in `release.yml` no longer runs `make test-quint`.
- `scripts/ci_changes.py` selects no `tla`, `quint` or `veil` job for a push
  of a tag.

The checks that compare the model with the code stay: the kept traces, the
crash tests, `make verify` with 300 traces and 2,000 simulation seeds in the
release, and the mutants on the tag. The model checks still run on a pull
request or a push to `main` that changes their inputs, weekly, and on demand.

This supersedes the clause of ADR 0032 that selects every job for a tag, as
far as the model checks are concerned, and the statement there that the
release workflow is unchanged.

## Consequences

- A release no longer waits for a model check.
- No gate of the release checks a model. A model check that failed on `main`
  or on the weekly run does not stop a tag. Whoever cuts a release must look
  at those runs, or start the `test` workflow on demand for the commit.
