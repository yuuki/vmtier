# ADR 0037: No mutants or large simulation in the release

## Context

After [ADR 0036](0036-no-model-checks-on-release-tags.md) removed the model
checks, the `verification` job of `release.yml` still passed its limit of 60
minutes. On the run for `v0.1.0-rc.7` the kept traces and crash tests took 2
minutes, the model traces and trace validation about 16, the mutants about 20,
and the simulation of 2,000 seeds had not ended after 23 minutes, when the job
was stopped. The same push of the tag ran the mutants in the `test` workflow,
on two runners, in 7 minutes.

## Decision

`verification` in `release.yml` runs the kept traces, the crash tests and
`make verify-traces MBT_TRACES=300`. It no longer runs the mutants or
`make test-dst DST_SEEDS=2000`.

## Consequences

- The job should take about 20 minutes.
- The mutants run on the tag in the `test` workflow. `publish` does not wait
  for that workflow. Whoever publishes the draft must confirm that it passed.
- A release runs only the fixed and regression simulation seeds. The weekly
  `verify-deep` run keeps 5,000 seeds, on the commit of `main` at that time.
  A defect that only a new seed finds can reach a release before that run.
