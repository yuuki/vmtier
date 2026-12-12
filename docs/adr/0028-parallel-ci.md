# ADR 0028: Parallel CI

## Context

In [PR #99's test run](https://github.com/yuuki/vmtier/actions/runs/48927723683)
the workflow took 31 minutes including queue time. The longest job was
Quint on the life-cycle model at 29m10s. The combined Go and E2E job took
26m13s, verification took 17m52s and Quint on cold reads took 16m02s.

## Decision

Partition the two longest models by manifest position across four and
three runners respectively. Keep the local concurrency of two checks per
runner. Each check keeps its backends, bounds, seed and expected outcome.
On pushes and pull requests, run the trace checks alongside two groups of
mutants. Each group starts from the full set of baseline suites on the
unmodified code. See [verification](../verification.md#ci).

Build one set of binaries per workflow run. Run the following five E2E
groups on separate runners so that processes and databases are isolated.

| Group | Suites |
| --- | --- |
| local | Workload, SQLite local, recovery, result cache, normalization, replicated ingress |
| serve-s3 | S3 with the default index |
| serve-s3-json | S3 with the JSON index |
| postgres-ha | PostgreSQL HA |
| postgres-migration | SQLite to PostgreSQL |

Run the Go tests with their own PostgreSQL service alongside the build.
Keep the catalog harness with the tests because it compiles a Go test
binary from the vendor tree. Rename the `mvp` check to
`Go and E2E checks` to describe its aggregate result. Preserve the [combined evidence archive](../testing.md#ci-evidence).
Release qualification continues to use its own verified artifacts.

The first [parallel PR run](https://github.com/yuuki/vmtier/actions/runs/48945477302)
took 31m58s. Its [branch push](https://github.com/yuuki/vmtier/actions/runs/48945364966)
ran concurrently. The PR build started 12m52s after the workflow started,
and the 14-second evidence job waited 4m23s after its prerequisites passed.
For a same-repository PR to the default branch, share the source branch's
concurrency group. A PR run can cancel an overlapping branch push run.
A push arriving during a PR run waits instead. This keeps both triggers
and gives priority to testing the merge. Forks and PRs to other bases keep
separate groups by PR number.

## Consequences

More runners, repeated tool setup and artifact transfers can increase
total runner minutes and queueing. Compare elapsed time from workflow
start to completion on pull requests, and examine job durations separately
to distinguish queueing from execution. The artifact transfers are confined
to the same workflow run.
