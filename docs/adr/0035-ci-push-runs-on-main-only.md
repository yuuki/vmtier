# ADR 0035: CI push runs on main only

## Context

The `test`, `security` and `PostgreSQL fault qualification` workflows ran on
every push to any branch and on every pull request. A commit on the branch of
a pull request therefore started each workflow twice, once for the `push`
event and once for the `pull_request` event. On 2026-12-21 the commit ceb2c53
of `fix/mbt-multipart-lost-abort` ran all three workflows to completion on
the push, and again 54 minutes later when the pull request was opened.

The concurrency groups did not prevent this. `test` puts both runs in one
group, but only a pull-request run cancels a run in progress: a push run that
has finished, or that starts after the pull-request run, still runs.
`security` and `PostgreSQL fault qualification` put push runs in the group of
the ref and pull-request runs in the group of the pull-request number, so the
two runs never meet.

## Decision

These three workflows run on a push only to `main` and on a push of a tag.
Other branches run through their pull request. `Code Complexity` already ran
this way. The schedules and the runs on demand do not change.

This supersedes the clause of [ADR 0005](0005-release-artifacts.md) that runs
the release comparison "on every push in CI": it runs on every pull request,
on every push to `main` and on every tag.

## Consequences

- A commit on the branch of a pull request starts each workflow once.
- A branch without a pull request gets no CI run. Open a pull request (a draft
  is enough) or start the workflow on demand (`workflow_dispatch`) for it.
- `scripts/ci_changes.py` already selects the jobs of a pull request from the
  diff of its merge commit, so the job selection of [ADR 0032](0032-ci-jobs-by-changed-inputs.md)
  is unchanged.
