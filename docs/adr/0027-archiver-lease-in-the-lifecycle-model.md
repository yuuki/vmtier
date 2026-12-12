# ADR 0027: The archiver lease in the life-cycle model

## Status

Accepted. It extends [ADR 0024](0024-lifecycle-verification-path.md),
[ADR 0025](0025-compaction-and-backfill-in-the-lifecycle-model.md) and
[ADR 0026](0026-multipart-uploads-in-the-lifecycle-model.md), and is the last
of the three stages of issue #96. Nothing is removed from
`spec/VmtierPublication.tla`: whether the TLA+ model goes is a separate
decision, to be taken when the three stages are reviewed.

## Context

With a PostgreSQL catalog several vmtier processes may run, and one of them
archives: the holder of the archiver lease
([ADR 0004](0004-postgresql-catalog.md)). An acquisition hands out a fencing
token, and the publication and the compaction transaction commit only while
the lease row still has the holder's owner name and token and has not
expired on the database's clock. The two properties, S-LEASE-1
MonotoneFencing and S-LEASE-2 TokensUnique, were stated in TLA+ only. The
life-cycle path ran on the SQLite catalog, which has one owner process and
no lease.

## Decision

- **The lease in the model.** `specs/lifecycle.qnt` gains the lease row (its
  owner, the last token, whether it is live), the token that each archiver
  process holds, and one step for each call: `leaseAcquire`, `leaseRenew`,
  `leaseRelease`. The model has no clock. `leaseExpire` is the moment at
  which the database's clock passes the expiry, and nothing tells the
  holder. A pass of an archiver, and a compaction pass under the lease of an
  archiver, carry the token that the process holds when the pass starts, and
  their commit requires that the row still has it.
- **Fencing as an invariant.** `MonotoneFencing` is a statement about the
  order of commits. As for `WindowsAppendOnly`, every commit updates a
  history variable (the newest token of a commit, and whether a commit came
  after one with a newer token), and the invariant is on that variable.
- **The lease check and the exclusive lease as invariants of their own.** A
  review removed seven parts of the lease from the model one at a time (the
  expiry, the owner and the token in the lease check, the guards of the
  three calls): `MonotoneFencing` and `TokensUnique` caught one. The model
  now also states `CommitsUnderLease` (S-LEASE-3: every commit happens
  while the row is live and names the committing process and its token) and
  `LeaseExclusive` (S-LEASE-4: a live lease ends only by its owner's release
  or by its expiry, and one that ended becomes live only with a newer
  token). Both are history variables that read the row itself, not the
  definitions of the guards. The Go tests read the row after every commit
  and before and after every lease call.
- **A process acquires when it has drained.** `runArchiveLeadership` waits
  for its archive work to end before the loop acquires again. The model and
  the tests require the same: an acquisition and a release need a process
  without a pass in flight. The first recorded runs showed the need: the
  model rejected a run in which a process released a newer lease while a
  compaction under its older one was in flight.
- **A failed renewal drains, then releases.** After a renewal that was
  refused, that failed or whose reply was lost, the loop keeps its lease,
  ends its work and calls `ReleaseLease`. The first version of the model
  dropped the token at the failed renewal, so it forbade a call that the
  loop always makes; a review found it. The model was wrong, not the code:
  it now has a draining process that starts no pass and releases, and the
  release of a lease that is still valid clears the row.
- **Variants.** Publication without the lease check and compaction without
  it must violate `MonotoneFencing` (as `VmtierPublication_NoFencing.cfg` and
  `VmtierPublication_CompactNoFencing.cfg`); the first must keep the catalog
  consistent (as `VmtierPublication_NoFencingCatalog.cfg`), and both must
  violate `CommitsUnderLease`. An acquisition that hands a token out again
  must violate `TokensUnique`, and one that takes the live lease of another
  process must violate `LeaseExclusive` and nothing else.
- **The real PostgreSQL catalog in the tests.** The simulated world can have
  a PostgreSQL catalog (`catalog.Postgres`) in a schema of its own, with the
  directory store. Two archiver processes of the test make the lease calls
  through a wrapper (`simtest.Leases`), and every pass gets the view of the
  catalog for the lease of its process (`Postgres.Fenced`). The lease has a
  time to live of one hour on the database's real clock, and a `leaseExpire`
  step moves its expiry into the past with one SQL statement of the test.
- **Where the database comes from.** The tests read
  `VMTIER_TEST_POSTGRES_DSN` and are skipped without it, as the other
  PostgreSQL tests are (the lease traces of `TestLifecycleTraces` each
  report the skip). `scripts/with_postgres.py` runs a command with the
  variable: it starts a temporary server from a local installation, or a
  container, when the variable is not set, and fails when it can do neither.
  The server listens on a Unix socket in a private directory only and is removed also when the script is
  terminated. `make test-mbt`, `make test-dst`, `make test-trace-validation`
  and `make test-mutation` use it, so `make verify` checks the lease or
  fails; the CI job that has no database service relies on the PostgreSQL
  installation or the docker of its runner image.
- **No collector on PostgreSQL.** The PostgreSQL ledger takes its record
  times from the database's clock, which the test does not control: a claim
  takes the keys that are old enough on that clock. The instances with the
  lease have no collector and no Cold retention, and the tests do not compare
  the order of the record times there.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| A clock in the model, as `dbNow` in TLA+ | The lease check depends on one fact, whether the row is live; the step `leaseExpire` states it without the bounds on the time |
| Run the service's leadership loop (`runPostgresArchiveLoop`) | It is in `cmd/vmtier` (package `main`) and drives real timers and a whole archive loop; the test drives the three lease calls itself and states the loop's two rules (drain before the next acquisition; after a failed renewal, start no pass and release) as conditions of its steps. The loop has tests of its own in `cmd/vmtier` |
| A fake catalog with a lease | The checks under test are SQL in `internal/catalog/postgres*.go`; a fake would test its own copy |
| Skip the lease tests where no database is set, everywhere | `make verify` would pass without having checked the lease, and its mutants would survive; the helper script makes the database part of the check |
| A database service in the `verify` CI job | A change must not edit the workflows to be accepted |
| The collector and Cold retention on PostgreSQL | They need control of the database's clock (a function that the catalog reads instead of `clock_timestamp()`), which is a change of production code |
| Remove the TLA+ model now | A separate decision, to be taken when the three stages are reviewed |

## Consequences

S-LEASE-1 to S-LEASE-4 are now model checked for two small instances and
tested on executions of the PostgreSQL catalog. The mutants of
`specs/mutants.json` in `AcquireLease`, `RenewLease`, `ReleaseLease`,
`validateLease` and the lease checks of `publishWindow` and
`compactWindowsTx` each fail a named check. That is a statement about these
mutants, not about every change: the comparison of the token cannot decide
anything under the rules above (a process never has a pass under an older
token of its own), and an expiry inside a transaction is not on the path
(`docs/verification.md`, "Limits").

The first runs found one difference between the catalogs:
`RecordPendingObjects` of PostgreSQL stamps every key at its own statement,
so the two keys of one attempt can have record times one millisecond apart,
where SQLite gives them one time (and two attempts can share one time). A
claim may then take one key of an attempt and not the other; the model has
that order of events already (a claim of one key at a time,
`lifecycle_batch_one`), so we judge it no defect. This is an argument: no
test of this path runs a claim on PostgreSQL.

Outside the path: the service's loop that acquires, renews and releases; a
process that stops while it holds the lease and returns with a new owner
name; the collector, Cold retention, backfill and multipart uploads on
PostgreSQL; PostgreSQL failover. `docs/verification.md` lists the limits.

The lease is now stated in two models. Until the TLA+ model is removed, a
change to it must update both.
