# ADR 0014: Retired keys age from after their retirement commits

## Status

Accepted. It changes how the PostgreSQL catalog records the time of a retired
key; the schema and the SQLite catalog are unchanged.

## Context

[ADR 0007](0007-cold-retention.md) lets garbage collection delete a retired
window's objects once the retired key is `MinRetiredObjectAge` (10 minutes) old
by the catalog's clock, because a query that selected the window before its
retirement reads for at most the gateway's 30-second request cap.

On PostgreSQL, `RetireWindows` recorded each retired key with
`clock_timestamp()` when its `INSERT` ran, inside the retirement transaction.
Queries select plans in their own REPEATABLE READ snapshots and keep seeing the
window until that transaction commits. A commit that comes late (a synchronous
standby that does not answer, a stalled process, a long lock wait) therefore
counted towards the key's age while queries could still select the window. With
a delay of more than `MinRetiredObjectAge` minus the request cap, garbage
collection could delete an object that a query, still within its request cap,
was about to read. The query then failed on the missing object.

The Quint model [`specs/coldread.qnt`](../../specs/README.md) found this once
it split the retirement into the transaction's start and its commit (check
`coldread_record_before_commit`). SQLite is not affected: its one connection
runs no query between a retirement's statements and its commit.

## Decision

- The PostgreSQL retirement transaction records retired keys with an unsettled
  time, `9999-12-31T23:59:59.999Z`. A claim never takes a key whose time lies
  ahead of the database clock.
- After the commit, `RetireWindows` settles them in a separate transaction: it
  sets the time of every retired key that is still unsettled, or dated ahead of
  the database clock, to the database clock. The age therefore starts at a
  time after the commit.
- If that transaction fails or the process stops after the commit, the keys
  stay unsettled: `ClaimUnpublishedObjects` settles them first, and claims them
  only `MinRetiredObjectAge` later.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Only re-record the time after the commit | A claim between the commit and the re-record, or a failure in between, still ages the key from inside the transaction |
| Bound the retirement transaction's duration | Commit latency is not bounded by statement timeouts, and the bound would be a new timing assumption |
| A new ledger state for unsettled keys | Changes the state vocabulary that backups, imports and metrics use; the time column already expresses "not yet aged" |
| PostgreSQL commit timestamps | Need `track_commit_timestamp`, a server setting the catalog cannot require |

## Consequences

A retired key on PostgreSQL becomes claimable `MinRetiredObjectAge` after its
retirement commits, or after the next claim when the settle step did not run.
Retired objects may stay up to one more garbage collection pass. Earlier
releases read the unsettled time as a time far in the future and never claim
such a key; a catalog that such a release collects keeps those objects until a
release with this change settles them. Ledger records keep their schema; the
unsettled time appears in `pending_objects.created_ms` only between a
retirement's commit and its settle step.

The remaining timing assumption of ADR 0007 is the clocks': the catalog's
clock must not step ahead of a gateway's by more than `MinRetiredObjectAge`
minus the request cap between a retirement and the end of a query that
selected the window before it. `specs/coldread.qnt` checks both: with the
settle step, no late commit lets a planned object disappear; a clock jump
within that margin is safe and a larger one is not.
