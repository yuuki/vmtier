# ADR 0029: The TLA+ publication model stays next to the life-cycle model

## Status

Accepted. It closes the question that
[ADR 0025](0025-compaction-and-backfill-in-the-lifecycle-model.md),
[ADR 0026](0026-multipart-uploads-in-the-lifecycle-model.md) and
[ADR 0027](0027-archiver-lease-in-the-lifecycle-model.md) left open (issue
#96).

## Context

`spec/VmtierPublication.tla` was the only model of the write path. The three
stages of issue #96 put compaction, backfill, multipart uploads and the
archiver lease into `specs/lifecycle.qnt`, the model that the Go code runs
against. The question was whether the TLA+ model can go.

After the three stages two things were in TLA+ only for no good reason: the
property S-OBJ-4 `ReferencedObjectsImmutable` had no Quint statement, and the
configuration `VmtierPublication_ReusedKeys.cfg` had no Quint variant (the
Quint model gave every attempt fresh keys by construction).

Other things are in TLA+ only because they are combinations: the lease
together with the collector, Cold retention, multipart uploads or a
backfill; a clock with a time to live; two streams; the same replacement
sent twice. In Quint each of them multiplies the states of an instance that
already takes minutes, and the Go tests could not run most of them (the
collector on PostgreSQL needs control of the database's clock).

## Decision

- **The two small gaps are closed.** `specs/lifecycle.qnt` states
  `ReferencedObjectsImmutable` as an invariant over a history variable that
  every step sets, as it does for `WindowsAppendOnly`, and it is part of
  `Safety` in every instance. The variant `lifecycle_retire_deletes_objects`
  (a retirement that removes the objects in its own step) must violate it
  while `PublishedObjectsDurable` holds: it is the defect that only this
  property sees.
- **Reused keys.** The model has the switch `FRESH_KEYS`, and its record
  step now refuses a key that has a record or is published, as
  `RecordPendingObjects` does (`RECORD_REFUSES_KNOWN`); the first version of
  this change lacked the refusal, and a review found it. The variant
  `lifecycle_reused_keys` derives the keys from the window and removes the
  refusal, as `VmtierPublication_ReusedKeys.cfg` removes the ledger: it must
  violate `PublishedObjectsDurable` and `ReferencedObjectsImmutable`, because
  an attempt overwrites a published object.
- **The TLA+ model stays.** Nothing is removed from
  `spec/VmtierPublication.tla` or its configurations, `make test-tla` and the
  `tla` CI job keep running, and the rule stays that a change to the lease,
  the upload, the publication, compaction or backfill transaction, garbage
  collection or retention updates both models.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Remove the TLA+ model now | The combinations above would be checked by nothing |
| Move every combination to Quint first | Large instances for combinations that the Go tests cannot run; the TLA+ model checks them in seconds today |
| Leave S-OBJ-4 and `ReusedKeys` in TLA+ only | Both are small in Quint, and the registry then has no property whose only formal statement is the TLA+ one |
| A Go check of S-OBJ-4 of its own | For a key that stays published, the tests compare the bytes of its object with the checksum in its catalog row after every step (S-OBJ-1). A change of an object in the step in which its key leaves the catalog would be a store call that the model's step does not have, which the comparison with the model reports (R-LIFE-1); no catalog call can touch the store |

## Consequences

Two models state the write path, and a change must update both. What only the
TLA+ model has is listed in `docs/verification.md` ("What only the TLA+
model has"); each item there is a possible later addition to the Quint
model, and the list is what a later decision to remove the TLA+ model must
go through.

`ReferencedObjectsImmutable` adds one history variable that is false in
every reachable state of an instance that passes, so the numbers of states
of the instances do not change.
