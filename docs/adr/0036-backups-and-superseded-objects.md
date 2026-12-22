# ADR 0036: Backups and the objects that compaction and backfill supersede

## Status

The operating rule below is accepted and documented (#140). It changes no
behavior, command or schema. The follow-up under
[Options for tooling](#options-for-tooling) is a proposal, not a decision.

## Context

[Window compaction](0015-window-compaction.md) and
[manual backfill](0023-manual-backfill.md) replace the packs of published
windows. The superseded objects move to the object ledger as `retired`, and
garbage collection deletes them no earlier than `max(orphan_gc_min_age, 10m)`
after the replacement commits. That wait was chosen for queries in flight,
which end within 30 seconds. A catalog backup is a reader that lives much
longer: one taken before the replacement still references the superseded
objects and does not know the packs that replaced them.

After the deletion, restoring such a backup succeeds and `status` reports the
usual coverage, but every query over a replaced window fails with
`object not found`. The query never returns an empty result. The samples still
exist in the new packs, but no catalog that the operator restores references
them, and the catalog cannot be rebuilt from an object listing. The restored
service does not archive the range again either, because its coverage already
includes it. [ADR 0007](0007-cold-retention.md) records the same hazard for Cold
retention, where the data was due for deletion; here it is meant to be kept.

What was checked:

| Case | Evidence |
| --- | --- |
| Compaction, SQLite, local store | Reproduced: `TestCompactionInvalidatesOlderBackupAfterCollection` |
| Manual backfill, SQLite, local store | Reproduced: `TestBackfillInvalidatesOlderBackupAfterCollection`; only the replaced window fails |
| Compaction, PostgreSQL 16 point-in-time recovery, local store | Reproduced once by hand on 2026-12-22 (base backup, archived WAL, recovery to a restore point before the compaction); no test in the repository repeats it |
| Manual backfill, PostgreSQL point-in-time recovery | Not reproduced. Expected from the code: a backfill runs the compaction transaction |
| S3 store | Not reproduced. The collector and the reader use the same store interface |

The tests also check the two cases that must keep working: an older backup
while the superseded objects are younger than the minimum age, and a backup
taken after the replacement.

## Decision

Document an operating rule for every deployment that compacts or backfills and
collects garbage:

1. Take a new backup after a compaction or a backfill, before garbage collection
   deletes the superseded objects.
2. Keep `service.orphan_gc_min_age` longer than the age of the oldest backup, or
   the oldest PostgreSQL recovery target, that may be restored. Measure that age
   when collection stops, so include the time to notice a failure and stop
   the old service. The default is `24h` and the maximum `720h`.
3. After a restore, run `verify` before serving from the restored catalog.

Rule 2 is sufficient on its own for compaction and backfill. An object that a
backup references is superseded after the backup was taken, and it then waits at
least the minimum age. A backup younger than the minimum age therefore still has
all of these objects, provided that the catalog's clock does not step forward.
Rule 1 alone keeps the newest backup usable only until the next replacement's
objects are deleted. Rule 3 detects a violation, but does not repair it.

## Options for tooling

| Option | What it gives | Cost and limits |
| --- | --- | --- |
| A. The rule only | Prevents the loss when followed | Nothing reports a violation before a query or `verify` fails |
| B. `catalog restore` always prints a warning | Reminds the operator at the right moment | It cannot tell whether this backup is affected: the backup records neither its time nor later replacements, and restore does not contact the store. A warning on every restore is soon ignored |
| C. `catalog restore` checks on request that every referenced object exists (**recommended**) | Tells which windows are lost before a restored catalog is created, so that the operator can try a newer backup | A new flag and store access for that flag only. One request per object on the shared S3 budget: about a minute for 4,320 objects at 80 requests/s. Detects, does not prevent. SQLite only; PostgreSQL keeps using `verify` |
| D. Delete superseded objects only after a recorded backup | Prevents deletion before a newer backup exists | A schema change on both backends. PostgreSQL backups run outside vmtier, so they need a new command to acknowledge them. A recorded backup may never have reached another failure domain, and backups older than the recorded one still break. When backups stop, superseded objects accumulate |

C is recommended as the next step. It answers the operator's question, whether
this backup is usable, and leaves the default restore without store access. `verify`
already answers it, but only after the restore; it reads every byte and stops at the
first missing object. D is the only option that enforces anything, but it
protects only the newest recorded backup, which rule 2 covers through
configuration. Reconsider D if operators cannot bound the age of their backups
by `720h`.

C and D change the command line, and D also the schemas and the deletion protocol
with its models, so neither is implemented without a separate decision.

## Consequences

- A longer `service.orphan_gc_min_age` keeps every collected object longer:
  superseded ones, those of failed attempts, and those that Cold retention
  retired. Compaction and backfill temporarily store the data twice.
- The minimum age applies when garbage collection claims an object, not when the
  object is superseded. Raising it protects superseded objects that are not yet
  claimed; lowering it exposes them at the next pass.
- A backup older than `720h` cannot be protected by the setting while garbage
  collection runs.
- Any catalog that shares objects with a compacted or backfilled one is exposed
  in the same way: the source kept after a restore or after an import into
  PostgreSQL, and the copy. Earlier documentation said that such a catalog loses
  objects only to Cold retention; that was wrong and is corrected.
- `catalog backup` and `catalog restore` stay outside the formal models
  ([specs](../../specs/README.md)). The two tests above are the regression.
