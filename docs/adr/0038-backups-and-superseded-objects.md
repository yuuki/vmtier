# ADR 0038: Backups and the objects that compaction and backfill supersede

## Status

Accepted (#140): the operating rule below, and `catalog restore -check-objects`,
which is implemented. Without the flag, restore behaves as before. No schema or
stored format changes.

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
3. Restore a SQLite backup with `-check-objects`. After a PostgreSQL recovery, or
   to check contents as well, run `verify` before serving. `verify` does not skip
   windows past `cold_retention` and stops at the first missing object, so with
   Cold retention it is conclusive only after those windows were retired.
4. Stop every process of the old catalog before the restore, and keep them
   stopped: its ledger holds keys that the restored catalog references.

Rule 2 is sufficient on its own for compaction and backfill. An object that a
backup references is superseded after the backup was taken, and it then waits at
least the minimum age. A backup younger than the minimum age therefore still has
all of these objects, provided that the catalog's clock does not step forward.
Rule 1 alone keeps the newest backup usable only until the next replacement's
objects are deleted. Rule 3 detects a violation, but does not repair it.

`catalog restore -check-objects` must meet these requirements:

- It creates the catalog only if every object that the backup references exists.
  Otherwise it creates nothing and names the affected streams and time ranges.
  When none of the checked objects exists, the error also asks to check the store.
- An answer that does not tell whether an object exists (a timeout, a refused
  request, an absent local store directory) fails the restore. It never counts as
  missing or as present. Losses found before it are still reported. The S3 adapter
  treats every 404 for a key as a missing object, as it does for queries.
- Windows that the configured `cold_retention` retires in the first collection
  passes are not checked: their objects may be gone by design (ADR 0007), and a
  backup with such windows is usable.
- An empty data pack, which a window imported from a JSON v2 catalog can
  reference, exists like any other object.
- It reads at most one byte of each object, outside any catalog transaction and through
  the configured S3 budget. It checks existence, not contents; `verify` does that.
- Without the flag, restore does not contact the store. An operator can therefore
  still restore a damaged backup on purpose, with the consequences that
  [operations](../operations.md#backups-compaction-and-backfill) lists, or restore while the store is down.

The formal models do not cover restore, so no model changes; the tests
`TestCatalogRestore*` and `TestObjectCheck*` in `cmd/vmtier` check the
requirements on a local store, and the empty object also on a fake S3 server.

## Alternatives for tooling

| Option | What it gives | Cost and limits |
| --- | --- | --- |
| A. The rule only | Prevents the loss when followed | Nothing reports a violation before a query or `verify` fails |
| B. `catalog restore` always prints a warning | Reminds the operator at the right moment | It cannot tell whether this backup is affected: the backup records neither its time nor later replacements, and restore does not contact the store. A warning on every restore is soon ignored |
| C. `catalog restore` checks on request that every referenced object exists (**chosen**) | Tells which windows are lost before a restored catalog is created, so that the operator can try a newer backup | A new flag and store access for that flag only. One request per object, sent one after another within the S3 budget: about a minute for 4,320 objects if the store answers fast enough for 80 requests/s, longer otherwise. Detects, does not prevent. SQLite only; PostgreSQL keeps using `verify` |
| D. Delete superseded objects only after a recorded backup | Prevents deletion before a newer backup exists | A schema change on both backends. PostgreSQL backups run outside vmtier, so they need a new command to acknowledge them. A recorded backup may never have reached another failure domain, and backups older than the recorded one still break. When backups stop, superseded objects accumulate |

C answers the operator's question, whether this backup is usable, and leaves the
default restore without store access. `verify` answers it too, but only after the
restore; it reads every byte and stops at the first missing object. D is the only option that enforces anything, but it
protects only the newest recorded backup, which rule 2 covers through
configuration. Reconsider D if operators cannot bound the age of their backups
by `720h`.

D would also change the deletion protocol and its models.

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
  ([specs](../../specs/README.md)). The two tests above are the regression of the
  defect.
- The check is only as current as its last request: a collector that still runs on
  the old catalog can delete objects afterwards. Stop it first.
