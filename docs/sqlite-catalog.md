# SQLite catalog, maintenance, and migration

For a stopped SQLite-to-PostgreSQL cutover preserving existing S3 objects, follow
the [PostgreSQL migration guide](postgres-migration.md). The source directory must
remain offline during import and its old supervisor must stay disabled afterward.

SQLite is the catalog backend for the single-owner [`serve` runtime](serve.md).
The service owns the repository, archive scheduler, and read RPC gateway for its
lifetime. Catalog initialization, backup, restore, inspection, and payload
verification are **offline operations**: stop `serve` before opening its state
directory with another command.

Use `catalog.type="sqlite"` with an explicit state path and ID for `serve`, `status`,
and `verify`. SQLite has no catalog HTTP API.

The [stage 1 validation](sqlite-catalog-validation.md) records the original repository
and offline-command checks. The [evidence index](evidence.md) links subsequent
implementation and recovery reports at their recorded revisions; older reports
do not qualify a new VM dependency pin. Remaining qualification and acceptance
work is tracked in the [first-release design](design.md).

## Choose an operation

| Task | Command | Blob-store access |
| --- | --- | --- |
| Create a new authority | `catalog init -config FILE` | None |
| Read the status and compare it with the configuration | `status -config FILE` | None |
| Read a bounded reference plan | `plan -config FILE -tenant T -start MS -end MS` | None |
| Scrub every referenced index and payload | `verify -config FILE` | Required |
| Create or restore a consistent backup | `catalog backup`, `catalog restore` | None; required with `catalog restore -check-objects` |
| Upgrade schema 1, 2, 3 or 4 state with the same VM pin | [`catalog upgrade`](#upgrade-an-earlier-schema) | None |
| Add tenants or sources | [`catalog add-streams -config FILE`](serve.md#add-tenants-or-sources) | None |
| Migrate stopped SQLite state to PostgreSQL | [`catalog import`](postgres-migration.md) with a PostgreSQL configuration | None; metadata-only import |

Every command takes the catalog directory and ID from the `catalog` section of
its configuration; the [command reference](commands.md#removed-names) maps the
earlier `-path DIR -id ID` commands. These commands require an offline SQLite directory. For a live SQLite service,
use `/ready` and `/metrics` instead. The examples below run from the repository
root. Relative paths resolve from the current working directory, including paths
inside configuration files.

## Build and initialization

Catalogs and packs also pin the VM release and revision. A dependency upgrade to a
new VM pin requires the [VM upgrade procedure](compatibility.md#codec-and-upgrades);
SQLite backup/restore does not change that compatibility contract.

Use normal bootstrap/build commands. Bootstrap downloads and verifies the pinned
`go-sqlite3 v1.14.53` module through the committed Go module checksums and
regenerates vendor files. CGO compiles bundled SQLite 3.54.1, so a C
compiler is required. The default build needs no separate SQLite service or system
SQLite library. See [third-party notices](../THIRD_PARTY_NOTICES.md).

Use a valid configuration for archive policy and blob location, such as the
[SQLite service example](../examples/serve-sakura.json).
The usual tenant/source, timing, and `lateness_enforced` checks apply. Initialization
does not prove capacity or enforce ingestion policy. Run [capacity preflight](preflight.md)
before binding the window policy. S3 credentials and connectivity
are not needed to initialize or inspect catalog metadata.

The configuration's `catalog` section names the new catalog's directory and ID.
This is a fragment of `serve.json`, not a complete configuration:

```json
{
  "catalog": {
    "type": "sqlite",
    "path": ".state/sqlite-catalog",
    "id": "catalog-sqlite-001"
  }
}
```

```sh
.bin/vmtier catalog init -config serve.json
.bin/vmtier status -config serve.json
```

Initialization binds the archive contract and normalized blob locator and creates
per-stream checkpoints at coverage start; it does not create archived coverage.
`serve` never initializes missing state. A different contract, ID, or blob locator
fails startup before the S3 client is opened.

Inspect a bounded reference plan with half-open millisecond timestamps, replacing
these example times with an archived interval:

```sh
.bin/vmtier plan -config serve.json \
  -tenant 1:2 -start 1791244800000 -end 1791266400000 \
  -max-windows 100 -max-packs 200
```

The result contains references and complete coverage end, **not metric query results
or an assertion that the requested interval is fully covered**. The service reader
applies age/coverage rules and verifies fetched object contents separately.

Every selection, including those of queries and `verify`, compares the stored
publication digest of each selected window with its bounds and pack references.
A difference is an error, also when the objects are already cached.

`status` and `verify` are available while `serve` is stopped:

```sh
.bin/vmtier status -config serve.json
.bin/vmtier verify -config serve.json
```

`status` prints the stored SQLite status and then compares its contract and blob
locator with the configuration; on a difference it exits unsuccessfully after
printing. `verify` performs a full historical payload scrub
through bounded selections, one logical time window at a time, including source
windows ahead of a tenant's minimum coverage. Neither command can bypass the state
directory's lifetime ownership lock. A full scrub can take significant time and
S3 requests; allow enough Hot headroom for maintenance and subsequent catch-up.

Default selection caps are 4,096 windows, 4,096 packs, and 16 MiB of descriptors.
Internal API maxima are 100,000 windows/packs and 64 MiB of plan budget. One window
has at most 1,024 references, each subject to 64 MiB data / 16 MiB index limits.
These are resource bounds, not performance guarantees.

## Migrate a JSON v2 catalog

This version cannot read a JSON v2 catalog. Import a JSON v2 catalog that
`v0.1.0-rc.4` wrote with that release, and then run `catalog upgrade` with the
current binary. A JSON v2 catalog of an earlier release has another VM pin and
cannot be converted: archive again into a new catalog. Both paths are in
[ADR 0017](adr/0017-remove-json-v2.md#migration-path). A window from
that import references one pack, which can be a zero-byte data pack for an empty
window. These windows stay valid and readable.

## Offline backup and restore

Stop all owners of the SQLite directory. A second offline command cannot open owned
state. Backup does not need S3 access. Restore needs it only with `-check-objects`,
which refuses a backup that references missing objects. Restore creates the catalog of
its configuration: here `restored.json` is a copy of `serve.json` with
`catalog.path=".state/restored-sqlite"` and the new `catalog.id="catalog-sqlite-003"`:

```sh
mkdir -p .state/backups
.bin/vmtier catalog backup -config serve.json -out .state/backups/catalog-001
.bin/vmtier catalog restore -config restored.json -backup .state/backups/catalog-001 -check-objects
```

Backup creates a fresh directory containing `catalog.db` and `metadata.json`.
SQLite `VACUUM INTO` creates the image; metadata records identity, generation,
contract, coverage, and checksum. Copy the complete backup to another failure
domain. A copy of a live database's main file may omit WAL contents.

Restore checks database length/checksum, schema, metadata, contiguous coverage,
publication digests, pack references, and the object ledger. A new ID and
nonexistent destination are required. Existing state is never overwritten. Restore
does not contact S3 (without `-check-objects`), scrub payloads, discover orphans, or recover commits missing
from an older backup. The restored ledger keeps the pending keys of attempts that
failed before the backup; [garbage collection](serve.md#garbage-collection) of the
restored catalog may delete them, which is safe because a stopped writer never
resumes an attempt. A backup of schema 1, 2, 3 or 4 is upgraded in the staging copy after
its checksum was verified; the backup itself is unchanged. Restore recomputes the
stream totals from the restored packs.
The [offline recovery suite](recovery-validation.md) exercises a real stock VM
restore, older-backup catch-up, and process crashes using local disposable objects.
It does not establish recovery from a physical disk or object-store disaster.

The restore configuration must preserve the saved contract and blob locator:
`catalog restore` refuses a configuration that differs from the backup, before it
creates anything. Once the old owner is
isolated, start `serve` with it. Its scheduler automatically resumes from restored coverage
and rearchives the missing suffix while Hot retention permits. `/ready` remains
unsuccessful until all required streams catch up. With a
[publication allowance](serve.md#monitoring-the-allowance) it succeeds earlier: wait
until every `vmtier_stream_archive_lag_seconds` is 0. Restoring the metadata alone
does not restore missing object bytes or expired Hot history.

A backup taken before a window compaction or a manual backfill becomes unusable for
the replaced windows once garbage collection deletes the superseded objects.
Without `-check-objects`, restore does not detect this: it succeeds with normal coverage, and
queries over those windows fail with `object not found`. Take a new backup after a compaction or
backfill, and keep `service.orphan_gc_min_age` longer than the age of the oldest
backup that may be restored ([operating rule](operations.md#backups-compaction-and-backfill)).
Keep the old service stopped, so that it deletes nothing during or after the check.

With `-check-objects`, the command requests one byte of every referenced object, one after another and within
the S3 limits of the configuration. If an object is missing, it creates nothing and
names the streams and the `[start,end)` ranges in epoch milliseconds that would fail; try
a newer backup. If the store does not answer, or refuses a request, the restore fails too. AWS S3
answers 403 instead of 404 for a missing key when the credentials lack
`s3:ListBucket`; the check then stops there with an access error. It
skips windows older than the configured `cold_retention`, which the restored service retires in
its first collection passes. To accept the loss and restore the other windows, omit the
flag, and read [what a lost range means](operations.md#backups-compaction-and-backfill) first. The check does not read contents; `verify -config restored.json` does, and
reads the whole archive, but it does not skip windows older than `cold_retention`.

Operational recovery still requires backup age plus restore/catch-up time to fit Hot
headroom. A backup cannot restore expired source history. Unsupported schema versions
are rejected.

## Upgrade an earlier schema

Schema 2 adds the object ledger used by [garbage collection](serve.md#garbage-collection)
and the stream starts and retired-window count used by [Cold retention](serve.md#cold-retention).
Schema 3 adds the object sizes of the ledger ([ADR 0011](adr/0011-object-sizes-in-the-ledger.md))
and the stream totals that capacity metrics read ([ADR 0012](adr/0012-stream-totals.md)).
Schema 4 adds the `windows_end` index used by [window compaction](serve.md#window-compaction)
and multi-window retention ([ADR 0015](adr/0015-window-compaction.md)).
Schema 5 adds the ledger's multipart `upload_id` column used to abort crash-left
S3 multipart uploads ([ADR 0018](adr/0018-s3-multipart-upload.md)). Schema 6 adds the
[range of the metric names of each pack](serve.md#packs-that-a-query-reads).
`serve` and the offline commands, `catalog backup` included, refuse a directory of schema 1 to 5
until it is upgraded explicitly. The upgrade keeps the catalog's VM pin
and refuses a catalog, or a backup, with another pin, such as those that
`v0.1.0-rc.3` created with `v1.155.0-cluster`; for those, follow
[upgrading from v1.155.0-cluster](compatibility.md#upgrading-from-v11550-cluster)
instead. Stop the service and take a backup with
the release that wrote the catalog (`old-vmtier` below) before installing this one,
then upgrade in place:

```sh
old-vmtier catalog backup -config serve.json \
  -out .state/backups/before-schema-6
.bin/vmtier catalog upgrade -config serve.json
```

The upgrade takes the directory lock, adds what the stored schema lacks (including
the `windows_end` index in schema 4, the ledger's multipart `upload_id` column
in schema 5 and the name ranges of packs in schema 6) and changes the schema version in one transaction, and prints the
status. Repeating it
verifies the state and recomputes the stream totals from the packs, which repairs
them if they ever drift. Publication metadata is unchanged; the stream totals are
filled from the committed packs. Objects left by attempts that
failed before schema 2 were never recorded and are not collected. Keys recorded
before schema 3 keep no size: `vmtier_catalog_unpublished_objects_unsized` counts
them until garbage collection forgets them. A release that predates the new schema
refuses the upgraded directory; to roll back, restore the backup under a new ID with
that release. This release also restores a backup of schema 1 to 5 with the same VM pin,
upgrading the restored copy.

## Repository behavior

- Explicit initialization, pinned catalog identity, and an exclusive state-directory
  lock. Missing, corrupt, wrong-ID, and unsupported-schema state are rejected.
- SQLite schema 6 with WAL, FULL synchronization, foreign keys, and one connection
  for short metadata transactions. S3 operations stay outside transactions.
- An object ledger: keys are recorded before upload, publication and compaction consume
  their records, and garbage collection claims and forgets the records of failed
  attempts and superseded or retired windows. A claimed key can no longer be published.
- Cold retention and compaction: a stream's windows are contiguous spans from its
  `start_ms`, which begins at the coverage origin and only advances when the oldest
  spans are retired; `retired_windows` counts retired base windows, so remaining base
  windows plus `retired_windows` never exceeds `generation`.
- Immutable archive contract and blob locator: an absolute local path or S3
  endpoint/region/bucket/prefix, without credentials.
- Atomic publication per tenant/source/window, with multiple packs or an explicit
  empty interval. Coverage is contiguous per stream; unrelated streams can advance.
- Expected-generation checks and idempotent replay, including after later commits.
  Different content for a committed window and reuse of published keys are rejected.
- Indexed, bounded tenant/time selection. The returned references outlive the short
  transaction because published objects are immutable and never deleted.
- Consistent backup, and restore to a fresh directory and new ID.

The repository's operations are `CreateSQLite`, `OpenSQLite`, `UpgradeSQLite`, `Status`,
`PublishWindow`, `Select`, the object ledger, `Backup`, and `RestoreSQLite`. Publication assumes the caller
has verified source completeness and uploaded objects. The catalog does not contact
VM or independently prove that an empty publication represents an empty source.

## Remaining scope

This is a single-host component requiring correct local filesystem locks and sync.
A directory lock does not exclude another host or directory targeting the same
bucket. This SQLite backend has no HA, distributed fencing, online backups, or
automatic restore. Use the [PostgreSQL service](postgres-catalog.md) for renewable
archiver ownership and multiple gateways, and the [stopped-writer importer](postgres-migration.md)
to preserve existing metadata and objects when moving between backends.

The repository and reader support multiple packs and independent streams. The
SQLite archiver publishes independently per tenant/source/window, rotates bounded
packs for nonempty windows, and emits zero packs for a verified empty window.
The service shares one S3 request budget across archival and reads. Current pack,
oracle, cache, and range evidence is in [implementation validation](implementation-validation.md),
and opt-in real `-retentionPeriod=24h` transition evidence is in
[natural Hot retention validation](retention-validation.md). Actual Sakura
compatibility, deployment ingress enforcement, multi-week retention compaction,
and larger workload qualification remain separate requirements.
