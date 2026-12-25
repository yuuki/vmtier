# Command reference

Build `.bin/vmtier` using [getting started](getting-started.md). Commands have
two levels ([ADR 0016](adr/0016-two-level-commands.md)); the table reflects
dispatch in [`cmd/vmtier`](../cmd/vmtier). `vmtier -h` and `vmtier catalog -h`
list commands with their flags, and `vmtier COMMAND -h` describes the flags of
one command; help prints to standard output and exits zero. Each
command rejects flags that it does not define. `version` prints the build
version and commit, Go version, catalog schema versions, and pinned VM versions.

The configuration names the catalog: every command except
`version` takes the backend, the path or DSN, and the catalog ID from the
`catalog` section of `-config FILE`.

| Command | Backend and purpose | Procedure |
| --- | --- | --- |
| `serve -config FILE` | SQLite or PostgreSQL: scheduler, read RPC, health and metrics | [SQLite](serve.md), [PostgreSQL](postgres-catalog.md) |
| `compact -config FILE` | SQLite (offline) or PostgreSQL (fenced lease): compact aligned published windows into wider spans | [Compaction](serve.md#window-compaction) |
| `backfill -config FILE -start MS -end MS` | SQLite (offline) or PostgreSQL (fenced lease): add samples written to Hot after publication to published windows; optional `-tenant T -source S -dry-run` | [Manual backfill](operations.md#manual-backfill) |
| `audit -config FILE -start MS -end MS` | SQLite (offline) or PostgreSQL (online), read-only: compare the series of published windows with those that Hot lists; optional `-tenant T -source S` | [Audit](operations.md#audit-the-series-of-published-windows) |
| `history-overlap -config FILE -plan FILE -generation ID -tenant T -source S -start MS -end MS -closed (-save FILE \| -compare FILE)` | Compare adjacent restores or the final restore and live Hot before import | [Procedure](adr/0030-bootstrap-from-vmstorage-backups.md#compare-before-confirming-the-plan) |
| `import-history -config FILE -plan FILE -generation ID [-check]` | Offline import into a new SQLite or PostgreSQL catalog | [Procedure](adr/0030-bootstrap-from-vmstorage-backups.md) |
| `preflight -config FILE -start MS -end MS` | SQLite/PostgreSQL candidate policy: verify one source window without publication | [Preflight](preflight.md) |
| `shards -config FILE` | SQLite/PostgreSQL candidate policy, reads only the source: propose the shards of a source, or measure the configured ones; optional `-source S -date YYYY-MM-DD -max-series N -replication-factor N` | [Choose the shards](serve.md#choose-the-shards) |
| `status -config FILE` | Catalog status (SQLite offline, PostgreSQL online) | [SQLite](sqlite-catalog.md), [PostgreSQL](postgres-catalog.md) |
| `plan -config FILE -tenant T -start MS -end MS` | SQLite/PostgreSQL bounded reference plan; optional `-max-windows N -max-packs N` | [Inspection](sqlite-catalog.md#build-and-initialization) |
| `verify -config FILE` | Read and validate every referenced object and native block | [SQLite](sqlite-catalog.md), [PostgreSQL](postgres-catalog.md) |
| `catalog init -config FILE` | Explicit SQLite or PostgreSQL initialization | [SQLite](sqlite-catalog.md#build-and-initialization), [PostgreSQL](postgres-catalog.md#configuration-and-lifecycle) |
| `catalog upgrade -config FILE` | Schema upgrade: SQLite offline (1, 2, 3 or 4 to 5), PostgreSQL with old writers stopped (1, 2, 3, 4 or 5 to 6) | [SQLite](sqlite-catalog.md#upgrade-an-earlier-schema), [PostgreSQL](postgres-catalog.md#configuration-and-lifecycle) |
| `catalog add-streams -config FILE` | Add the configuration's new tenants and sources (SQLite offline, PostgreSQL online) | [Add streams](serve.md#add-tenants-or-sources) |
| `catalog backup -config FILE -out DIR` | Offline SQLite backup | [Recovery](sqlite-catalog.md#offline-backup-and-restore) |
| `catalog restore -config FILE -backup DIR` | Offline SQLite restore as the configuration's new catalog; optional `-check-objects` refuses a backup that references missing objects | [Recovery](sqlite-catalog.md#offline-backup-and-restore) |
| `catalog import -config FILE -from DIR -from-id ID` | Stopped SQLite catalog to the configuration's new PostgreSQL catalog (metadata only); optional `-timeout D` | [Migration](postgres-migration.md) |
| `version` | Build identity, format/schema, and VM compatibility identity | [Releases](releasing.md), [compatibility](compatibility.md) |

`status` prints the stored status and then compares it with the configuration;
on a difference it exits unsuccessfully after printing. `plan` does not compare
them. `status` is cheap; `verify` reads every referenced object and fails when a
window is missing inside the committed coverage.

Stop `serve` before opening its SQLite directory with any maintenance command.
PostgreSQL `status`, `plan`, `audit` and `verify` can run online, with a reserved share of
the aggregate S3 budget for verification; backups use PostgreSQL native tooling.
`preflight` and `shards` do not open a catalog.

## Removed names

The one-level names from before ADR 0016 and the JSON v2 commands no longer
exist. Each fails with an error that names its replacement, if it has one:

| Removed | Replacement |
| --- | --- |
| `inspect`, `catalog-inspect` without `-tenant` | `status` |
| `catalog-inspect -tenant ...` | `plan` |
| `catalog-init -backend sqlite`, `catalog-init -backend postgres` | `catalog init` |
| `catalog-upgrade`, `catalog-add-streams`, `catalog-backup`, `catalog-restore` | `catalog upgrade`, `catalog add-streams`, `catalog backup`, `catalog restore` |
| `catalog-import-postgres` | `catalog import` |
| `legacy ...`, `archive`, `gateway`, `catalog-import` (the JSON v2 import) | None: the JSON v2 runtime was removed ([ADR 0017](adr/0017-remove-json-v2.md)). The error names `serve` or `catalog import`, and release `v0.1.0-rc.4` for the import |

The replacements do not take `-backend`, `-path` or `-id`. `catalog restore` and
`catalog import` create the catalog that the configuration describes, under its
ID, and refuse a configuration whose contract or blob locator differs from the
backup or the source. `-from-id` names the ID of the source catalog.

Time-range flags use UTC epoch **milliseconds** and half-open `[start,end)` bounds.
Preflight requires exactly one configured tenant/source and one logical window;
select `-tenant` and `-source` when the configuration contains several. See the
linked guides for the prerequisites of import, backup, and restore.

Configuration is strict JSON: unknown fields and trailing data are rejected.
Use the [SQLite](../examples/serve-sakura.json) or
[PostgreSQL](../examples/serve-postgres.json) configuration template;
[service settings](serve.md), [archive bounds](archive-packs.md), and
[memory accounting](query-memory.md) explain effective defaults. Credentials belong
in the environment. Examples deliberately require a real coverage origin and
externally enforced lateness before they can run.
