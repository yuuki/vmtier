# ADR 0017: Remove the JSON v2 runtime

## Status

Accepted (#78). This ADR removes compatibility contracts that `AGENTS.md`
listed: the `legacy` commands, the catalog types `local` and `http`, the
`catalog.url` configuration key, the JSON v2 catalog file and the JSON v2
catalog HTTP API. It does not change the SQLite or PostgreSQL schemas, the pack
and index format, the object keys, the metrics or the endpoints of `serve`.

## Context

vmtier began as three separate processes around a whole-manifest catalog, JSON
v2: a one-shot `archive`, a read `gateway`, and a `catalog` HTTP authority that
published `catalog.json` by generation compare-and-swap. The SQLite and
PostgreSQL `serve` backends replaced it ([ADR 0003](0003-first-release-scope.md),
[ADR 0004](0004-postgresql-catalog.md)).
[ADR 0016](0016-two-level-commands.md) moved the JSON v2 commands under
`vmtier legacy` and left their removal undecided.

The retained runtime had a cost that grew with every feature:

- **A second implementation of the durability contract.** The JSON v2 writer
  had no object ledger, so its failed attempts left unrecorded orphans that
  garbage collection could not claim. It published one pack per window, had no
  Cold retention, no compaction, no added streams and no shared S3 budget.
  The rules in `AGENTS.md` held only for the service backends, and the
  documentation had to say so wherever it described them.
- **A second read path.** `cold.Reader` selected packs either from a whole
  manifest or from a bounded repository plan. Only the repository path checked
  the pack descriptor of the catalog against the index.
- **An unauthenticated-by-default HTTP API** with one optional shared bearer
  token, which `SECURITY.md` had to describe.
- **Test and CI time.** `scripts/e2e.py` ran the stock-VM differential suite
  twice per CI run on the runtime that no deployment should use, and
  `scripts/e2e_recovery.py` used the JSON v2 writer to make its fixtures.

vmtier has published only pre-releases (the last is `v0.1.0-rc.4`).

## Decision

vmtier removes the JSON v2 runtime completely, with no deprecation period:

- **Commands.** `legacy init`, `legacy catalog-server`, `legacy archive`,
  `legacy gateway` and the `legacy` group no longer exist. `vmtier legacy ...`,
  and the older names `archive`, `gateway` and `catalog-import`, fail with an
  error that says that the JSON v2 runtime was removed and names
  `v0.1.0-rc.4` as the last release with the import.
- **Configuration.** `catalog.type` is `sqlite` or `postgres`. The types
  `local` and `http` are rejected, `catalog.url` is an unknown key, and vmtier
  no longer reads `VMTIER_CATALOG_TOKEN`.
- **Code.** The JSON v2 store and its HTTP API (`catalog.Store`, `Manifest`,
  `NewLocal`, `NewHTTP`, `Handler`), the single-pack writer `archive.Run`, and
  the manifest branch of `cold.Reader` are deleted. `status`, `verify` and
  `plan` accept only SQLite and PostgreSQL configurations. `vmtier version`
  no longer prints a JSON catalog version.
- **The import is removed too.** `catalog import` now has one function: a
  stopped SQLite catalog to a new PostgreSQL catalog. `catalog.ImportV2` is
  deleted.
- **Suites.** `scripts/e2e.py` is deleted. `scripts/e2e_serve.py` is the
  stock-VM differential suite. Two checks of `e2e.py` moved there: `verify`
  fails on a missing, truncated or corrupt object, and `serve` rejects a
  changed `coverage_start_ms`. [Consequences](#consequences) lists the checks
  that did not move. `scripts/e2e_recovery.py` makes its source catalog with
  SQLite `serve` and no longer has an import stage. The Makefile targets `e2e`
  and `e2e-s3` are deleted.

### Migration path

An operator with a JSON v2 catalog migrates with the last release that has
the importer, `v0.1.0-rc.4`. This works only for a JSON v2 catalog that
`v0.1.0-rc.4` wrote, which has the VM pin `v1.156.0-cluster`. The importer
refuses a JSON v2 catalog of `v0.1.0-rc.3` or earlier, because those releases
pinned `v1.155.0-cluster`; such a deployment archives again, as the end of
this section describes. This restriction is not new: no release could carry a
catalog across that VM pin change.

1. Stop the JSON v2 writer, gateway and catalog authority, and keep them
   stopped.
2. With the `v0.1.0-rc.4` binary, run its `catalog-import` command as that
   release's `docs/sqlite-catalog.md` describes. It creates a SQLite catalog
   under a new catalog ID and does not rewrite any object.
3. Write a configuration for the current binary: `catalog.type` `sqlite`,
   `catalog.path` and `catalog.id` as given to the import, and the same
   tenants, sources, window, coverage start and object store as before. Back
   up the SQLite catalog, then run `vmtier catalog upgrade -config FILE` on
   the stopped catalog, and then start `vmtier serve`.

Step 3 follows from the code and is not exercised by a suite: no test runs the
`v0.1.0-rc.4` importer and then the current binary. It is expected to work
because SQLite schema upgrades stay supported from schema 1, and
because pack and index format v1 and the object keys did not change. A window
that the importer created references one pack, which may be a zero-byte data
pack for an empty window. Both remain valid and readable: publication
validation, restore and the SQLite-to-PostgreSQL import still accept them.

A deployment that still has the full history in Hot, or that has a JSON v2
catalog of `v0.1.0-rc.3` or earlier, initializes a
new catalog with `catalog init` and a new object prefix, and lets `serve`
archive again.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Keep the JSON v2 import for one more release | It keeps the JSON v2 file format, its validation, its fuzz target and a fixture writer for its tests, which is most of the code this ADR removes from `internal/catalog`. Only pre-releases exist, and `v0.1.0-rc.4` stays available as the migration tool |
| Keep `status` and `verify` for a JSON v2 configuration | They would be the only users of the catalog types `local` and `http`, and of the manifest reader. The `v0.1.0-rc.4` binary can still inspect and verify a JSON v2 catalog before the import |
| Keep `legacy` commands that only print an error | The dispatcher already names the removal for `legacy`, `archive` and `gateway`; a command table entry would show a removed command in the usage |
| Keep `scripts/e2e.py` against a stub | The suite tested the runtime, not the harness. Two of its checks moved to `e2e_serve.py`; Consequences lists the rest |

## Consequences

This is a breaking change for anyone who runs `legacy archive` or
`legacy gateway`, or who has a configuration with `catalog.type` `local` or
`http`. The release notes must state the removal and the migration path above.

Every catalog now has an object ledger, a bounded query plan and a pack
descriptor check, so the documentation states the durability rules without a
JSON v2 exception. In `AGENTS.md` only the compatibility contracts changed. `SECURITY.md` no longer describes a catalog
HTTP API: vmtier has none.

The stock-VM differential evidence of a release comes from `e2e_serve.py`
(SQLite) and `e2e_postgres.py`. The CI evidence archive loses the `ci-local`
and `ci-s3` suite directories.

These parts of `e2e.py` have no end-to-end successor:

- **Catalog outage with a warm cache.** `e2e.py` stopped only the catalog
  authority and required queries and `/ready` to fail. A SQLite catalog is
  inside the `serve` process, so `e2e_serve.py` cannot stop it alone, and
  `e2e_postgres.py` runs without a block cache. Go tests of `cold.Reader`
  keep the rule that a warm cache does not hide an unavailable catalog.
- **SIGKILL during the native export.** `e2e_serve.py` sends SIGTERM there;
  `e2e_recovery.py` sends SIGKILL after the upload and after a commit.
- **Rejection of `lateness_enforced=false`** by the real binary. A Go test of
  the configuration and `e2e_ingress.py` keep it.
- **`query_range` through the Cold-only vmselect on S3.** `e2e_serve.py`
  queries it with an instant query; `e2e_recovery.py` compares ranges on local
  objects.
- **An S3 run with two replicas and the default pack limit.** The CI S3 run
  of `e2e_serve.py` forces several packs per window.
- **Measurements:** `dedicated_latency_ms`, the read amplification of one Cold
  query, the archive rate and its CPU and memory, and the `--vm-only` fixture
  check. The dated validation reports keep the values that were measured.

`e2e_recovery.py` compares three phases where it compared four, and no longer
measures the downtime of an import.

Earlier ADRs, the dated validation reports and `docs/results/` keep the
commands and names that were current when they were written. Only their links
to deleted files and anchors changed.
