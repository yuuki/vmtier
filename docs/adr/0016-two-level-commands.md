# ADR 0016: One binary with two-level commands

## Status

Accepted. [The command reference](../commands.md) lists the commands. This
ADR changes the command names and flags of `cmd/vmtier`, which are a
compatibility contract. It does not change configuration keys, catalog schemas,
metrics or HTTP endpoints. [ADR 0017](0017-remove-json-v2.md) later removed the
`legacy` group and the JSON v2 source of `catalog import`.

## Context

`vmtier` has 17 commands on one level. They grew with three catalog backends
(JSON v2, SQLite, PostgreSQL), and the result has these problems:

- **One catalog, three ways to name it.** `inspect -config FILE`,
  `catalog-inspect -path DIR -id ID` and
  `catalog-inspect -backend postgres -config FILE` all print a catalog's status.
  The configuration's `catalog` section already holds the type, the path or
  DSN, and the ID.
- **`-backend` has two defaults.** `catalog-init` defaults to `json`, and the
  maintenance commands default to `sqlite`. `catalog-init -path DIR -id ID`
  creates a legacy JSON v2 catalog.
- **Three generations share one level.** `archive`, `gateway` and `catalog`
  serve only JSON v2 and reject SQLite and PostgreSQL configurations. The
  usage line does not show this.
- **The two import commands disagree.** `catalog-import` (JSON v2 to SQLite)
  reads the source's ID from the configuration and the new ID from `-id`.
  `catalog-import-postgres` (SQLite to PostgreSQL) reads the new ID from the
  configuration and the source's ID from `-source-id`.
- **One command has two functions.** `catalog-inspect` prints the status, or
  with `-tenant` a bounded query plan.
- **Commands accept flags they ignore.** `inspect` and `verify` share a flag
  set with `archive` and `gateway`, so `inspect -listen` and `verify -start`
  are accepted and have no effect.
- **Help is an error.** `-h` exits nonzero, and the message for an unknown
  command says that garbage collection is not implemented, which
  [ADR 0006](0006-orphan-garbage-collection.md) made false.

Splitting the binary into `vmtier` (the service) and `vmtierctl` (maintenance)
was considered. That split pays off when the maintenance binary is a thin
client of a server API. vmtier has no such API: every maintenance command
opens the catalog and the object store itself, SQLite maintenance must run on
the service's host under the directory lock, and `internal/catalog` and
`internal/pack` alone already link the pinned VictoriaMetrics libraries.

## Decision

vmtier stays one binary. Its commands have two levels, grouped by the
operator's task:

```text
vmtier serve      -config FILE [-listen ADDR] [-http ADDR]
vmtier compact    -config FILE [-window D] [-min-age D] [-max-spans N]
vmtier preflight  -config FILE -start MS -end MS [-tenant T] [-source S]
vmtier status     -config FILE
vmtier plan       -config FILE -tenant T -start MS -end MS [-max-windows N] [-max-packs N]
vmtier verify     -config FILE

vmtier catalog init         -config FILE
vmtier catalog upgrade      -config FILE
vmtier catalog add-streams  -config FILE
vmtier catalog backup       -config FILE -out DIR
vmtier catalog restore      -config FILE -backup DIR
vmtier catalog import       -config FILE -from DIR -from-id ID [-timeout D]

vmtier legacy init            -path DIR -id ID
vmtier legacy catalog-server  -path DIR -id ID [-http ADDR]
vmtier legacy archive         -config FILE [-start MS -end MS]
vmtier legacy gateway         -config FILE [-listen ADDR] [-http ADDR]

vmtier version
```

The rules are:

- **The configuration names the catalog.** Every command outside `legacy` and
  `version` requires `-config FILE` and takes the backend, the path or DSN and
  the catalog ID from its `catalog` section. The flags `-backend`, `-path` and
  `-id` do not exist outside `legacy`. A command that a backend does not
  support fails with an error that names the backend; `catalog backup` and
  `catalog restore` are SQLite only, as today.
- **The configuration describes the catalog that a command creates.**
  `catalog init`, `catalog restore` and `catalog import` create the catalog of
  the configuration, under its ID. Flags name only the other side: `-out`,
  `-backup`, `-from` and `-from-id`. `catalog restore` and `catalog import`
  refuse a configuration whose contract or blob locator differs from the
  backup or the source, before they create anything.
- **`catalog import` covers both migrations.** The configuration's catalog
  type selects the destination: `sqlite` imports a stopped JSON v2 directory,
  and `postgres` imports a stopped SQLite directory. `-from-id` pins the
  source's ID in both cases, and must differ from the new ID. `-timeout`
  applies to the PostgreSQL destination.
- **One command, one function.** `status` prints the catalog status and `plan`
  prints a bounded query plan. `status` prints the stored status before it
  compares the stored contract and blob locator with the configuration, and
  fails on a difference, so that a mismatch can be diagnosed from its output.
  `plan` does not compare them. Each command defines only its own flags and
  rejects all others and all positional arguments.
- **JSON v2 lives under `legacy`.** The `legacy` commands keep their current
  flags and behaviour. `status` and `verify` still accept a JSON v2
  configuration.
- **Help is not an error.** `vmtier -h`, `vmtier COMMAND -h` and
  `vmtier catalog -h` print usage to standard output and exit zero. An unknown
  command fails with the list of commands.
- **Output and time flags do not change.** Results are JSON on standard
  output, logs are JSON on standard error, and time flags are UTC epoch
  milliseconds with half-open bounds.

The old names map to the new ones as follows:

| Old command | New command |
| --- | --- |
| `inspect`, `catalog-inspect` without `-tenant` | `status` |
| `catalog-inspect -tenant ...` | `plan` |
| `catalog-init -backend sqlite`, `catalog-init -backend postgres` | `catalog init` |
| `catalog-upgrade`, `catalog-add-streams`, `catalog-backup`, `catalog-restore` | `catalog upgrade`, `catalog add-streams`, `catalog backup`, `catalog restore` |
| `catalog-import`, `catalog-import-postgres` | `catalog import` |
| `catalog-init` (JSON v2), `catalog`, `archive`, `gateway` | `legacy init`, `legacy catalog-server`, `legacy archive`, `legacy gateway` |
| `serve`, `compact`, `preflight`, `verify`, `version` | unchanged |

The old names are removed together with the introduction of the new commands;
there is no deprecation period. An old name fails with an error that names its
replacement, and the release notes list the table above. The catalog's error
messages that tell the operator to upgrade name `catalog upgrade`.

The dispatcher is a table of commands over the standard `flag` package. vmtier
does not add a command-line library.

## Alternatives

| Alternative | Reason not selected |
| --- | --- |
| Separate `vmtier` and `vmtierctl` binaries | The maintenance binary would link the same code, so it is neither smaller nor usable away from the service's host. Two binaries can differ in catalog schema, pack format and VM pin, and they double the release assets, the license inventory and the smoke test |
| Keep one level and only repair names and flags | Leaves the JSON v2 commands beside the service commands, and leaves `-backend` with its two defaults |
| Keep `-path` and `-id` as overrides of the configuration | Keeps two ways to name a catalog, and with them the choice of which one wins |
| Keep `-id` on `catalog init` as a second confirmation | The configuration is the reviewed description of the catalog, and the same file starts `serve`; a second copy of the ID adds a way to disagree and no information |
| Separate `catalog import-json` and `catalog import-sqlite` | The destination type already determines the only supported source |
| Keep the old names for one release with a deprecation warning | Two parsers and two sets of flags for each operation, and the old `catalog -path ...` authority collides with the `catalog` group. vmtier has published only pre-releases, so one breaking change with a clear error costs operators less than a second removal later |
| A command-line library such as cobra | A new linked module for the release's license inventory, for a table that the standard library can express |

## Consequences

Every SQLite maintenance command needs a configuration file. An operator who
today runs `catalog-backup -path DIR -id ID` on a host without the service
configuration must copy that file first. `catalog restore` and the JSON v2
`catalog import` need a configuration with the new catalog ID before they run;
that is the configuration `serve` starts with afterwards.

Scripts that call an old name fail until they change. `docs/`, `examples/`,
the smoke test in `scripts/release.py` and the stock-VM suites
(`scripts/e2e*.py`) use the new commands. Earlier ADRs and the dated validation
reports keep the names that were current when they were written.

`status` is cheap and `verify` reads every referenced object; the names and
the level do not show the difference, so the help text of `verify` must. Flags
that limit `verify` to a tenant or a time range, and time flags that accept
RFC 3339, are not part of this decision.

A later administrative API on `serve` would make a separate client binary
reasonable. The removal of JSON v2 would remove the `legacy` group; neither is
decided here.
