# Configuration examples

Use [Getting started](../docs/getting-started.md) for a self-contained demo; the
harness generates its own configuration. These files are templates for an
operator-managed deployment and deliberately require editing before use. Run
[capacity preflight](../docs/preflight.md) with your candidate SQLite or PostgreSQL configuration
before initialization; optional pack and query limits are described in the
[service configuration reference](../docs/serve.md#configuration-reference).

| File | Runtime | Object backend |
| --- | --- | --- |
| [serve-sakura.json](serve-sakura.json) | SQLite `vmtier serve` | Sakura S3 endpoint with a shared request budget |
| [serve-postgres.json](serve-postgres.json) | PostgreSQL `vmtier serve` | Shared Sakura S3 endpoint with aggregate request limits |
| [ha/](ha/README.md) | PostgreSQL service and redundant Cold endpoint example | Shared S3 endpoint with a fixed maximum client count |
| [ingress/](ingress/README.md) | Operator bounded-lateness `remote_write` gate and read-only HAProxy query boundary | Enforces `L` before Hot and blocks imports/mutations outside `vmtier` |
| [systemd/](systemd/vmtier.service) | Hardened systemd unit and environment file for `vmtier serve` from a release archive or package | Either; credentials in `vmtier.env` |

Release archives include `serve-sakura.json`, `serve-postgres.json`, and the
`systemd/` files. Release packages install the same files below
`/usr/share/doc/vmtier/examples/`. [install a release archive](../docs/getting-started.md#install-a-release-archive)
and [install a Linux package](../docs/getting-started.md#install-a-linux-package)
show where each goes. The unit's sandbox was checked under systemd 252
([release validation](../docs/release-validation.md#systemd-deployment-example)).

Both templates leave the [OTLP metrics export](../docs/serve.md#otlp-export) off.
To push metrics to an OpenTelemetry Collector, add an `otlp_metrics` section and
put each header value, such as the collector token, in `vmtier.env` under the
variable that `otlp_metrics.headers_env` names.

For SQLite, copy `serve-sakura.json` to your own configuration file
and follow the [service guide](../docs/serve.md). Set the bucket, prefix, catalog
path and ID, tenants, Hot-only source URLs, and archive/retention policy for your
deployment. Create the bucket separately. Sakura is a target provider; actual
service compatibility and performance remain unqualified.

For PostgreSQL, start with `serve-postgres.json` and follow the
[catalog guide](../docs/postgres-catalog.md). Supply the DSN through the environment
variable named by `catalog.dsn_env`; configure a primary endpoint and an
operator-enforced `service.max_replicas` covering gateways, rollouts, and maintenance
clients. Aggregate S3 limits are divided among those clients. The [HA bundle](ha/README.md)
adds proxy configuration and deployment procedures; replace its illustrative
addresses, coverage origin, and ingestion-policy settings before use.

The two top-level JSON templates have `coverage_start_ms: 0` and `lateness_enforced: false`.
Choose a positive, UTC window-aligned coverage origin while the source history
is still queryable. Set `lateness_enforced` only after every ingestion path enforces
the configured lateness bound; the flag does not enforce it. Duration values use
Go syntax, such as `720h`, not `30d`.

Supply S3 credentials through `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and,
when needed, `AWS_SESSION_TOKEN`. Do not add credentials to JSON or commit local
configuration files containing deployment details. Relative filesystem paths are
resolved from the process's working directory, not the configuration file's directory.

To use local blobs with SQLite in development, replace the entire `store` object
with `{"type":"local","path":".state/objects"}`. Remove S3 request-budget fields;
they are invalid for local storage. Keep `catalog.type` as `sqlite` and use a
catalog directory distinct from the blob directory. Local blobs do not provide
an S3 durability guarantee.

See [Cold archive bootstrap from vmstorage backups](../docs/adr/0030-bootstrap-from-vmstorage-backups.md) and the [history plan](history.json).

The service examples leave the persistent index cache disabled. To opt in,
create a private directory per gateway and add the
[disk_cache configuration](../docs/serve.md#persistent-index-cache).
After enabling it, scrape `/metrics` and check `vmtier_disk_cache_active`
and `vmtier_disk_cache_entry_limit` against your configuration. Use the
[eviction breakdown](../docs/serve.md#monitoring-the-index-cache) to size
the directory and entry table independently.
