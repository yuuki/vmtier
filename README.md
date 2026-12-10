# vmtier

[![CI](https://github.com/yuuki/vmtier/actions/workflows/ci.yml/badge.svg)](https://github.com/yuuki/vmtier/actions/workflows/ci.yml)
[![Security](https://github.com/yuuki/vmtier/actions/workflows/security.yml/badge.svg)](https://github.com/yuuki/vmtier/actions/workflows/security.yml)
[![Release](https://img.shields.io/github/v/release/yuuki/vmtier?include_prereleases)](https://github.com/yuuki/vmtier/releases)
[![License](https://img.shields.io/github/license/yuuki/vmtier)](LICENSE)

**Hot and Cold metrics. One query endpoint.**

vmtier archives older VictoriaMetrics cluster samples to S3-compatible storage.
An unmodified stock `vmselect` queries both recent samples in `vmstorage` and
archived samples through the vmtier Cold gateway, using the same MetricsQL API.

![One stock vmselect queries Hot vmstorage and the vmtier Cold gateway. The vmtier archiver copies eligible Hot samples to S3-compatible storage.](docs/images/storage-overview.svg)

**Status — pre-release.** Validation covers stock-VM query comparisons, recovery,
a 24-hour SQLite Hot retention transition, a bounded-lateness reference deployment,
and PostgreSQL failover fixtures. Real Sakura Object Storage remains unqualified.
[Validation evidence](docs/evidence.md) · [Release support scope](docs/releasing.md#support-scope)

## Get started

**Try it locally.** From the repository root on Linux amd64, use Go 1.27.4,
Python 3.15.2, a C compiler with CGO enabled, make, curl, tar, and sha256sum.
The demo runs against a disposable SQLite catalog and local objects.

```sh
make bootstrap
make build stock
.bin/vmtier version
python3 scripts/e2e_serve.py --backend local
```

The harness checks Cold, Hot, and boundary query results against a stock cluster
holding the full sample history. [Demo walkthrough](docs/getting-started.md#run-a-disposable-demo)

**Connect an existing cluster.** Choose a catalog backend, run capacity preflight,
initialize the catalog, and point the query frontend at both Hot and Cold.
[Deployment walkthrough](docs/getting-started.md#configure-an-existing-hot-cluster) ·
[Configuration examples](examples/README.md)

| Catalog | Deployment model |
| --- | --- |
| [SQLite](docs/sqlite-catalog.md) | One `vmtier serve` process owns a durable local catalog. |
| [PostgreSQL](docs/postgres-catalog.md) | Multiple `vmtier serve` processes share a catalog and S3 storage. One active archiver publishes under a fenced lease. Present the gateways as one logical Cold endpoint. [HA topology](docs/ha-deployment.md) |

**Evaluate a release binary.** Versioned releases ship static `linux/amd64`
binaries as archives and as Debian and RPM packages, with checksums, signed
provenance, and an SBOM. Match the
VictoriaMetrics version in the release notes to your deployment.
[Releases](https://github.com/yuuki/vmtier/releases) ·
[Verify a release archive](docs/releasing.md#verify-a-release-archive)

## Architecture

![The Hot-only vmselect supplies native export and raw JSON to the archiver. The query vmselect calls the Cold gateway over the vmstorage read RPC. The archiver records pending keys and commits verified windows in the catalog. The gateway reads coverage and pack references from the catalog. Both use the process S3 request budget.](docs/images/service-architecture.svg)

1. **Archive and publish.** The archiver exports eligible windows from a Hot-only
   `vmselect` and verifies samples against an independent raw JSON response. It
   records object keys in the catalog before uploading immutable native packs and
   indexes, then reads the objects back to verify them. One catalog transaction
   makes the window visible and advances coverage.
2. **Read and query.** The query `vmselect` fans out to Hot `vmstorage` and the
   Cold gateway. The gateway checks catalog coverage, reads and verifies the
   required S3 objects or byte ranges, and rebuilds native wire blocks.
   `vmselect` evaluates MetricsQL across the returned data.

Archive and query traffic share one S3 request budget per process, including
retries. PostgreSQL deployments divide an explicit aggregate S3 allocation among
the configured maximum number of clients.
[Architecture and source map](docs/architecture.md) ·
[S3 budget allocation](docs/ha-deployment.md#static-s3-budget-allocation)

## Compatibility and operating limits

- **VictoriaMetrics:** This checkout pins [OSS `v1.156.0-cluster`](https://github.com/VictoriaMetrics/VictoriaMetrics/tree/02bcbd7e56a1d341b31dfb74d96d631e8df323f7).
  Use 1 ms deduplication. Single-node VictoriaMetrics is outside the supported
  scope. Catalogs and packs from the previous VM pin require a separate catalog
  and a fresh archive. [Compatibility and upgrades](docs/compatibility.md#codec-and-upgrades)
- **Timing:** Enforce ingestion lateness until each sample is searchable in Hot.
  Size Hot retention to leave time for archiving and catch-up. Hot retention
  remains under VictoriaMetrics control. [Data and time contract](docs/design.md#data-and-time-contract) ·
  [Bounded-lateness deployment](docs/bounded-lateness.md)
- **Durability:** Back up the catalog together with the objects it references.
  The catalog is the authority for coverage. Configure `vmselect` to deny partial
  responses and disable replica skipping so required coverage gaps and object
  errors surface as query failures. [Operations and recovery](docs/operations.md)
- **Scope:** Garbage collection, Cold retention, and window compaction are
  opt-in. A manual, add-only [backfill](docs/operations.md#manual-backfill)
  covers windows that Hot still holds. Downsampling, correction and deletion
  of samples are outside the current scope.
  [Guarantees and limits](docs/limits.md)

## Documentation and community

- [Documentation index](docs/README.md) · [Service guide](docs/serve.md) ·
  [Operations](docs/operations.md)
- [Contributing](CONTRIBUTING.md) · [Testing](docs/testing.md) ·
  [Issue tracker](https://github.com/yuuki/vmtier/issues) ·
  [Private security reporting](SECURITY.md)

vmtier is an independent project licensed under [Apache License 2.0](LICENSE).
See [NOTICE](NOTICE) and [third-party notices](THIRD_PARTY_NOTICES.md) for attribution.

[![AI Generated](https://img.shields.io/badge/AI%20Generated-Claude-orange?logo=anthropic)](https://claude.ai/claude-code)
