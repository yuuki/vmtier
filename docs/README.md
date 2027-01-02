# Documentation

vmtier is under development. `serve` supports a single-owner SQLite catalog or a
PostgreSQL catalog with multiple read gateways and one fenced archiver. Use the guides
for current behavior and the evidence reports for the exact scope of recorded
tests; older VM revisions do not qualify the current dependency set.

## Use and operate vmtier

| Task | Read |
| --- | --- |
| Build, try a disposable demo, or connect an existing cluster | [Getting started](getting-started.md) |
| Install a release archive as a systemd service | [Install a release archive](getting-started.md#install-a-release-archive) |
| Install a Debian or RPM package of a release | [Install a Linux package](getting-started.md#install-a-linux-package) |
| Choose a configuration template and supply deployment values | [Configuration examples](../examples/README.md) |
| Understand scheduling, ownership, request limits, and health | [SQLite service](serve.md) or [PostgreSQL service](postgres-catalog.md) |
| Deploy multiple gateways and a fenced archiver | [HA deployment](ha-deployment.md) |
| Enforce bounded ingestion lateness and block mutations | [Bounded-lateness deployment](bounded-lateness.md) |
| Move an existing SQLite catalog to PostgreSQL | [Stopped-writer migration](postgres-migration.md) |
| Monitor, handle failures, and plan recovery | [Operations](operations.md) |
| Initialize, inspect, import, back up, or restore state | [SQLite catalog](sqlite-catalog.md), [PostgreSQL catalog](postgres-catalog.md) |
| Size windows before initializing a catalog | [Capacity preflight](preflight.md) |
| Check deployment constraints | [Guarantees and limits](limits.md) |

## Understand and develop vmtier

| Topic | Read |
| --- | --- |
| Data flow and code ownership | [Architecture and source map](architecture.md) |
| Supported commands and backends | [Command reference](commands.md) |
| VM codecs, RPCs, and upgrades | [Compatibility](compatibility.md) |
| Historical VM compatibility, release dates, and measured boundaries | [Version compatibility](vm-version-investigation.md) |
| Archive format and bounds | [Archive packing](archive-packs.md) |
| Work budgets, memory lifetimes, and metrics | [Memory accounting](query-memory.md) |
| Build checks, differential suites, and CI artifacts | [Testing](testing.md) |
| Formal models, model-based tests, simulation, mutants and what each establishes | [Verification](verification.md) |
| The Lean model of the object life cycle: what is proved, how it is connected to the code, and what is not covered | [Lean model](lean-verification.md) |
| Specular on the TLA+ model, trace validation of the code against it, and the findings | [Specular](specular.md) |
| Every property that vmtier must keep, with its model, code and tests | [Property registry](properties.md) |
| Release artifacts, verification, and maintainer procedure | [Releases](releasing.md) |
| Contribution and documentation conventions | [Contributing](../CONTRIBUTING.md) |

## Design and evidence

- [First-release design](design.md): implementation status and remaining acceptance work.
- Architecture decisions: [native gateway](adr/0001-native-gateway.md),
  [independent catalog](adr/0002-independent-catalog.md),
  [first-release scope](adr/0003-first-release-scope.md),
  [PostgreSQL HA](adr/0004-postgresql-catalog.md),
  [release artifacts](adr/0005-release-artifacts.md),
  [Linux packages](adr/0022-linux-packages.md),
  [orphan garbage collection](adr/0006-orphan-garbage-collection.md),
  [Cold retention](adr/0007-cold-retention.md),
  [adding tenants and sources](adr/0008-adding-streams.md),
  [load balancer check](adr/0009-load-balancer-check.md),
  [lateness until searchable](adr/0010-lateness-until-searchable.md),
  [object sizes in the ledger](adr/0011-object-sizes-in-the-ledger.md),
  [stream totals](adr/0012-stream-totals.md),
  [Quint models](adr/0013-quint-models.md),
  [retired keys age from the commit](adr/0014-retired-keys-age-from-commit.md),
  [window compaction](adr/0015-window-compaction.md),
  [two-level commands](adr/0016-two-level-commands.md),
  [removal of the JSON v2 runtime](adr/0017-remove-json-v2.md),
  [S3 multipart upload](adr/0018-s3-multipart-upload.md),
  [stock result cache](adr/0019-stock-result-cache.md),
  [shared HTTP checks and direct source requests](adr/0020-http-checks-and-source-requests.md),
  [lossless normalization of archived windows](adr/0021-lossless-window-normalization.md),
  [binary pack index with label postings](adr/0022-binary-pack-index.md),
  [manual backfill of published windows](adr/0023-manual-backfill.md),
  [verification path of the object life cycle](adr/0024-lifecycle-verification-path.md),
  [compaction and backfill in the life-cycle model](adr/0025-compaction-and-backfill-in-the-lifecycle-model.md),
  [multipart uploads in the life-cycle model](adr/0026-multipart-uploads-in-the-lifecycle-model.md),
  [the archiver lease in the life-cycle model](adr/0027-archiver-lease-in-the-lifecycle-model.md),
  [parallel CI](adr/0028-parallel-ci.md),
  [the TLA+ model stays next to the life-cycle model](adr/0029-tla-model-stays.md),
  [complete coverage of a selection](adr/0037-selection-requires-complete-coverage.md),
  [backups and superseded objects](adr/0038-backups-and-superseded-objects.md),
  [streams with millions of series](adr/0039-archive-streams-with-millions-of-series.md) (proposed),
  [Hot clusters with a longer deduplication interval](adr/0040-hot-deduplication-longer-than-1ms.md) (proposed),
  [block directory outside the pack index](adr/0041-block-directory-outside-the-index.md) (proposed),
  [order of waiting S3 requests](adr/0042-order-of-waiting-s3-requests.md),
  [the object life cycle in Lean](adr/0043-lean-model-of-the-object-life-cycle.md).
- [Related implementations](prior-art.md) and [third-party notices](../THIRD_PARTY_NOTICES.md).
- [Validation evidence index](evidence.md): scoped reports and retained raw results.

## Removed architectures

- [JSON v2 validation](validation.md): historical report of the removed JSON v2
  runtime.
- [All-S3 v1 archive](results/legacy-v1/README.md): superseded architecture;
  these results do not qualify either current service backend.

See [Cold archive bootstrap from vmstorage backups](adr/0030-bootstrap-from-vmstorage-backups.md) and the [history plan](../examples/history.json).
