# Architecture and source map

`serve` combines the archive scheduler, Cold read RPC gateway, and a shared
blob-store client. SQLite uses one process owning a local catalog directory.
PostgreSQL permits multiple read gateways; one process owns the renewable archiver
lease, with fencing checked in each publication transaction. See the
[HA deployment guide](ha-deployment.md) for database and endpoint topology and
[first-release design](design.md) for the single-host baseline and remaining
acceptance work.

## Archive and publication

The scheduler selects the oldest eligible window per tenant/source from committed
coverage. It exports native blocks from a Hot-only stock vmselect, rotates bounded
packs, and compares samples with an independent raw JSON response. Objects are
uploaded under immutable keys and verified by read-back before one catalog
transaction publishes the window and advances its stream coverage. Verified empty
windows publish no pack references. Interrupted attempts do not advance coverage;
their uncommitted objects remain as orphans. Every key is recorded in the catalog's
object ledger before its upload, and publication consumes those records, so opt-in
garbage collection can delete the objects of attempts that never published
([ADR 0006](adr/0006-orphan-garbage-collection.md)). Opt-in Cold retention removes
the oldest windows from the catalog, advancing each stream's retained start, and
hands their keys to garbage collection ([ADR 0007](adr/0007-cold-retention.md)).
Compaction and backfill hand over the keys of the objects that they replace.

The catalog is the authority. It binds the timing contract, tenants, sources,
identity, and blob locator. It cannot be rebuilt from an object listing. SQLite
uses a lifetime directory lock. PostgreSQL serializes publication with a catalog
row lock and checks a DB-time lease and monotonically increasing fencing token.
Both implement the same domain repository; object I/O stays outside transactions.
[`spec/VmtierPublication.tla`](../spec/README.md) models the lease, upload,
publication transaction and garbage collection in TLA+; `make test-tla` checks it
with TLC. The Quint models in [`specs/`](../specs/README.md) check the read path
against retention and garbage collection, the cache, query admission and the S3
budget; `make test-quint` checks them with Apalache and TLC. The Lean
model in [`spec/lean/Lifecycle`](lean-verification.md) has the life cycle of
archive objects call by call. Its safety properties are proved for any number of
windows, attempts and faults (`make test-lean`). Its traces are replayed against the archiver, the collector, the compactor,
the backfiller, the S3 client's multipart upload and the archiver lease of
the PostgreSQL catalog, and simulated
runs of that code under faults and crashes are checked against it
([Verification](verification.md)).

## Query path

An unmodified stock vmselect fans out to Hot storage and the Cold gateway and
performs MetricsQL evaluation. The gateway checks catalog coverage, selects bounded
pack references, reads indexes and ranges through an immutable LRU cache, validates
payloads, and decodes/clips/rebuilds native wire blocks. Shared cache misses and
near ranges reduce duplicate I/O. Metadata uses validated block reads too.

Query admission reserves logical work allowances. Archive buffers, cache flights,
serialization, runtime memory, and allocator overhead also consume process memory;
see [memory accounting](query-memory.md). All S3 HTTP attempts, including retries,
share the process request budget. PostgreSQL deployments divide an explicit
aggregate S3 budget by the configured maximum simultaneous clients; cache and
query-memory limits remain per process. Required coverage gaps and object errors
fail queries rather than returning successful partial data.

## Source layout

| Path | Responsibility |
| --- | --- |
| [`cmd/vmtier`](../cmd/vmtier) | CLI dispatch, service lifecycle/scheduler, health/metrics, offline commands |
| [`internal/config`](../internal/config) | Strict JSON decoding, policy validation, effective limits, client construction |
| [`internal/archive`](../internal/archive) | Export, independent oracle verification, packing/publication pipeline, preflight, garbage collection |
| [`internal/catalog`](../internal/catalog) | SQLite/PostgreSQL repositories, leases, migration and maintenance |
| [`internal/pack`](../internal/pack) | Native pack/index format, validation, rotation, codec version pins |
| [`internal/seriesgroup`](../internal/seriesgroup) | Decision trees that divide the series of a tenant into groups, their selectors and predicates |
| [`internal/cold`](../internal/cold) | Coverage checks, selection, cache, range reads, query work accounting |
| [`internal/gateway`](../internal/gateway) | vmstorage-compatible read RPCs, result conversion and admission |
| [`internal/querylimit`](../internal/querylimit) | Query limit errors and refusal classification |
| [`internal/objectstore`](../internal/objectstore) | Local/S3 blob access, request budget, I/O statistics |
| [`scripts`](../scripts) | Bootstrap/build, stock-VM differential fixtures, qualification, evidence packaging |
| [`examples`](../examples) | Editable configuration templates; intentionally invalid until policy is set |
