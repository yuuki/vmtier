# Validation evidence

Reports describe their recorded revisions, environments, fixtures, and limitations.
They are not automatically refreshed when implementation changes. Historical
results using an earlier VM pin do not validate the current dependency set; see
[compatibility](compatibility.md) for upgrade boundaries. Follow
[testing](testing.md) to produce new results and preserve their provenance.
Raw artifacts remain under [`results/`](results/) at their existing paths.

For a repeatable [history handoff check](adr/0030-bootstrap-from-vmstorage-backups.md#compare-before-confirming-the-plan),
run `make build stock` and `python3 scripts/e2e_history.py`. The fixture compares
the milliseconds on either side of both transitions before importing. It cannot
establish that an operator's backups contain all nodes.

For [disk cache metrics](serve.md#monitoring-the-index-cache), run
`go test -mod=vendor ./cmd/vmtier ./internal/cold/indexdisk -run 'Test(DiskCacheMetrics|EvictionPressure|CacheIOErrorAccounting|UnsafeFileIsNotRemoved)$'`
after bootstrap. These tests exercise local fills, lookups, eviction charges
and error accounting. They do not measure SSD performance or S3 savings.

| Report | Scope |
| --- | --- |
| [results/vm-upgrade-2026-11-19](results/vm-upgrade-2026-11-19/README.md) | Upgrade to the v1.156.0-cluster pin: all CI E2E suites, the previous pin against stock v1.156.0, native-format identity, matcher semantics, and query cancellation across gateway and vmselect versions |
| [vm-version-investigation.md](vm-version-investigation.md) | Historical OSS cluster RPC/native/semantic boundaries, including v1.133.0 stale-conflict refusal and v1.134.0 differential results; does not extend support |
| [postgres-ha-validation.md](postgres-ha-validation.md) | PostgreSQL leases/fencing, gateway failover, stopped SQLite migration, and local synchronous-database faults; current integration and retained earlier-pin stage evidence |
| [serve-validation.md](serve-validation.md) | SQLite service and differential baseline |
| [sqlite-catalog-validation.md](sqlite-catalog-validation.md) | SQLite repository and original offline commands |
| [implementation-validation.md](implementation-validation.md) | Archive and reader implementation |
| [archive-validation.md](archive-validation.md) | Archive bounds |
| [compaction-validation.md](compaction-validation.md) | Window compaction 90-day measurement, stock-VM differential parity, TLA+/Quint verification, and fuzzing |
| [raw-oracle-validation.md](raw-oracle-validation.md) | Incremental raw oracle |
| [reader-validation.md](reader-validation.md) | Cache, shared reads, and range coalescing |
| [metadata-validation.md](metadata-validation.md) | Metadata comparisons and deadline measurements |
| [workload-validation.md](workload-validation.md) | Workload and combined memory measurements |
| [normalization-validation.md](normalization-validation.md) | Normalized against exported archive form: stock-VM differential with conflicting replicas and Hot/Cold overlap, and the 5,000- and 10,000-series workload fixtures in both forms at the v1.156.0-cluster pin |
| [selective-index-validation.md](selective-index-validation.md) | Binary pack index against the JSON index: separated index decode, selection and block decode costs, and searches of different selectivity over 1 and 24 windows with empty and warm caches (GETs, bytes, latency, decode time, query work); local object directory, not an object store |
| [catalog-capacity-validation.md](catalog-capacity-validation.md) | Historical catalog scale; capacity observation cost before and after stream totals |
| [result-cache-validation.md](result-cache-validation.md) | Stock vmselect result cache enabled across an archive transition, a stopped gateway, a restored catalog with a coverage gap, an object outage and a Hot history drop, against a cache-disabled reference |
| [recovery-validation.md](recovery-validation.md) | Offline recovery; its JSON v2 cutover is historical |
| [retention-validation.md](retention-validation.md) | Opt-in natural Hot retention transition (`-retentionPeriod=24h`), bounded outage recovery, and exhausted-headroom refusal |
| [bounded-lateness-validation.md](bounded-lateness-validation.md) | Externally enforced bounded-lateness ingress gate, queued-retry expiry, mutation blocking, and exact H > L differential queries |
| [foundation-validation.md](foundation-validation.md) | Foundation checks |
| [ci-evidence-validation.md](ci-evidence-validation.md) | CI evidence packaging |
| [release-validation.md](release-validation.md) | Hosted and cross-environment reproducible release builds, release workflow without a tag, systemd deployment example |
| [validation.md](validation.md) | Historical JSON v2 MVP baseline; the JSON v2 runtime was removed ([ADR 0017](adr/0017-remove-json-v2.md)) |

The [all-S3 v1 reports](results/legacy-v1/README.md) belong to a superseded
architecture and are excluded from qualification of either current service backend.

Local Moto/proxy checks exercise selected API constraints; they do not certify
real-provider authentication, quotas, durability, or performance. The fast CI
suites reconstruct Hot with recent data to prove absence quickly, whereas
[natural Hot retention validation](retention-validation.md) records the opt-in
real `-retentionPeriod=24h` expiry transition on one unchanged Hot storage
directory. Logical memory accounting is not a process RSS ceiling. The
[first-release design](design.md) tracks remaining qualification and acceptance.
