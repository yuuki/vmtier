# Reproducing validation

Run commands from the repository root. Choose a suite for the runtime and behavior
being changed; historical reports describe their recorded revisions, not the
current checkout.

| Validation | Procedure |
| --- | --- |
| Go and harness regressions | [Setup and quick checks](#setup-and-quick-checks) |
| SQLite service integration | [SQLite service](#sqlite-service) |
| PostgreSQL repository, redundant gateways, migration, and database faults | [PostgreSQL repository and HA suites](#postgresql-repository-and-ha-suites) |
| Offline backup, restore, and process recovery | [Offline recovery](#offline-recovery) |
| Opt-in natural Hot retention transition (`-retentionPeriod=24h`) | [Natural Hot retention transition](#natural-hot-retention-transition) |
| Externally enforced bounded-lateness ingress and read-only query boundary | [Bounded-lateness ingress boundary](#bounded-lateness-ingress-boundary) |
| Workload and SQLite catalog smoke fixtures | [Workload and catalog qualification](#workload-and-catalog-qualification) |
| Formal models, model-based tests, deterministic simulation, crash tests and mutants | [Verification](verification.md) |
| Recorded results and limitations | [Evidence index](evidence.md) |

## Pinned environment

The target is **VictoriaMetrics OSS v1.156.0-cluster**, commit
`02bcbd7e56a1d341b31dfb74d96d631e8df323f7`. No VM patches are applied.
`build-vm.sh` verifies the SHA-256 of a pinned source archive and builds
vmstorage, vminsert, and vmselect using upstream vendored dependencies.
The pinned toolchains are Go 1.27.5 and Python 3.15.2. Bootstrap verifies the
committed Go modules and regenerates vmtier's vendor tree independently of the
stock VM vendor tree. Historical result files retain their original toolchains
and VM revisions; they do not establish validation of an upgraded dependency set.
SQLite and PostgreSQL service harnesses are described below. Evidence from the
previous all-S3 catalog architecture is kept under
[legacy-v1](results/legacy-v1/README.md) and is not included in current results.

## Setup and quick checks

Follow [getting started](getting-started.md#build-from-source) for prerequisites.
From the repository root:

```sh
./scripts/bootstrap.sh
make check build vet stock
python3 -m venv .venv-e2e
. .venv-e2e/bin/activate
python -m pip install -r scripts/requirements-e2e.txt
```

`make check` runs golangci-lint, `go mod tidy -diff`, actionlint and zizmor,
the Go race tests, the Python regression tests below, and the references of
the [property registry](properties.md). `make test-fuzz` runs
every Go fuzz target for `FUZZTIME` (30 seconds by default); CI fuzzes for 15
seconds per target and for three minutes in its weekly run. `make bench` writes
benchmark results to `bench.txt` for benchstat.

Use a fresh work directory for every suite. The commands below assume this setup,
including the active virtual environment for S3 tests. For documentation-only
changes, check links, CLI flags, and implementation claims; no benchmarks are needed.
The Python regression tests use only the standard library and can run before
building binaries or installing Moto. They cover fixture timing, subprocess
provenance, fault assertions, measurements, and evidence packaging.

## SQLite service

After building vmtier and the pinned stock VM binaries and installing the Python
dependencies in the setup above, run:

```sh
python3 scripts/e2e_serve.py --backend local --workdir .cache/serve-local-fresh
MOTO_SERVER="$PWD/.venv-e2e/bin/moto_server" python3 scripts/e2e_serve.py \
  --backend s3 --replicas 2 --pack-max-blocks 4 --workdir .cache/serve-s3-fresh
```

`--pack-max-blocks 4` forces multiple packs per nonempty fixture window while
retaining the same coverage and exact query checks. Omit it to test default pack
limits; see [archive packing](archive-packs.md) for the pipeline bounds.

This harness starts one SQLite `serve` process. It exercises automatic archive
progress, a failed tenant alongside a healthy tenant, interrupted export and restart,
exclusive ownership, configuration drift rejection, Hot absence, 360 exact query
comparisons, metadata, cache behavior, corrupt objects, offline maintenance, and
compaction. [Service suite checks](#service-suite-checks) lists them.
The archive-age boundary is held between complete windows by a fixture-specific H;
there is no runtime clock override or scheduler pause mode.

The combined stock vmselect defaults to `-search.maxLabelsAPIDuration=30s` in
the harness. The earlier uncached S3 metadata scan exceeded the stock five-second
deadline. After the reader changes, [measured runs](metadata-validation.md)
passed with `--labels-api-duration 5s`, while still validating full payload blocks.
See [service validation](serve-validation.md) for results, preserved failure evidence,
provenance, and unexecuted checks. Loopback timings do not qualify provider performance.

`GO_BIN` selects the Go binary. `VM_SOURCE_DIR` selects where the verified pinned
VM source is extracted; use a new directory or one already prepared by these
scripts. An arbitrary existing source tree is rejected.

Each run creates an isolated directory and starts dedicated processes on available
loopback ports. Pass a **new or empty directory** to `--workdir PATH`; nonempty
directories are rejected. If omitted, a temporary directory is created. At exit
the harness stops only the processes it started and leaves
logs, configurations, `results.json`, and isolated VM data. It has no option to
connect to an external VM or a real S3 service. S3 tests use Moto 5.2.5 and public,
test-only credentials.

`scripts/s3_compat_proxy.py` sits in front of Moto. It rejects requests containing
conditional headers (`If-*`, `x-amz-copy-source-if-*`, `x-amz-if-*`,
`x-amz-mp-object-size`) and multipart LIST queries (`ListMultipartUploads`,
`ListParts`) with 501, allows S3 multipart upload (`CreateMultipartUpload`,
`UploadPart`, `CompleteMultipartUpload`, `AbortMultipartUpload`), and strips
object-level and `CompleteMultipartUpload` ETags (passing only `UploadPart`'s
opaque part completion token). It validates Content-MD5 on every PUT and
requires valid Content-MD5 on every `UploadPart`. At completion the suite checks
that there were no conditional requests, that ETags were removed, that Range GETs
occurred, and that every PUT carried valid Content-MD5. This is not a test
against Sakura Object Storage.

`results.json` records the executor hostname, SHA-256 of binaries, harness files,
and Go source tree, start/end UTC timestamps, and OS/Python/Moto versions.
Set `GO_BIN` or put Go on `PATH` to record its version.

## Service suite checks

- Load the same fixture into a reference VM retaining the full period and into
  Hot before archive. Standard Python generates remote-write protobuf and literal
  Snappy while preserving the stale NaN bit pattern.
- Use tenants `1:2` and `7:9`, each with 16 series, and 17,654 input samples in
  total. Generate five hours at a 30-second interval, including irregular gaps,
  counter resets, label churn, empty/missing labels, duplicate/conflicting values
  at the same timestamp, staleness, NaN, ±Inf, and archive-boundary ±1 ms. Values
  differ between tenants.
- Archive the oldest three hours with one-hour windows. Choose H at fixture
  creation so the next eligible window remains 30 minutes away, regardless of
  the UTC-hour phase; record the exact H and eligibility deadline.
  The test contract uses Hot retention=240h, lateness=30m, and safety margin=30m.
  Fixture ingestion is the only write activity during the experiment.
- Start `serve` without a catalog and require it to fail without creating one.
  After `catalog init`, make the source unavailable and require generation 0, a
  failed `/ready`, a successful `/serving`, and failed Cold queries.
- Stop `serve` during a native export and confirm the catalog remains at
  generation 0. After restart, keep one tenant's source unavailable: the other
  tenant must reach full coverage and stay queryable. Then `serve` must archive
  all six stream windows.
- While `serve` owns the catalog, require `status`, `verify`, `catalog backup`,
  and a second `serve` to fail without changing the catalog.
- Query Cold using a stock vmselect connected only to `serve`, and confirm the
  object Range GET counter increases. A raw export of Cold must return no sample
  at or after the coverage boundary.
- Stop Hot, restart it with a **new data directory**, and ingest recent samples
  only. Confirm raw export of all series over the old period is empty for both
  tenants. This proves Hot absence by reconstructing the fixture; it does not
  wait for actual retention expiry.
- Reject changes to the committed coverage origin, archive age, allowed
  lateness, source, blob locator, and catalog ID without changing the catalog.
  A restart with the unchanged configuration must not export a completed window
  again.
- Run 30 expressions × 2 tenants × 3 periods (Cold, Hot, and the boundary) × 2 APIs
  (instant and range), for 360 comparisons. Normalize order and require **exact
  equality** of timestamps, labels, and VM's numeric strings, without floating-point
  tolerance. Cover rollups, aggregation, vector matching, offsets, subqueries,
  `@`, and regexp/negative matchers.
- Compare label names, label values, and series discovery with the reference VM,
  including Cold data.
- Restart `serve` with a 32 MiB cache and run `cold_only[30m]` twice. The second
  query must perform zero Range GETs and return the same values. Stop `serve` and
  require queries to fail. A restart from the same SQLite state must restore
  the exact query results.
- Missing, truncated, and checksum-invalid objects must make queries fail.
  Restoring the original bytes must restore successful queries. After `serve`
  stops, the same damage must make offline `verify` fail, and `verify` must pass
  again on the original bytes.
- Establish exact baseline results with the Cold cache disabled, then interrupt
  only blob access while `serve` stays running. The
  local fixture moves object contents out of the open storage root; the S3 proxy
  rejects every request with a fixture-specific HTTP 503 while retaining Moto's
  data for restoration. Require a frontend HTTP error containing that blob error,
  and increments in Cold query, query-error, and object-GET counters. S3 also
  records rejected GETs at the proxy. Connection refusals and unrelated timeouts
  cannot satisfy this check. `/health` and `/ready` must remain successful because
  readiness checks catalog/coverage, not blob availability. Restore blob access
  and require exact reference results and unchanged published catalog/coverage.
  New reports retain these observations under `blob_outage`.
- Call delete through the Cold-only vmselect and require an explicit unsupported
  error.
- After a clean stop, run `catalog backup` and `verify`. Compact to two-hour
  windows with `compact`, delete the superseded objects, and repeat `verify`,
  the 360 comparisons, and the metadata comparison.
- After the compaction, write late samples for one tenant to the reference and
  to Hot, which holds recent data only: a new series, and new timestamps of a
  stored series, across a compacted span and a window. Repeat `backfill
  -dry-run` until Hot serves all of them to the export, then run `backfill`.
  Require the two replacements with the stored bounds, unchanged coverage and
  an unchanged other tenant, the superseded keys in the retired ledger, and,
  after those objects are removed, a passing `verify`, exact comparisons
  through the Cold-only frontend (which prove that Cold holds the added
  samples and kept the stored ones) and through the tiered frontend. A second
  run must write nothing, and a run after Hot received another value for a
  stored sample must fail and leave the catalog unchanged.
- Require zero conditional-request rejections, at least one removed ETag, and
  valid Content-MD5 on every PUT in the S3 proxy counters. Validate each MD5 against
  its request body.

All vmselect instances use `-search.disableCache`,
`-search.denyPartialResponse=true`, `-replicationFactor=1`,
`-globalReplicationFactor=1`, and `-search.skipSlowReplicas=false`.
Set `-dedup.minScrapeInterval=1ms` consistently on reference/Hot storage and all
vmselect instances. With `--replicas 2`, reference and Hot each use two vmstorage
instances; only vminsert's replication factor becomes 2. Top-level reads must not
skip Hot or Cold as if they were interchangeable replicas.

## PostgreSQL repository and HA suites

Use a disposable PostgreSQL 17 database and set `VMTIER_TEST_POSTGRES_DSN` before
`make test race`, or run `make test-integration`, which runs only the PostgreSQL
packages and fails when the variable is unset; integration tests otherwise skip
explicitly. Tests isolate
themselves in temporary schemas. See [PostgreSQL setup](postgres-catalog.md#build-and-integration-tests).

With HAProxy, `psql`, Moto, and the pinned stock VM binaries installed:

```sh
export VMTIER_TEST_POSTGRES_DSN='postgres://vmtier:vmtier@127.0.0.1:5432/vmtier_test?sslmode=disable'
make build test race vet stock
python3 scripts/e2e_postgres.py --replicas 2 --pack-max-blocks 4 --workdir .cache/postgres-gateways-fresh
python3 scripts/e2e_postgres.py --replicas 2 --pack-max-blocks 4 --migrate-sqlite --workdir .cache/postgres-migration-fresh
python3 scripts/postgres_ha.py --postgres-bin /usr/lib/postgresql/17/bin \
  --race --workdir .cache/postgres-faults-fresh
```

The gateway harness exercises two candidates, archiver takeover, gateway/proxy
loss, static S3 budget allocation, and exact stock-VM comparisons. The commands
above force multiple packs per nonempty window. Migration mode
first archives into SQLite and verifies a stopped-writer metadata cutover without
object PUTs. The database fault harness initializes its own primary and synchronous
standby and exercises commit-response loss, stale writers, transport failures,
and explicitly fenced promotion. It runs as an unprivileged user and needs no
existing database server. All work directories must be fresh.

The [HA report](postgres-ha-validation.md) separates retained v1.128.0-cluster stage
evidence from v1.155.0-cluster integration runs. Reproduction commands use the
current checkout and pin; preserve new reports separately from earlier artifacts. These local
suites do not qualify production HA controllers, multi-AZ partitions, the outer
L4 endpoint, or actual S3 providers.

## Interpreting measurements

`results.json` records pack/index bytes, archive counters, range-query latency
distributions during the 360 comparisons, and Range GET/download counters for the
cache test.

The expressions in each time period include more than raw selectors. An expression
evaluated in the Hot period can still need Cold through offsets or lookback.
Do not interpret the `hot` distribution as strictly Hot-only overhead. These are
small measurements against Moto on the same machine, not a general S3/network
performance test.

Only the separate cache test runs with a 32 MiB cache. VM result cache remains
disabled in this suite; the [result cache suite](#stock-result-cache) enables it.

Real Sakura/AWS S3/MinIO IAM, TLS, consistency, sustained load, high cardinality,
actual retention expiry,
external ingress rejection of late writes, resharding, multiple-writer operation,
and compatibility with every VM version are outside this suite's scope.

Separate Go regression tests reject H/L contract changes at the catalog,
archiver, and gateway. The archiver rejects them before new PUTs or exports; the
gateway fails queries and readiness even with a warm cache. Coverage-gap tests use
fixtures whose initial contract already has a shorter H, rather than substituting
a later configuration mismatch for an actual missing-coverage test.

The suites' fixtures use a shared archive-age calculation that places the next eligible
window exactly 30 minutes after fixture creation. A run may begin at any point in
the UTC hour; crossing the next UTC hour does not itself change required coverage.
The report records `created_at_ms`, `archive_age_ms`, `next_eligible_at_ms`, and
`finished_at_ms`. Each suite must finish its assertions within that 30-minute
horizon and reports failure if it does not. Actual production eligibility and
coverage checks remain active. The [historical hour-boundary failure](serve-validation.md)
is preserved separately.

## Runtime provenance

The suites select workload-child `GOMAXPROCS` in this order: `--gomaxprocs N`,
the outer `GOMAXPROCS` environment variable, then `2`. The selected value must be
a positive integer and applies equally to stock VM, `serve`,
interrupted commands, and synchronous maintenance CLI commands. For example:

```sh
GOMAXPROCS=7 python3 scripts/e2e_serve.py --gomaxprocs 3 --backend local --workdir .cache/runtime-local
```

Here the wrapper has `GOMAXPROCS=7`, while every workload child receives `3`.
`results.json` records the outer value, selection source, chosen value, and each
managed or one-shot process's command, allowlisted runtime environment, and exit
status when available. Records are appended before launch and retained on expected
or unexpected failures. Credentials and unrelated environment variables are not
recorded.
The recorded value is the environment actually passed to the process, not a
measurement of Go's scheduler or a claim about peak process memory. Executable
version probes are outside the measured workload.

Before this correction, managed children always received `GOMAXPROCS=2` while
one-shot commands inherited the wrapper environment. Historical result JSON remains
unchanged; the [stage 2 narrative](serve-validation.md) distinguishes those settings.
Run the focused harness regressions with:

```sh
python3 -m unittest discover -s scripts -p 'test_e2e_harness.py' -v
```

## Metadata measurement

The harness records `metadata_measurements` for label names, two label-value
selectors, and series discovery for both tenants. Each observation includes exact
reference comparison status, tiered latency, and deltas in object GET requests,
Range GET requests, and downloaded bytes. The initial `uncached` phase disables
the immutable cache; stock vmselect result caching stays disabled throughout.

To reevaluate the stock five-second labels deadline after reader changes and
collect repeat measurements on the same fixture, use a fresh work directory:

```sh
python3 scripts/e2e_serve.py --backend s3 --replicas 2 --labels-api-duration 5s \
  --measure-warm-metadata --workdir .cache/metadata-sqlite-5s
```

`--labels-api-duration` accepts `5s` or the retained default `30s`; the effective
value appears in the report and the child vmselect command. A deadline failure
remains a failed suite and the partial metadata measurement is retained. Do not
interpret a successful query with fewer returned series as an improvement: all
phases keep the exact reference comparisons.

The optional `prime` and `warm` passes run after the existing 32 MiB cache test.
The prime pass may reuse entries from prior calls, so it is not a cold-cache
measurement. The subsequent warm pass is a repeated workload, not a guarantee
that every entry fits or that zero GETs occur. These per-call counters are process
observations; in this fixture archival has completed and does not upload during
the measurement. On S3, request counts include transport retries. Loopback latency
and this small fixture do not establish a general metadata deadline guarantee.

## Offline recovery

The dedicated recovery suite starts disposable stock VM clusters and uses a
SQLite catalog archived by `serve`. It then performs backup, restore to a new
catalog ID, crash recovery and catch-up, and it requires the refusal of an
expired backup:

```sh
python3 scripts/e2e_recovery.py --workdir .cache/recovery-local
python3 scripts/e2e_recovery.py --replicas 2 --workdir .cache/recovery-replicated
```

The work directory must not already exist. `--gomaxprocs` uses the same precedence
as the other suites. `--rollover-delay` defaults to 60 seconds: the archive policy
is chosen so a real wall-clock eligibility boundary advances during the run,
without a production clock override or a changed archive contract. If the
backup fails to finish before that deadline, the suite fails and asks for a larger
delay; it never silently skips the older-backup recovery check.

`report.json` retains provenance, each process command, exact comparison counts,
catalog IDs and coverage, backup
age, downtime, retention headroom, and failure evidence. SIGKILL is injected after
native objects have been uploaded and before the independent raw oracle completes,
and again after a committed recovery. The expired-source negative case uses a
short configured recovery deadline and reconstructs an empty disposable Hot;
it does **not** establish natural VM retention expiry. See the
[measured recovery report](recovery-validation.md) for results and limitations.

Hosted CI runs the local recovery suite and includes its complete `ci-recovery-local`
work directory in the existing byte-preserving evidence archive, including on
failure. This is additional process recovery coverage, not a power-loss test.

## Stock result cache

The result cache suite keeps one top-level stock vmselect with its rollup result
cache enabled (`-search.cacheTimestampOffset` equal to the fixture's 30-minute
`lateness`) for the whole run, next to a second top-level vmselect over the same
nodes with `-search.disableCache`. Every answer is compared, without tolerance,
with a reference cluster whose vmselect also disables the cache
([ADR 0019](adr/0019-stock-result-cache.md)):

```sh
python3 scripts/e2e_result_cache.py --workdir .cache/result-cache-local
python3 scripts/e2e_result_cache.py --replicas 2 --workdir .cache/result-cache-replicated
```

The work directory must not already exist. `--rollover-delay` defaults to 120
seconds: as in the recovery suite, a real wall-clock eligibility boundary makes
one more window eligible during the run, after the cache was filled while that
window was Hot-only. The suite fails and asks for a larger delay if the cache
fill or the backup does not finish before the boundary.

The stages are: fill and repeat; gateway stopped; fourth window published;
catalog restored from the older backup under a new ID, held one window short of
its required coverage, then caught up; every object unavailable; Hot recreated
without the archived samples; frontend restarted on its saved cache; and a
sample that arrives 10 to 12 minutes late, which a third frontend with a 1-second
offset must miss. During the gateway stop, the coverage gap and the object
outage, a query that the cache does not hold must fail on both frontends, repeat
as a cache miss and leave the number of cache entries unchanged; answers that
the cache holds must be served and equal the reference.

`report.json` records each stage's comparison count and the frontend's cache
counters (`vm_rollup_result_cache_*`), the error bodies, and the same provenance
as the other suites. The suite waits for stock VM's one-second `/metrics` copy
before it reads a counter. See the
[result cache report](result-cache-validation.md) for results and limits. Hosted
CI runs the local case as `ci-result-cache-local`.

## Normalized and exported archive forms

The normalization suite archives the windows of one Hot cluster twice, in the
normalized form and with the exported blocks unchanged
([ADR 0021](adr/0021-lossless-window-normalization.md)), and compares stock
vmselect over each archive with a reference cluster that keeps all samples and
has no Cold tier. The comparison has no tolerance:

```sh
python3 scripts/e2e_normalization.py --workdir .cache/normalization-local
python3 scripts/e2e_normalization.py --pack-max-blocks 4 \
  --workdir .cache/normalization-multipack
python3 scripts/e2e_normalization.py --pack-max-blocks 4 --block-rows 128 \
  --workdir .cache/normalization-rows
```

`--block-rows` sets `max_block_rows`, and the suite checks that the dense series fills
blocks of that size.

Both clusters have two storage nodes with a replication factor of two. In
addition to the shared fixture (counters, stale markers, special values,
duplicate rows, a millisecond boundary), the suite writes different rows to each
storage node through one stock vminsert for each node: different numbers at the
same timestamp, a stale marker against a number, rows on one node only, different
decimal scales, infinities, and rows 1 ms apart. One tenant has no sample in the
archived range, one series has an empty window, one counter resets half an
hour into a window and at a window start, and one series has 14,400 rows in
each window, more than the 8,192 rows of one block. The suite first requires
that the reference itself returns the greater number and the number before a
stale marker.

The stages are:

1. Archive in both forms. The normalized packs must hold exactly one row for
   each verified sample, inside their window. The blocks of a series must not
   overlap across all packs of its window, and the dense series must have
   several blocks in each window, so that this check compares real pairs of
   blocks. No window may fall back to the exported form. The exported packs
   must hold at least two rows for each sample and blocks that leave their
   window.
2. Cold alone: the raw samples and every query of each archive equal the
   reference over the archived range.
3. Hot and Cold while Hot still holds every archived row on both replicas.
4. `vmtier audit` of one more archive, whose source lists at most two series at
   once. It must find no missing series. After series are written to Hot alone,
   with new label sets and names, labels that the source treats in a special
   way, and no name, it must report
   exactly those in the window that has their samples, and pass after a
   backfill.
5. Hot recreated without the archived rows, then given rows at archived
   timestamps that are greater, smaller or stale: the merged answers of each
   archive equal the reference, which holds all rows. At the end, the recreated
   Hot must hold no archived row of the series that received no late row.

Each stage compares the raw samples, every expression as a range query and as
instant queries near the end of the range and inside the archived range, and,
when Hot is part of the answer, the metadata. A comparison of two empty answers
proves little, so for each tenant with archived samples most range queries and
most instant queries inside the archived range must return data.

`results.json` records the rows, blocks and bytes of each form, the comparison
count, the number of comparisons whose reference answer holds data, and the
same provenance as the other suites. The Hot history drop
reconstructs Hot; it is not natural retention expiry. Hosted CI runs the forced
multi-pack case as `ci-normalization-local`. See the
[normalization report](normalization-validation.md) for results and limits.

## Pack index encodings

The binary pack index ([ADR 0022](adr/0022-binary-pack-index.md)) must return
exactly the results of the JSON index. The checks are:

- `go test -mod=vendor ./internal/pack ./internal/cold ./internal/gateway
  ./internal/archive`. The pack tests encode, decode and change binary
  indexes. The Cold reader tests publish the same windows with each encoding
  and compare sample searches and the label, label value and series APIs for
  equality, regular expression and negative matchers on present, missing and
  empty labels, for several time ranges and two tenants. They also check that a
  changed, truncated, missing or foreign index fails the search. The archive
  test holds both encodings in one catalog and compacts them.
- `make test-fuzz` runs `FuzzBinaryIndex` (changed index bytes),
  `FuzzBuildPacks` (every built index in both encodings) and `FuzzMatcher`
  (the prefilters keep every series that the matcher accepts).
- The service suite compares stock vmselect over Hot and Cold with a reference
  cluster. It writes binary indexes by default, also in its compaction step,
  and requires that its queries read only indexes of that encoding.
  `--index-encoding json` does the same with JSON indexes. Hosted CI uses it
  for the `ci-serve-s3-json` run; the `ci-serve-local` and `ci-serve-s3` runs
  keep the binary default.

```sh
python3 scripts/e2e_serve.py --backend local --index-encoding json \
  --workdir .cache/serve-json-index
```

To measure both encodings on the same windows, set the scale as
`windows,packs per window,series per pack,samples per series` and name a
report. Without the variables the test runs a small fixture.

```sh
VMTIER_INDEX_MEASUREMENT=24,2,10000,240 \
VMTIER_INDEX_MEASUREMENT_REPORT=$PWD/docs/results/selective-index/measurement.json \
  go test -mod=vendor -count=1 -timeout 60m -run TestIndexEncodingMeasurement -v ./internal/cold
```

See the [selective index report](selective-index-validation.md) for the
recorded results and their limits.

## Manual backfill

The [manual backfill](operations.md#manual-backfill) is covered by Go tests, by
the formal models, and by the last step of the [service suite](#service-suite-checks)
against stock VM.

- `internal/archive/backfill_test.go` runs the command's pipeline against a
  source whose samples change between passes: added samples and series reach
  Cold and nothing else changes; a run without new samples, and a dry run,
  write nothing; a source that serves another value for a stored sample is
  refused, and a second row that the deduplicator drops is ignored; every
  stored sample is checked in the read-back packs apart from the merge; a source that lost a series does not remove it from Cold; a failure
  before the commit leaves the window and only recorded orphans; a compacted
  span is replaced whole and a range that cuts it is refused; ranges outside
  the published windows, windows that Hot no longer holds and the sample limit
  are refused.
- `internal/catalog/backfill_test.go` checks the replacement transaction on
  SQLite and, with `VMTIER_TEST_POSTGRES_DSN`, on PostgreSQL: unrecorded keys,
  a stale digest, a range that is not one stored window, the idempotent
  replay, the retired ledger records, unchanged coverage, and PostgreSQL's
  lease requirement and fencing.
- `cmd/vmtier/backfill_test.go` runs the command on a SQLite catalog.
- `make test-tla` checks `VmtierPublication_Backfill*.cfg` (a base window, and
  a compacted span with a witness that the span is reached), and `make
  test-quint` the `coldread_backfill_*` modules.

## Natural Hot retention transition

The fast CI suites (`e2e_serve.py`, `e2e_recovery.py`, and
`e2e_postgres.py`) recreate Hot in a fresh directory with recent samples only;
they prove Hot absence quickly but do not wait for stock VictoriaMetrics
retention to expire data naturally. To exercise a real stock VM retention
transition (`-retentionPeriod=24h`) on one persistent Hot storage directory
without Hot replacement or any production clock override, run the opt-in
retention harness sequentially with fresh work directories:

```sh
export GOMAXPROCS=3
make bootstrap build stock
python3 scripts/e2e_retention.py --backend local --replicas 1 --workdir .cache/retention-local-fresh
MOTO_SERVER="$PWD/.venv-e2e/bin/moto_server" python3 scripts/e2e_retention.py \
  --backend s3 --replicas 2 --workdir .cache/retention-s3-fresh
```

Each run waits in real wall-clock time (~3.5–4.5 minutes local, ~8–9 minutes
uncached Moto S3) for stock VM's real `24h` retention to expire chronologically
flushed old windows from the unchanged Hot storage directory while preserving a
`30d` reference VM. It verifies pre-expiry parity, a bounded archive outage that
recovers within remaining headroom, 0-byte post-expiry Hot raw exports alongside
retained recent Hot data, Cold-only expired metadata, 480 exact instant/range
comparisons plus 12 millisecond-boundary probes, 10 three-region span queries,
and tiered metadata checks across expired Cold, the natural retention boundary,
the live coverage boundary, and Hot-only intervals, zero re-exports of completed
windows after restart, and an exhausted-headroom outage past real VM expiry that
refuses post-restore catch-up before issuing source requests.

`results.json` records provenance, Hot storage directory path/inode/PID
identity before and after expiry, `H`/`L`/`R`/`w`/`s` policy, elapsed timings,
coverage/publication snapshots, outage/headroom evidence, and S3 proxy counters.
See [natural Hot retention validation](retention-validation.md) for recorded
results, CLI flags, and scope limits.

## Bounded-lateness ingress boundary

After building vmtier, the pinned stock VM binaries, and the operator example
gate (`make ingress-gate`), with `haproxy` installed:

```sh
make build ingress-gate stock
go test -race -mod=vendor ./examples/ingress/lateness-gate
python3 scripts/e2e_ingress.py --replicas 1 --workdir .cache/ingress-local
python3 scripts/e2e_ingress.py --replicas 2 --workdir .cache/ingress-replicated
```

The Go unit tests exercise exact millisecond boundary timestamps (`cutoff` vs
`cutoff - 1 ms`), zero/negative/future timestamps, atomic mixed-batch
rejection, Snappy and Zstd payload fidelity, bypass paths and headers,
decompression limits, forward timeouts with zero retries, and queued-retry
expiration across an advancing clock.

The stock-VM E2E suite runs under a real wall-clock `H > L` contract
(`window=15s`, `max_ingress_age=30s`, `forward_timeout=3s`,
`vmstorage -maxBackfillAge=33s`, `L=42s`, `H=48s`, `-inmemoryDataFlushInterval=1s`,
no clock override). It verifies fail-closed rejection of
`lateness_enforced=false`, Snappy and Zstd writes admitted within `L`, a
near-cutoff late-but-permitted write into Window 0 before `L`, rejection of
late/boundary/mixed batches and import/backfill/protocol/header/traversal
bypasses before reaching `vminsert`, private `-metrics-listen` isolation,
disabled `vmstorage` `/insert/*` ingestion, storage-layer `-maxBackfillAge`
dropping of a simulated stale `vminsert` flush, queued-retry expiry
(`503` -> `409 Conflict`), natural Hot flush visibility without `force_flush`
before archival, blocking of `GET`/`POST` `/delete/*`, `delSeries`, `/admin/*`,
`/internal/*`, `/metrics`, and `/flags` at HAProxy (`403`) and direct deletes at
`vmselect` (`401` via `-deleteAuthKey`), Hot reconstruction with `vmtier serve`
stopped to avoid archiver races, and exact differential query and metadata
comparisons through HAProxy. Hosted CI runs the two-replica suite and packages
`ci-ingress-replicated` into `e2e-evidence.tar.gz`. See the
[deployment guide](bounded-lateness.md) and
[measured validation report](bounded-lateness-validation.md).

## Workload and catalog qualification

After the same build setup, run the small local fixtures used by CI:

```sh
python3 scripts/qualify_workload.py --tenants 2 --series 1000 \
  --history-hours 4 --dense-hours 2 --replicas 2 \
  --workdir .cache/workload-smoke-fresh
python3 scripts/catalog_capacity.py --hours 24 --tenants 2 --repeats 1 \
  --output .cache/catalog-smoke-fresh/results.json \
  --workdir .cache/catalog-smoke-fresh/work
```

These exercise the qualification harnesses; their sizes do not establish the
full measured envelope. Use new work/output paths to preserve earlier evidence.
`catalog_capacity.py` builds its own dedicated test binary; select a Go executable
with `--go /path/to/go` (or `GO`), not `GO_BIN`. The expensive Go catalog fixture
skips ordinary `go test` unless invoked with its qualification environment.

The [workload report](workload-validation.md) gives full commands and the recorded
envelope of 5,000 series per tenant. The harness default of 10,000 is the original
target whose broad query exceeded the unchanged query allowance. Two dense hours
plus one 24-hour sentinel series per tenant do not qualify 24 hours of dense data
for the whole cohort. Use the report's explicit workload and pressure flags.

The [catalog capacity report](catalog-capacity-validation.md) separately covers
87,600 logical windows through the real SQLite API, with no blob I/O. Its
publication rate is not archive throughput or PostgreSQL capacity evidence.
Both reports retain their original revisions and dependency pins.

## CI evidence

The [test workflow](../.github/workflows/ci.yml) builds vmtier, the ingress
gate and stock VM once for five parallel E2E jobs. The Go tests and catalog
qualification run separately. Each job packages its available `.cache/ci-*`
work directories even after a failure. The `Go and E2E checks` job combines
the parts into `e2e-evidence.tar.gz` and uploads it as `e2e-evidence`. It fails if any
prerequisite failed or a successful suite left no evidence directory.
The intermediate binaries and parts expire after seven days. After that,
rerun the entire workflow to regenerate them.

[ADR 0028](adr/0028-parallel-ci.md) records the timings and suite grouping.
[Verification](verification.md#ci) explains how to reproduce a single shard.

After downloading and unzipping the artifact, run `tar -xzf e2e-evidence.tar.gz`.
The archive preserves original tenant paths (including colons), hidden files,
logs, and result bytes. Failed suites may leave partial directories; an empty
archive means setup failed before any work directory was created. Packaging and
upload also run after test failure and do not turn a failed test into success.

The initial [PR run](https://github.com/yuuki/vmtier/actions/runs/42209065311)
and [push run](https://github.com/yuuki/vmtier/actions/runs/42209044949) passed
their build, test, race, vet, and four E2E steps, but failed artifact upload because
the action rejected colons in nested fixture paths. Those runs were not successful
CI runs. Historical local result files remain unchanged.


See the [workflow](../.github/workflows/ci.yml) for the current suite matrix and
[evidence index](evidence.md) for recorded results.

## Release and supply-chain checks

The `test` workflow's `release-check` job builds two release snapshots of the
pushed commit in the pinned builder. The first also runs `go test` with release
tags and static musl linking. Each build checks the linked modules, their license
digests, and the embedded C library versions against `release/licenses.json`. The
job requires identical file hashes and `SHA256SUMS`, then runs the smoke test on
the archive and its `.deb` and `.rpm` packages. That test checks the exact asset
set, static linking, the presence of every recorded notice, `vmtier version`, and
SQLite catalog initialization in the static binary. It also installs each package
into an empty root with `dpkg` and reads the `.rpm` with `rpm`, and it requires
the same binary and documents as the archive. The job uploads the snapshot as
`release-snapshot`. The `security`
workflow runs `make vulncheck` (govulncheck) and CodeQL for Go and Python on
every pull request, every push to `main` and weekly
([ADR 0035](adr/0035-ci-push-runs-on-main-only.md)). Its `workflows` job runs `make lint-actions`: actionlint
and zizmor over `.github/`, including zizmor's online audits. The `test`
workflow's `lint` job runs golangci-lint and `go mod tidy -diff`, and its `fuzz`
job runs `make test-fuzz`.
`python3 -m unittest discover -s scripts -p 'test_*.py'` covers the packaging
logic without Docker. A tag runs the full [release gates](releasing.md#maintainer-procedure).
This includes the suites above against the packaged binary; their evidence is
uploaded as `release-e2e-evidence`.
