# Normalized archive form: differential checks and workload measurements

This report compares the two stored forms of an archived window
([ADR 0021](adr/0021-lossless-window-normalization.md)):

- **normalized** (`archive_normalization: "lossless"`, the default): one row
  for each sample that a query of the window can return;
- **exported** (`archive_normalization: "off"`): the native blocks as the Hot
  source exported them, as before the ADR.

The main results on this machine, at the `v1.156.0-cluster` pin:

- Query results are identical. A stock-VM differential suite passed 1,746
  exact comparisons against a full-history stock cluster, including replicas
  with conflicting rows and Hot rows that overlap archived rows.
- The exported form reproduced the earlier baseline: about 4.05 stored rows
  for each sample, and the 10,000-series target still failed with
  `query decoded/read budget exceeded`.
- The normalized form stored 1.00 row for each sample. The 10,000-series
  target passed with the unchanged 128 MiB allowance, with 382 exact
  comparisons. A broad one-hour query was charged a quarter of the decoded
  work.
- Not everything improved. Data object bytes grew by 38% in this fixture
  (total object bytes fell by 21%), and the archiver does more work for each
  window. The [remaining limits](#remaining-limits) apply.

These are local measurements of one synthetic fixture. They are not a
production capacity statement.

## Environment and provenance

All runs used one machine: 4 CPUs (Intel Xeon, 2.10 GHz), 15.7 GiB memory,
Linux 6.18, a local filesystem and SQLite. Stock VictoriaMetrics binaries were
built from revision `02bcbd7e56a1d341b31dfb74d96d631e8df323f7`
(`v1.156.0-cluster`).

The stock binaries were not built by `scripts/vm-source.sh`: the network
policy of this environment refused the source archive download. They were
built from the Go module `github.com/VictoriaMetrics/VictoriaMetrics` at
`v1.156.0-cluster`, which `go.sum` verifies and whose recorded origin is the
same revision, with the same version string. The module build resolves
dependencies through the module proxy instead of the vendored directory of the
source archive. Treat the stock binaries as equivalent in source, not as
byte-identical to a build of that script; hosted CI runs the same suites with
the script's build.

[`binaries.sha256`](results/normalization/binaries.sha256) lists the four
binaries. Every report records the same `vmtier` binary
(`1d62db106872…8473`); a build of this change in the same environment
reproduces it. Each report also records harness hashes, the fixture, the
effective limits and all process logs' locations.

## Stock-VM differential

[`scripts/e2e_normalization.py`](../scripts/e2e_normalization.py) archives one
Hot cluster in both forms and compares stock vmselect over each archive with a
reference cluster that keeps all samples and has no Cold tier. Labels,
timestamps and numeric strings must be equal; there is no tolerance. Both
clusters have two storage nodes and a replication factor of two.
[Testing](testing.md#normalized-and-exported-archive-forms) describes the
stages.

| Case required by #84 | How the fixture covers it |
| --- | --- |
| Replica overlap | Every shared series is on both storage nodes; the export returns both copies |
| Conflicting replicas | One vminsert for each storage node writes different rows: different numbers, a stale marker against a number, stale markers on both, rows on one node only, different decimal scales, infinities, rows 1 ms apart |
| Boundary-crossing blocks | Each series has one block for all three archived hours; every exported block leaves its window (300 of 300 blocks) |
| Staleness | Stale markers in the shared fixture and in the conflicting rows |
| Empty windows | One tenant has no archived sample (three windows without a pack); one series has no sample in the middle window |
| Counters | A counter with a reset inside a window and a reset at the first sample of a window; `increase`, `rate`, `resets` |
| Hot/Cold overlap | Hot still holds every archived row; then Hot is recreated without them and receives greater, smaller and stale rows at archived timestamps |

The suite first requires that the reference itself returns the greater number
and the number before a stale marker, so the conflicting rows are known to
exist on the nodes.

| Run | Result | Exact comparisons | Samples | Stored rows, normalized | Stored rows, exported |
| --- | --- | ---: | ---: | ---: | ---: |
| [default packing](results/normalization/differential-local.json) | passed | 1,746 | 18,158 | 18,158 | 132,888 |
| [`--pack-max-blocks 4`](results/normalization/differential-multipack.json) | passed | 1,746 | 18,158 | 18,158 | 132,888 |

In both runs the normalized packs held exactly one row for each verified
sample, no block reached outside its window, and no two blocks of a series
overlapped. The normalized form used 15,493 data bytes against 98,428 for the
exported form. The forced multi-pack run published 40 normalized packs and 76
exported packs for the same nine windows.

The existing suites also passed with the default normalized form:
`e2e_serve.py` with local objects, `e2e_serve.py` with the S3 test double, two
replicas and `--pack-max-blocks 4`, and `e2e_recovery.py`.

## Workload fixtures in both forms

[`scripts/qualify_workload.py`](../scripts/qualify_workload.py) ran the two
historical fixtures of the [workload qualification](workload-validation.md):
ten tenants, 30-second samples, one-hour windows, two dense hours, two Hot
replicas, 24 hours of history for one series of each tenant, with 5,000 and
with 10,000 series for each tenant. The budgets were unchanged: 128 MiB for
one query, 256 MiB shared, a 16 MiB cache. The four runs used one binary and
ran one after another on an otherwise idle machine.

| Measurement | 5,000 exported | 5,000 normalized | 10,000 exported | 10,000 normalized |
| --- | ---: | ---: | ---: | ---: |
| Result | passed | passed | **failed** | passed |
| Exact comparisons | 242 | 352 | – | 382 |
| Logical samples | 12,026,400 | 12,026,400 | 24,026,400 | 24,026,400 |
| Exported rows | 49,362,540 | 49,370,376 | 97,360,264 | 97,356,516 |
| Stored rows | 49,362,540 | 12,026,400 | 97,360,264 | 24,026,400 |
| Stored rows for each sample | 4.10 | 1.00 | 4.05 | 1.00 |
| Stored blocks | 200,571 | 100,220 | 400,603 | 200,220 |
| Data bytes (MiB) | 10.1 | 13.9 | 20.2 | 27.9 |
| Index bytes (MiB) | 51.4 | 34.6 | 102.6 | 69.0 |
| Object bytes (MiB) | 61.5 | 48.5 | 122.8 | 96.9 |
| Decoded work of a broad 1 h query (MiB) | 73.6 | 18.3 | refused | 36.6 |
| Decoded work of a 24 h query of one series (MiB) | 4.2 | 0.1 | not reached | 0.1 |
| Largest work of one query (MiB) | 88.0 | 28.2 | 128.0 (limit) | 56.5 |
| Broad 1 h query, median / max (ms) | 239 / 300 | 106 / 144 | refused | 234 / 288 |
| Complete-hour sample count, median / max (ms) | 215 / 267 | 97 / 126 | not reached | 219 / 273 |
| One series, 1 h, cold cache, median / max (ms) | 61 / 74 | 43 / 55 | not reached | 86 / 105 |
| One series, 24 h, median / max (ms) | 112 / 142 | 80 / 103 | not reached | 177 / 232 |
| Series metadata, median / max (ms) | 213 / 252 | 104 / 114 | not reached | 208 / 243 |
| Archive catch-up (s) | 39.7 | 37.1 | 54.2 | 73.0 |
| vmtier CPU during catch-up (s) | 64.5 | 57.9 | 50.9 | 120.5 |
| Exact broad queries answered during catch-up | 158 | 268 | 0 | 298 |
| Normalizer peak (MiB) | 0 | 2.9 | 0 | 5.7 |
| Verifier peak (MiB) | 21.7 | 11.9 | 43.4 | 23.9 |
| Pack buffer peak (MiB) | 11.1 | 8.8 | 22.3 | 17.7 |
| vmtier peak RSS (VmHWM) during catch-up (MiB) | 255.7 | 167.0 | 188.6 | 271.2 |
| vmtier peak RSS (VmHWM) of the query phase (MiB) | 156.8 | 88.9 | not reached | 138.6 |
| Burst of six broad queries | 2 exact, 4 refused | 2 exact, 4 refused | not reached | 2 exact, 4 refused |

Reports:
[5,000 exported](results/normalization/qualified-5000-off/results.json),
[5,000 normalized](results/normalization/qualified-5000-lossless/results.json),
[10,000 exported](results/normalization/target-10000-off/results.json),
[10,000 normalized](results/normalization/target-10000-lossless/results.json).
Raw memory samples are stored beside each report as `memory-samples.json.gz`;
decompression reproduces the bytes whose SHA-256 the report records.

### Reading the numbers

- **Amplification.** The exported form stores about four rows for each
  sample: each two-hour block is exported for both windows that it touches,
  from both replicas. The normalized form stores exactly the samples; the
  archiver additionally requires this equality before it publishes a window.
- **Decoded work.** The reader charges 32 bytes for each row of a selected
  block. The charge of a broad query fell by the amplification factor
  (73.6 MiB to 18.3 MiB at 5,000 series). The query that exceeded 128 MiB at
  10,000 series in the exported form used 36.6 MiB of decoded work in the
  normalized form.
- **Baseline at the current pin.** The exported 10,000-series run failed at
  the first broad query, as the historical run did, with 4.05 stored rows for
  each sample. The pin upgrade did not change the amplification.
- **Latency.** At 5,000 series the broad queries took about half the time.
  The comparison at 10,000 series has no exported counterpart, because those
  queries were refused.
- **Archive time and CPU.** At 5,000 series the two forms are comparable, and
  the normalized run was slightly faster while it also answered more queries.
  At 10,000 series the numbers are **not comparable**: in the exported run
  every concurrent query was refused at once, so the archiver had the machine
  to itself, while the normalized run answered 298 broad queries during
  catch-up. A separate benchmark of the pack build alone
  (`BenchmarkBuildWindowForms`, 2,000 series, two replicas) measured about
  144 ms for the normalized form against about 78 ms for the exported form
  for one window: the normalizer decodes each exported block twice,
  deduplicates, encodes and verifies each new block.
- **Memory.** The normalizer retained at most 5.7 MiB, because it keeps the
  encoded blocks and decodes one series at a time. The verifier held about
  half as much, because it holds samples instead of physical rows. Peak RSS at
  5,000 series fell in both phases. Peak RSS during catch-up at 10,000 series
  is again not comparable, because only the normalized run executed queries.
- **Admission.** The burst of six broad queries still admits two and refuses
  four in every run. Admission reserves the whole per-query allowance, so
  normalization does not change how many queries are admitted together.

## Remaining limits

- **Data bytes can grow.** In this fixture the data objects grew by 38%
  (10.1 to 13.9 MiB and 20.2 to 27.9 MiB) although they hold a quarter of the
  rows. The pinned codec stores a column without compression when its
  delta-encoded form is at most 128 bytes. A normalized block of this fixture
  has 120 rows and needs 145 bytes; an exported block has 240 rows of a very
  regular sawtooth and compresses to 52 bytes. The index shrank by a third, so
  total object bytes fell by 21%. With the less regular values of the
  differential fixture the normalized data bytes were 16% of the exported
  ones. Real data lies between these cases; measure it with
  [preflight](preflight.md), which reports `data_bytes` for either form.
- **The window bounds did not move.** The limit of five million physical
  samples and the 128 MiB input limit apply to the exported rows, before
  normalization. A window that was too large to archive is still too large.
- **The archiver does more work for each window**, and it uploads a
  normalized window only after its export has ended. The 10,000-series
  fixture needed 73 s for 240 windows while it answered queries; whether a
  deployment keeps its retention headroom must be measured there.
- **Index bytes still dominate.** 69 MiB of the 97 MiB at 10,000 series are
  JSON indexes. Normalization halves the number of block entries; it does not
  change the index format.
- **Query capacity is still bounded.** A broad one-hour query at 10,000
  series is charged 36.6 MiB of decoded work, and its largest total work was
  56.5 MiB of the 128 MiB allowance. More series, longer ranges or larger
  labels reach the allowance again. Shared admission still serves two such
  queries at a time with the default 256 MiB.
- **Existing windows are not rewritten.** They keep the exported form unless
  [window compaction](serve.md#window-compaction) compacts them.
- **The fallback was not reached in these runs**
  (`vmtier_archive_normalization_fallbacks_total` stayed zero). It is covered
  by a Go test with a window that needs more than 1,024 packs in the
  normalized form.
- The fixture is synthetic, local and short: no real object store, no natural
  retention expiry, no PostgreSQL, and two dense hours only.

## Other checks of this change

- `make check` targets: `golangci-lint` (0 issues), `go mod tidy -diff`,
  `actionlint`, race tests of every package, and the 88 Python harness tests.
  `zizmor` ran offline (no findings); its online audits could not reach
  GitHub from this environment.
- `make test-fuzz` with 20 seconds for each of the 17 targets, including the
  two new ones: `FuzzBuildNormalizedPacks` (the normalized packs return the
  samples of the exported packs for arbitrary exports) and
  `FuzzDeduplicationIgnoresOrderAndGrouping` (deduplicating a part first does
  not change the deduplication of the whole).
- Go tests run the existing upload-fault, crash, garbage-collection, oracle
  and restart checks in both stored forms.
- `make test-tla`: every configuration of the unchanged publication model
  ended as expected. The fallback is its existing `Abandon` step followed by
  `StartAttempt` with a fresh key.

## Reproduction

After the pinned build described in [testing](testing.md), use fresh
directories:

```sh
python3 scripts/e2e_normalization.py --workdir .cache/normalization-local
python3 scripts/e2e_normalization.py --pack-max-blocks 4 \
  --workdir .cache/normalization-multipack
for form in off lossless; do
  python3 scripts/qualify_workload.py --series 5000 \
    --archive-normalization "$form" \
    --require-cache-pressure --require-concurrent-pressure \
    --workdir ".cache/normalization-5000-$form"
  python3 scripts/qualify_workload.py --archive-normalization "$form" \
    --require-cache-pressure --workdir ".cache/normalization-10000-$form"
done
go test -mod=vendor ./internal/pack -run '^$' -bench BuildWindowForms -benchmem
```

The 10,000-series run with `off` is expected to end with a failed report.
