# Normalized archive form: differential checks and workload measurements

This report compares the two stored forms of an archived window
([ADR 0021](adr/0021-lossless-window-normalization.md)):

- **normalized** (`archive_normalization: "lossless"`, the default): one row
  for each sample that a query of the window can return;
- **exported** (`archive_normalization: "off"`): the native blocks as the Hot
  source exported them, as before the ADR.

The main results on this machine, at the `v1.156.0-cluster` pin:

- Both forms returned the results of a full-history stock cluster. A stock-VM
  differential suite passed 2,406 exact comparisons, of which 1,576 compared
  an answer that holds data. The fixture includes replicas with conflicting
  rows and Hot rows that overlap archived rows. The comparison covers queries
  that vmselect answers from merged and deduplicated rows; the
  [ADR](adr/0021-lossless-window-normalization.md#duplicate-and-conflicting-rows)
  names the requests that return stored rows instead, and the one case (zeros
  of both signs at one timestamp) in which stock VictoriaMetrics itself does
  not return one fixed result.
- The exported form reproduced the earlier baseline: about 4.05 stored rows
  for each sample, and the 10,000-series target still failed with
  `query decoded/read budget exceeded`.
- The normalized form stored 1.00 row for each sample. The 10,000-series
  target passed with the unchanged 128 MiB allowance, with 394 exact
  comparisons. A broad one-hour query was charged a quarter of the decoded
  work.
- Not everything improved. Data object bytes grew by 38% in this fixture
  (total object bytes fell by 21%), and the pack build of a window needs
  about twice the time. In runs without concurrent queries the whole archive
  catch-up needed about the same time at 5,000 series and about 5% more time
  and 8% more CPU at 10,000 series. The [remaining limits](#remaining-limits)
  apply.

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
binaries, and [`binaries.buildinfo`](results/normalization/binaries.buildinfo)
the build information that Go recorded in them. Every report records the same
`vmtier` binary (`64483f89054c…b057`). It was built with Go 1.27.4 from commit
`789f22f7806cd7fefde7be8ead03c7f7cb8f2a61` of this change with no local
modification (`vcs.modified=false`); the stock binaries were built with
Go 1.27.3. Go writes the commit into the binary, so only a build of that
commit with the same toolchain can reproduce the hash. The later commits of
this change touch documents and result files only: each report also records
the hash of the Go source tree (`cmd`, `internal`, `go.mod`, `go.sum`), which
is the same for them. Each report also records harness hashes, the fixture,
the effective limits and all process logs' locations.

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
| Boundary-crossing blocks | The blocks of a series span the archived hours; 316 of the 332 exported blocks reach outside their window |
| Several blocks for one series | One series has 14,400 rows in each window, more than the 8,192 rows of one block; its six series-windows have several normalized blocks, which the overlap check compares |
| Staleness | Stale markers in the shared fixture and in the conflicting rows |
| Empty windows | One tenant has no archived sample (three windows without a pack); one series has no sample in the middle window |
| Counters | A counter with a reset inside a window and a reset at the first sample of a window; `increase`, `rate`, `resets` |
| Hot/Cold overlap | Hot still holds every archived row; then Hot is recreated without them and receives greater, smaller and stale rows at archived timestamps |

The suite first requires that the reference itself returns the greater number
and the number before a stale marker, so the conflicting rows are known to
exist on the nodes. A comparison of two empty answers proves little, so the
suite also requires that most range queries, and most instant queries inside
the archived range, return data for each tenant with archived samples.

| Run | Result | Exact comparisons | With data | Samples | Stored rows, normalized | Stored rows, exported |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| [default packing](results/normalization/differential-local.json) | passed | 2,406 | 1,576 | 104,558 | 104,558 | 371,224 |
| [`--pack-max-blocks 4`](results/normalization/differential-multipack.json) | passed | 2,406 | 1,576 | 104,558 | 104,558 | 371,224 |

In both runs the normalized packs held exactly one row for each verified
sample, no block reached outside its window, no two blocks of a series
overlapped, and no window fell back to the exported form. The normalized form
used 162 blocks and 16,417 data bytes against 332 blocks and 100,192 data
bytes for the exported form. The forced multi-pack run published 42 normalized
packs and 86 exported packs for the same nine windows.

`e2e_serve.py` with local objects also passed with the default normalized form
and the same binary. [Other checks](#other-checks-of-this-change) lists the
state of the remaining suites.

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
| Exact comparisons | 172 | 358 | – | 394 |
| Logical samples | 12,026,400 | 12,026,400 | 24,026,400 | 24,026,400 |
| Exported rows | 49,362,636 | 49,359,296 | 97,351,176 | 97,361,852 |
| Stored rows | 49,362,636 | 12,026,400 | 97,351,176 | 24,026,400 |
| Stored rows for each sample | 4.10 | 1.00 | 4.05 | 1.00 |
| Stored blocks | 200,570 | 100,220 | 400,710 | 200,220 |
| Data bytes (MiB) | 10.1 | 13.9 | 20.2 | 27.9 |
| Index bytes (MiB) | 51.4 | 34.6 | 102.6 | 69.0 |
| Object bytes (MiB) | 61.5 | 48.5 | 122.9 | 96.9 |
| Decoded work of a broad 1 h query (MiB) | 73.6 | 18.3 | refused | 36.6 |
| Decoded work of a 24 h query of one series (MiB) | 4.2 | 0.1 | not reached | 0.1 |
| Largest work of one query (MiB) | 88.0 | 28.2 | 128.0 (limit) | 56.5 |
| Broad 1 h query, median / max (ms) | 233 / 260 | 120 / 157 | refused | 248 / 295 |
| Complete-hour sample count, median / max (ms) | 226 / 274 | 113 / 131 | not reached | 234 / 263 |
| One series, 1 h, cold cache, median / max (ms) | 66 / 102 | 47 / 67 | not reached | 84 / 142 |
| One series, 24 h, median / max (ms) | 115 / 165 | 91 / 120 | not reached | 182 / 237 |
| Series metadata, median / max (ms) | 215 / 252 | 93 / 141 | not reached | 216 / 258 |
| Archive catch-up with concurrent queries (s) | 38.1 | 38.3 | 59.7 | 81.9 |
| vmtier CPU during that catch-up (s) | 53.4 | 59.9 | 55.8 | 135.7 |
| Exact broad queries answered during catch-up | 88 | 274 | 0 | 310 |
| Fallbacks to the exported form | – | 0 | – | 0 |
| Normalizer peak (MiB) | 0 | 3.7 | 0 | 7.5 |
| Verifier peak (MiB) | 21.7 | 11.9 | 43.4 | 23.9 |
| Pack buffer peak (MiB) | 11.1 | 8.8 | 22.3 | 17.7 |
| vmtier peak RSS (VmHWM) during catch-up (MiB) | 263.1 | 168.5 | 188.2 | 267.6 |
| vmtier peak RSS (VmHWM) of the query phase (MiB) | 152.4 | 102.2 | not reached | 147.5 |
| Burst of six broad queries | 2 exact, 4 refused | 2 exact, 4 refused | not reached | 2 exact, 4 refused |

Reports:
[5,000 exported](results/normalization/qualified-5000-off/results.json),
[5,000 normalized](results/normalization/qualified-5000-lossless/results.json),
[10,000 exported](results/normalization/target-10000-off/results.json),
[10,000 normalized](results/normalization/target-10000-lossless/results.json).
Raw memory samples are stored beside each report as `memory-samples.json.gz`;
decompression reproduces the bytes whose SHA-256 the report records.

### Archive cost without concurrent queries

In the four runs above the archiver competes with the queries of the harness,
and the exported 10,000-series run answered none of them. The archive time and
CPU of those runs are therefore not comparable between the forms. With
`--archive-only` the harness archives the same fixtures without queries and
stops after catch-up. Each case ran three times, in turn; the table gives the
median and the range.

| Fixture | Form | Catch-up (s) | vmtier CPU (s) | vmtier peak RSS (MiB) | Normalizer peak (MiB) | Verifier peak (MiB) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 5,000 series | exported | 30.3 (28.9–30.4) | 29.1 (27.5–29.2) | 91.9 (91.6–96.2) | 0 | 21.7 |
| 5,000 series | normalized | 29.9 (29.1–30.8) | 29.5 (28.3–30.2) | 69.7 (67.5–72.4) | 3.7 | 11.9 |
| 10,000 series | exported | 54.0 (51.3–56.1) | 52.6 (49.5–54.1) | 161.0 (160.1–162.9) | 0 | 43.4 |
| 10,000 series | normalized | 56.8 (52.1–56.8) | 56.7 (51.8–57.0) | 111.3 (110.0–115.3) | 7.5 | 23.9 |

The twelve reports are in
[`results/normalization/archive-only`](results/normalization/archive-only);
their raw memory samples are not stored. No window fell back to the exported
form.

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
- **Archive time and CPU.** Use the runs without concurrent queries. At
  5,000 series the two forms need the same time and CPU within the spread of
  three runs. At 10,000 series the medians of the normalized form are about
  5% higher for the time and 8% higher for the CPU, and the ranges overlap.
  The pack build alone costs more: `BenchmarkBuildWindowForms` (2,000 series,
  two replicas, one window, five runs,
  [output](results/normalization/benchmark-build-window-forms.txt)) measured
  130 to 140 ms and 127 MB of allocations for the normalized form against 64
  to 68 ms and 53 MB for the exported form. The normalizer decodes each
  exported block twice, deduplicates, encodes and verifies each new block, and
  places the blocks twice. In a whole archive pass the export, the
  verification against the source and the upload take most of the time.
  In the runs with concurrent queries, the normalized 10,000-series run
  needed 81.9 s and 135.7 s of CPU while it answered 310 broad queries; the
  exported run refused every query and is not a baseline for these numbers.
- **Memory.** The normalizer estimate stayed below 8 MiB, because the
  normalizer keeps the encoded blocks and decodes one series at a time. The
  verifier held about half as much, because it holds samples instead of
  physical rows. Without concurrent queries the peak RSS of vmtier fell by
  24% at 5,000 series and by 31% at 10,000 series. With concurrent queries
  the peak RSS at 5,000 series fell in both phases; at 10,000 series it is
  not comparable, because only the normalized run executed queries.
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
- **The window bounds did not move** in the measured release. Later,
  [ADR 0039](adr/0039-archive-streams-with-millions-of-series.md) item 1 applied
  them to the retained rows of the normalized form. In the measured release the
  limit of five million physical samples and the 128 MiB input limit applied to
  the exported rows, before normalization, so a window that was too large to
  archive in the exported form was also too large in the normalized form.
- **The archiver does more work for each window**, and it uploads a
  normalized window only after its export has ended. The 10,000-series
  fixture needed 81.9 s for 240 windows while it answered queries, and 56.8 s
  without queries; whether a deployment keeps its retention headroom must be
  measured there.
- **One very large series needs memory.** While a series is deduplicated the
  normalizer needs 40 bytes for each of its rows inside the window: about
  190 MiB for one series that holds all five million rows of a window. These
  fixtures have 120 rows for each series and window and do not show this
  case.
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
  (`vmtier_archive_normalization_fallbacks_total` stayed zero). Go tests
  cover it: a series that would need more normalized blocks than exported
  blocks, normalized blocks that do not fit the pack bounds, and an archive
  pass that then publishes the exported blocks unchanged and leaves no
  unreferenced object.
- The fixture is synthetic, local and short: no real object store, no natural
  retention expiry, no PostgreSQL, and two dense hours only.

## Other checks of this change

Checked on the code of commit `789f22f`, after the review fixes:

- `golangci-lint` (0 issues), `go mod tidy -diff`, `actionlint`, and the
  offline audits of `zizmor` (no findings).
- The Go tests of every package, also with the race detector, and the 91
  Python harness tests.
- `make test-fuzz` with 20 seconds for each of the 17 targets, and
  `FuzzBuildNormalizedPacks` for 90 seconds. That target requires that the
  normalized packs return the samples of the exported packs for arbitrary
  exports, that nothing is emitted when the builder returns
  `ErrNotNormalizable`, and that no series has more normalized blocks than
  exported blocks.
- Go tests run the existing upload-fault, crash, garbage-collection, oracle
  and restart checks in both stored forms.
- `e2e_serve.py` with local objects, `e2e_serve.py` with the S3 test double,
  two replicas and `--pack-max-blocks 4`, and `e2e_recovery.py`.
- `make test-tla`: every configuration of the unchanged publication model
  ended as expected. A window that falls back has staged nothing. A failure
  after a normalized pack was staged is the existing `Abandon` step followed
  by `StartAttempt` with a fresh key.

Not run in this environment: the PostgreSQL integration and end-to-end
suites, `make test-lean` and `make test-quint` (the change does not touch the
timing contract or the read path), and the online audits of `zizmor`, which
GitHub refused with HTTP 401. `make check` stops at that audit here, so its
remaining steps (the race tests and the Python harness tests) were run
separately.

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
for i in 1 2 3; do
  for form in off lossless; do
    python3 scripts/qualify_workload.py --series 5000 --archive-only \
      --archive-normalization "$form" \
      --workdir ".cache/normalization-archive-5000-$form-$i"
    python3 scripts/qualify_workload.py --archive-only \
      --archive-normalization "$form" \
      --workdir ".cache/normalization-archive-10000-$form-$i"
  done
done
go test -mod=vendor ./internal/pack -run '^$' -bench BuildWindowForms \
  -benchtime 20x -count 5 -benchmem
```

The 10,000-series run with `off` is expected to end with a failed report.
