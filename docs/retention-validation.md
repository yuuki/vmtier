# Natural Hot retention transition validation

This report records the opt-in natural Hot retention qualification for issue #16
against unmodified OSS VictoriaMetrics `v1.156.0-cluster`, commit
`02bcbd7e56a1d341b31dfb74d96d631e8df323f7`. Unlike the fast reconstructed-Hot
suites ([`scripts/e2e.py`](../scripts/e2e.py),
[`scripts/e2e_serve.py`](../scripts/e2e_serve.py), and
[`scripts/e2e_recovery.py`](../scripts/e2e_recovery.py)), which recreate Hot in
a fresh directory with recent samples only,
[`scripts/e2e_retention.py`](../scripts/e2e_retention.py) keeps one persistent
Hot `vmstorage` storage directory running with real `-retentionPeriod=24h` while
wall-clock time naturally expires an archived interval. No Hot storage
replacement and no production clock override are used.

Both final sequential runs passed **960 exact differential query comparisons in
total** (480 per run) plus **16 exact metadata checks**:

| Backend | Hot replicas | Exact query comparisons | Metadata checks | Total elapsed | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| Local blobs | 1 | 480 | 8 | 233.668 s | Passed |
| Moto + restrictive S3 proxy | 2 | 480 | 8 | 436.269 s | Passed |

The raw [local report](results/retention/local.json) and
[S3 replicated report](results/retention/s3-replicated.json) were copied
unchanged. Both ran sequentially on 2026-12-07 on `devbox` (Ubuntu 24.04.5 LTS,
Linux 6.18.65, x86_64, 2 available logical CPUs, Go 1.27.4, Python 3.12.16,
Moto 5.2.6) with `GOMAXPROCS=3` applied to all managed and one-shot children:
S3 ran from `14:01:43` to `14:08:59` UTC, and local ran from `14:09:15` to
`14:13:09` UTC.

## Distinction from fast reconstructed-Hot suites

| Property | Fast CI suites (`e2e.py`, `e2e_serve.py`, `e2e_recovery.py`) | Natural retention suite (`e2e_retention.py`) |
| --- | --- | --- |
| Hot `vmstorage` retention flag | `-retentionPeriod=30d` (does not expire during run) | `-retentionPeriod=24h` (stock VM minimum; matches `hot_retention=24h`) |
| How old Hot samples leave Hot | Harness stops Hot and starts a fresh directory with recent samples only | Same Hot `vmstorage` process and storage directory remain running while real wall clock crosses `expired_end + 24h` |
| Expired-headroom check | `e2e_recovery.py` uses a 20s policy and explicitly reconstructed empty Hot | Uses real `24h` Hot retention and waits past both vmtier's safety deadline and stock VM's actual `24h` expiry |
| Typical wall-clock runtime | Fast (seconds to ~1.5 min); runs on every CI push | Opt-in (~3.5–7.5 min real wall-clock wait for natural expiry) |

## Method and assertions

Stock `vmstorage` enforces a minimum `-retentionPeriod` of `24h` and filters
searches and exports against `now - retentionPeriod` while accepting ingested
samples with timestamps `>= now - 24h`. To exercise real stock VM expiration
without waiting 24 hours or overriding clocks, the harness:

1. Starts a complete reference cluster (`-retentionPeriod=30d`) and a persistent
   Hot cluster (`-retentionPeriod=24h`), recording each Hot storage replica's
   directory path, inode, and `vmstorage` PID.
2. Places `coverage_start_ms` (`start`) one to two one-minute windows inside
   Hot's real 24-hour retention (`start = ((T0 - 24h) // 1m + 2) * 1m`), with
   `expired_end = start + 2m`, bounded-outage Window 2 `[start + 2m, start + 3m)`,
   and recent data extending through `start + 2h15m` (16 series per tenant at
   10-second spacing, 33,687 total samples across tenants `1:2`, `7:9`, and
   `55:8`, preserving counter resets, irregular gaps, stale markers, NaN/±Inf,
   duplicate/conflicting timestamps, empty/absent labels, label churn, and ±1 ms
   boundary samples at both `expired_end` and `outage_end`).
3. Ingests the complete fixture into Reference and ingests four chronological
   batches (`[start, start+1m)`, `[start+1m, start+2m)`, `[start+2m, start+3m)`,
   `[start+3m, end]`) into Hot, verifying each batch is searchable across all
   tenants and flushed to its own `data/small` disk part before writing the next
   batch. Pre-expiry Hot raw exports of `[start, expired_end - 1ms]` must match
   Reference identically for all three tenants.
4. Initializes and starts two SQLite `vmtier serve` services against the same
   Hot cluster with `hot_retention=24h`, `window=60s`, `safety_margin=20s`, and
   `lateness=30m`:
   - Main service (`1:2`, `7:9`) archives Windows 0 and 1 (`[start, expired_end)`),
     reaching generation 4 before Window 2 becomes eligible.
   - Exhausted-headroom service (`55:8`) archives only Window 0
     (`[start, start + 1m)`), reaching generation 1 before Window 1 becomes
     eligible.
5. **Bounded archive outage within headroom**: disables the main archive source
   proxy before Window 2 becomes eligible, waits past eligibility, asserts HTTP
   503 `/ready`, HTTP 200 `/serving`, positive archive lag, positive remaining
   headroom above `safety_margin`, unchanged catalog state, HTTP 422
   `unarchived required interval` on Window 2 queries, and exact parity on
   already-covered Cold queries. After ~15 seconds of outage, restores the
   source within remaining headroom and verifies catch-up, readiness, and exact
   Window 2 query parity.
6. **Natural Hot retention expiry and cross-boundary differential queries**:
   waits in real wall-clock time past `expired_end + 24h + 3s` while all Hot
   `vmstorage` processes and both `serve` processes keep running. Verifies Hot
   storage directory paths, inodes, and PIDs are unchanged; proves Hot raw
   export of `[start, expired_end - 1ms]` is naturally **0 bytes** for all three
   tenants while Hot still exports recent data and Reference still exports the
   old range. Runs 480 exact instant/range comparisons (30 expressions × 2
   tenants × 4 periods: `expired_cold`, `retention_boundary`,
   `coverage_boundary`, and `hot_recent` including `temperature offset 2h`
   reading back into naturally expired Cold) plus 8 metadata comparisons, then
   restarts `serve` and verifies zero re-exports of completed windows.
7. **Exhausted-headroom refusal across real VM expiry**: keeps the `55:8`
   archive source unavailable past both vmtier's retention safety deadline
   (`start + 1m + 24h - 20s`) and stock VM's actual 24h expiry
   (`start + 2m + 24h`). Verifies Hot raw export of Window 1 is naturally 0
   bytes while Reference retains 2,818 bytes, then restores the source and
   verifies: zero source requests after restore, the safety-margin refusal log
   marker, unchanged generation (`1 -> 1`), negative retention headroom, HTTP
   503 `/ready`, HTTP 422 `unarchived required interval` on both Cold-only and
   tiered queries crossing Window 1, and exact Reference parity on already-archived
   Window 0.
8. Stops both services cleanly and runs offline `vmtier verify` on the main
   catalog.

## Measurements and recorded evidence

All hashes match between the two final reports and the repository tree:
- `vmtier` binary SHA-256: `065474b38422c3ea009ab7003e8cd8d11d9cba7b407fd7d604b3c64dbe41d6e9`
- Go source-tree SHA-256: `c0cefc38a7c4bdb9f225df02d1c0bd4199612e3bf2591a67676660d54f169153`
- `scripts/e2e_retention.py` SHA-256: `aae3aeda1cdb8e4b99f440fdd8d43326330e75dc4ea09e016c8e0e3685575818`
- Stock VM binaries: `vmstorage` `c2dffcdd...`, `vminsert` `360c9c49...`, `vmselect` `db1d54d2...` (full digests in both JSON reports).

| Observation | Local (1 replica) | S3 + Moto proxy (2 replicas) |
| --- | ---: | ---: |
| Stock Hot / Reference retention | `24h` / `30d` | `24h` / `30d` |
| Configured `hot_retention` (`R`) / `window` (`w`) / `safety` (`s`) / `lateness` (`L`) | `24h` / `60s` / `20s` / `30m` | `24h` / `60s` / `20s` / `30m` |
| Main archive age (`H`) | `86,161,735 ms` | `86,190,963 ms` |
| Main archivable headroom (`R - H - s - w`) | `158,265 ms` | `129,037 ms` |
| Exhausted-case `H` / headroom | `86,226,735 ms` / `93,265 ms` | `86,255,963 ms` / `64,037 ms` |
| Hot storage directory inode / PID unchanged before & after expiry | Yes (`12281` / `28818`) | Yes (`12182`/`22865`, `12194`/`22874`) |
| Pre-expiry Hot old-range export (`1:2` / `7:9` / `55:8`) | `4,149` / `4,148` / `4,155` B | `4,149` / `4,148` / `4,155` B |
| Post-expiry Hot old-range export (`1:2` / `7:9` / `55:8`) | `0` / `0` / `0` B | `0` / `0` / `0` B |
| Post-expiry Hot recent export (`1:2` / `7:9`) | `170,568` / `170,900` B | `171,851` / `172,183` B |
| Post-expiry Reference old-range export (`1:2` / `7:9` / `55:8`) | `4,149` / `4,148` / `4,155` B | `4,149` / `4,148` / `4,155` B |
| Elapsed from fixture creation to observed natural expiry | `226.693 s` | `197.271 s` |
| Bounded outage after eligibility / recovery time | `15.165 s` / `0.410 s` | `15.169 s` / `0.621 s` |
| Remaining headroom before safety at bounded-outage restore | `143.100 s` | `113.868 s` |
| Post-expiry exact differential comparisons (instant + range) | `480` | `480` |
| Metadata comparisons (`labels`, 2 × `label/*/values`, `series` × 2 tenants) | `8` | `8` |
| Final SQLite schema / generation / windows / packs | `3` / `12` / `12` / `12` | `3` / `18` / `18` / `18` |
| Committed pack / index bytes | `52,459` / `54,512` B | `204,920` / `119,858` B |
| Re-exports of completed windows after restart | `0` | `0` |
| Exhausted-headroom Window 1 Hot / Reference export | `0` / `2,818` B | `0` / `2,818` B |
| Exhausted-headroom observed headroom / source requests after restore | `-68.214 s` / `0` | `-296.137 s` / `0` |
| Exhausted-headroom catalog generation before / after | `1` / `1` | `1` / `1` |
| S3 proxy requests / conditional rejected / ETags removed / PUT MD5s / Range GETs | n/a | `4,769` / `0` / `4,768` / `38` of `38` / `2,900` |
| Total wall-clock elapsed | `233.668 s` | `436.269 s` |

Loopback query latency distributions (`query_timings_ms`, 60 range queries per
period, VM result cache and Cold immutable cache disabled):

- Local tiered medians / p95: `expired_cold` 3.8 / 7.1 ms, `retention_boundary`
  4.3 / 8.0 ms, `coverage_boundary` 5.7 / 9.6 ms, `hot_recent` 2.3 / 4.9 ms.
- S3 (Moto + proxy) tiered medians / p95: `expired_cold` 298 / 598 ms,
  `retention_boundary` 598 / 891 ms, `coverage_boundary` 1,031 / 1,218 ms,
  `hot_recent` 2.6 / 265 ms (p95 reflects `offset 2h` and `@` expressions
  reading expired Cold).

During initial harness development, a first local run exposed a real stock-VM
storage behavior: calling `/internal/force_flush` before `vminsert` finished
delivering batch 1 allowed batch 1 and batch 2 to coalesce in `inmemoryParts`
into a single disk part spanning `[start+1m, start+3m)`, so stock VM's
part-level retention check expired Window 0 while keeping Window 1 readable
until `start+3m + 24h`. Waiting for each chronological batch to become
searchable and flush to its own `data/small` disk part resolved the fixture race
without changing any VM or vmtier behavior.

## Reproducible opt-in procedure

After building vmtier and the pinned stock VM binaries and setting up
`.venv-e2e` as described in [testing](testing.md#setup-and-quick-checks), run
sequentially with fresh work directories:

```sh
export GOMAXPROCS=3
make bootstrap build stock
python3 scripts/e2e_retention.py --backend local --replicas 1 --workdir .cache/retention-local
MOTO_SERVER="$PWD/.venv-e2e/bin/moto_server" python3 scripts/e2e_retention.py \
  --backend s3 --replicas 2 --workdir .cache/retention-s3
```

Expect roughly 3.5–4.5 minutes for local blobs and 6–8 minutes for S3 with
uncached Moto reads because the harness waits for real wall-clock time to cross
stock VM's `24h` retention boundary. Useful opt-in flags:

- `--retention-hours N` (default `24`, minimum `24`): actual `vmstorage -retentionPeriod`.
- `--window-seconds N` (default `60`, minimum `30`): archive window width; natural
  expiry takes 3–4 windows of real wall-clock time.
- `--safety-seconds N` (default `20`) and `--outage-seconds N` (default `15`):
  Hot retention safety margin and bounded outage duration after Window 2 becomes
  eligible.
- `--pack-max-blocks N`: optional pack rotation stress (increases S3 GET count
  on uncached Moto runs).

Run the fast standard-library unit tests of the schedule and fixture math with:

```sh
python3 -m unittest discover -s scripts -p 'test_e2e_retention.py' -v
```

## Limitations

- Single-host loopback test with disposable local storage or Moto behind the
  compatibility proxy; does not qualify real Sakura Object Storage (#15) or
  provider latency/quotas.
- Uses stock VM's minimum `24h` retention with chronologically flushed fixture
  batches aged near the retention edge; does not measure multi-week background
  compaction, `stalePartsRemover` disk reclamation under sustained production
  ingestion, or PostgreSQL HA retention transitions.
- Sets `lateness_enforced=true` as a test assumption; external ingress lateness
  enforcement remains separate (#17).
- Unlimited outages are not lossless: once Hot retention expires an unarchived
  interval, vmtier refuses to claim completeness and requires an external
  complete recovery copy.
