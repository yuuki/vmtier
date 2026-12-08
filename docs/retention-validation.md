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

Both final sequential runs passed **960 exact differential query comparisons**
(480 per run), **24 millisecond-boundary probes**, **20 three-region span
queries**, **16 Cold-only metadata checks**, and **16 tiered metadata checks**:

| Backend | Hot replicas | Differential queries | Millisecond & 3-region checks | Metadata checks (Cold / Tiered) | Total elapsed | Result |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Local blobs | 1 | 480 | 12 + 10 | 8 / 8 | 230.188 s | Passed |
| Moto + restrictive S3 proxy | 2 | 480 | 12 + 10 | 8 / 8 | 544.882 s | Passed |

The raw [local report](results/retention/local.json) and
[S3 replicated report](results/retention/s3-replicated.json) were copied
unchanged. Both ran sequentially on 2026-12-07 on `devbox` (Ubuntu 24.04.5 LTS,
Linux 6.18.65, x86_64, 2 available logical CPUs, Go 1.27.4, Python 3.12.16,
Moto 5.2.6) with `GOMAXPROCS=3` applied to all managed and one-shot children:
local ran from `15:57:43` to `16:01:33` UTC, and S3 ran from `16:01:57` to
`16:11:02` UTC.

## Distinction from fast reconstructed-Hot suites

| Property | Fast CI suites (`e2e.py`, `e2e_serve.py`, `e2e_recovery.py`) | Natural retention suite (`e2e_retention.py`) |
| --- | --- | --- |
| Hot `vmstorage` retention flag | `-retentionPeriod=30d` (does not expire during run) | `-retentionPeriod=24h` (stock VM minimum; matches `hot_retention=24h`) |
| How old Hot samples leave Hot | Harness stops Hot and starts a fresh directory with recent samples only | Same Hot `vmstorage` process and storage directory remain running while real wall clock crosses `expired_end + 24h` |
| Expired-headroom check | `e2e_recovery.py` uses a 20s policy and explicitly reconstructed empty Hot | Uses real `24h` Hot retention and waits past both vmtier's safety deadline and stock VM's actual `24h` expiry |
| Typical wall-clock runtime | Fast (seconds to ~1.5 min); runs on every CI push | Opt-in (~3.5–4.5 min local, ~8–9 min uncached Moto S3) |

## Method and assertions

Stock `vmstorage` enforces a minimum `-retentionPeriod` of `24h`. On reads and
exports, it filters blocks against `BlockHeader.MaxTimestamp < now - retentionPeriod`
immediately at query time (`lib/storage/search.go`), while physically deleting
expired parts asynchronously in `stalePartsRemover` (~7 minutes + jitter in
`lib/storage/partition.go`). On ingestion, it accepts samples with timestamps
`>= now - 24h`. To exercise real stock VM expiration without waiting 24 hours
or overriding clocks, the harness:

1. Starts a complete reference cluster (`-retentionPeriod=30d`) and a persistent
   Hot cluster (`-retentionPeriod=24h`), recording each Hot storage replica's
   directory path, inode, and `vmstorage` PID.
2. Places `coverage_start_ms` (`start`) one to two one-minute windows inside
   Hot's real 24-hour retention (`start = ((T0 - 24h) // 1m + 2) * 1m`), with
   `expired_end = start + 2m`, bounded-outage Window 2 `[start + 2m, start + 3m)`,
   and recent data extending through `start + 2h15m` (16 series per tenant at
   10-second spacing, 33,675 total samples across tenants `1:2`, `7:9`, and
   `55:8`, preserving counter resets, irregular gaps, three stale markers with
   two-step gaps aligned to the 15 s query grid, NaN/±Inf, duplicate/conflicting
   timestamps, empty/absent labels, label churn, and ±1 ms boundary samples at
   both `expired_end` and `outage_end`).
3. Ingests the complete fixture into Reference and ingests four chronological
   batches (`[start, start+1m)`, `[start+1m, start+2m)`, `[start+2m, start+3m)`,
   `[start+3m, end]`) into Hot, verifying each batch is searchable across all
   tenants and flushed to its own `data/small` disk part with `MaxTimestamp < hi`
   before writing the next batch. Pre-expiry Hot raw exports of
   `[start, expired_end - 1ms]` must match Reference identically for all three
   tenants.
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
   source within remaining headroom and verifies catch-up, readiness, zero lag,
   and exact Window 2 query parity.
6. **Natural Hot retention expiry and cross-boundary differential queries**:
   waits in real wall-clock time past `expired_end + 24h + 3s` while all Hot
   `vmstorage` processes and both `serve` processes keep running. Verifies Hot
   storage directory paths, inodes, and PIDs are unchanged; proves Hot raw
   export of `[start, expired_end - 1ms]` is naturally **0 bytes** for all three
   tenants while Hot still exports recent data and Reference still exports the
   old range. Verifies:
   - Cold-only queries and Cold-only metadata (`labels`, `label/cold_label/values`,
     `label/__name__/values`, `series(cold_only)`) over `[start, expired_end - 1ms]`
     independently of Hot's per-day `indexdb`, plus exclusion of unarchived Hot
     samples.
   - 480 exact instant/range comparisons (30 expressions × 2 tenants × 4 periods:
     `expired_cold` [Expired Cold], `retention_boundary` [Expired Cold -> Cold/Hot
     Overlap], `coverage_boundary` [Cold/Hot Overlap -> Unarchived Hot, refreshed
     per tenant and guarded per query against live rollovers], and `hot_recent`
     [Unarchived Hot, with `temperature offset 2h` reaching back into Expired Cold]).
   - 12 explicit millisecond-boundary instant queries (`expired_end ± 1ms` and
     `outage_end ± 1ms` × 2 tenants) checking exact non-empty values.
   - 10 three-region span `query_range` comparisons directly crossing Expired Cold,
     Cold/Hot Overlap, and Unarchived Hot in a single query.
   - 8 uncached tiered metadata comparisons over `[start, end]`, followed by
     capturing cumulative `pre_restart_metrics`, stopping and restarting `serve`,
     and verifying zero re-exports of completed windows and post-restart query
     parity for both tenants.
7. **Exhausted-headroom refusal across real VM expiry**: confirms Window 1 was
   attempted during the outage before safety deadline, keeps the `55:8` archive
   source unavailable past both vmtier's safety deadline
   (`start + 1m + 24h - 20s`) and stock VM's actual 24h expiry
   (`start + 2m + 24h`), verifies Hot raw export of Window 1 is naturally 0
   bytes while Reference retains 2,818 bytes, then restores the source and waits
   for a post-restore archive pass (`vmtier_archive_failed_passes_total` and
   safety-margin refusal log lines both increment after restore) while asserting
   zero source requests after restore, unchanged generation (`1 -> 1`), negative
   retention headroom, HTTP 503 `/ready`, HTTP 422 `unarchived required interval`
   on both Cold-only and tiered queries crossing Window 1, and exact Reference
   parity on already-archived Window 0.
8. Records `hot_final_disk_parts`, stops both services cleanly, and runs offline
   `vmtier verify` on both the main and exhausted catalogs.

## Measurements and recorded evidence

All hashes match between the two final reports (recorded at commit `2cdaa26`; a
subsequent test-only timeout adjustment in `internal/archive/sqlite_test.go`
leaves all production Go code and harness scripts unchanged):
- `vmtier` binary SHA-256 (at `2cdaa26`): `065474b38422c3ea009ab7003e8cd8d11d9cba7b407fd7d604b3c64dbe41d6e9`
- Go source-tree SHA-256 (at `2cdaa26`): `c0cefc38a7c4bdb9f225df02d1c0bd4199612e3bf2591a67676660d54f169153`
- `scripts/e2e_retention.py` SHA-256: `5af3210fdcd12339b8b0740216be8ced017a0c8c65a79002e03b064246cf45bc`
- Stock VM binaries: `vmstorage` `c2dffcdd...`, `vminsert` `360c9c49...`, `vmselect` `db1d54d2...` (full digests in both JSON reports).

| Observation | Local (1 replica) | S3 + Moto proxy (2 replicas) |
| --- | ---: | ---: |
| Stock Hot / Reference retention | `24h` / `30d` | `24h` / `30d` |
| Configured `hot_retention` (`R`) / `window` (`w`) / `safety` (`s`) / `lateness` (`L`) | `24h` / `60s` / `20s` / `30m` | `24h` / `60s` / `20s` / `30m` |
| Main archive age (`H`) | `86,189,395 ms` | `86,146,807 ms` |
| Main archivable headroom (`R - H - s - w`) | `130,605 ms` | `173,193 ms` |
| Exhausted-case `H` / headroom | `86,254,395 ms` / `65,605 ms` | `86,211,807 ms` / `108,193 ms` |
| Hot storage directory inode / PID unchanged before & after expiry | Yes (`15378` / `45860`) | Yes (`15482`/`46994`, `15494`/`47005`) |
| Hot `data/small` parts on disk before / at shutdown (per replica) | `4` / `4` (query-time expiry) | `4` / `1` (physical `stalePartsRemover` deletion) |
| Pre-expiry Hot old-range export (`1:2` / `7:9` / `55:8`) | `4,149` / `4,148` / `4,155` B | `4,149` / `4,148` / `4,155` B |
| Post-expiry Hot old-range export (`1:2` / `7:9` / `55:8`) | `0` / `0` / `0` B | `0` / `0` / `0` B |
| Post-expiry Hot recent export (`1:2` / `7:9`) | `171,819` / `172,151` B | `170,536` / `170,868` B |
| Post-expiry Reference old-range export (`1:2` / `7:9` / `55:8`) | `4,149` / `4,148` / `4,155` B | `4,149` / `4,148` / `4,155` B |
| Elapsed from fixture creation to observed natural expiry | `198.911 s` | `241.638 s` |
| Bounded outage after eligibility / recovery time | `15.091 s` / `0.206 s` | `15.099 s` / `0.515 s` |
| Remaining headroom before safety at bounded-outage restore | `115.514 s` | `158.094 s` |
| Post-expiry exact differential / ms-boundary / 3-region checks | `480` / `12` / `10` | `480` / `12` / `10` |
| Metadata comparisons (Cold-only / tiered uncached) | `8` / `8` | `8` / `8` |
| Final SQLite schema / generation / windows / packs | `3` / `12` / `12` / `12` | `3` / `22` / `22` / `22` |
| Committed pack / index bytes | `52,599` / `54,512` B | `272,408` / `145,566` B |
| Re-exports of completed windows after restart | `0` | `0` |
| Exhausted-headroom Window 1 Hot / Reference export | `0` / `2,818` B | `0` / `2,818` B |
| Exhausted-headroom observed headroom / post-restore failed passes / source requests | `-92.581 s` / `1` / `0` | `-358.145 s` / `1` / `0` |
| Exhausted-headroom catalog generation before / after | `1` / `1` | `1` / `1` |
| S3 proxy requests / conditional rejected / ETags removed / PUT MD5s / Range GETs | n/a | `5,284` / `0` / `5,283` / `46` of `46` / `3,178` |
| Total wall-clock elapsed | `230.188 s` | `544.882 s` |

Loopback query latency distributions (`query_timings_ms`, 60 range queries per
period, VM result cache and Cold immutable cache disabled):

- Local tiered medians / p95: `expired_cold` 4.4 / 7.0 ms, `retention_boundary`
  6.0 / 11.5 ms, `coverage_boundary` 7.8 / 14.8 ms, `hot_recent` 3.4 / 8.0 ms.
- S3 (Moto + proxy) tiered medians / p95: `expired_cold` 312.7 / 596.9 ms,
  `retention_boundary` 614.1 / 932.5 ms, `coverage_boundary` 917.7 / 1,485.8 ms,
  `hot_recent` 3.1 / 274.4 ms (p95 reflects `offset 2h` and `@` expressions
  reading expired Cold).

Note on stock VM part retention observed across the two runs: in the local run
(`230.2 s`, shorter than `stalePartsRemover`'s ~7-minute ticker), all 4 initial
`data/small` parts remained on disk while VM's block-level query-time retention
filter already returned 0 bytes for `[start, expired_end - 1ms]`. In the S3 run
(`544.9 s`, crossing the ~7-minute ticker), `stalePartsRemover` physically
deleted the three expired parts (Windows 0, 1, and 2) on both Hot replicas,
leaving only the recent part on disk (`hot_final_disk_parts`) while Cold
continued serving the expired interval identically to the 30d reference.

During initial harness development, a first local run also exposed a real
stock-VM ingestion detail: calling `/internal/force_flush` before `vminsert`
finished delivering batch 1 allowed batch 1 and batch 2 to coalesce in
`inmemoryParts` into a single disk part spanning `[start+1m, start+3m)`, so
stock VM's `BlockHeader.MaxTimestamp` check kept Window 1 readable until
`start+3m + 24h`. Waiting for each chronological batch to become searchable and
flush to its own `data/small` disk part with `MaxTimestamp < hi` resolved that
fixture race without changing any VM or vmtier behavior.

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

Expect roughly 3.5–4.5 minutes for local blobs and 8–9 minutes for S3 with
uncached Moto reads because the harness waits for real wall-clock time to cross
stock VM's `24h` retention boundary. Useful opt-in flags:

- `--retention-hours N` (default `24`, minimum `24`): actual `vmstorage -retentionPeriod`.
- `--window-seconds N` (default `60`, minimum `45`): archive window width; natural
  expiry takes 3–4 windows of real wall-clock time.
- `--safety-seconds N` (default `20`) and `--outage-seconds N` (default `15`):
  Hot retention safety margin and bounded outage duration after Window 2 becomes
  eligible.
- `--pack-max-blocks N`: optional pack rotation stress (increases S3 GET count
  on uncached Moto runs).

Run the fast standard-library unit tests of the schedule, offset, and fixture
math with:

```sh
python3 -m unittest discover -s scripts -p 'test_e2e_retention.py' -v
```

## Limitations

- Single-host loopback test with disposable local storage or Moto behind the
  compatibility proxy; does not qualify real Sakura Object Storage (#15) or
  provider latency/quotas.
- Covers single-owner SQLite with stock VM's minimum `24h` retention and
  chronologically flushed fixture batches aged near the retention edge; does not
  measure multi-week background compaction, sustained production ingestion load,
  or PostgreSQL HA retention transitions.
- Sets `lateness_enforced=true` as a test assumption; external ingress lateness
  enforcement remains separate (#17).
- Unlimited outages are not lossless: once Hot retention expires an unarchived
  interval, vmtier refuses to claim completeness and requires an external
  complete recovery copy.
