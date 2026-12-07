"""Unit tests for the opt-in natural Hot retention transition harness."""
import math
import unittest

from e2e_common import STALE
from e2e_retention import (
    HOUR_MS,
    MIN_VM_RETENTION_MS,
    MIN_WINDOW_MS,
    _parse_native_export,
    next_eligibility_transition_ms,
    parse_export_ndjson,
    query_offsets,
    retention_fixture,
    retention_schedule,
    split_series_by_bounds,
)


class RetentionScheduleTest(unittest.TestCase):
    def test_schedule_satisfies_contract_across_all_window_phases(self):
        base = 1796600000000 // 60000 * 60000
        for offset in (0, 1, 14999, 15000, 30000, 45000, 59999):
            with self.subTest(offset=offset):
                now = base + offset
                s = retention_schedule(now)
                r = s['retention_ms']
                w = s['window_ms']
                safety = s['safety_ms']
                lateness = s['lateness_ms']

                self.assertEqual(r, MIN_VM_RETENTION_MS)
                self.assertEqual(s['start_ms'] % w, 0)
                self.assertGreater(s['start_ms'], now - r + w)
                self.assertLessEqual(s['start_ms'], now - r + 2 * w)
                self.assertGreater(s['start_ms'], now - r + safety)

                h_main = s['archive_age_ms']
                self.assertGreater(h_main, lateness)
                self.assertGreater(r - h_main - safety, w)
                self.assertEqual(s['archivable_headroom_ms'], r - h_main - safety - w)

                req_now, next_elig = next_eligibility_transition_ms(now, h_main, w)
                self.assertEqual(req_now, s['expired_end_ms'])
                self.assertEqual(next_elig, s['outage_eligible_at_ms'])
                self.assertGreater(next_elig, now)
                self.assertLess(s['outage_eligible_at_ms'] + s['outage_ms'], s['outage_safety_deadline_ms'])

                wait_ms = s['natural_expiry_at_ms'] - now
                self.assertGreater(wait_ms, 3 * w)
                self.assertLessEqual(wait_ms, 4 * w)

                h_ex = s['exhausted_archive_age_ms']
                self.assertGreater(h_ex, lateness)
                self.assertGreater(r - h_ex - safety, w)
                ex_req_now, ex_next = next_eligibility_transition_ms(now, h_ex, w)
                self.assertEqual(ex_req_now, s['window1_start_ms'])
                self.assertEqual(ex_next, s['exhausted_window1_eligible_at_ms'])
                self.assertGreater(ex_next, now)
                self.assertLess(s['exhausted_safety_deadline_ms'], s['exhausted_vm_expiry_at_ms'])

    def test_schedule_and_offsets_support_minimum_window_and_longer_retention(self):
        now = 1796600012345
        for retention_ms, window_ms, safety_ms, outage_ms in (
            (MIN_VM_RETENTION_MS, MIN_WINDOW_MS, 15000, 15000),
            (MIN_VM_RETENTION_MS, 60000, 20000, 15000),
            (48 * HOUR_MS, 120000, 30000, 45000),
        ):
            with self.subTest(retention_ms=retention_ms, window_ms=window_ms):
                s = retention_schedule(now, retention_ms=retention_ms, window_ms=window_ms,
                                       safety_ms=safety_ms, outage_ms=outage_ms)
                o = query_offsets(s)
                # Window probes must stay strictly inside their respective windows.
                self.assertGreater(o['window0_probe_ms'], s['start_ms'])
                self.assertLess(o['window0_probe_ms'], s['window1_start_ms'])
                self.assertGreater(o['window1_probe_ms'], s['window1_start_ms'])
                self.assertLess(o['window1_probe_ms'], s['expired_end_ms'])
                self.assertGreater(o['window2_probe_ms'], s['outage_window_start_ms'])
                self.assertLess(o['window2_probe_ms'], s['outage_window_end_ms'])
                self.assertGreater(o['covered_cold_probe_ms'], s['start_ms'])
                self.assertLess(o['covered_cold_probe_ms'], s['expired_end_ms'])
                # expired_cold lies strictly inside [start, expired_end).
                exp_lo, exp_hi, _ = o['expired_cold']
                self.assertGreater(exp_lo, s['start_ms'])
                self.assertLess(exp_lo, exp_hi)
                self.assertLess(exp_hi, s['expired_end_ms'])
                # retention_boundary straddles expired_end.
                ret_lo, ret_hi, _ = o['retention_boundary']
                self.assertLess(ret_lo, s['expired_end_ms'])
                self.assertGreater(ret_hi, s['expired_end_ms'])
                # hot_recent shifted back 2h maps strictly inside [start, expired_end).
                hot_lo, hot_hi, _ = o['hot_recent']
                self.assertGreaterEqual(hot_lo - 2 * HOUR_MS, s['start_ms'])
                self.assertLess(hot_hi - 2 * HOUR_MS, s['expired_end_ms'])
                self.assertLess(hot_lo, hot_hi)

    def test_schedule_rejects_invalid_retention_and_outage_bounds(self):
        now = 1796600000000
        with self.assertRaises(ValueError):
            retention_schedule(now, retention_ms=23 * HOUR_MS)
        with self.assertRaises(ValueError):
            retention_schedule(now, window_ms=30000)
        with self.assertRaises(ValueError):
            retention_schedule(now, window_ms=60000, safety_ms=30000)
        with self.assertRaises(ValueError):
            retention_schedule(now, window_ms=60000, safety_ms=20000, outage_ms=110000)


class RetentionFixtureTest(unittest.TestCase):
    def test_chronological_batches_partition_fixture_without_loss_or_overlap(self):
        s = retention_schedule(1796600000000)
        o = query_offsets(s)
        series = retention_fixture(
            s['start_ms'], s['expired_end_ms'], s['outage_window_end_ms'],
            s['hot_only_start_ms'], s['end_ms'], tenant_index=0)
        self.assertEqual(len(series), 16)

        bounds = [s['start_ms'], s['window1_start_ms'], s['expired_end_ms'],
                  s['outage_window_end_ms'], s['end_ms'] + 1]
        batches = split_series_by_bounds(series, bounds)
        self.assertEqual(len(batches), 4)

        reconstructed_count = 0
        for idx, batch in enumerate(batches):
            self.assertTrue(batch, f'batch {idx} unexpectedly empty')
            lo, hi = bounds[idx], bounds[idx + 1]
            for _, samples in batch:
                for ts, _ in samples:
                    self.assertGreaterEqual(ts, lo)
                    self.assertLess(ts, hi)
                    reconstructed_count += 1
        original_count = sum(len(samples) for _, samples in series)
        self.assertEqual(reconstructed_count, original_count)

        by_name = {}
        for labels, samples in series:
            by_name.setdefault(labels['__name__'], []).append((labels, samples))

        self.assertTrue(all(ts < s['expired_end_ms'] for ts, _ in by_name['cold_only'][0][1]))
        self.assertTrue(all(ts >= s['hot_only_start_ms'] for ts, _ in by_name['hot_only'][0][1]))
        mb_ts = [ts for ts, _ in by_name['millisecond_boundary'][0][1]]
        self.assertEqual(mb_ts, [
            s['expired_end_ms'] - 1, s['expired_end_ms'], s['expired_end_ms'] + 1,
            s['outage_window_end_ms'] - 1, s['outage_window_end_ms'], s['outage_window_end_ms'] + 1,
        ])

        # Every stale marker must be followed by a 2-step gap and hit the 15s
        # evaluation grid inside its corresponding query period.
        stale_samples = by_name['stale_series'][0][1]
        stale_ts = [ts for ts, val in stale_samples if math.isnan(val)]
        sample_set = {ts for ts, _ in stale_samples}
        self.assertEqual(len(stale_ts), 3)
        for ts in stale_ts:
            self.assertNotIn(ts + 10000, sample_set)
            self.assertNotIn(ts + 20000, sample_set)
        for idx, period_name in enumerate(('expired_cold', 'retention_boundary', 'hot_recent')):
            lo, hi, _ = o[period_name]
            grid = list(range(lo, hi + 1, 15000))
            ts = stale_ts[idx]
            # At least one grid point falls in [ts, ts + 25000] where the stale marker is the latest sample.
            self.assertTrue(any(ts <= g <= ts + 25000 for g in grid), (period_name, ts, grid))
        self.assertTrue(math.isnan(STALE))

    def test_parse_native_export_and_ndjson_strictness(self):
        parsed = _parse_native_export(
            '/select/1:2/prometheus/api/v1/export/native?start=1796500000.000&end=1796500059.999')
        self.assertEqual(parsed['tenant'], '1:2')
        self.assertEqual(parsed['start_ms'], 1796500000000)
        self.assertEqual(parsed['end_ms'], 1796500059999)
        self.assertEqual(
            parse_export_ndjson(b'{"metric":{"__name__":"s"},"values":["NaN","Infinity"],"timestamps":[1,2]}\n'),
            [{'metric': {'__name__': 's'}, 'values': ['NaN', 'Infinity'], 'timestamps': [1, 2]}],
        )
        with self.assertRaises(ValueError):
            parse_export_ndjson(b'{"values":[NaN]}\n')


if __name__ == '__main__':
    unittest.main()
