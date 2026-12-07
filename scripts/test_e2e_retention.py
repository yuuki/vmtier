"""Unit tests for the opt-in natural Hot retention transition harness."""
import math
import unittest

from e2e_common import STALE
from e2e_retention import (
    HOUR_MS,
    MIN_VM_RETENTION_MS,
    _parse_native_export,
    next_eligibility_transition_ms,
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
                # Start is strictly inside stock VM's 24h retention with at least one full window lead.
                self.assertGreater(s['start_ms'], now - r + w)
                self.assertLessEqual(s['start_ms'], now - r + 2 * w)
                # Window 0 starts strictly above vmtier's retention safety margin at creation.
                self.assertGreater(s['start_ms'], now - r + safety)

                # Main policy: H > L >= 0, R > H + s + w.
                h_main = s['archive_age_ms']
                self.assertGreater(h_main, lateness)
                self.assertGreater(r - h_main - safety, w)
                self.assertEqual(s['archivable_headroom_ms'], r - h_main - safety - w)

                # Exactly Windows 0 & 1 are eligible at creation; Window 2 becomes eligible in the future.
                req_now, next_elig = next_eligibility_transition_ms(now, h_main, w)
                self.assertEqual(req_now, s['expired_end_ms'])
                self.assertEqual(next_elig, s['outage_eligible_at_ms'])
                self.assertGreater(next_elig, now)
                # Bounded outage fits inside Window 2's headroom before safety deadline.
                self.assertLess(s['outage_eligible_at_ms'] + s['outage_ms'], s['outage_safety_deadline_ms'])

                # Natural VM expiry of [start, expired_end) arrives within 3..4 windows of wall time.
                wait_ms = s['natural_expiry_at_ms'] - now
                self.assertGreater(wait_ms, 3 * w)
                self.assertLessEqual(wait_ms, 4 * w)

                # Exhausted-headroom policy: only Window 0 eligible at creation; Window 1 misses safety + VM expiry.
                h_ex = s['exhausted_archive_age_ms']
                self.assertGreater(h_ex, lateness)
                self.assertGreater(r - h_ex - safety, w)
                ex_req_now, ex_next = next_eligibility_transition_ms(now, h_ex, w)
                self.assertEqual(ex_req_now, s['window1_start_ms'])
                self.assertEqual(ex_next, s['exhausted_window1_eligible_at_ms'])
                self.assertGreater(ex_next, now)
                self.assertLess(s['exhausted_safety_deadline_ms'], s['exhausted_vm_expiry_at_ms'])

    def test_schedule_rejects_invalid_retention_and_outage_bounds(self):
        now = 1796600000000
        with self.assertRaises(ValueError):
            retention_schedule(now, retention_ms=23 * HOUR_MS)
        with self.assertRaises(ValueError):
            retention_schedule(now, window_ms=10000)
        with self.assertRaises(ValueError):
            retention_schedule(now, window_ms=60000, safety_ms=30000)
        with self.assertRaises(ValueError):
            retention_schedule(now, window_ms=60000, safety_ms=20000, outage_ms=110000)


class RetentionFixtureTest(unittest.TestCase):
    def test_chronological_batches_partition_fixture_without_loss_or_overlap(self):
        s = retention_schedule(1796600000000)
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

        # cold_only lies strictly inside the expiring interval; hot_only strictly after hot_only_start.
        self.assertTrue(all(ts < s['expired_end_ms'] for ts, _ in by_name['cold_only'][0][1]))
        self.assertTrue(all(ts >= s['hot_only_start_ms'] for ts, _ in by_name['hot_only'][0][1]))
        # Millisecond boundary samples cover both the retention boundary and outage-window boundary.
        mb_ts = [ts for ts, _ in by_name['millisecond_boundary'][0][1]]
        self.assertEqual(mb_ts, [
            s['expired_end_ms'] - 1, s['expired_end_ms'], s['expired_end_ms'] + 1,
            s['outage_window_end_ms'] - 1, s['outage_window_end_ms'], s['outage_window_end_ms'] + 1,
        ])
        # Stale markers exist both inside the expiring interval and after it.
        stale_ts = [ts for ts, val in by_name['stale_series'][0][1] if math.isnan(val)]
        self.assertTrue(any(ts < s['expired_end_ms'] for ts in stale_ts))
        self.assertTrue(any(ts >= s['expired_end_ms'] for ts in stale_ts))
        self.assertTrue(math.isnan(STALE))

    def test_parse_native_export_extracts_tenant_and_millisecond_bounds(self):
        parsed = _parse_native_export(
            '/select/1:2/prometheus/api/v1/export/native?start=1796500000.000&end=1796500059.999')
        self.assertEqual(parsed['tenant'], '1:2')
        self.assertEqual(parsed['start_ms'], 1796500000000)
        self.assertEqual(parsed['end_ms'], 1796500059999)


if __name__ == '__main__':
    unittest.main()
