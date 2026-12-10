import unittest

import os
import time

from qualify_workload import (ADMISSION_KEY, HOUR, INTERVAL, amplification, batches, pending_pressure,
                              process_cpu_seconds, stored_form, workload_horizon)


class WorkloadFixtureTests(unittest.TestCase):
    def test_pressure_after_archive_completion_cannot_qualify_concurrency(self):
        before = {'vmtier_cache_evictions_total': 2, ADMISSION_KEY: 1}
        observations = [
            {'vmtier_catalog_generation': 9, 'vmtier_cache_evictions_total': 3,
             ADMISSION_KEY: 4, 'vmtier_query_memory_reserved_bytes': 256},
            {'vmtier_catalog_generation': 10, 'vmtier_cache_evictions_total': 100,
             ADMISSION_KEY: 50, 'vmtier_query_memory_reserved_bytes': 1024},
            {'vmtier_cache_evictions_total': 1000, ADMISSION_KEY: 1000}]
        actual = pending_pressure(observations, before, 10)
        self.assertEqual(actual['cache_evictions'], 1)
        self.assertEqual(actual['memory_admission_refusals'], 3)
        self.assertEqual(actual['peak_reserved_bytes'], 256)
        self.assertEqual(len(actual['observations']), 1)

    def test_sparse_history_and_dense_cohort_have_no_extra_series(self):
        horizon = workload_horizon(100 * HOUR + 123456, 24, 2)
        fixture = list(batches(3, 13, horizon, 5))
        self.assertEqual([len(batch) for batch in fixture], [5, 5, 3])
        series = [item for batch in fixture for item in batch]
        self.assertEqual(len({labels['instance'] for labels, _ in series}), 13)
        self.assertEqual(len(series[0][1]), 24 * 120)
        self.assertEqual({len(samples) for _, samples in series[1:]}, {2 * 120})
        self.assertEqual(series[0][1][0][0], horizon['start_ms'])
        for labels, samples in series:
            self.assertEqual(samples[-1][0], horizon['boundary_ms'] - INTERVAL)
            self.assertEqual({b[0] - a[0] for a, b in zip(samples, samples[1:])}, {INTERVAL})
            self.assertEqual(labels['__name__'], 'qualify_load')

    def test_complete_history_mode_is_dense_for_every_series(self):
        horizon = workload_horizon(100 * HOUR, 24, 24)
        for batch in batches(0, 3, horizon, 2):
            for _, samples in batch:
                self.assertEqual(len(samples), 24 * 120)
                self.assertEqual(samples[0][0], horizon['start_ms'])

    def test_cutoff_is_fixed_across_the_next_utc_hour(self):
        clock = 100 * HOUR + HOUR - 1000
        horizon = workload_horizon(clock, 24, 2)
        for elapsed in (0, 1001, HOUR // 2 - 1):
            effective = (clock + elapsed - horizon['archive_age_ms']) // HOUR * HOUR
            self.assertEqual(effective, horizon['boundary_ms'])
        self.assertEqual((horizon['next_eligible_at_ms'] - horizon['archive_age_ms']) // HOUR * HOUR,
                         horizon['boundary_ms'] + HOUR)

    def test_amplification_is_rows_per_logical_sample(self):
        self.assertEqual(amplification(4805280, 1201320), 4.0)
        self.assertEqual(amplification(1200000, 1200000), 1.0)
        self.assertIsNone(amplification(10, 0))

    def test_cpu_time_of_a_running_and_a_missing_process(self):
        before = process_cpu_seconds(os.getpid())
        deadline = time.process_time() + .3
        while time.process_time() < deadline:
            pass
        used = process_cpu_seconds(os.getpid()) - before
        # The process used 0.3 s of CPU; the kernel counts in ticks of 10 ms.
        self.assertGreaterEqual(used, .25)
        self.assertLess(used, 2)
        self.assertIsNone(process_cpu_seconds(2 ** 22 + 1))

    def test_stored_form_is_read_from_the_archive_metrics(self):
        normalized = {'vmtier_archive_normalized_windows_total': 240, 'vmtier_archive_normalization_fallbacks_total': 0}
        self.assertEqual(stored_form(normalized, 240, 'lossless'), 'lossless')
        self.assertEqual(stored_form({}, 240, 'off'), 'off')
        partly = {'vmtier_archive_normalized_windows_total': 238, 'vmtier_archive_normalization_fallbacks_total': 2}
        self.assertEqual(stored_form(partly, 240, 'lossless'), 'lossless with 2 windows archived unchanged')
        # A binary that ignores the setting must not pass as the requested form.
        with self.assertRaises(AssertionError):
            stored_form(normalized, 240, 'off')
        with self.assertRaises(AssertionError):
            stored_form({}, 240, 'lossless')


if __name__ == '__main__':
    unittest.main()
