"""Checks of the normalization fixture and of the index summary."""
import json
from pathlib import Path
import struct
import tempfile
import unittest

from e2e_common import STALE
from e2e_normalization import (DENSE_INTERVAL, HOUR, INTERVAL, has_result, index_rows, late_series, node_series,
                               shared_series)


def by_case(series):
    return {labels.get('case', labels['__name__']): dict(samples) for labels, samples in series}


class NormalizationFixtureTest(unittest.TestCase):
    start, boundary = 10 * HOUR, 13 * HOUR

    def test_storage_nodes_receive_conflicting_rows(self):
        first, second = (by_case(node_series(self.start, self.boundary, node)) for node in (0, 1))
        steps = (self.boundary - self.start) // INTERVAL
        for i in range(steps):
            t = self.start + i * INTERVAL
            # A different number on each node; the greater one alternates.
            self.assertNotEqual(first['values'][t], second['values'][t])
            self.assertEqual(max(first['values'][t], second['values'][t]), 100 + i + .5)
            stale = [value != value for value in (first['stale'][t], second['stale'][t])]
            self.assertEqual(stale, [True, True] if i % 7 == 0 else [bool(i % 2), not i % 2])
            self.assertEqual((t in first['partial']) + (t in second['partial']), 2 if i % 3 == 0 else 1)
            self.assertNotEqual(first['infinite'][t], second['infinite'][t])
        # One millisecond apart is not a duplicate at the 1 ms interval.
        self.assertFalse(set(first['adjacent']) & set(second['adjacent']))
        self.assertEqual(len(first['adjacent']), steps)

    def test_shared_series_have_an_empty_window_and_counter_resets(self):
        series = by_case(shared_series(self.start, self.boundary))
        middle = range(self.start + HOUR, self.boundary - HOUR)
        self.assertFalse([t for t in series['gap_series'] if t in middle])
        self.assertTrue(series['gap_series'])
        counter = [value for _, value in sorted(series['resets_total'].items())]
        resets = [i for i in range(1, len(counter)) if counter[i] < counter[i - 1]]
        # One reset inside a window and one at the first sample of a window.
        self.assertEqual(len(resets), 2)
        self.assertNotEqual(resets[0] * INTERVAL % HOUR, 0)
        self.assertLess(resets[0] * INTERVAL, HOUR)
        self.assertEqual(self.start + resets[1] * INTERVAL, self.start + 2 * HOUR)

    def test_dense_series_needs_several_blocks_in_a_window(self):
        dense = by_case(shared_series(self.start, self.boundary))['dense']
        first_window = [t for t in dense if t < self.start + HOUR]
        self.assertEqual(len(first_window), HOUR // DENSE_INTERVAL)
        self.assertGreater(len(first_window), 8192)
        self.assertGreater(len(set(dense.values())), 1000)

    def test_late_rows_lie_at_archived_timestamps(self):
        archived = by_case(shared_series(self.start, self.boundary))
        late = by_case(late_series(self.start, self.boundary))
        for case in ('higher', 'lower', 'stale', 'number_over_stale'):
            self.assertTrue(set(late[case]) <= set(archived[case]), case)
        self.assertTrue(all(value > 10 for value in late['higher'].values()))
        self.assertTrue(all(value < 10 for value in late['lower'].values()))
        self.assertTrue(all(value != value for value in late['stale'].values()))
        # The late numbers lie on the archived stale markers.
        self.assertTrue(late['number_over_stale'])
        for t in late['number_over_stale']:
            self.assertEqual(struct.pack('<d', archived['number_over_stale'][t]), struct.pack('<d', STALE))


class IndexRowsTest(unittest.TestCase):
    def test_rows_blocks_and_violations_are_counted(self):
        with tempfile.TemporaryDirectory() as root:
            store = Path(root)
            index = {'start_ms': 100, 'end_ms': 200, 'series': [
                {'labels': {'__name__': 'a'}, 'blocks': [{'rows': 3, 'min_timestamp': 100, 'max_timestamp': 150},
                                                         {'rows': 2, 'min_timestamp': 151, 'max_timestamp': 199}]},
                # A block that starts before the window, and one that overlaps it.
                {'labels': {'__name__': 'b'}, 'blocks': [{'rows': 4, 'min_timestamp': 90, 'max_timestamp': 160},
                                                         {'rows': 4, 'min_timestamp': 160, 'max_timestamp': 200}]}]}
            (store / 'index.json').write_text(json.dumps(index))
            # A second pack of the same window holds a block of series a that
            # overlaps a block of the first pack, and one of another window
            # holds the same range, which is no overlap.
            second = {'start_ms': 100, 'end_ms': 200, 'series': [
                {'labels': {'__name__': 'a'}, 'blocks': [{'rows': 1, 'min_timestamp': 199, 'max_timestamp': 199}]}]}
            (store / 'second.json').write_text(json.dumps(second))
            refs = [{'index_key': 'index.json', 'data_bytes': 7, 'index_bytes': 9, 'window_id': 1,
                     'min_name': '\\x61', 'max_name': '\\x62'},
                    {'index_key': 'second.json', 'data_bytes': 1, 'index_bytes': 1, 'window_id': 1,
                     'min_name': '\\x61', 'max_name': '\\x61'},
                    {'index_key': 'second.json', 'data_bytes': 1, 'index_bytes': 1, 'window_id': 2,
                     'min_name': '\\x61', 'max_name': '\\x61'}]
            total = index_rows(store, refs)
        self.assertEqual(total, {'rows': 15, 'blocks': 6, 'series': 4, 'data_bytes': 9, 'index_bytes': 11,
                                 'blocks_outside_window': 2, 'overlapping_blocks': 2,
                                 'series_with_several_blocks': 2, 'most_block_rows': 4})

    def test_empty_answers_are_recognized(self):
        self.assertFalse(has_result([]))
        self.assertFalse(has_result({'resultType': 'matrix', 'result': []}))
        self.assertTrue(has_result(['line']))
        self.assertTrue(has_result({'resultType': 'vector', 'result': [{}]}))


if __name__ == '__main__':
    unittest.main()
