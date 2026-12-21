"""Negative controls for persistent-index differential evidence."""
import json
import unittest
from unittest.mock import patch

from e2e_serve import GET_KEY, HIT_KEY, RANGE_KEY, check_disk_read, compare, raw_samples


class DiskEvidenceTest(unittest.TestCase):
    def test_a_repeat_cannot_hide_a_first_request_get(self):
        initial = {GET_KEY: 0, HIT_KEY: 0, RANGE_KEY: 0}
        first = {GET_KEY: 1, HIT_KEY: 2, RANGE_KEY: 1}
        repeat = {GET_KEY: 1, HIT_KEY: 4, RANGE_KEY: 2}
        with self.assertRaises(AssertionError):
            check_disk_read(initial, first)
        self.assertEqual(check_disk_read(first, repeat)[HIT_KEY], 2)
        for key in (HIT_KEY, RANGE_KEY):
            with self.subTest(key=key), self.assertRaises(AssertionError):
                check_disk_read(first, {**repeat, key: first[key]})

    @patch('e2e_serve.request')
    def test_cold_export_detects_missing_last_sample(self, request):
        def export(times):
            return json.dumps({'metric': {'__name__': 'cold_only'}, 'timestamps': times,
                               'values': [101] * len(times)}).encode()

        request.side_effect = [export([10, 999]), export([10])]
        expected = raw_samples(1234, '1:2', 0, 1000)
        actual = raw_samples(5678, '1:2', 0, 1000)
        self.assertIn('end=0.999', request.call_args.args[0])
        with self.assertRaisesRegex(AssertionError, 'missing tail'):
            compare(expected, actual, 'missing tail')
