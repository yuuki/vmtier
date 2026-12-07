"""Standard-library unit tests for scripts/e2e_ingress.py helpers."""
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from e2e_ingress import (
    DEFAULT_ARCHIVE_AGE_MS,
    DEFAULT_FORWARD_TIMEOUT_MS,
    DEFAULT_HOT_RETENTION_MS,
    DEFAULT_LATENESS_MS,
    DEFAULT_MAX_BACKFILL_AGE_MS,
    DEFAULT_MAX_INGRESS_AGE_MS,
    DEFAULT_SAFETY_MARGIN_MS,
    DEFAULT_WINDOW_MS,
    HAPROXY_TEMPLATE,
    render_haproxy_config,
    short_fixture,
    validate_lateness_budget,
    zstd_raw_frame,
)


class LatenessBudgetTest(unittest.TestCase):
    def test_default_budget_satisfies_adr_0010_inequality(self):
        budget = validate_lateness_budget(
            DEFAULT_WINDOW_MS, DEFAULT_MAX_INGRESS_AGE_MS, DEFAULT_FORWARD_TIMEOUT_MS,
            DEFAULT_MAX_BACKFILL_AGE_MS, DEFAULT_LATENESS_MS, DEFAULT_ARCHIVE_AGE_MS,
            DEFAULT_SAFETY_MARGIN_MS, DEFAULT_HOT_RETENTION_MS,
        )
        self.assertGreater(budget['flush_and_skew_margin_ms'], 0)
        self.assertGreater(budget['age_minus_lateness_ms'], 0)

    def test_invalid_budgets_rejected(self):
        # max_backfill_age < max_ingress_age + forward_timeout would drop admitted writes
        with self.assertRaises(ValueError):
            validate_lateness_budget(15_000, 30_000, 3_000, 31_000, 42_000, 48_000, 10_000, 240 * 3600 * 1000)
        # max_backfill_age >= L leaves no flush/skew margin
        with self.assertRaises(ValueError):
            validate_lateness_budget(15_000, 30_000, 3_000, 42_000, 42_000, 48_000, 10_000, 240 * 3600 * 1000)
        # H <= L violates H > L
        with self.assertRaises(ValueError):
            validate_lateness_budget(15_000, 30_000, 3_000, 33_000, 42_000, 42_000, 10_000, 240 * 3600 * 1000)
        # R <= H + safety + window violates retention headroom
        with self.assertRaises(ValueError):
            validate_lateness_budget(15_000, 30_000, 3_000, 33_000, 42_000, 48_000, 10_000, 73_000)


class HaproxyRenderTest(unittest.TestCase):
    def test_rendered_config_replaces_ports_and_tenants(self):
        rendered = render_haproxy_config(HAPROXY_TEMPLATE.read_text(), 18482, 18483, ['1:2', '7:9'])
        self.assertIn('maxconn 256', rendered)
        self.assertIn('bind 127.0.0.1:18482', rendered)
        self.assertIn('server vmselect_hot_cold 127.0.0.1:18483', rendered)
        self.assertIn('timeout http-request 10s', rendered)
        self.assertIn('^/select/(1:2|7:9)/prometheus/api/v1/', rendered)
        haproxy = shutil.which('haproxy')
        if haproxy:
            with tempfile.TemporaryDirectory() as tmp:
                cfg = Path(tmp) / 'haproxy.cfg'
                cfg.write_text(rendered)
                proc = subprocess.run([haproxy, '-c', '-f', str(cfg)], capture_output=True, text=True, check=False)
                self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)


class EncodingAndFixtureTest(unittest.TestCase):
    def test_zstd_raw_frame_header(self):
        frame = zstd_raw_frame(b'hello')
        self.assertEqual(frame[:5], b'\x28\xb5\x2f\xfd\xa0')
        self.assertEqual(frame[-5:], b'hello')
        empty = zstd_raw_frame(b'')
        self.assertEqual(empty[:5], b'\x28\xb5\x2f\xfd\xa0')

    def test_short_fixture_spans_cold_boundary_and_hot(self):
        series = short_fixture(100_000, 130_000, 145_000, 0)
        names = {labels['__name__'] for labels, _ in series}
        self.assertTrue({'requests_total', 'cold_only', 'hot_only', 'millisecond_boundary', 'stale_series'}.issubset(names))


if __name__ == '__main__':
    unittest.main()
