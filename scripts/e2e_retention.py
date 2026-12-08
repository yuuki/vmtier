#!/usr/bin/env python3
"""Opt-in natural Hot retention transition validation against unmodified stock VM.

Unlike the fast reconstructed-Hot suites (e2e.py, e2e_serve.py, e2e_recovery.py),
this harness keeps one persistent stock vmstorage data directory running with a
real -retentionPeriod (minimum 24h) while wall-clock time naturally expires an
archived interval. No Hot storage replacement or production clock override is
used; a separate reference VM with 30d retention preserves the full history.
"""
import argparse
import datetime
import http.server
import json
import math
import os
from pathlib import Path
import platform
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse

from e2e_common import (
    HTTP,
    ROOT,
    STALE,
    Cluster,
    Processes,
    api,
    assert_cold_excludes_young,
    assert_no_legacy_catalog,
    assert_stream_totals,
    check_metadata,
    check_required_binaries,
    compare,
    expressions,
    find_moto,
    free_port,
    make_object_ops,
    metrics,
    moto_version,
    normalize,
    positive_int,
    provenance,
    remote_write,
    request,
    start_moto_bucket,
    start_select,
    summarize_timings,
    timed,
)
from e2e_recovery import coverage_failure, readiness_failure
from e2e_serve import snapshot, start_tiered_select, wait_query_reconnect, wait_ready
from s3_compat_proxy import S3CompatibilityProxy

MIN_VM_RETENTION_MS = 24 * 3600 * 1000
MIN_WINDOW_MS = 45000
HOUR_MS = 3600 * 1000


def retention_schedule(clock_ms, retention_ms=MIN_VM_RETENTION_MS, window_ms=60000,
                       safety_ms=20000, lateness_ms=1800000, outage_ms=15000):
    """Plan real-clock natural-retention windows without any clock override.

    Places `start_ms` strictly inside stock VM's real `retention_ms` (at least
    one window newer than `clock_ms - retention_ms`) so Hot accepts all samples
    and vmtier can archive windows [start, start+2w) before expiry, then hold a
    bounded outage across window [start+2w, start+3w), and observe real stock VM
    retention naturally expire [start, start+2w) within 3..4 windows of wall time.
    A companion exhausted-headroom catalog archives only [start, start+w) and
    misses [start+w, start+2w) past both vmtier's safety deadline and VM expiry.
    """
    if retention_ms < MIN_VM_RETENTION_MS:
        raise ValueError('stock vmstorage requires retention_ms >= 24h (86400000ms)')
    if window_ms < MIN_WINDOW_MS:
        raise ValueError(f'window_ms must be at least {MIN_WINDOW_MS}ms for real-clock transitions')
    if safety_ms <= 0 or safety_ms >= window_ms // 2:
        raise ValueError('safety_ms must be positive and less than half of window_ms')
    if lateness_ms < 0:
        raise ValueError('lateness_ms must be nonnegative')
    if outage_ms <= 0:
        raise ValueError('outage_ms must be positive')

    start_ms = ((clock_ms - retention_ms) // window_ms + 2) * window_ms
    expired_end_ms = start_ms + 2 * window_ms
    outage_window_start_ms = expired_end_ms
    outage_window_end_ms = start_ms + 3 * window_ms
    hot_only_start_ms = start_ms + 2 * HOUR_MS
    end_ms = max(hot_only_start_ms + 15 * 60000, start_ms + 10 * window_ms)
    if end_ms >= clock_ms - 60000:
        raise ValueError('fixture end_ms must stay well in the past relative to clock_ms')

    initial_margin_ms = min(15000, window_ms // 4)
    archive_age_ms = clock_ms - expired_end_ms - initial_margin_ms
    outage_eligible_at_ms = outage_window_end_ms + archive_age_ms
    outage_safety_deadline_ms = outage_window_start_ms + retention_ms - safety_ms
    archivable_headroom_ms = retention_ms - archive_age_ms - safety_ms - window_ms
    natural_expiry_at_ms = expired_end_ms + retention_ms

    exhausted_margin_ms = min(10000, window_ms // 6)
    exhausted_archive_age_ms = clock_ms - (start_ms + window_ms) - exhausted_margin_ms
    exhausted_window1_eligible_at_ms = expired_end_ms + exhausted_archive_age_ms
    exhausted_safety_deadline_ms = (start_ms + window_ms) + retention_ms - safety_ms
    exhausted_headroom_ms = retention_ms - exhausted_archive_age_ms - safety_ms - window_ms

    min_headroom_ms = 2 * window_ms + initial_margin_ms - safety_ms
    if archive_age_ms <= lateness_ms or exhausted_archive_age_ms <= lateness_ms:
        raise ValueError('policy violates H > L >= 0')
    if archivable_headroom_ms <= 0 or exhausted_headroom_ms <= 0:
        raise ValueError('policy violates R > H + safety + window')
    if outage_ms + 20000 >= min(archivable_headroom_ms, min_headroom_ms):
        raise ValueError(f'outage_ms ({outage_ms}) does not leave recovery headroom (min {min_headroom_ms}ms)')

    return {
        'created_at_ms': clock_ms,
        'retention_ms': retention_ms,
        'window_ms': window_ms,
        'safety_ms': safety_ms,
        'lateness_ms': lateness_ms,
        'outage_ms': outage_ms,
        'start_ms': start_ms,
        'window1_start_ms': start_ms + window_ms,
        'expired_end_ms': expired_end_ms,
        'outage_window_start_ms': outage_window_start_ms,
        'outage_window_end_ms': outage_window_end_ms,
        'hot_only_start_ms': hot_only_start_ms,
        'end_ms': end_ms,
        'archive_age_ms': archive_age_ms,
        'archivable_headroom_ms': archivable_headroom_ms,
        'outage_eligible_at_ms': outage_eligible_at_ms,
        'outage_safety_deadline_ms': outage_safety_deadline_ms,
        'natural_expiry_at_ms': natural_expiry_at_ms,
        'exhausted_archive_age_ms': exhausted_archive_age_ms,
        'exhausted_headroom_ms': exhausted_headroom_ms,
        'exhausted_window1_eligible_at_ms': exhausted_window1_eligible_at_ms,
        'exhausted_safety_deadline_ms': exhausted_safety_deadline_ms,
        'exhausted_vm_expiry_at_ms': natural_expiry_at_ms,
    }


def query_offsets(schedule):
    """Derive window-scaled probe timestamps and period bounds from a schedule."""
    w = schedule['window_ms']
    start = schedule['start_ms']
    expired_end = schedule['expired_end_ms']
    hot_only = schedule['hot_only_start_ms']
    half_back = min(45000, w * 3 // 4)
    ahead = min(75000, w + w // 4)
    expired_lo = start + min(20000, w // 3)
    expired_hi = expired_end - min(10000, w // 6)
    hot_lo = hot_only + min(30000, w // 2)
    hot_hi = hot_only + min(90000, 2 * w - 10000)
    return {
        'window0_probe_ms': start + w // 2,
        'window1_probe_ms': schedule['window1_start_ms'] + w // 2,
        'window2_probe_ms': schedule['outage_window_start_ms'] + w // 2,
        'covered_cold_probe_ms': expired_end - min(15000, w // 4),
        'expired_cold': (expired_lo, expired_hi, expired_hi),
        'retention_boundary': (expired_end - half_back, expired_end + ahead, expired_end),
        'hot_recent': (hot_lo, hot_hi, expired_end),
        'coverage_half_back_ms': half_back,
        'coverage_ahead_ms': ahead,
    }


def next_eligibility_transition_ms(now_ms, archive_age_ms, window_ms):
    """Return (required_end_ms, next_eligible_at_ms) matching cold.Reader.RequiredEnd."""
    required_end_ms = ((now_ms - archive_age_ms) // window_ms) * window_ms
    return required_end_ms, required_end_ms + window_ms + archive_age_ms


def retention_fixture(start, expired_end, outage_end, hot_only_start, end, tenant_index, step_ms=10000):
    """Build the 16-series differential fixture spanning natural-retention boundaries."""
    times = list(range(start, end + 1, step_ms))
    scale = tenant_index + 1
    reset_at = expired_end + 2 * step_ms
    reset_index = next((i for i, t in enumerate(times) if t >= reset_at), len(times))
    stale_outage_index = next((i for i, t in enumerate(times) if t >= expired_end + 3 * step_ms), None)
    stale_hot_index = next((i for i, t in enumerate(times) if t >= hot_only_start + 4 * step_ms), None)
    stale_indices = {i for i in (3, stale_outage_index, stale_hot_index) if i is not None}
    stale_gaps = {idx + offset for idx in stale_indices for offset in (1, 2)}

    series = []
    for instance in ('a', 'b'):
        offset = (instance == 'b') * 17
        labels = {
            'job': 'demo', 'instance': instance,
            'zone': 'east' if instance == 'a' else 'west',
            'aaa': 'priority-order', 'z': 'tail',
        }
        series.append((dict(labels, __name__='requests_total'), [
            (t, float((i if t < reset_at else max(0, i - reset_index)) * scale + offset))
            for i, t in enumerate(times)
        ]))
        series.append((dict(labels, __name__='temperature'), [
            (t, round(math.sin(i / 7) * 12.5 + scale * 20 + offset, 9))
            for i, t in enumerate(times)
        ]))
        series.append((dict(labels, __name__='factor'), [(t, float(scale)) for t in times]))

    series += [
        ({'__name__': 'irregular', 'job': 'demo'}, [
            (t + (i % 3) * 1000, float(i % 11))
            for i, t in enumerate(times)
            if i % 7 not in (2, 3) and t + (i % 3) * 1000 <= end
        ]),
        ({'__name__': 'cold_only', 'cold_label': 'archived', 'instance': 'a'},
         [(t, float(scale * 101)) for t in times if t < expired_end]),
        ({'__name__': 'hot_only', 'hot_label': 'recent'},
         [(t, float(scale * 211)) for t in times if t >= hot_only_start]),
        ({'__name__': 'churn', 'generation': 'old'},
         [(t, 10.0 * scale) for t in times if t < expired_end]),
        ({'__name__': 'churn', 'generation': 'new'},
         [(t, 20.0 * scale) for t in times if t >= expired_end]),
        ({'__name__': 'empty_label', 'maybe': ''}, [(t, float(scale)) for t in times]),
        ({'__name__': 'special'}, [
            (t, math.inf if i % 9 == 0 else -math.inf if i % 9 == 1 else math.nan if i % 9 == 2 else 1.25 * scale)
            for i, t in enumerate(times)
        ]),
        ({'__name__': 'stale_series'}, [
            (t, STALE if i in stale_indices else 3.0 * scale)
            for i, t in enumerate(times)
            if i not in stale_gaps
        ]),
        ({'__name__': 'duplicates'},
         [(t, v) for t in times for v in (1.0 * scale, 1.0 * scale, 2.0 * scale)]),
        ({'__name__': 'millisecond_boundary'}, [
            (expired_end - 1, 11.0 * scale), (expired_end, 12.0 * scale), (expired_end + 1, 13.0 * scale),
            (outage_end - 1, 14.0 * scale), (outage_end, 15.0 * scale), (outage_end + 1, 16.0 * scale),
        ]),
    ]
    return series


def split_series_by_bounds(series, bounds):
    """Partition series into chronological [bounds[i], bounds[i+1]) batches."""
    if len(bounds) < 2 or any(bounds[i] >= bounds[i + 1] for i in range(len(bounds) - 1)):
        raise ValueError('bounds must be strictly increasing with at least two entries')
    batches = [[] for _ in range(len(bounds) - 1)]
    for labels, samples in series:
        grouped = [[] for _ in range(len(bounds) - 1)]
        for ts, val in samples:
            for idx in range(len(bounds) - 1):
                if bounds[idx] <= ts < bounds[idx + 1]:
                    grouped[idx].append((ts, val))
                    break
            else:
                raise ValueError(f'sample timestamp {ts} falls outside bounds [{bounds[0]}, {bounds[-1]})')
        for idx, items in enumerate(grouped):
            if items:
                batches[idx].append((labels, items))
    return batches


def hot_storage_identity(cluster):
    """Capture persistent Hot vmstorage directory paths, inodes, and PIDs."""
    return [{
        'replica': idx,
        'path': str(directory),
        'inode': directory.stat().st_ino,
        'pid': proc.pid,
        'retention_period': cluster.retention_period,
    } for idx, (directory, proc) in enumerate(zip(cluster.storage_dirs, cluster.storage_procs))]


def hot_small_parts(storage_dir):
    """Return sorted (path, metadata) pairs for flushed small parts of one vmstorage."""
    small = storage_dir / 'data' / 'small'
    if not small.exists():
        return []
    parts = []
    for meta_path in sorted(small.rglob('metadata.json')):
        try:
            parts.append((str(meta_path.parent.relative_to(small)), json.loads(meta_path.read_text())))
        except (OSError, json.JSONDecodeError):
            pass
    return parts


def _reject_json_constant(value):
    raise ValueError(f'unexpected bare JSON constant in VM export: {value}')


def parse_export_ndjson(raw_bytes):
    if not raw_bytes:
        return []
    return [
        json.loads(line, parse_constant=_reject_json_constant)
        for line in raw_bytes.decode().splitlines()
        if line.strip()
    ]


def raw_export(select_port, tenant, start_ms, end_ms):
    params = urllib.parse.urlencode({
        'match[]': '{__name__!=""}',
        'start': start_ms / 1000,
        'end': end_ms / 1000,
    })
    return request(f'http://127.0.0.1:{select_port}/select/{tenant}/prometheus/api/v1/export?{params}').strip()


def _parse_native_export(path):
    parsed = urllib.parse.urlsplit(path)
    parts = parsed.path.strip('/').split('/')
    tenant = parts[1] if len(parts) >= 2 and parts[0] == 'select' else None
    query = urllib.parse.parse_qs(parsed.query)
    start_vals = query.get('start')
    end_vals = query.get('end')
    start_ms = int(round(float(start_vals[0]) * 1000)) if start_vals else None
    end_ms = int(round(float(end_vals[0]) * 1000)) if end_vals else None
    return {'tenant': tenant, 'start_ms': start_ms, 'end_ms': end_ms, 'path': path}


class RetentionSource:
    """Loopback failure injector and export observer in front of Hot vmselect."""

    def __init__(self, hot_port):
        self._unavailable = False
        self.failed = threading.Event()
        self.lock = threading.Lock()
        self.total_requests = 0
        self.native_exports = []
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                with owner.lock:
                    owner.total_requests += 1
                    is_unavailable = owner._unavailable
                    if not is_unavailable and '/export/native?' in self.path:
                        owner.native_exports.append(_parse_native_export(self.path))
                if is_unavailable:
                    owner.failed.set()
                    self.send_response(503)
                    self.end_headers()
                    self.wfile.write(b'retention outage fixture')
                    return
                try:
                    with HTTP.open(f'http://127.0.0.1:{hot_port}' + self.path, timeout=30) as upstream:
                        body = upstream.read()
                        self.send_response(upstream.status)
                        self.send_header('Content-Type', upstream.headers.get('Content-Type', ''))
                        self.send_header('Content-Length', str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                except urllib.error.HTTPError as exc:
                    self.send_response(exc.code)
                    self.end_headers()
                    self.wfile.write(exc.read())
                except (urllib.error.URLError, TimeoutError, OSError) as exc:
                    if isinstance(exc, (BrokenPipeError, ConnectionResetError)):
                        return
                    try:
                        self.send_response(502)
                        self.end_headers()
                        self.wfile.write(str(exc).encode())
                    except (BrokenPipeError, ConnectionResetError):
                        pass

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f'http://127.0.0.1:{self.server.server_port}'

    def set_unavailable(self, value):
        with self.lock:
            self._unavailable = bool(value)

    def snapshot_exports(self):
        with self.lock:
            return self.total_requests, list(self.native_exports)

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


class _RetentionE2ERunner:
    def __init__(self, work, args):
        self.work = work.resolve()
        self.args = args
        self.procs = Processes(self.work, args.gomaxprocs)
        self.binary = ROOT / '.bin/vmtier'
        self.tenants = ['1:2', '7:9']
        self.exhausted_tenant = '55:8'
        self.retention_flag = f'{args.retention_hours}h'
        self.main_source = None
        self.exhausted_source = None
        self.s3_proxy = None
        self.env = {'AWS_ACCESS_KEY_ID': 'vmtier-test', 'AWS_SECRET_ACCESS_KEY': 'vmtier-test-secret'}
        self.started_mono = time.monotonic()
        self.report = {
            'backend': args.backend,
            'replicas': args.replicas,
            'suite': 'natural-hot-retention-transition',
            'architecture': 'SQLite catalog with persistent stock vmstorage -retentionPeriod and complete 30d reference VM',
            'started_at_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
            'vm_revision': '02bcbd7e56a1d341b31dfb74d96d631e8df323f7',
            'dedup_interval': '1ms',
            'vm_result_cache': 'disabled',
            'tiered_vm_labels_api_max_duration': args.labels_api_duration,
            'comparison': 'exact timestamps, labels and numeric strings; no tolerance',
            'checks': [],
            'query_timings_ms': {},
            'runtime': self.procs.runtime,
            'limitations': [
                'loopback single-host test with disposable stock VM and local/Moto object store; no real cloud provider',
                f'uses stock VM -retentionPeriod={self.retention_flag} with chronologically flushed fixture batches aged near the retention edge; does not measure multi-week background compaction or sustained production ingestion load',
                'lateness_enforced=true is a test assumption; external ingress lateness enforcement is separate (#17)',
            ],
        }

    def serve_command(self, config_path, rpc, http):
        return [self.binary, 'serve', '-config', config_path,
                '-listen', f'127.0.0.1:{rpc}', '-http', f'127.0.0.1:{http}']

    def start_service(self, label, config_path, rpc, http, ready=True):
        proc = self.procs.start(label, self.serve_command(config_path, rpc, http),
                                f'http://127.0.0.1:{http}/health', self.env)
        if ready:
            wait_ready(proc, http, self.work)
        return proc

    def stop_service(self, proc):
        self.procs.stop(proc)
        assert proc.returncode == 0, f'serve exited {proc.returncode}'

    def _assert_live_processes(self):
        for proc in self.hot.storage_procs:
            assert proc.poll() is None, f'Hot vmstorage exited unexpectedly: {proc.returncode}'
        assert self.main_proc.poll() is None, f'main serve exited unexpectedly: {self.main_proc.returncode}'
        assert self.exhausted_proc.poll() is None, f'exhausted serve exited unexpectedly: {self.exhausted_proc.returncode}'

    def _snapshot_disk_parts(self):
        return [
            [{'part': name, 'min_ms': meta['MinTimestamp'], 'max_ms': meta['MaxTimestamp'], 'rows': meta['RowsCount']}
             for name, meta in hot_small_parts(d)]
            for d in self.hot.storage_dirs
        ]

    def _setup_environment_and_store(self):
        check_required_binaries()
        self.report['provenance'] = provenance(
            ('e2e_retention.py', 'e2e_serve.py', 'e2e_recovery.py', 'e2e_common.py', 's3_compat_proxy.py'))
        self.report['environment'] = {
            'os': platform.freedesktop_os_release().get('PRETTY_NAME', platform.system()),
            'machine': platform.machine(),
            'python': platform.python_version(),
            'linux_kernel': platform.release(),
            'logical_cpus_available': len(os.sched_getaffinity(0)),
            'measurement_scope': 'single host loopback; real stock VM retention with no clock override or Hot recreation',
            'moto': None,
        }
        go = os.environ.get('GO_BIN') or shutil.which('go')
        if go:
            self.report['environment']['go'] = subprocess.check_output([go, 'version'], text=True).strip()
        if self.args.backend == 'local':
            self.main_store = {'type': 'local', 'path': str(self.work / 'objects-main')}
            self.exhausted_store = {'type': 'local', 'path': str(self.work / 'objects-exhausted')}
        else:
            moto = find_moto('Install scripts/requirements-e2e.txt or set MOTO_SERVER')
            self.report['environment']['moto'] = moto_version(moto)
            bucket = 'vmtier-retention-test'
            endpoint = start_moto_bucket(self.procs, moto, bucket, self.env)
            self.s3_proxy = S3CompatibilityProxy(endpoint)
            base_s3 = {
                'type': 's3', 'endpoint': self.s3_proxy.url, 'region': 'us-east-1',
                'bucket': bucket, 'requests_per_second': 80,
                'max_concurrent_requests': 8, 'max_queued_requests': 64,
            }
            self.main_store = dict(base_s3, prefix='retention-main')
            self.exhausted_store = dict(base_s3, prefix='retention-exhausted')
        self.object_get, _ = make_object_ops(self.main_store, self.args.backend)

    def _start_clusters_and_ingest(self):
        self.ref = Cluster(self.procs, 'reference', self.args.replicas, retention_period='30d')
        self.hot = Cluster(self.procs, 'hot', self.args.replicas, retention_period=self.retention_flag)
        self.ref.start('full')
        self.hot.start('natural')
        self.hot_identity_before = hot_storage_identity(self.hot)

        self.schedule = retention_schedule(
            int(time.time() * 1000),
            retention_ms=self.args.retention_hours * HOUR_MS,
            window_ms=self.args.window_seconds * 1000,
            safety_ms=self.args.safety_seconds * 1000,
            lateness_ms=self.args.lateness_seconds * 1000,
            outage_ms=self.args.outage_seconds * 1000,
        )
        self.offsets = query_offsets(self.schedule)
        s = self.schedule
        bounds = [s['start_ms'], s['window1_start_ms'], s['expired_end_ms'], s['outage_window_end_ms'], s['end_ms'] + 1]
        all_tenants = self.tenants + [self.exhausted_tenant]
        fixtures = {
            tenant: retention_fixture(
                s['start_ms'], s['expired_end_ms'], s['outage_window_end_ms'],
                s['hot_only_start_ms'], s['end_ms'], idx)
            for idx, tenant in enumerate(all_tenants)
        }
        ref_samples = 0
        for tenant in all_tenants:
            ref_samples += remote_write(self.ref.insert, tenant, fixtures[tenant])
        self.ref.flush()

        # Ingest chronologically into Hot, verifying each batch is searchable
        # across all tenants and flushed out of inmemoryParts to disk with
        # MaxTimestamp < hi before writing the next batch so adjacent windows
        # are not coalesced in memory while staying in one persistent
        # vmstorage data directory.
        hot_batches = {tenant: split_series_by_bounds(fixtures[tenant], bounds) for tenant in all_tenants}
        hot_samples = 0
        for batch_idx in range(len(bounds) - 1):
            lo, hi = bounds[batch_idx], bounds[batch_idx + 1]
            before_names = [{name for name, _ in hot_small_parts(d)} for d in self.hot.storage_dirs]
            expected_exports = {
                tenant: normalize(parse_export_ndjson(raw_export(self.ref.select, tenant, lo, hi - 1)))
                for tenant in all_tenants
            }
            for tenant in all_tenants:
                if hot_batches[tenant][batch_idx]:
                    hot_samples += remote_write(self.hot.insert, tenant, hot_batches[tenant][batch_idx])
            deadline = time.monotonic() + 20
            while True:
                self.hot.flush()
                if all(normalize(parse_export_ndjson(raw_export(self.hot.select, t, lo, hi - 1))) == expected_exports[t]
                       for t in all_tenants):
                    break
                assert time.monotonic() < deadline, f'Hot batch {batch_idx} did not become searchable'
            time.sleep(1.5)
            for d, prev in zip(self.hot.storage_dirs, before_names):
                deadline_disk = time.monotonic() + 10
                while True:
                    new_parts = [(name, meta) for name, meta in hot_small_parts(d) if name not in prev]
                    if new_parts:
                        for name, meta in new_parts:
                            assert meta['MaxTimestamp'] < hi, (
                                f'Hot batch {batch_idx} part {name} crossed upper bound {hi}: {meta}')
                        break
                    assert time.monotonic() < deadline_disk, f'Hot batch {batch_idx} did not flush to disk in {d}'
                    time.sleep(0.2)
        assert hot_samples == ref_samples, (hot_samples, ref_samples)
        initial_hot_parts = self._snapshot_disk_parts()

        pre_expiry = {}
        for tenant in all_tenants:
            ref_old = raw_export(self.ref.select, tenant, s['start_ms'], s['expired_end_ms'] - 1)
            hot_old = raw_export(self.hot.select, tenant, s['start_ms'], s['expired_end_ms'] - 1)
            assert ref_old and hot_old, f'missing pre-expiry samples for {tenant}'
            compare(parse_export_ndjson(ref_old), parse_export_ndjson(hot_old), f'pre-expiry Hot export {tenant}')
            pre_expiry[tenant] = {'hot_old_bytes': len(hot_old), 'reference_old_bytes': len(ref_old)}
        exhausted_w1_before = raw_export(self.hot.select, self.exhausted_tenant, s['window1_start_ms'], s['expired_end_ms'] - 1)
        assert exhausted_w1_before, 'missing pre-expiry window1 samples for exhausted tenant'
        pre_expiry[self.exhausted_tenant]['hot_window1_bytes'] = len(exhausted_w1_before)

        self.report['retention'] = {
            'stock_hot_retention': self.retention_flag,
            'stock_reference_retention': '30d',
            'configured_hot_retention': self.retention_flag,
            'hot_storage_identity_before': self.hot_identity_before,
            'hot_initial_disk_parts': initial_hot_parts,
        }
        self.report['policy'] = {
            'archive_age_H_ms': s['archive_age_ms'],
            'lateness_L_ms': s['lateness_ms'],
            'hot_retention_R_ms': s['retention_ms'],
            'window_w_ms': s['window_ms'],
            'safety_margin_s_ms': s['safety_ms'],
            'archivable_headroom_R_minus_H_s_w_ms': s['archivable_headroom_ms'],
            'exhausted_archive_age_H_ms': s['exhausted_archive_age_ms'],
            'exhausted_headroom_ms': s['exhausted_headroom_ms'],
            'lateness_enforced': True,
        }
        self.report['fixture'] = {
            **s,
            'tenants': self.tenants,
            'exhausted_tenant': self.exhausted_tenant,
            'series_per_tenant': 16,
            'scrape_interval_ms': 10000,
            'input_samples_total': hot_samples,
            'chronological_flushed_batches': len(bounds) - 1,
            'pre_expiry_exports': pre_expiry,
            'max_pack_blocks': self.args.pack_max_blocks or 100000,
        }
        self.report['checks'].append(
            f'same Hot vmstorage (-retentionPeriod={self.retention_flag}) and 30d reference VM hold identical pre-expiry old-range exports')

    def _init_and_start_services(self):
        s = self.schedule
        self.main_source = RetentionSource(self.hot.select)
        self.exhausted_source = RetentionSource(self.hot.select)

        self.main_catalog_dir = self.work / 'catalog-main'
        self.main_catalog_id = 'retention-main'
        self.main_db = self.main_catalog_dir / 'catalog.db'
        self.main_cfg = {
            'store': self.main_store,
            'catalog': {'type': 'sqlite', 'path': str(self.main_catalog_dir), 'id': self.main_catalog_id},
            'tenants': self.tenants,
            'sources': [{'id': 'hot', 'url': self.main_source.url}],
            'archive_age': f'{s["archive_age_ms"]}ms',
            'hot_retention': self.retention_flag,
            'lateness': f'{s["lateness_ms"]}ms',
            'safety_margin': f'{s["safety_ms"]}ms',
            'window': f'{s["window_ms"]}ms',
            'lateness_enforced': True,
            'coverage_start_ms': s['start_ms'],
            'service': {'archive_interval': '250ms'},
        }
        if self.args.pack_max_blocks:
            self.main_cfg['max_pack_blocks'] = self.args.pack_max_blocks
        self.main_config_path = self.work / 'config-main.json'
        self.main_config_path.write_text(json.dumps(self.main_cfg, indent=2) + '\n')

        self.exhausted_catalog_dir = self.work / 'catalog-exhausted'
        self.exhausted_catalog_id = 'retention-exhausted'
        self.exhausted_db = self.exhausted_catalog_dir / 'catalog.db'
        self.exhausted_cfg = {
            'store': self.exhausted_store,
            'catalog': {'type': 'sqlite', 'path': str(self.exhausted_catalog_dir), 'id': self.exhausted_catalog_id},
            'tenants': [self.exhausted_tenant],
            'sources': [{'id': 'hot', 'url': self.exhausted_source.url}],
            'archive_age': f'{s["exhausted_archive_age_ms"]}ms',
            'hot_retention': self.retention_flag,
            'lateness': f'{s["lateness_ms"]}ms',
            'safety_margin': f'{s["safety_ms"]}ms',
            'window': f'{s["window_ms"]}ms',
            'lateness_enforced': True,
            'coverage_start_ms': s['start_ms'],
            'service': {'archive_interval': '250ms'},
        }
        self.exhausted_config_path = self.work / 'config-exhausted.json'
        self.exhausted_config_path.write_text(json.dumps(self.exhausted_cfg, indent=2) + '\n')

        self.procs.command_stats(
            [self.binary, 'catalog-init', '-backend', 'sqlite', '-config', self.main_config_path,
             '-path', self.main_catalog_dir, '-id', self.main_catalog_id],
            self.work / 'catalog-init-main.log', self.env)
        self.procs.command_stats(
            [self.binary, 'catalog-init', '-backend', 'sqlite', '-config', self.exhausted_config_path,
             '-path', self.exhausted_catalog_dir, '-id', self.exhausted_catalog_id],
            self.work / 'catalog-init-exhausted.log', self.env)

        self.main_rpc, self.main_http = free_port(), free_port()
        self.exhausted_rpc, self.exhausted_http = free_port(), free_port()
        self.main_proc = self.start_service('serve-retention', self.main_config_path, self.main_rpc, self.main_http)
        self.exhausted_proc = self.start_service(
            'serve-exhausted', self.exhausted_config_path, self.exhausted_rpc, self.exhausted_http)

        now_ms = int(time.time() * 1000)
        assert now_ms < s['outage_eligible_at_ms'], (
            f'initial archival crossed outage eligibility ({now_ms} >= {s["outage_eligible_at_ms"]}); increase --window-seconds')
        assert now_ms < s['exhausted_window1_eligible_at_ms'], (
            'initial archival crossed exhausted window1 eligibility; increase --window-seconds')

        self.initial_main_snap = snapshot(self.main_db)
        assert self.initial_main_snap['state']['generation'] == 4, self.initial_main_snap['state']
        assert all(row['end_ms'] == s['expired_end_ms'] for row in self.initial_main_snap['coverage'])
        assert_stream_totals(self.initial_main_snap['coverage'], self.initial_main_snap['windows'], self.initial_main_snap['packs'])
        if self.args.pack_max_blocks:
            assert all(row['pack_count'] > 1 for row in self.initial_main_snap['windows'])

        self.initial_exhausted_snap = snapshot(self.exhausted_db)
        assert self.initial_exhausted_snap['state']['generation'] == 1, self.initial_exhausted_snap['state']
        assert self.initial_exhausted_snap['coverage'][0]['end_ms'] == s['window1_start_ms']

        self.cold_select = free_port()
        self.tiered_select = free_port()
        self.exhausted_cold_select = free_port()
        self.exhausted_tiered_select = free_port()
        start_select(self.procs, 'cold-only-select', self.cold_select, [self.main_rpc])
        start_tiered_select(self.procs, 'tiered-select', self.tiered_select,
                            self.hot.storage_read + [self.main_rpc], self.args.labels_api_duration)
        start_select(self.procs, 'exhausted-cold-select', self.exhausted_cold_select, [self.exhausted_rpc])
        start_tiered_select(self.procs, 'exhausted-tiered-select', self.exhausted_tiered_select,
                            self.hot.storage_read + [self.exhausted_rpc], self.args.labels_api_duration)

        for tenant in self.tenants:
            params = {'query': 'cold_only', 'time': self.offsets['covered_cold_probe_ms'] / 1000}
            actual = api(self.cold_select, tenant, 'query', params)
            compare(api(self.ref.select, tenant, 'query', params), actual, f'initial Cold query {tenant}')
            assert actual['result'], f'empty initial Cold query for {tenant}'
        ex_params = {'query': 'cold_only', 'time': self.offsets['window0_probe_ms'] / 1000}
        ex_actual = api(self.exhausted_cold_select, self.exhausted_tenant, 'query', ex_params)
        compare(api(self.ref.select, self.exhausted_tenant, 'query', ex_params), ex_actual, 'initial exhausted Cold query')
        assert ex_actual['result'], 'empty initial exhausted Cold query'

        self.report['initial_publication'] = {
            'ready_at_ms': now_ms,
            'elapsed_seconds': time.monotonic() - self.started_mono,
            'main_generation': self.initial_main_snap['state']['generation'],
            'main_windows': len(self.initial_main_snap['windows']),
            'main_packs': len(self.initial_main_snap['packs']),
            'main_coverage': self.initial_main_snap['coverage'],
            'exhausted_generation': self.initial_exhausted_snap['state']['generation'],
            'exhausted_coverage': self.initial_exhausted_snap['coverage'],
        }
        assert_no_legacy_catalog(self.object_get)
        self.report['checks'].append(
            'initial SQLite archival publishes [start, expired_end) for main tenants and window 0 for exhausted-headroom tenant before retention advances')

    def _wait_fresh_window(self, min_margin_ms=None):
        s = self.schedule
        if min_margin_ms is None:
            min_margin_ms = min(25000, s['window_ms'] // 2)
        while True:
            self._assert_live_processes()
            wait_ready(self.main_proc, self.main_http, self.work)
            now_ms = int(time.time() * 1000)
            _, next_elig_ms = next_eligibility_transition_ms(now_ms, s['archive_age_ms'], s['window_ms'])
            if next_elig_ms - now_ms >= min_margin_ms:
                return next_elig_ms
            while int(time.time() * 1000) <= next_elig_ms + 300:
                self._assert_live_processes()
                time.sleep(0.2)

    def _exercise_bounded_outage(self):
        s = self.schedule
        # Start both outages before the next real-clock eligibility boundary.
        self.exhausted_source.set_unavailable(True)
        self.main_source.set_unavailable(True)
        outage_started_ms = int(time.time() * 1000)
        assert outage_started_ms < s['outage_eligible_at_ms'], 'outage began too late'

        while int(time.time() * 1000) < s['outage_eligible_at_ms'] + 2000:
            self._assert_live_processes()
            time.sleep(0.2)
        assert self.main_source.failed.wait(15), 'main archiver never attempted Window 2 during outage'

        ready_err = readiness_failure(self.main_http)
        request(f'http://127.0.0.1:{self.main_http}/serving')
        outage_metrics = metrics(self.main_http)
        for tenant in self.tenants:
            assert outage_metrics[f'vmtier_archive_lag_seconds{{tenant="{tenant}"}}'] > 0, outage_metrics
            assert outage_metrics[f'vmtier_retention_headroom_seconds{{tenant="{tenant}"}}'] > self.args.safety_seconds, outage_metrics
        assert snapshot(self.main_db) == self.initial_main_snap

        # Uncovered Window 2 must fail with coverage error; covered Cold still works.
        uncovered_err = coverage_failure(lambda: api(
            self.tiered_select, self.tenants[0], 'query',
            {'query': 'temperature', 'time': self.offsets['window2_probe_ms'] / 1000}))
        covered_params = {'query': 'cold_only', 'time': self.offsets['covered_cold_probe_ms'] / 1000}
        covered_actual = api(self.tiered_select, self.tenants[0], 'query', covered_params)
        compare(api(self.ref.select, self.tenants[0], 'query', covered_params),
                covered_actual, 'covered Cold query during bounded outage')
        assert covered_actual['result']

        restore_target_ms = s['outage_eligible_at_ms'] + s['outage_ms']
        while int(time.time() * 1000) < restore_target_ms:
            self._assert_live_processes()
            time.sleep(0.2)

        restored_at_ms = int(time.time() * 1000)
        assert restored_at_ms < s['outage_safety_deadline_ms'], 'bounded outage exceeded headroom before restore'
        recovery_mono = time.monotonic()
        self.main_source.set_unavailable(False)
        wait_ready(self.main_proc, self.main_http, self.work)
        recovery_seconds = time.monotonic() - recovery_mono
        recovered_at_ms = int(time.time() * 1000)
        self._wait_fresh_window(min_margin_ms=5000)
        recovered_snap = snapshot(self.main_db)
        recovered_metrics = metrics(self.main_http)
        assert all(row['end_ms'] >= s['outage_window_end_ms'] for row in recovered_snap['coverage'])
        assert recovered_snap['state']['generation'] >= 6
        for tenant in self.tenants:
            assert recovered_metrics[f'vmtier_archive_lag_seconds{{tenant="{tenant}"}}'] == 0
        for tenant in self.tenants:
            params = {'query': 'temperature', 'time': self.offsets['window2_probe_ms'] / 1000}
            compare(api(self.ref.select, tenant, 'query', params),
                    api(self.tiered_select, tenant, 'query', params), f'recovered Window 2 query {tenant}')

        self.report['bounded_outage'] = {
            'window_start_ms': s['outage_window_start_ms'],
            'window_end_ms': s['outage_window_end_ms'],
            'outage_started_at_ms': outage_started_ms,
            'window_eligible_at_ms': s['outage_eligible_at_ms'],
            'source_restored_at_ms': restored_at_ms,
            'recovered_ready_at_ms': recovered_at_ms,
            'outage_after_eligibility_seconds': (restored_at_ms - s['outage_eligible_at_ms']) / 1000,
            'recovery_seconds': recovery_seconds,
            'remaining_headroom_before_safety_at_restore_seconds': (s['outage_safety_deadline_ms'] - restored_at_ms) / 1000,
            'lag_during_outage_seconds': {t: outage_metrics[f'vmtier_archive_lag_seconds{{tenant="{t}"}}'] for t in self.tenants},
            'headroom_during_outage_seconds': {t: outage_metrics[f'vmtier_retention_headroom_seconds{{tenant="{t}"}}'] for t in self.tenants},
            'readiness_error': ready_err,
            'uncovered_window_error': uncovered_err,
            'recovered_generation': recovered_snap['state']['generation'],
            'recovered_coverage': recovered_snap['coverage'],
        }
        self.report['checks'].append(
            'bounded archive outage fails readiness and uncovered-window queries while preserving covered Cold reads, then catches up within remaining headroom')

    def _wait_for_natural_expiry_and_verify_hot_empty(self):
        s = self.schedule
        target_ms = s['natural_expiry_at_ms'] + 3000
        while int(time.time() * 1000) < target_ms:
            self._assert_live_processes()
            time.sleep(0.5)

        self.query_window_next_eligible_ms = self._wait_fresh_window()
        expiry_observed_ms = int(time.time() * 1000)
        hot_identity_after = hot_storage_identity(self.hot)
        assert hot_identity_after == self.hot_identity_before, (hot_identity_after, self.hot_identity_before)
        self.post_expiry_snap = snapshot(self.main_db)
        self.cov_end = min(row['end_ms'] for row in self.post_expiry_snap['coverage'])
        assert self.cov_end >= s['outage_window_end_ms'], (self.cov_end, s['outage_window_end_ms'])

        post_expiry_exports = {}
        for tenant in self.tenants + [self.exhausted_tenant]:
            hot_old = raw_export(self.hot.select, tenant, s['start_ms'], s['expired_end_ms'] - 1)
            ref_old = raw_export(self.ref.select, tenant, s['start_ms'], s['expired_end_ms'] - 1)
            assert not hot_old, f'Hot did not naturally expire old range for {tenant}: {hot_old[:400]}'
            assert ref_old, f'Reference VM unexpectedly lost old range for {tenant}'
            entry = {'hot_old_bytes': len(hot_old), 'reference_old_bytes': len(ref_old)}
            if tenant in self.tenants:
                hot_recent = raw_export(self.hot.select, tenant, self.cov_end, s['end_ms'])
                assert hot_recent, f'Hot lost recent non-expired data for {tenant}'
                entry['hot_recent_bytes'] = len(hot_recent)
            post_expiry_exports[tenant] = entry

        self.report['retention']['hot_storage_identity_after'] = hot_identity_after
        self.report['retention']['same_hot_storage_verified'] = True
        self.report['natural_expiry'] = {
            'expected_vm_expiry_at_ms': s['natural_expiry_at_ms'],
            'observed_at_ms': expiry_observed_ms,
            'elapsed_from_fixture_creation_seconds': (expiry_observed_ms - s['created_at_ms']) / 1000,
            'elapsed_from_start_seconds': time.monotonic() - self.started_mono,
            'query_window_next_eligible_at_ms': self.query_window_next_eligible_ms,
            'coverage_end_ms': self.cov_end,
            'exports': post_expiry_exports,
        }
        self.report['checks'].append(
            f'real stock VM -retentionPeriod={self.retention_flag} naturally expired [start, expired_end) from the unchanged Hot storage directory (0-byte export) while retaining recent data and preserving the 30d reference')

    def _verify_millisecond_boundaries(self):
        s = self.schedule
        checks = []
        for idx, tenant in enumerate(self.tenants):
            scale = idx + 1
            expected_points = [
                ('expired_end-1ms', s['expired_end_ms'] - 1, 11 * scale),
                ('expired_end', s['expired_end_ms'], 12 * scale),
                ('expired_end+1ms', s['expired_end_ms'] + 1, 13 * scale),
                ('outage_end-1ms', s['outage_window_end_ms'] - 1, 14 * scale),
                ('outage_end', s['outage_window_end_ms'], 15 * scale),
                ('outage_end+1ms', s['outage_window_end_ms'] + 1, 16 * scale),
            ]
            for tag, ts_ms, expected_val in expected_points:
                params = {'query': 'millisecond_boundary', 'time': ts_ms / 1000}
                expected = api(self.ref.select, tenant, 'query', params)
                actual = api(self.tiered_select, tenant, 'query', params)
                compare(expected, actual, f'{tenant} millisecond_boundary {tag}')
                assert actual['result'], f'empty millisecond_boundary at {tag} for {tenant}'
                observed_val = actual['result'][0]['value'][1]
                assert observed_val == str(expected_val), (tenant, tag, observed_val, expected_val)
                checks.append({'tenant': tenant, 'point': tag, 'timestamp_ms': ts_ms, 'value': observed_val})
        return checks

    def _verify_cold_only_metadata(self):
        s = self.schedule
        expected_labels = ['__name__', 'aaa', 'cold_label', 'generation', 'instance', 'job', 'z', 'zone']
        expected_names = sorted([
            'churn', 'cold_only', 'duplicates', 'empty_label', 'factor',
            'irregular', 'millisecond_boundary', 'requests_total', 'special',
            'stale_series', 'temperature',
        ])
        results = []
        for tenant in self.tenants:
            base = {'start': s['start_ms'] / 1000, 'end': (s['expired_end_ms'] - 1) / 1000, 'match[]': '{__name__!=""}'}
            labels = sorted(api(self.cold_select, tenant, 'labels', base))
            compare(expected_labels, labels, f'{tenant} cold-only metadata labels')
            results.append({'tenant': tenant, 'path': 'labels', 'count': len(labels), 'status': 'passed'})

            cold_vals = sorted(api(self.cold_select, tenant, 'label/cold_label/values', base))
            compare(['archived'], cold_vals, f'{tenant} cold-only metadata label/cold_label/values')
            results.append({'tenant': tenant, 'path': 'label/cold_label/values', 'count': len(cold_vals), 'status': 'passed'})

            names = sorted(api(self.cold_select, tenant, 'label/__name__/values', base))
            compare(expected_names, names, f'{tenant} cold-only metadata label/__name__/values')
            results.append({'tenant': tenant, 'path': 'label/__name__/values', 'count': len(names), 'status': 'passed'})

            cold_series_params = {
                'start': s['start_ms'] / 1000, 'end': (s['expired_end_ms'] - 1) / 1000, 'match[]': 'cold_only',
            }
            expected_series = api(self.ref.select, tenant, 'series', cold_series_params)
            actual_series = api(self.cold_select, tenant, 'series', cold_series_params)
            compare(expected_series, actual_series, f'{tenant} cold-only metadata series')
            assert actual_series, f'empty cold_only series for {tenant}'
            results.append({'tenant': tenant, 'path': 'series(cold_only)', 'count': len(actual_series), 'status': 'passed'})
        return results

    def _verify_three_region_span(self):
        s = self.schedule
        o = self.offsets
        records = []
        for tenant in self.tenants:
            next_elig_ms = self._wait_fresh_window(min_margin_ms=15000)
            cov_end = min(row['end_ms'] for row in snapshot(self.main_db)['coverage'])
            lo = o['expired_cold'][0]
            hi = cov_end + o['coverage_ahead_ms']
            for expr in ('temperature', 'requests_total', 'churn', 'cold_only', 'millisecond_boundary'):
                if next_elig_ms - int(time.time() * 1000) < 10000:
                    next_elig_ms = self._wait_fresh_window(min_margin_ms=15000)
                    cov_end = min(row['end_ms'] for row in snapshot(self.main_db)['coverage'])
                    hi = cov_end + o['coverage_ahead_ms']
                params = {'query': expr, 'start': lo / 1000, 'end': hi / 1000, 'step': '15s'}
                expected = api(self.ref.select, tenant, 'query_range', params)
                actual = api(self.tiered_select, tenant, 'query_range', params)
                compare(expected, actual, f'{tenant} three_region_span {expr}')
                if expr == 'temperature':
                    timestamps = [int(round(ts * 1000)) for series in actual['result'] for ts, _ in series['values']]
                    assert any(ts < s['expired_end_ms'] for ts in timestamps), 'missing expired-Cold points in 3-region span'
                    assert any(s['expired_end_ms'] <= ts < cov_end for ts in timestamps), 'missing overlap points in 3-region span'
                    assert any(ts >= cov_end for ts in timestamps), 'missing Hot-only points in 3-region span'
            records.append({'tenant': tenant, 'start_ms': lo, 'expired_end_ms': s['expired_end_ms'],
                            'coverage_end_ms': cov_end, 'end_ms': hi, 'expressions': 5})
        return records

    def _verify_post_expiry_queries_and_restart(self):
        s = self.schedule
        o = self.offsets
        self._wait_fresh_window()
        # Refresh self.cov_end right after waiting so assert_cold_excludes_young
        # always checks against the live committed boundary.
        self.cov_end = min(row['end_ms'] for row in snapshot(self.main_db)['coverage'])
        for tenant in self.tenants:
            params = {'query': 'cold_only', 'time': o['covered_cold_probe_ms'] / 1000}
            actual = api(self.cold_select, tenant, 'query', params)
            compare(api(self.ref.select, tenant, 'query', params), actual, f'post-expiry Cold-only {tenant}')
            assert actual['result'], f'empty Cold-only result for {tenant}'
        assert_cold_excludes_young(self.cold_select, self.tenants, self.cov_end, s['end_ms'])
        cold_only_metadata = self._verify_cold_only_metadata()
        self.report['checks'].append('post-expiry Cold-only queries and metadata serve the naturally expired interval without Hot indexdb and exclude unarchived Hot samples')

        period_records = {}
        count = 0
        offset_hits = 0
        cold_only_hits = 0
        hot_only_hits = 0
        for label in ('expired_cold', 'retention_boundary', 'coverage_boundary', 'hot_recent'):
            needs_fresh = label in ('coverage_boundary', 'hot_recent')
            period_records[label] = {}
            for tenant in self.tenants:
                next_elig_ms = None
                if needs_fresh:
                    next_elig_ms = self._wait_fresh_window()
                if label == 'coverage_boundary':
                    self.cov_end = min(row['end_ms'] for row in snapshot(self.main_db)['coverage'])
                    lo = self.cov_end - o['coverage_half_back_ms']
                    hi = self.cov_end + o['coverage_ahead_ms']
                    at_ts = self.cov_end
                else:
                    lo, hi, at_ts = o[label]
                tenant_windows = [{'start_ms': lo, 'end_ms': hi, 'at_ms': at_ts}]
                for expr_idx, expr in enumerate(expressions(at_ts)):
                    if needs_fresh and next_elig_ms - int(time.time() * 1000) < 10000:
                        next_elig_ms = self._wait_fresh_window()
                        if label == 'coverage_boundary':
                            self.cov_end = min(row['end_ms'] for row in snapshot(self.main_db)['coverage'])
                            lo = self.cov_end - o['coverage_half_back_ms']
                            hi = self.cov_end + o['coverage_ahead_ms']
                            at_ts = self.cov_end
                            expr = expressions(at_ts)[expr_idx]
                            tenant_windows.append({'start_ms': lo, 'end_ms': hi, 'at_ms': at_ts})
                    r_params = {'query': expr, 'start': lo / 1000, 'end': hi / 1000, 'step': '15s'}
                    expected, ref_ms = timed(lambda: api(self.ref.select, tenant, 'query_range', r_params))
                    actual, tier_ms = timed(lambda: api(self.tiered_select, tenant, 'query_range', r_params))
                    compare(expected, actual, f'{tenant} {label} range {expr}')
                    self.report['query_timings_ms'].setdefault(label + '_reference', []).append(ref_ms)
                    self.report['query_timings_ms'].setdefault(label + '_tiered', []).append(tier_ms)
                    count += 1
                    if label == 'hot_recent' and expr == 'temperature offset 2h' and actual['result']:
                        offset_hits += 1
                    if label == 'expired_cold' and expr == 'cold_only' and actual['result']:
                        cold_only_hits += 1
                    if label == 'hot_recent' and expr == 'hot_only' and actual['result']:
                        hot_only_hits += 1

                    i_params = {'query': expr, 'time': hi / 1000}
                    compare(api(self.ref.select, tenant, 'query', i_params),
                            api(self.tiered_select, tenant, 'query', i_params),
                            f'{tenant} {label} instant {expr}')
                    count += 1
                period_records[label][tenant] = tenant_windows if len(tenant_windows) > 1 else tenant_windows[0]
        assert count == 480, count
        assert offset_hits == len(self.tenants), 'offset 2h in hot_recent did not return naturally-expired Cold data'
        assert cold_only_hits == len(self.tenants), 'cold_only did not return data from expired Cold'
        assert hot_only_hits == len(self.tenants), 'hot_only did not return data from Hot'

        ms_boundary_checks = self._verify_millisecond_boundaries()
        three_region_checks = self._verify_three_region_span()
        self.report['differential_checks'] = {
            'total': count,
            'periods': period_records,
            'offset_2h_expired_cold_hits': offset_hits,
            'cold_only_hits': cold_only_hits,
            'hot_only_hits': hot_only_hits,
            'millisecond_boundary_checks': ms_boundary_checks,
            'three_region_span_checks': three_region_checks,
        }
        self.report['cold_only_metadata'] = cold_only_metadata
        self.report['metadata_measurements'] = []
        for tenant in self.tenants:
            self._wait_fresh_window(min_margin_ms=15000)
            check_metadata(self.ref.select, self.tiered_select, self.main_http, [tenant],
                           s['start_ms'], s['end_ms'], 'uncached', 0, self.report['metadata_measurements'])
        self.report['checks'].append(
            '480 exact instant/range comparisons, 12 millisecond-boundary probes, 10 three-region span queries, and tiered+Cold metadata checks match the 30d reference')

        # Capture cumulative metrics before stopping, then stop first so
        # pre_restart_snap and exports_before are strictly race-free.
        self.report['pre_restart_metrics'] = metrics(self.main_http)
        self.stop_service(self.main_proc)
        pre_restart_snap = snapshot(self.main_db)
        pre_restart_cov = {row['tenant']: row['end_ms'] for row in pre_restart_snap['coverage']}
        _, exports_before = self.main_source.snapshot_exports()
        self.main_proc = self.start_service('serve-retention-restarted', self.main_config_path,
                                            self.main_rpc, self.main_http)
        self._wait_fresh_window()
        post_restart_snap = snapshot(self.main_db)
        assert_stream_totals(post_restart_snap['coverage'], post_restart_snap['windows'], post_restart_snap['packs'])
        for row in post_restart_snap['coverage']:
            assert row['end_ms'] >= pre_restart_cov[row['tenant']]
        _, exports_after = self.main_source.snapshot_exports()
        new_exports = exports_after[len(exports_before):]
        reexported = []
        for exp in new_exports:
            committed = pre_restart_cov.get(exp['tenant'])
            assert committed is not None and exp['start_ms'] is not None, f'unparsed native export: {exp}'
            if exp['start_ms'] < committed:
                reexported.append(exp)
        assert not reexported, f're-exported already-committed windows after restart: {reexported}'

        reconnect_obs = {}
        for tenant in self.tenants:
            post_restart_params = {'query': 'cold_only', 'time': o['covered_cold_probe_ms'] / 1000}
            recovered, reconnect_s, retries = wait_query_reconnect(
                lambda t=tenant, p=post_restart_params: api(self.tiered_select, t, 'query', p))
            compare(api(self.ref.select, tenant, 'query', post_restart_params),
                    recovered, f'post-restart expired Cold query {tenant}')
            assert recovered['result'], f'empty post-restart expired Cold query for {tenant}'
            reconnect_obs[tenant] = {'seconds': reconnect_s, 'retries': retries}

        self.report['publication'] = {
            'schema_version': post_restart_snap['state']['schema_version'],
            'generation': post_restart_snap['state']['generation'],
            'windows': len(post_restart_snap['windows']),
            'packs': len(post_restart_snap['packs']),
            'coverage': post_restart_snap['coverage'],
            'object_bytes': {
                'pack': sum(len(self.object_get(p['data_key'])) for p in post_restart_snap['packs']),
                'index': sum(len(self.object_get(p['index_key'])) for p in post_restart_snap['packs']),
            },
            'exports_after_restart_of_completed_windows': len(reexported),
            'new_window_exports_after_restart': len(new_exports),
            'post_restart_reconnect': reconnect_obs,
        }
        self.report['final_metrics'] = metrics(self.main_http)
        self.report['checks'].append('restart after natural Hot expiry preserves catalog coverage and never re-exports completed windows')

    def _verify_exhausted_headroom_refusal(self):
        s = self.schedule
        o = self.offsets
        now_ms = int(time.time() * 1000)
        assert now_ms > s['exhausted_safety_deadline_ms'], (now_ms, s['exhausted_safety_deadline_ms'])
        assert now_ms > s['exhausted_vm_expiry_at_ms'], (now_ms, s['exhausted_vm_expiry_at_ms'])
        assert self.exhausted_source.failed.is_set(), 'exhausted archiver never attempted Window 1 during the outage before expiry'

        hot_w1 = raw_export(self.hot.select, self.exhausted_tenant, s['window1_start_ms'], s['expired_end_ms'] - 1)
        ref_w1 = raw_export(self.ref.select, self.exhausted_tenant, s['window1_start_ms'], s['expired_end_ms'] - 1)
        assert not hot_w1, f'exhausted Window 1 still present in Hot: {hot_w1[:400]}'
        assert ref_w1, 'exhausted Window 1 missing from reference VM'

        marker = 'archive start is expired or inside the Hot retention safety margin'
        log_path = self.work / 'serve-exhausted.log'
        marker_before = log_path.read_text().count(marker)
        failed_passes_before = metrics(self.exhausted_http).get('vmtier_archive_failed_passes_total', 0.0)
        requests_before, _ = self.exhausted_source.snapshot_exports()

        self.exhausted_source.set_unavailable(False)
        deadline = time.monotonic() + 10
        while True:
            self._assert_live_processes()
            failed_passes_now = metrics(self.exhausted_http).get('vmtier_archive_failed_passes_total', 0.0)
            marker_now = log_path.read_text().count(marker)
            if failed_passes_now > failed_passes_before and marker_now > marker_before:
                break
            assert time.monotonic() < deadline, 'serve-exhausted did not execute a refusal pass after source restore'
            time.sleep(0.1)
        requests_after, _ = self.exhausted_source.snapshot_exports()
        assert requests_after == requests_before, (
            f'exhausted archiver issued {requests_after - requests_before} source requests after headroom expired')

        after_snap = snapshot(self.exhausted_db)
        assert after_snap == self.initial_exhausted_snap, (after_snap, self.initial_exhausted_snap)
        ready_err = readiness_failure(self.exhausted_http)
        ex_metrics = metrics(self.exhausted_http)
        headroom_key = f'vmtier_retention_headroom_seconds{{tenant="{self.exhausted_tenant}"}}'
        assert ex_metrics[headroom_key] <= 0, ex_metrics[headroom_key]

        missing_cold_err = coverage_failure(lambda: api(
            self.exhausted_cold_select, self.exhausted_tenant, 'query',
            {'query': 'temperature', 'time': o['window1_probe_ms'] / 1000}))
        missing_tiered_err = coverage_failure(lambda: api(
            self.exhausted_tiered_select, self.exhausted_tenant, 'query',
            {'query': 'temperature', 'time': o['window1_probe_ms'] / 1000}))

        # Already-archived Window 0 still serves exact reference results even
        # after Hot naturally expired Window 0.
        w0_params = {'query': 'cold_only', 'time': o['window0_probe_ms'] / 1000}
        expected_w0 = api(self.ref.select, self.exhausted_tenant, 'query', w0_params)
        assert expected_w0['result'], 'reference Window 0 unexpectedly empty'
        compare(expected_w0, api(self.exhausted_cold_select, self.exhausted_tenant, 'query', w0_params),
                'exhausted catalog preserved Window 0 Cold-only')
        compare(expected_w0, api(self.exhausted_tiered_select, self.exhausted_tenant, 'query', w0_params),
                'exhausted catalog preserved Window 0 tiered')

        self.report['exhausted_headroom'] = {
            'tenant': self.exhausted_tenant,
            'archived_window0': [s['start_ms'], s['window1_start_ms']],
            'missed_window1': [s['window1_start_ms'], s['expired_end_ms']],
            'safety_deadline_ms': s['exhausted_safety_deadline_ms'],
            'vm_expiry_at_ms': s['exhausted_vm_expiry_at_ms'],
            'observed_at_ms': int(time.time() * 1000),
            'retention_headroom_seconds': ex_metrics[headroom_key],
            'hot_window1_raw_export_bytes': len(hot_w1),
            'reference_window1_raw_export_bytes': len(ref_w1),
            'failed_passes_after_restore': failed_passes_now - failed_passes_before,
            'refusal_log_lines_after_restore': marker_now - marker_before,
            'source_requests_after_restore': requests_after - requests_before,
            'generation_before': self.initial_exhausted_snap['state']['generation'],
            'generation_after': after_snap['state']['generation'],
            'coverage_unchanged': True,
            'refusal_marker': marker,
            'readiness_error': ready_err,
            'missing_window1_cold_error': missing_cold_err,
            'missing_window1_tiered_error': missing_tiered_err,
            'preserved_window0_matches_reference': True,
        }
        self.report['checks'].append(
            f'exhausted-headroom outage across real VM {self.retention_flag} expiry refuses post-restore catch-up before source requests, never commits an empty window, fails uncovered queries, and preserves archived Window 0 reads')

    def _verify_shutdown_and_offline(self):
        self.report['retention']['hot_final_disk_parts'] = self._snapshot_disk_parts()
        self.stop_service(self.main_proc)
        self.stop_service(self.exhausted_proc)
        self.procs.command_stats(
            [self.binary, 'verify', '-config', self.main_config_path],
            self.work / 'verify-main.log', self.env)
        self.procs.command_stats(
            [self.binary, 'verify', '-config', self.exhausted_config_path],
            self.work / 'verify-exhausted.log', self.env)
        if self.s3_proxy:
            counters = self.s3_proxy.snapshot()
            assert counters['conditional_requests_rejected'] == 0
            assert counters['etag_headers_removed'] > 0 and counters['range_requests'] > 0
            assert counters['put_requests'] > 0 and counters['put_content_md5'] == counters['put_requests']
            assert counters['bad_content_md5'] == 0
            self.report['s3_compatibility_proxy'] = counters
            self.report['checks'].append(
                'S3 traffic passes conditional-request rejection and ETag removal; every PUT carries valid Content-MD5')
        summarize_timings(self.report['query_timings_ms'])
        self.report['checks'].append('clean shutdown and offline payload verification succeed for both catalogs')
        self.report['status'] = 'passed'

    def run(self):
        try:
            self._setup_environment_and_store()
            self._start_clusters_and_ingest()
            self._init_and_start_services()
            self._exercise_bounded_outage()
            self._wait_for_natural_expiry_and_verify_hot_empty()
            self._verify_post_expiry_queries_and_restart()
            self._verify_exhausted_headroom_refusal()
            self._verify_shutdown_and_offline()
        except Exception as error:
            self.report['status'], self.report['failure'] = 'failed', str(error)
            raise
        finally:
            self.procs.close()
            if self.main_source:
                self.main_source.close()
            if self.exhausted_source:
                self.exhausted_source.close()
            if self.s3_proxy:
                self.s3_proxy.close()
            self.report['total_elapsed_seconds'] = time.monotonic() - self.started_mono
            self.report['finished_at_utc'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            (self.work / 'results.json').write_text(json.dumps(self.report, indent=2, sort_keys=True) + '\n')
            summary = {k: v for k, v in self.report.items() if k not in ('final_metrics', 'pre_restart_metrics', 'provenance', 'runtime')}
            print(json.dumps(summary, indent=2))


def run(work, args):
    _RetentionE2ERunner(work, args).run()


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--backend', choices=['local', 's3'], default='local')
    parser.add_argument('--replicas', choices=[1, 2], type=int, default=1)
    parser.add_argument('--workdir', type=Path)
    parser.add_argument('--gomaxprocs', type=positive_int,
                        help='GOMAXPROCS for workload children (default: outer GOMAXPROCS, else 2)')
    parser.add_argument('--labels-api-duration', choices=['5s', '30s'], default='30s',
                        help='stock tiered vmselect labels API deadline')
    parser.add_argument('--pack-max-blocks', type=positive_int,
                        help='lower pack block limit to force multi-pack windows (for example 4)')
    parser.add_argument('--retention-hours', type=positive_int, default=24,
                        help='real stock vmstorage -retentionPeriod in hours (minimum 24)')
    parser.add_argument('--window-seconds', type=positive_int, default=60,
                        help='archive window width in seconds (minimum 45; total wait is ~3-4 windows)')
    parser.add_argument('--safety-seconds', type=positive_int, default=20,
                        help='Hot retention safety margin in seconds')
    parser.add_argument('--lateness-seconds', type=int, default=1800,
                        help='declared lateness bound L in seconds (>= 0)')
    parser.add_argument('--outage-seconds', type=positive_int, default=15,
                        help='bounded archive outage duration in seconds after Window 2 becomes eligible')
    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()
    if args.pack_max_blocks and args.pack_max_blocks > 100000:
        parser.error('--pack-max-blocks must be at most 100000')
    try:
        retention_schedule(
            int(time.time() * 1000),
            retention_ms=args.retention_hours * HOUR_MS,
            window_ms=args.window_seconds * 1000,
            safety_ms=args.safety_seconds * 1000,
            lateness_ms=args.lateness_seconds * 1000,
            outage_ms=args.outage_seconds * 1000,
        )
    except ValueError as err:
        parser.error(str(err))
    work = args.workdir or Path(tempfile.mkdtemp(prefix='vmtier-retention-e2e-'))
    if work.exists() and any(work.iterdir()):
        parser.error('--workdir must be new or empty; existing evidence is preserved')
    work.mkdir(parents=True, exist_ok=True)
    print(f'Artifacts: {work}', flush=True)
    run(work, args)


if __name__ == '__main__':
    main()
