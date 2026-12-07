#!/usr/bin/env python3
"""End-to-end qualification of the externally enforced bounded-lateness deployment.

Exercises the operator-owned deployment in examples/ingress/:
  - examples/ingress/lateness-gate (bounded-lateness Prometheus remote_write gate
    with separate private -metrics-listen)
  - hardened private stock vminsert and vmstorage (-enableIngestionAPI=false,
    -maxBackfillAge storage-layer defense-in-depth, -enableMultitenancyViaHeaders=false)
  - examples/ingress/haproxy.cfg (read-only HTTP query boundary blocking mutations)
  - hardened private combined Hot+Cold stock vmselect (-deleteAuthKey)
  - unmodified vmtier serve with a real H > L contract and real wall-clock aging

All data, processes, and fault injection stay on loopback inside --workdir.
"""
import argparse
import datetime
import hashlib
import http.server
import json
import math
import os
from pathlib import Path
import platform
import re
import shutil
import struct
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

from e2e_common import (
    HTTP,
    ROOT,
    STALE,
    Processes,
    api,
    assert_cold_excludes_young,
    assert_stream_totals,
    check_metadata,
    check_required_binaries,
    compare,
    field,
    free_port,
    metrics,
    positive_int,
    provenance,
    request,
    snappy_literal,
    summarize_timings,
    timed,
    varint,
)
from e2e_serve import snapshot, wait_query_reconnect, wait_ready

# Real-clock timing contract (generous admission windows prevent CI timing cliffs):
#   w = 15s, max_ingress_age = 30s, forward_timeout = 3s,
#   vmstorage -maxBackfillAge = 33s (max_ingress_age + forward_timeout),
#   hot_searchable + clock_skew margin = 9s => L = 42s, H = 48s (H > L).
DEFAULT_WINDOW_MS = 15_000
DEFAULT_MAX_INGRESS_AGE_MS = 30_000
DEFAULT_FORWARD_TIMEOUT_MS = 3_000
DEFAULT_MAX_BACKFILL_AGE_MS = 33_000
DEFAULT_LATENESS_MS = 42_000
DEFAULT_ARCHIVE_AGE_MS = 48_000
DEFAULT_SAFETY_MARGIN_MS = 10_000
DEFAULT_HOT_RETENTION_MS = 240 * 3600 * 1000
HAPROXY_TEMPLATE = ROOT / 'examples/ingress/haproxy.cfg'


def validate_lateness_budget(window_ms, max_ingress_age_ms, forward_timeout_ms,
                             max_backfill_age_ms, lateness_ms, archive_age_ms,
                             safety_margin_ms, hot_retention_ms):
    """Enforce the ADR 0010 timing inequality and storage-layer floor before start."""
    if window_ms <= 0 or max_ingress_age_ms <= 0 or forward_timeout_ms <= 0 or max_backfill_age_ms <= 0:
        raise ValueError('window, max_ingress_age, forward_timeout, and max_backfill_age must be positive')
    if forward_timeout_ms >= max_ingress_age_ms:
        raise ValueError('forward_timeout must be strictly less than max_ingress_age')
    if max_backfill_age_ms < max_ingress_age_ms + forward_timeout_ms:
        raise ValueError('max_backfill_age must cover max_ingress_age + forward_timeout')
    if max_backfill_age_ms >= lateness_ms:
        raise ValueError('L must leave positive margin above max_backfill_age for Hot flush and clock skew')
    if not (0 <= lateness_ms < archive_age_ms):
        raise ValueError('require H > L >= 0')
    if safety_margin_ms <= 0 or hot_retention_ms <= archive_age_ms + safety_margin_ms + window_ms:
        raise ValueError('require R > H + safety_margin + window')
    return {
        'window_ms': window_ms,
        'max_ingress_age_ms': max_ingress_age_ms,
        'forward_timeout_ms': forward_timeout_ms,
        'vmstorage_max_backfill_age_ms': max_backfill_age_ms,
        'flush_and_skew_margin_ms': lateness_ms - max_backfill_age_ms,
        'lateness_ms': lateness_ms,
        'archive_age_ms': archive_age_ms,
        'age_minus_lateness_ms': archive_age_ms - lateness_ms,
        'safety_margin_ms': safety_margin_ms,
        'hot_retention_ms': hot_retention_ms,
    }


def render_haproxy_config(template_text, listen_port, backend_port, tenants):
    """Render examples/ingress/haproxy.cfg with loopback test ports, tenants, and FD-safe maxconn."""
    tenant_pattern = '|'.join(re.escape(t) for t in tenants)
    rendered = re.sub(r'(?m)^(\s*maxconn\s+)\d+\b', r'\g<1>256', template_text)
    rendered = re.sub(r'(?m)^(\s*bind\s+):8482\b', rf'\g<1>127.0.0.1:{listen_port}', rendered)
    rendered = re.sub(r'\(1:2\|7:9\)', f'({tenant_pattern})', rendered)
    rendered = re.sub(
        r'(?m)^(\s*server\s+vmselect_hot_cold\s+)127\.0\.0\.1:8483\b',
        rf'\g<1>127.0.0.1:{backend_port}',
        rendered,
    )
    if f'127.0.0.1:{listen_port}' not in rendered or f'127.0.0.1:{backend_port}' not in rendered:
        raise ValueError('failed to render haproxy template ports')
    return rendered


def zstd_raw_frame(raw):
    """Encode raw bytes as a valid RFC 8878 Zstandard single-segment frame of raw blocks."""
    # Magic + FHD=0xA0 (Single_Segment_Flag=1, FCS_Field_Size=2 => 4-byte content size).
    out = bytearray(b'\x28\xb5\x2f\xfd\xa0')
    out.extend(len(raw).to_bytes(4, 'little'))
    block_limit = 128 * 1024
    if not raw:
        out.extend((1).to_bytes(3, 'little'))  # last=1, type=0 (raw), size=0
        return bytes(out)
    for i in range(0, len(raw), block_limit):
        chunk = raw[i:i + block_limit]
        last = 1 if i + block_limit >= len(raw) else 0
        header = (len(chunk) << 3) | last
        out.extend(header.to_bytes(3, 'little'))
        out.extend(chunk)
    return bytes(out)


def encode_prom_write_request(series):
    ts_messages = []
    count = 0
    for labels, samples in series:
        if not samples:
            continue
        msg = b''.join(field(1, field(1, k.encode()) + field(2, v.encode()))
                       for k, v in sorted(labels.items()))
        msg += b''.join(field(2, b'\x09' + struct.pack('<d', v) + b'\x10' + varint(t))
                        for t, v in samples)
        ts_messages.append(field(1, msg))
        count += len(samples)
    return b''.join(ts_messages), count


def remote_write_url(url, series, encoding='snappy', extra_headers=None):
    raw, count = encode_prom_write_request(series)
    payload = snappy_literal(raw) if encoding == 'snappy' else zstd_raw_frame(raw)
    headers = {
        'Content-Type': 'application/x-protobuf',
        'Content-Encoding': encoding,
    }
    if encoding == 'snappy':
        headers['X-Prometheus-Remote-Write-Version'] = '0.1.0'
    else:
        headers['X-VictoriaMetrics-Remote-Write-Version'] = '1'
    if extra_headers:
        headers.update(extra_headers)
    req = urllib.request.Request(url, data=payload, headers=headers, method='POST')
    try:
        with HTTP.open(req, timeout=15) as resp:
            resp.read()
            return resp.status, count, payload
    except urllib.error.HTTPError as err:
        body = err.read().decode(errors='replace')
        raise AssertionError(f'POST {url} failed with HTTP {err.code}: {body[:400]}') from err


def expect_http_status(url, expected_status, method='POST', data=b'', headers=None, context=''):
    req = urllib.request.Request(url, data=data if method != 'GET' else None,
                                 headers=headers or {}, method=method)
    try:
        with HTTP.open(req, timeout=15) as resp:
            body = resp.read().decode(errors='replace')
            raise AssertionError(f'{context}: expected HTTP {expected_status}, got {resp.status}: {body[:300]}')
    except urllib.error.HTTPError as err:
        body = err.read().decode(errors='replace')
        allowed = expected_status if isinstance(expected_status, (tuple, set)) else (expected_status,)
        if err.code not in allowed:
            raise AssertionError(f'{context}: expected HTTP {expected_status}, got {err.code}: {body[:300]}') from err
        return {'status': err.code, 'body': body.strip()[:300]}


def short_fixture(start, boundary, end, tenant_index, step_ms=1000):
    """Dense multi-tenant fixture spanning [start, end] with special values and boundary ms."""
    times = list(range(start, end + 1, step_ms))
    scale = tenant_index + 1
    series = []
    for instance in ('a', 'b'):
        offset = (instance == 'b') * 17
        labels = {'job': 'demo', 'instance': instance,
                  'zone': 'east' if instance == 'a' else 'west',
                  'aaa': 'priority-order', 'z': 'tail'}
        series.append((dict(labels, __name__='requests_total'),
                       [(t, float((i if t < boundary + 5000 else i - 10) * scale + offset))
                        for i, t in enumerate(times)]))
        series.append((dict(labels, __name__='temperature'),
                       [(t, round(math.sin(i / 5.0) * 12.5 + scale * 20 + offset, 9))
                        for i, t in enumerate(times)]))
        series.append((dict(labels, __name__='factor'), [(t, float(scale)) for t in times]))
    series += [
        ({'__name__': 'irregular', 'job': 'demo'},
         [(t + (i % 2) * 200, float(i % 11)) for i, t in enumerate(times) if i % 5 != 2]),
        ({'__name__': 'cold_only', 'cold_label': 'archived', 'instance': 'a'},
         [(t, float(scale * 101)) for t in times if t < boundary]),
        ({'__name__': 'hot_only', 'hot_label': 'recent'},
         [(t, float(scale * 211)) for t in times if t >= boundary]),
        ({'__name__': 'churn', 'generation': 'old'},
         [(t, 10.0 * scale) for t in times if t < boundary]),
        ({'__name__': 'churn', 'generation': 'new'},
         [(t, 20.0 * scale) for t in times if t >= boundary]),
        ({'__name__': 'empty_label', 'maybe': ''}, [(t, float(scale)) for t in times]),
        ({'__name__': 'special'},
         [(t, math.inf if i % 9 == 0 else -math.inf if i % 9 == 1 else math.nan if i % 9 == 2 else 1.25 * scale)
          for i, t in enumerate(times)]),
        ({'__name__': 'stale_series'},
         [(t, STALE if i in (8, 25) else 3.0 * scale) for i, t in enumerate(times) if not 8 < i < 12]),
        ({'__name__': 'duplicates'},
         [(t, v) for t in times for v in (1.0 * scale, 1.0 * scale, 2.0 * scale)]),
        ({'__name__': 'millisecond_boundary'},
         [(boundary - 1, 11.0 * scale), (boundary, 12.0 * scale), (boundary + 1, 13.0 * scale)]),
    ]
    return series


def slice_series(series, lo, hi_exclusive):
    out = []
    for labels, samples in series:
        kept = [(t, v) for t, v in samples if lo <= t < hi_exclusive]
        if kept:
            out.append((labels, kept))
    return out


def short_expressions(boundary):
    return [
        'requests_total', 'temperature', 'cold_only', 'hot_only', 'irregular', 'special', 'stale_series',
        'duplicates', 'churn', 'millisecond_boundary', 'late_but_permitted', 'post_retry_fresh',
        'rate(requests_total[10s])', 'increase(requests_total[15s])',
        'avg_over_time(temperature[8s])', 'sum_over_time(irregular[10s])',
        'sum by (job) (rate(requests_total[10s]))',
        'temperature / on(instance,job,zone) factor',
        'temperature offset 15s',
        f'temperature @ {boundary / 1000}',
        '{__name__=~"temperature|cold_only",instance!="b"}',
        '{__name__="requests_total",zone=~"east|west"}',
        '{__name__="requests_total",zone!~"west"}',
        '{__name__="empty_label",maybe=""}',
        '{__name__="empty_label",absent=""}',
    ]


class InsertProxy:
    """Loopback observer and fault injector between lateness-gate and private vminsert."""

    def __init__(self, target_port):
        self.target_port = target_port
        self.paused = False
        self.lock = threading.Lock()
        self.hits = 0
        self.paused_hits = 0
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get('Content-Length', '0'))
                body = self.rfile.read(length) if length > 0 else b''
                with owner.lock:
                    owner.hits += 1
                    paused = owner.paused
                    if paused:
                        owner.paused_hits += 1
                if paused:
                    self.send_response(503)
                    self.end_headers()
                    self.wfile.write(b'vminsert temporarily unavailable')
                    return
                fwd_headers = {}
                for h in ('Content-Type', 'Content-Encoding',
                          'X-Prometheus-Remote-Write-Version', 'X-VictoriaMetrics-Remote-Write-Version'):
                    if self.headers.get(h):
                        fwd_headers[h] = self.headers.get(h)
                req = urllib.request.Request(
                    f'http://127.0.0.1:{owner.target_port}{self.path}',
                    data=body, headers=fwd_headers, method='POST',
                )
                try:
                    with HTTP.open(req, timeout=15) as resp:
                        resp_body = resp.read()
                        self.send_response(resp.status)
                        self.end_headers()
                        self.wfile.write(resp_body)
                except urllib.error.HTTPError as err:
                    resp_body = err.read()
                    self.send_response(err.code)
                    self.end_headers()
                    self.wfile.write(resp_body)

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f'http://127.0.0.1:{self.server.server_port}'

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


class HardenedCluster:
    """Stock VM cluster with private loopback binds and hardened ingress flags."""

    def __init__(self, processes, name, replicas, latency_offset=None):
        self.processes, self.name, self.replicas = processes, name, replicas
        self.latency_offset = latency_offset
        self.storage_http = [free_port() for _ in range(replicas)]
        self.storage_write = [free_port() for _ in range(replicas)]
        self.storage_read = [free_port() for _ in range(replicas)]
        self.insert, self.select = free_port(), free_port()
        self.procs = []

    def start(self, generation, max_backfill_age=None):
        for i in range(self.replicas):
            name = f'{self.name}-storage-{i}-{generation}'
            cmd = [
                ROOT / '.bin/vmstorage',
                f'-httpListenAddr=127.0.0.1:{self.storage_http[i]}',
                f'-vminsertAddr=127.0.0.1:{self.storage_write[i]}',
                f'-vmselectAddr=127.0.0.1:{self.storage_read[i]}',
                f'-storageDataPath={self.processes.work / name}',
                '-retentionPeriod=30d',
                '-dedup.minScrapeInterval=1ms',
                '-inmemoryDataFlushInterval=1s',
                '-enableIngestionAPI=false',
                '-memory.allowedBytes=128MiB',
            ]
            if max_backfill_age:
                cmd.append(f'-maxBackfillAge={max_backfill_age}')
            self.procs.append(self.processes.start(name, cmd, f'http://127.0.0.1:{self.storage_http[i]}/health'))
        self.procs.append(self.processes.start(f'{self.name}-insert-{generation}', [
            ROOT / '.bin/vminsert',
            f'-httpListenAddr=127.0.0.1:{self.insert}',
            '-storageNode=' + ','.join(f'127.0.0.1:{p}' for p in self.storage_write),
            f'-replicationFactor={self.replicas}',
            '-enableMultitenancyViaHeaders=false',
            '-memory.allowedBytes=128MiB',
        ], f'http://127.0.0.1:{self.insert}/health'))
        extra = []
        if self.latency_offset is not None:
            extra.append(f'-search.latencyOffset={self.latency_offset}')
        self.procs.append(start_hardened_select(
            self.processes, f'{self.name}-select-{generation}', self.select,
            self.storage_read, extra=extra,
        ))

    def flush(self):
        time.sleep(1.2)
        for port in self.storage_http:
            request(f'http://127.0.0.1:{port}/internal/force_flush')

    def stop(self):
        for p in reversed(self.procs):
            self.processes.stop(p)
        self.procs.clear()


def start_hardened_select(processes, name, port, nodes, delete_auth_key=None, extra=None):
    cmd = [
        ROOT / '.bin/vmselect',
        f'-httpListenAddr=127.0.0.1:{port}',
        '-storageNode=' + ','.join(f'127.0.0.1:{p}' for p in nodes),
        '-replicationFactor=1', '-globalReplicationFactor=1',
        '-search.skipSlowReplicas=false', '-search.denyPartialResponse=true',
        '-search.disableCache', '-dedup.minScrapeInterval=1ms',
        '-enableMultitenancyViaHeaders=false',
        '-memory.allowedBytes=128MiB',
        f'-cacheDataPath={processes.work / name}',
    ]
    if delete_auth_key:
        cmd.append(f'-deleteAuthKey={delete_auth_key}')
    if extra:
        cmd.extend(extra)
    return processes.start(name, cmd, f'http://127.0.0.1:{port}/health')


def find_haproxy():
    binary = os.environ.get('HAPROXY') or shutil.which('haproxy')
    if not binary:
        raise RuntimeError('Missing haproxy; install haproxy or set HAPROXY')
    return binary


def wait_until_ms(target_ms):
    while True:
        remaining = (target_ms - int(time.time() * 1000)) / 1000.0
        if remaining <= 0:
            return
        time.sleep(min(remaining, 0.2))


def wait_for_coverage(db_path, expected_gen, expected_end_ms, timeout_s=60):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if db_path.is_file():
            snap = snapshot(db_path)
            ends = [row['end_ms'] for row in snap['coverage']]
            if snap['state']['generation'] >= expected_gen and ends and all(e >= expected_end_ms for e in ends):
                return snap
        time.sleep(0.25)
    raise AssertionError(f'catalog did not reach generation {expected_gen} / coverage {expected_end_ms} within {timeout_s}s')


def raw_export(port, tenant, matcher, start_ms, end_ms):
    url = (f'http://127.0.0.1:{port}/select/{tenant}/prometheus/api/v1/export?' +
           urllib.parse.urlencode({'match[]': matcher, 'start': start_ms / 1000, 'end': end_ms / 1000}))
    return request(url).decode().strip()


class _IngressE2ERunner:
    def __init__(self, work, args):
        self.work = work.resolve()
        self.args = args
        self.procs = Processes(self.work, args.gomaxprocs)
        self.vmtier_bin = ROOT / '.bin/vmtier'
        self.gate_bin = ROOT / '.bin/lateness-gate'
        self.haproxy_bin = find_haproxy()
        self.tenants = ['1:2', '7:9']
        self.insert_proxy = None
        self.budget = validate_lateness_budget(
            DEFAULT_WINDOW_MS, DEFAULT_MAX_INGRESS_AGE_MS, DEFAULT_FORWARD_TIMEOUT_MS,
            DEFAULT_MAX_BACKFILL_AGE_MS, DEFAULT_LATENESS_MS, DEFAULT_ARCHIVE_AGE_MS,
            DEFAULT_SAFETY_MARGIN_MS, DEFAULT_HOT_RETENTION_MS,
        )
        self.report = {
            'status': 'running',
            'replicas': args.replicas,
            'architecture': 'Operator lateness-gate + hardened private VM (-maxBackfillAge) + HAProxy read-only query boundary + vmtier serve (SQLite)',
            'started_at_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
            'vm_revision': '02bcbd7e56a1d341b31dfb74d96d631e8df323f7',
            'dedup_interval': '1ms',
            'vm_result_cache': 'disabled',
            'vmstorage_inmemory_flush_interval': '1s (non-default; stock default is 5s)',
            'vmstorage_initial_max_backfill_age': f'{self.budget["vmstorage_max_backfill_age_ms"] // 1000}s',
            'query_frontend_latency_offset': '1s',
            'archiver_source_latency_offset': '30s (stock default)',
            'timing_budget': self.budget,
            'comparison': 'exact timestamps, labels and numeric strings; no tolerance',
            'checks': [],
            'query_timings_ms': {},
            'runtime': self.procs.runtime,
            'limitations': [
                'loopback single-host fixture; no real network firewall, TLS, or client authentication',
                'vmstorage runs with -inmemoryDataFlushInterval=1s (stock default is 5s) so short 15s windows flush promptly',
                'queued-retry expiry is simulated by a Python client replaying a held remote_write payload, not a live vmagent binary',
                'Hot absence after archival is proved by reconstructing Hot with recent samples (without -maxBackfillAge during replay), not natural 30-day retention expiry',
                'atomic batch rejection: one late sample rejects the entire WriteRequest batch with HTTP 409',
            ],
        }

    def _check_binaries_and_provenance(self):
        check_required_binaries()
        if not self.gate_bin.is_file():
            raise RuntimeError(
                'Missing .bin/lateness-gate; run: go build -mod=vendor -o .bin/lateness-gate ./examples/ingress/lateness-gate'
            )
        prov = provenance(harness_scripts=('e2e_ingress.py', 'e2e_common.py', 'e2e_serve.py'))
        prov['binary_sha256']['lateness-gate'] = hashlib.sha256(self.gate_bin.read_bytes()).hexdigest()
        prov['example_sha256'] = {
            rel: hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()
            for rel in (
                'examples/ingress/haproxy.cfg',
                'examples/ingress/config.json',
                'examples/ingress/lateness-gate/gate.go',
                'examples/ingress/lateness-gate/main.go',
            )
        }
        self.report['provenance'] = prov
        self.report['environment'] = {
            'os': platform.freedesktop_os_release().get('PRETTY_NAME', platform.system()),
            'machine': platform.machine(),
            'python': platform.python_version(),
            'linux_kernel': platform.release(),
            'logical_cpus_available': len(os.sched_getaffinity(0)),
            'haproxy': subprocess.check_output([self.haproxy_bin, '-v'], text=True).splitlines()[0],
            'measurement_scope': 'single host loopback; real wall clock; no real S3 service',
        }
        go = os.environ.get('GO_BIN') or shutil.which('go')
        if go:
            self.report['environment']['go'] = subprocess.check_output([go, 'version'], text=True).strip()

    def _start_clusters_and_gate(self):
        # Reference keeps full history without -maxBackfillAge and uses latencyOffset=1s for recent Hot queries.
        self.ref = HardenedCluster(self.procs, 'ref', self.args.replicas, latency_offset='1s')
        # Hot-only archiver source keeps stock default latencyOffset=30s; initial Hot enforces -maxBackfillAge.
        self.hot = HardenedCluster(self.procs, 'hot', self.args.replicas, latency_offset=None)
        self.ref.start('initial')
        self.hot.start('initial', max_backfill_age=f'{self.budget["vmstorage_max_backfill_age_ms"] // 1000}s')

        self.insert_proxy = InsertProxy(self.hot.insert)
        self.gate_port = free_port()
        self.gate_metrics_port = free_port()
        self.gate_url = f'http://127.0.0.1:{self.gate_port}'
        self.gate_proc = self.procs.start('lateness-gate', [
            self.gate_bin,
            f'-listen=127.0.0.1:{self.gate_port}',
            f'-metrics-listen=127.0.0.1:{self.gate_metrics_port}',
            f'-upstream={self.insert_proxy.url}',
            '-tenants=' + ','.join(self.tenants),
            f'-max-ingress-age={self.budget["max_ingress_age_ms"]}ms',
            f'-forward-timeout={self.budget["forward_timeout_ms"]}ms',
            '-max-future-skew=5m',
        ], f'http://127.0.0.1:{self.gate_metrics_port}/health')

    def _check_assertion_fail_closed(self):
        bad_cfg_path = self.work / 'unasserted.json'
        w = self.budget['window_ms']
        dummy_start = (int(time.time() * 1000) // w) * w
        bad_cfg = self._vmtier_config(dummy_start, lateness_enforced=False, catalog_dir='catalog-unasserted')
        bad_cfg_path.write_text(json.dumps(bad_cfg, indent=2) + '\n')
        self.procs.command_stats(
            [self.vmtier_bin, 'catalog-init', '-backend', 'sqlite', '-config', bad_cfg_path,
             '-path', bad_cfg['catalog']['path'], '-id', bad_cfg['catalog']['id']],
            self.work / 'unasserted-init.log',
            expect_success=False,
        )
        log_text = (self.work / 'unasserted-init.log').read_text()
        assert 'lateness_enforced' in log_text, log_text
        self.report['checks'].append('lateness_enforced_false_rejected_fail_closed')

    def _vmtier_config(self, coverage_start_ms, lateness_enforced=True, catalog_dir='catalog-sqlite'):
        return {
            'store': {'type': 'local', 'path': str(self.work / 'objects')},
            'catalog': {'type': 'sqlite', 'path': str(self.work / catalog_dir), 'id': 'ingress-e2e-001'},
            'tenants': self.tenants,
            'sources': [{'id': 'hot', 'url': f'http://127.0.0.1:{self.hot.select}'}],
            'archive_age': f'{self.budget["archive_age_ms"]}ms',
            'hot_retention': f'{self.budget["hot_retention_ms"]}ms',
            'lateness': f'{self.budget["lateness_ms"]}ms',
            'safety_margin': f'{self.budget["safety_margin_ms"]}ms',
            'window': f'{self.budget["window_ms"]}ms',
            'lateness_enforced': lateness_enforced,
            'coverage_start_ms': coverage_start_ms,
            'cache_bytes': 33554432,
            'max_query_bytes': 134217728,
            'service': {'archive_interval': '1s', 'archive_timeout': '30s'},
        }

    def _start_serve(self, label):
        return self.procs.start(
            label,
            [self.vmtier_bin, 'serve', '-config', self.cfg_path,
             '-listen', f'127.0.0.1:{self.rpc_port}', '-http', f'127.0.0.1:{self.http_port}'],
            f'http://127.0.0.1:{self.http_port}/health',
        )

    def _init_and_start_service_and_query_boundary(self, coverage_start_ms):
        self.cfg_path = self.work / 'serve.json'
        cfg = self._vmtier_config(coverage_start_ms, lateness_enforced=True)
        self.cfg_path.write_text(json.dumps(cfg, indent=2) + '\n')
        self.db_path = Path(cfg['catalog']['path']) / 'catalog.db'
        self.procs.command_stats(
            [self.vmtier_bin, 'catalog-init', '-backend', 'sqlite', '-config', self.cfg_path,
             '-path', cfg['catalog']['path'], '-id', cfg['catalog']['id']],
            self.work / 'catalog-init.log',
        )
        self.rpc_port, self.http_port = free_port(), free_port()
        self.serve_proc = self._start_serve('vmtier-serve-initial')

        self.cold_select_port = free_port()
        start_hardened_select(self.procs, 'cold-select', self.cold_select_port,
                              [self.rpc_port], extra=['-search.latencyOffset=1s'])

        # Public test-only auth key; production deployments must use a generated secret.
        self.delete_auth_key = 'vmtier-test-delete-auth-key'
        self.tiered_select_port = free_port()
        start_hardened_select(
            self.procs, 'tiered-select', self.tiered_select_port,
            self.hot.storage_read + [self.rpc_port],
            delete_auth_key=self.delete_auth_key,
            extra=['-search.latencyOffset=1s', '-search.maxLabelsAPIDuration=30s'],
        )

        self.query_proxy_port = free_port()
        haproxy_cfg = self.work / 'haproxy.cfg'
        haproxy_cfg.write_text(render_haproxy_config(
            HAPROXY_TEMPLATE.read_text(), self.query_proxy_port, self.tiered_select_port, self.tenants,
        ))
        self.procs.command_stats([self.haproxy_bin, '-c', '-f', haproxy_cfg], self.work / 'haproxy-check.log')
        self.procs.start('haproxy-query', [self.haproxy_bin, '-db', '-f', haproxy_cfg],
                         f'http://127.0.0.1:{self.query_proxy_port}/health')

    def _admit_through_gate(self, tenant, series, encoding='snappy'):
        status, count, _ = remote_write_url(
            f'{self.gate_url}/insert/{tenant}/prometheus/api/v1/write', series, encoding=encoding,
        )
        assert status == 204, f'unexpected gate status {status}'
        ref_status, ref_count, _ = remote_write_url(
            f'http://127.0.0.1:{self.ref.insert}/insert/{tenant}/prometheus/api/v1/write', series, encoding='snappy',
        )
        assert ref_status == 204 and ref_count == count
        return count

    def _sum_storage_too_small_rows(self):
        total = 0.0
        for port in self.hot.storage_http:
            m = metrics(port)
            total += m.get('vm_rows_ignored_total{reason="small_timestamp"}', 0.0)
        return total

    def _exercise_rejections_and_bypasses(self):
        hits_before = self.insert_proxy.hits
        now_ms = int(time.time() * 1000)
        cutoff = now_ms - self.budget['max_ingress_age_ms']
        write_url = f'{self.gate_url}/insert/1:2/prometheus/api/v1/write'

        def send_rejected(series, expected_status=409, url=write_url, encoding='snappy', headers=None, context=''):
            raw, _ = encode_prom_write_request(series)
            payload = snappy_literal(raw) if encoding == 'snappy' else zstd_raw_frame(raw)
            hdrs = {'Content-Type': 'application/x-protobuf', 'Content-Encoding': encoding}
            if headers:
                hdrs.update(headers)
            return expect_http_status(url, expected_status, method='POST', data=payload, headers=hdrs, context=context)

        observations = {}
        observations['late_beyond_cutoff'] = send_rejected(
            [({'__name__': 'bypass_late_sample', 'job': 'demo'}, [(cutoff - 2000, 1.0)])],
            409, context='late_beyond_cutoff',
        )
        observations['late_tight_boundary'] = send_rejected(
            [({'__name__': 'bypass_late_boundary', 'job': 'demo'}, [(cutoff - 250, 1.0)])],
            409, context='late_tight_boundary',
        )
        observations['mixed_batch_atomic'] = send_rejected(
            [({'__name__': 'bypass_mixed_fresh', 'job': 'demo'}, [(now_ms - 500, 1.0)]),
             ({'__name__': 'bypass_mixed_late', 'job': 'demo'}, [(cutoff - 2000, 2.0)])],
            409, context='mixed_batch_atomic',
        )
        observations['zero_timestamp'] = send_rejected(
            [({'__name__': 'bypass_zero_ts', 'job': 'demo'}, [(0, 1.0)])],
            409, context='zero_timestamp',
        )
        observations['future_skew'] = send_rejected(
            [({'__name__': 'bypass_future_ts', 'job': 'demo'}, [(now_ms + 600_000, 1.0)])],
            409, context='future_skew',
        )

        # Verify /metrics and /health are NOT exposed on the public ingestion listener when -metrics-listen is set.
        observations['metrics_hidden_on_write_listener'] = expect_http_status(
            f'{self.gate_url}/metrics', 405, method='GET', context='metrics_hidden_on_write_listener',
        )
        observations['health_hidden_on_write_listener'] = expect_http_status(
            f'{self.gate_url}/health', 405, method='GET', context='health_hidden_on_write_listener',
        )

        # Imports, backfill, alternative protocols, multitenancy smuggling, traversal, and wrong encodings.
        fresh_series = [({'__name__': 'bypass_path_sentinel', 'job': 'demo'}, [(now_ms - 500, 99.0)])]
        fresh_snappy = snappy_literal(encode_prom_write_request(fresh_series)[0])
        for label, path, status, headers, body in [
            ('import_jsonl', '/insert/1:2/prometheus/api/v1/import', 403, {'Content-Type': 'application/json'},
             json.dumps({'metric': {'__name__': 'bypass_import_jsonl'}, 'values': [1], 'timestamps': [cutoff - 5000]}).encode()),
            ('import_prometheus', '/insert/1:2/prometheus/api/v1/import/prometheus', 403, {'Content-Type': 'text/plain'},
             f'bypass_import_prom 1 {cutoff - 5000}\n'.encode()),
            ('import_csv', '/insert/1:2/prometheus/api/v1/import/csv', 403, {'Content-Type': 'text/plain'},
             f'bypass_import_csv,{cutoff - 5000},1\n'.encode()),
            ('import_native', '/insert/1:2/prometheus/api/v1/import/native', 403, {'Content-Type': 'application/octet-stream'}, b'native'),
            ('influx_write', '/insert/1:2/influx/write', 403, {'Content-Type': 'text/plain'},
             f'bypass_influx value=1 {(cutoff - 5000) * 1_000_000}\n'.encode()),
            ('otlp_write', '/insert/1:2/opentelemetry/v1/metrics', 403, {'Content-Type': 'application/x-protobuf'}, b'otlp'),
            ('multitenant_path', '/insert/multitenant/prometheus/api/v1/write', 403,
             {'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy'}, fresh_snappy),
            ('unconfigured_tenant', '/insert/999:999/prometheus/api/v1/write', 403,
             {'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy'}, fresh_snappy),
            ('path_traversal', '/insert/1:2/prometheus/api/v1/write/../import', 403,
             {'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy'}, b'x'),
            ('query_param', '/insert/1:2/prometheus/api/v1/write?extra_label=env=prod', 400,
             {'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy'}, fresh_snappy),
            ('header_smuggling', '/insert/1:2/prometheus/api/v1/write', 400,
             {'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy', 'AccountID': '7', 'ProjectID': '9'}, fresh_snappy),
            ('unsupported_gzip', '/insert/1:2/prometheus/api/v1/write', 415,
             {'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'gzip'}, b'not-gzip'),
            ('zstd_as_snappy', '/insert/1:2/prometheus/api/v1/write', 400,
             {'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy'},
             zstd_raw_frame(encode_prom_write_request(fresh_series)[0])),
        ]:
            observations[label] = expect_http_status(
                self.gate_url + path, status, method='POST', data=body, headers=headers, context=label,
            )

        assert self.insert_proxy.hits == hits_before, (
            f'rejected request reached private vminsert: {hits_before} -> {self.insert_proxy.hits}'
        )

        # Direct vmstorage ingestion API must be disabled (-enableIngestionAPI=false) on its real /insert/* paths.
        for label, path in [
            ('vmstorage_direct_insert_write_disabled', '/insert/1:2/prometheus/api/v1/write'),
            ('vmstorage_direct_insert_prom_disabled', '/insert/1:2/prometheus'),
        ]:
            observations[label] = expect_http_status(
                f'http://127.0.0.1:{self.hot.storage_http[0]}{path}', (400, 404, 405),
                method='POST', data=fresh_snappy,
                headers={'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy'},
                context=label,
            )

        # Private vminsert rejects header-only multitenancy (-enableMultitenancyViaHeaders=false).
        observations['vminsert_header_multitenancy_disabled'] = expect_http_status(
            f'http://127.0.0.1:{self.hot.insert}/insert/prometheus/api/v1/write', (400, 404),
            method='POST', data=fresh_snappy,
            headers={'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy', 'AccountID': '1', 'ProjectID': '2'},
            context='vminsert_header_multitenancy_disabled',
        )

        # Storage-layer defense-in-depth: simulate a stale vminsert buffered flush past -maxBackfillAge=33s.
        ignored_before = self._sum_storage_too_small_rows()
        stale_ts = int(time.time() * 1000) - self.budget['vmstorage_max_backfill_age_ms'] - 5000
        remote_write_url(
            f'http://127.0.0.1:{self.hot.insert}/insert/1:2/prometheus/api/v1/write',
            [({'__name__': 'bypass_max_backfill_age', 'job': 'demo'}, [(stale_ts, 42.0)])],
        )
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if self._sum_storage_too_small_rows() >= ignored_before + self.args.replicas:
                break
            time.sleep(0.2)
        ignored_after = self._sum_storage_too_small_rows()
        assert ignored_after >= ignored_before + self.args.replicas, (
            f'vmstorage -maxBackfillAge did not drop stale direct write: {ignored_before} -> {ignored_after}'
        )
        observations['vmstorage_max_backfill_age_dropped'] = {
            'stale_timestamp_ms': stale_ts,
            'too_small_rows_before': ignored_before,
            'too_small_rows_after': ignored_after,
        }

        self.report['rejection_checks'] = observations
        self.report['checks'].append('late_boundary_bypass_paths_and_vmstorage_max_backfill_age_verified')

    def _exercise_queued_retry(self, start_ms):
        """Simulate an upstream sender queueing a batch across max_ingress_age during a Hot outage."""
        now_ms = int(time.time() * 1000)
        # Pick a sample currently 24s old (< 30s max_ingress_age) so ~7s of queueing expires it past 30s.
        queued_ts = now_ms - (self.budget['max_ingress_age_ms'] - 6000)
        queued_series = [({'__name__': 'bypass_queued_retry_expired', 'job': 'demo'}, [(queued_ts, 77.0)])]
        raw, _ = encode_prom_write_request(queued_series)
        payload = snappy_literal(raw)
        hdrs = {
            'Content-Type': 'application/x-protobuf',
            'Content-Encoding': 'snappy',
            'X-Prometheus-Remote-Write-Version': '0.1.0',
        }
        write_url = f'{self.gate_url}/insert/1:2/prometheus/api/v1/write'

        with self.insert_proxy.lock:
            self.insert_proxy.paused = True
        first = expect_http_status(write_url, 503, method='POST', data=payload, headers=hdrs, context='queued_retry_initial_503')

        # Hold the queued block until its timestamp strictly exceeds max_ingress_age.
        wait_until_ms(queued_ts + self.budget['max_ingress_age_ms'] + 1000)
        with self.insert_proxy.lock:
            self.insert_proxy.paused = False
            hits_after_resume = self.insert_proxy.hits

        replay = expect_http_status(write_url, 409, method='POST', data=payload, headers=hdrs, context='queued_retry_expired_409')
        assert self.insert_proxy.hits == hits_after_resume, 'expired queued retry reached vminsert'

        # Immediately verify that fresh samples resume succeeding through the gate.
        fresh_ts = max(start_ms, int(time.time() * 1000) - 500)
        for i, tenant in enumerate(self.tenants):
            self._admit_through_gate(
                tenant,
                [({'__name__': 'post_retry_fresh', 'job': 'demo'}, [(fresh_ts, float(300 + i))])],
                encoding='snappy' if i == 0 else 'zstd',
            )
        self.report['queued_retry'] = {
            'sample_timestamp_ms': queued_ts,
            'initial_outage_response': first,
            'expired_replay_response': replay,
            'post_retry_fresh_timestamp_ms': fresh_ts,
        }
        self.report['checks'].append('queued_retry_rejected_409_after_expiry_without_reaching_vminsert')
        return fresh_ts

    def _exercise_mutation_blocks(self):
        mutations = {}
        for label, method, path in [
            ('haproxy_post_delete_series', 'POST', '/delete/1:2/prometheus/api/v1/admin/tsdb/delete_series?match[]=cold_only'),
            ('haproxy_post_delete_hot_only', 'POST', '/delete/1:2/prometheus/api/v1/admin/tsdb/delete_series?match[]=hot_only'),
            ('haproxy_post_graphite_del', 'POST', '/select/1:2/graphite/tags/delSeries?path=cold_only'),
            ('haproxy_post_admin_reset', 'POST', '/admin/api/v1/admin/status/metric_names_stats/reset'),
            ('haproxy_post_internal_reset', 'POST', '/internal/resetRollupResultCache'),
            ('haproxy_post_unconfigured_tenant', 'POST', '/select/999:999/prometheus/api/v1/query?query=up'),
            ('haproxy_post_traversal', 'POST', '/select/1:2/prometheus/api/v1/query/../../../../delete/1:2/prometheus/api/v1/admin/tsdb/delete_series'),
            ('haproxy_get_admin_tenants', 'GET', '/admin/tenants'),
            ('haproxy_get_metrics', 'GET', '/metrics'),
            ('haproxy_get_flags', 'GET', '/flags'),
            ('haproxy_get_unconfigured_tenant', 'GET', '/select/999:999/prometheus/api/v1/query?query=up'),
            ('haproxy_get_encoded_slash', 'GET', '/select/1:2/prometheus/api/v1%2Fquery?query=up'),
            ('haproxy_get_double_slash', 'GET', '/select//1:2/prometheus/api/v1/query?query=up'),
        ]:
            mutations[label] = expect_http_status(
                f'http://127.0.0.1:{self.query_proxy_port}{path}', 403, method=method, data=b'', context=label,
            )
        # Defense in depth: direct deletes against vmselect without -deleteAuthKey return 401.
        for label, path in [
            ('vmselect_direct_delete_series_401', '/delete/1:2/prometheus/api/v1/admin/tsdb/delete_series?match[]=hot_only'),
            ('vmselect_direct_graphite_del_401', '/select/1:2/graphite/tags/delSeries?path=hot_only'),
        ]:
            mutations[label] = expect_http_status(
                f'http://127.0.0.1:{self.tiered_select_port}{path}', 401, method='POST', data=b'', context=label,
            )
        self.report['mutation_blocks'] = mutations
        self.report['checks'].append('mutation_and_admin_apis_blocked_get_and_post_at_haproxy_and_vmselect')

    def _compare_exact_queries(self, start_ms, boundary_ms, end_ms):
        periods = [
            ('cold', start_ms + 8_000, start_ms + 2_000, boundary_ms - 1_000),
            ('boundary', boundary_ms, boundary_ms - 6_000, boundary_ms + 6_000),
            ('hot', end_ms, boundary_ms + 1_000, end_ms),
        ]
        exprs = short_expressions(boundary_ms)
        # Allow combined vmselect up to 5s to clear its cached connection refusal after serve restart.
        _, reconnect_s, reconnect_retries = wait_query_reconnect(
            lambda: api(self.query_proxy_port, self.tenants[0], 'query',
                        {'query': 'cold_only', 'time': (start_ms + 8_000) / 1000})
        )
        self.report['frontend_reconnect_after_restart'] = {
            'elapsed_seconds': reconnect_s, 'retries': reconnect_retries,
        }

        comparisons = 0
        for label, instant_t, range_start, range_end in periods:
            self.report['query_timings_ms'][label] = []
            for tenant in self.tenants:
                for expr in exprs:
                    for path, params in [
                        ('query', {'query': expr, 'time': instant_t / 1000}),
                        ('query_range', {'query': expr, 'start': range_start / 1000, 'end': range_end / 1000, 'step': '2s'}),
                    ]:
                        expected = api(self.ref.select, tenant, path, params)
                        actual, elapsed_ms = timed(lambda: api(self.query_proxy_port, tenant, path, params))
                        compare(expected, actual, f'{tenant} {label} {path} {expr}')
                        comparisons += 1
                        if path == 'query_range':
                            self.report['query_timings_ms'][label].append(elapsed_ms)
        summarize_timings(self.report['query_timings_ms'])
        self.report['exact_query_comparisons'] = comparisons
        self.report['checks'].append(f'{comparisons}_exact_query_comparisons_through_haproxy_matched')

        # Confirm zero rejected sentinel series (including -maxBackfillAge drop) exist in Hot or Cold.
        for tenant in self.tenants:
            leaked = raw_export(self.query_proxy_port, tenant, '{__name__=~"bypass_.*"}', start_ms - 120_000, end_ms + 60_000)
            assert not leaked, f'rejected sentinel leaked into {tenant}: {leaked[:400]}'
            # Confirm the near-boundary late-but-permitted Window 0 write survived into Cold!
            ref_late = raw_export(self.ref.select, tenant, 'late_but_permitted', start_ms, boundary_ms - 1)
            cold_late = raw_export(self.cold_select_port, tenant, 'late_but_permitted', start_ms, boundary_ms - 1)
            assert ref_late and ref_late == cold_late, f'{tenant} late_but_permitted mismatch: ref={ref_late} cold={cold_late}'
        self.report['checks'].append('zero_bypass_sentinels_and_near_edge_late_permitted_write_archived_in_cold')

        metadata_measurements = []
        check_metadata(self.ref.select, self.query_proxy_port, self.http_port,
                       self.tenants, start_ms, end_ms, 'through_haproxy', 33554432, metadata_measurements)
        self.report['metadata_measurements'] = metadata_measurements
        self.report['checks'].append('exact_metadata_comparisons_through_haproxy_matched')

    def run(self):
        try:
            self._check_binaries_and_provenance()
            self._start_clusters_and_gate()
            self._check_assertion_fail_closed()

            w = self.budget['window_ms']
            # Align to a fresh window boundary B so Window 0 = [B - w, B) has ~15s headroom inside max_ingress_age=30s.
            now_ms = int(time.time() * 1000)
            next_b = ((now_ms // w) + 1) * w
            wait_until_ms(next_b + 100)
            b = next_b
            start_ms = b - w
            boundary_ms = b + w
            end_ms = b + 2 * w
            self.report['windows'] = {
                'start_ms': start_ms, 'window0_end_ms': b,
                'boundary_ms': boundary_ms, 'end_ms': end_ms,
                'window0_eligible_at_ms': b + self.budget['archive_age_ms'],
                'window1_eligible_at_ms': boundary_ms + self.budget['archive_age_ms'],
                'window2_eligible_at_ms': end_ms + self.budget['archive_age_ms'],
            }

            full_fixtures = [short_fixture(start_ms, boundary_ms, end_ms, i) for i in range(len(self.tenants))]

            # 1. Admit Window 0 IMMEDIATELY after B (before starting serve/haproxy) so CI slowness cannot miss cutoff.
            w0_samples = 0
            for i, tenant in enumerate(self.tenants):
                w0_samples += self._admit_through_gate(
                    tenant, slice_series(full_fixtures[i], start_ms, b),
                    encoding='snappy' if i == 0 else 'zstd',
                )
            self.report['checks'].append(f'window0_admitted_snappy_and_zstd_{w0_samples}_samples')

            # 2. Initialize catalog and start vmtier serve + hardened query boundary.
            self._init_and_start_service_and_query_boundary(start_ms)

            # 3. Exercise late/boundary/mixed rejections, bypass paths, vmstorage -enableIngestionAPI=false, and -maxBackfillAge.
            self._exercise_rejections_and_bypasses()

            # 4. Exercise queued retry expiry across max_ingress_age during an upstream 503 outage.
            post_retry_fresh_ts = self._exercise_queued_retry(start_ms)

            # 5. Wait for Window 1 [b, boundary) to close, then admit Window 1 through lateness-gate (~15s headroom).
            wait_until_ms(boundary_ms + 100)
            w1_samples = 0
            for i, tenant in enumerate(self.tenants):
                w1_samples += self._admit_through_gate(
                    tenant, slice_series(full_fixtures[i], b, boundary_ms),
                    encoding='snappy' if i == 0 else 'zstd',
                )
            self.report['checks'].append(f'window1_admitted_{w1_samples}_samples')

            # 6. Admit a near-edge late-but-permitted write targeting Window 0 (age ~27s vs max_ingress_age=30s).
            late_ok_ts = start_ms + 5_000  # B - 10s
            wait_until_ms(late_ok_ts + self.budget['max_ingress_age_ms'] - 3_000)
            for i, tenant in enumerate(self.tenants):
                self._admit_through_gate(
                    tenant,
                    [({'__name__': 'late_but_permitted', 'job': 'demo'}, [(late_ok_ts, float(500 + i))])],
                    encoding='zstd' if i == 0 else 'snappy',
                )
            admitted_late_ms = int(time.time() * 1000)
            self.report['late_permitted_write'] = {
                'timestamp_ms': late_ok_ts,
                'admitted_at_ms': admitted_late_ms,
                'age_at_admission_ms': admitted_late_ms - late_ok_ts,
                'margin_to_max_ingress_age_ms': self.budget['max_ingress_age_ms'] - (admitted_late_ms - late_ok_ts),
                'window_end_ms': b,
            }
            self.report['checks'].append('near_edge_late_but_permitted_window0_write_admitted')

            # 7. Wait for Window 2 [boundary, end] to close (B + 30.1s), well BEFORE Window 0 eligibility (B + 48s).
            wait_until_ms(end_ms + 100)
            w2_samples = 0
            for i, tenant in enumerate(self.tenants):
                w2_samples += self._admit_through_gate(
                    tenant, slice_series(full_fixtures[i], boundary_ms, end_ms + 1),
                    encoding='snappy' if i == 0 else 'zstd',
                )
            self.report['checks'].append(f'window2_admitted_{w2_samples}_samples')

            # 8. Wait for Window 0 natural Hot flush + automatic archival (NO force_flush!).
            snap0 = wait_for_coverage(self.db_path, expected_gen=2, expected_end_ms=b, timeout_s=60)
            assert_stream_totals(snap0['coverage'], snap0['windows'], snap0['packs'])
            self.report['checks'].append('window0_naturally_searchable_and_archived_without_force_flush')

            # Reject late write targeting already-published Window 0.
            hits_before_pub_late = self.insert_proxy.hits
            pub_raw, _ = encode_prom_write_request([({'__name__': 'bypass_published_window', 'job': 'demo'}, [(start_ms + 5000, 1.0)])])
            pub_late = expect_http_status(
                f'{self.gate_url}/insert/1:2/prometheus/api/v1/write', 409, method='POST',
                data=snappy_literal(pub_raw),
                headers={'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy'},
                context='late_write_into_published_window',
            )
            assert self.insert_proxy.hits == hits_before_pub_late
            self.report['published_window_late_write_rejected'] = pub_late
            self.report['checks'].append('late_write_targeting_published_window_rejected_409')

            # 9. Wait for Window 1 natural Hot flush + automatic archival (NO force_flush!).
            snap1 = wait_for_coverage(self.db_path, expected_gen=4, expected_end_ms=boundary_ms, timeout_s=60)
            assert_stream_totals(snap1['coverage'], snap1['windows'], snap1['packs'])
            wait_ready(self.serve_proc, self.http_port, self.work)
            self.report['catalog_snapshot'] = {
                'generation': snap1['state']['generation'],
                'windows': len(snap1['windows']),
                'packs': len(snap1['packs']),
                'coverage': snap1['coverage'],
            }
            self.report['checks'].append('window1_naturally_searchable_and_archived_under_H_gt_L')

            # 10. Verify Cold excludes samples >= boundary and verify mutation/admin APIs are blocked without mutating Hot.
            assert_cold_excludes_young(self.cold_select_port, self.tenants, boundary_ms, end_ms)
            self.ref.flush()
            self.hot.flush()
            self._exercise_mutation_blocks()
            assert raw_export(self.hot.select, '1:2', 'hot_only', boundary_ms, end_ms), 'blocked delete mutated Hot'

            # 11. Stop vmtier serve cleanly BEFORE reconstructing Hot so background archival cannot race Hot downtime.
            self.procs.stop(self.serve_proc)
            assert self.serve_proc.returncode == 0, f'vmtier serve exited {self.serve_proc.returncode}'
            self.hot.stop()
            self.hot.start('recent-only', max_backfill_age=None)
            for i, tenant in enumerate(self.tenants):
                recent = slice_series(full_fixtures[i], boundary_ms, end_ms + 1)
                if post_retry_fresh_ts >= boundary_ms:
                    recent.append(({'__name__': 'post_retry_fresh', 'job': 'demo'}, [(post_retry_fresh_ts, float(300 + i))]))
                remote_write_url(f'http://127.0.0.1:{self.hot.insert}/insert/{tenant}/prometheus/api/v1/write', recent)
            self.hot.flush()
            for tenant in self.tenants:
                old_in_hot = raw_export(self.hot.select, tenant, '{__name__!=""}', start_ms, boundary_ms - 1)
                assert not old_in_hot, f'old samples still present in recreated Hot for {tenant}: {old_in_hot[:300]}'
            self.serve_proc = self._start_serve('vmtier-serve-post-rebuild')
            wait_ready(self.serve_proc, self.http_port, self.work)
            self.report['checks'].append('hot_reconstructed_recent_only_and_verified_empty_before_boundary')

            # 12. Run exact differential query and metadata comparisons through HAProxy.
            self._compare_exact_queries(start_ms, boundary_ms, end_ms)

            # 13. Record gate metrics (from private -metrics-listen) and service metrics.
            gate_m = metrics(self.gate_metrics_port)
            assert gate_m.get('vmtier_ingress_gate_requests_total{outcome="allowed",reason="ok"}', 0) >= 10
            assert gate_m.get('vmtier_ingress_gate_requests_total{outcome="rejected",reason="too_old"}', 0) >= 6
            assert gate_m.get('vmtier_ingress_gate_requests_total{outcome="rejected",reason="path"}', 0) >= 7
            assert gate_m.get('vmtier_ingress_gate_requests_total{outcome="rejected",reason="method"}', 0) >= 2
            self.report['gate_metrics'] = gate_m
            self.report['service_metrics'] = metrics(self.http_port)
            self.report['status'] = 'passed'
            self.report['finished_at_utc'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            (self.work / 'results.json').write_text(json.dumps(self.report, indent=2) + '\n')
            print(json.dumps({
                'status': 'passed',
                'workdir': str(self.work),
                'replicas': self.args.replicas,
                'exact_query_comparisons': self.report['exact_query_comparisons'],
                'checks': len(self.report['checks']),
            }))
        except Exception as err:
            self.report['status'] = 'failed'
            self.report['error'] = str(err)
            self.report['finished_at_utc'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            (self.work / 'results.json').write_text(json.dumps(self.report, indent=2) + '\n')
            raise
        finally:
            if self.insert_proxy is not None:
                self.insert_proxy.close()
            self.procs.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--replicas', type=positive_int, default=1)
    parser.add_argument('--workdir', type=Path)
    parser.add_argument('--gomaxprocs', type=positive_int)
    args = parser.parse_args()
    if args.workdir:
        if args.workdir.exists() and any(args.workdir.iterdir()):
            raise SystemExit(f'--workdir must be a new or empty directory: {args.workdir}')
        args.workdir.mkdir(parents=True, exist_ok=True)
        work = args.workdir
    else:
        work = Path(tempfile.mkdtemp(prefix='vmtier-ingress-e2e-'))
    _IngressE2ERunner(work, args).run()


if __name__ == '__main__':
    main()
