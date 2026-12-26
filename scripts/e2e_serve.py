#!/usr/bin/env python3
"""SQLite-backed serve integration against disposable, unmodified VM processes.

Uses the shared fixtures and protocol clients of e2e_common. All data, processes, and fault
injection are local to --workdir; no production VM or real S3 service is used.
"""
import argparse
import contextlib
import datetime
import hashlib
import http.server
import json
import os
from pathlib import Path
import platform
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse

from blob_outage import assert_running_blob_failure, unavailable_blobs
# expressions and provenance are also re-exported for sibling harnesses (e.g. qualify_workload.py).
from e2e_common import (
    HTTP,
    ROOT,
    Cluster,
    Processes,
    api,
    assert_cold_delete_unsupported,
    assert_cold_excludes_young,
    assert_stream_totals,
    check_metadata,
    check_required_binaries,
    compare,
    expressions,
    find_moto,
    fixture,
    fixture_horizon,
    free_port,
    make_object_ops,
    metrics,
    moto_version,
    normalize,
    positive_int,
    provenance,
    rebuild_hot_recent,
    remote_write,
    request,
    start_moto_bucket,
    start_select,
    summarize_timings,
    timed,
)
from s3_compat_proxy import S3CompatibilityProxy

RANGE_KEY = 'vmtier_object_range_requests_total'
GET_KEY = 'vmtier_object_get_requests_total'
HIT_KEY = 'vmtier_disk_cache_hits_total'
BYTE_KEY = 'vmtier_object_download_bytes_total'


class ControlledSource:
    """Loopback failure injector for source outage and interrupted native export."""
    def __init__(self, hot_port):
        self.unavailable = True
        self.unavailable_tenants = set()
        self.pause = False
        self.started = threading.Event()
        self.release = threading.Event()
        self.failed = threading.Event()
        self.lock = threading.Lock()
        self.native_requests = 0
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                try:
                    if owner.unavailable or any(self.path.startswith(f'/select/{tenant}/') for tenant in owner.unavailable_tenants):
                        owner.failed.set()
                        self.send_response(503)
                        self.end_headers()
                        self.wfile.write(b'source outage fixture')
                        return
                    with HTTP.open(f'http://127.0.0.1:{hot_port}' + self.path, timeout=30) as upstream:
                        body = upstream.read()
                        status = upstream.status
                        content_type = upstream.headers.get('Content-Type', '')
                    pause = False
                    if '/export/native?' in self.path:
                        with owner.lock:
                            owner.native_requests += 1
                            if owner.pause:
                                owner.pause = False
                                pause = True
                    self.send_response(status)
                    self.send_header('Content-Type', content_type)
                    self.send_header('Content-Length', str(len(body)))
                    self.end_headers()
                    if pause:
                        self.wfile.write(body[:16])
                        self.wfile.flush()
                        owner.started.set()
                        owner.release.wait(30)
                        self.wfile.write(body[16:])
                    else:
                        self.wfile.write(body)
                except urllib.error.HTTPError as exc:
                    self.send_response(exc.code)
                    self.end_headers()
                    self.wfile.write(exc.read())
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, *args):
                pass

        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f'http://127.0.0.1:{self.server.server_port}'

    def close(self):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


def snapshot(path):
    # Test observation only: a read-only SQLite snapshot, never an ownership or
    # publication bypass. The real offline commands must reject the live owner.
    with contextlib.closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute('BEGIN')
        state = dict(db.execute('SELECT * FROM catalog_state').fetchone())
        coverage = [dict(row) for row in db.execute('SELECT * FROM coverage ORDER BY tenant,source_id')]
        windows = [dict(row) for row in db.execute('SELECT * FROM windows ORDER BY tenant,source_id,start_ms')]
        # The names as PostgreSQL writes bytes in JSON.
        packs = [{key: '\\x' + value.hex() if isinstance(value, bytes) else value for key, value in dict(row).items()}
                 for row in db.execute('SELECT * FROM packs ORDER BY window_id,ordinal')]
        return {'state': state, 'coverage': coverage, 'windows': windows, 'packs': packs}


def pending_retired_keys(path):
    with contextlib.closing(sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True)) as db:
        return {row[0] for row in db.execute("SELECT object_key FROM pending_objects WHERE state='retired'")}


def assert_http_failure(fn, context, status=None, *, marker=None):
    try:
        fn()
    except urllib.error.HTTPError as error:
        assert error.code >= 400
        if marker is not None:
            body = error.read().decode()
            assert (error.code == 422 or 500 <= error.code < 600) and marker in body, (context, body)
        if status is not None:
            assert error.code == status, f'{context}: expected HTTP {status}, got {error.code}'
    else:
        raise AssertionError(f'{context}: unexpected successful HTTP response')


def wait_ready(process, port, work, timeout=60):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise AssertionError(f'serve exited {process.returncode}; see logs in {work}')
        try:
            request(f'http://127.0.0.1:{port}/ready', timeout=2)
            return
        except (OSError, urllib.error.URLError):
            time.sleep(.1)
    raise AssertionError(f'serve did not become ready; see logs in {work}')


def wait_query_reconnect(fn):
    # Stock vmselect caches failed dials and probes unavailable storage once per
    # second. Daemon readiness cannot clear the frontend's cached dial error.
    began = time.monotonic()
    retries = 0
    while True:
        try:
            return fn(), time.monotonic() - began, retries
        except urllib.error.HTTPError as error:
            body = error.read().decode()
            if (error.code != 503 or 'cannot obtain connection from a pool' not in body or
                    'connection refused' not in body or time.monotonic() - began >= 5):
                raise
            retries += 1
            time.sleep(.1)


def start_tiered_select(processes, name, port, nodes, labels_api_duration='30s'):
    # Metadata currently validates payload blocks. Allow the shared S3 request
    # budget to pace these reads; the stock default labels deadline is only 5s.
    return start_select(processes, name, port, nodes, labels_api_duration=labels_api_duration)


def raw_samples(port, tenant, start, end):
    """Compare every sample in [start, end) independently of export chunking."""
    params = urllib.parse.urlencode({'match[]': '{__name__!=""}', 'start': start / 1000, 'end': (end - 1) / 1000})
    body = request(f'http://127.0.0.1:{port}/select/{tenant}/prometheus/api/v1/export?{params}')
    rows = []
    for line in body.splitlines():
        item = json.loads(line)
        labels = json.dumps(item['metric'], sort_keys=True)
        assert len(item['timestamps']) == len(item['values'])
        rows.extend((labels, t, json.dumps(v)) for t, v in zip(item['timestamps'], item['values']))
    assert rows, f'empty export for {tenant}'
    return sorted(rows)


def disk_delta(before, after):
    return {key: after[key] - before[key] for key in (HIT_KEY, GET_KEY, RANGE_KEY)}


def check_disk_read(before, after):
    delta = disk_delta(before, after)
    assert delta[HIT_KEY] > 0 and delta[GET_KEY] == 0 and delta[RANGE_KEY] > 0, delta
    return delta


def cache_manifest(directory):
    return {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in directory.glob('idx-*')}


class _ServeE2ERunner:
    def __init__(self, work, args):
        self.work = work.resolve()
        self.args = args
        self.procs = Processes(self.work, args.gomaxprocs)
        self.binary = ROOT / '.bin/vmtier'
        self.source_proxy = None
        self.s3_proxy = None
        self.env = {'AWS_ACCESS_KEY_ID': 'vmtier-test', 'AWS_SECRET_ACCESS_KEY': 'vmtier-test-secret'}
        self.report = {
            'backend': args.backend, 'replicas': args.replicas,
            'architecture': 'SQLite catalog with one serve process, scheduled archive and read gateway',
            'started_at_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
            'vm_revision': '02bcbd7e56a1d341b31dfb74d96d631e8df323f7',
            'dedup_interval': '1ms', 'vm_result_cache': 'disabled',
            'tiered_vm_labels_api_max_duration': args.labels_api_duration,
            'comparison': 'exact timestamps, labels and numeric strings; no tolerance',
            'checks': [], 'query_timings_ms': {}, 'runtime': self.procs.runtime,
        }

    def serve_command(self, path=None, rpc=None, http=None):
        path = self.config_path if path is None else path
        rpc = self.rpc_port if rpc is None else rpc
        http = self.http_port if http is None else http
        return [self.binary, 'serve', '-config', path, '-listen', f'127.0.0.1:{rpc}', '-http', f'127.0.0.1:{http}']

    def start_service(self, label, ready=True):
        process = self.procs.start(label, self.serve_command(), f'http://127.0.0.1:{self.http_port}/health', self.env)
        if ready:
            wait_ready(process, self.http_port, self.work)
        if self.args.disk_cache:
            self.stage = label
            self.disk_stages[label] = {'initial_entries': self._settled_cache()['vmtier_disk_cache_entries']}
        return process

    def _settled_cache(self):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            stats = metrics(self.http_port)
            if stats['vmtier_disk_cache_active'] == 1 and stats['vmtier_disk_cache_jobs'] == 0:
                return stats
            time.sleep(.05)
        raise AssertionError(f'disk cache did not settle in {self.stage}')

    def _check_stale_indexes(self, previous, superseded):
        # Superseded objects are gone. Keep their actual cache files across
        # replacement so a stale hit cannot be hidden by an empty cache.
        digests = {p['index_sha256'] for p in previous['packs'] if p['index_key'] in superseded}
        before = cache_manifest(self.indexes)
        stale = {name: digest for name, digest in before.items() if digest in digests}
        assert stale, 'no superseded index in cache'
        return stale

    def _verify_updated_cache(self, stale):
        stats = self._settled_cache()
        after = cache_manifest(self.indexes)
        assert stale.items() <= after.items(), 'superseded files disappeared'
        assert stats[HIT_KEY] > 0, 'no disk hit after replacement'
        self.disk_stages[self.stage]['stale_files'] = stale

    def stop_service(self, process):
        if self.args.disk_cache:
            self.disk_stages[self.stage].update({k: v for k, v in self._settled_cache().items()
                                                 if k.startswith('vmtier_disk_cache_')})
        began = time.monotonic()
        self.procs.stop(process)
        elapsed = time.monotonic() - began
        assert process.returncode == 0, f'serve did not shut down cleanly: {process.returncode}'
        assert elapsed < 15, f'graceful shutdown exceeded budget: {elapsed}'
        return elapsed

    def _setup_environment_and_store(self):
        check_required_binaries()
        self.report['provenance'] = provenance(('e2e_serve.py', 'e2e_common.py', 's3_compat_proxy.py', 'blob_outage.py'))
        if (ROOT / '.git').exists():
            self.report['provenance']['commit'] = subprocess.check_output(
                ['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
            self.report['provenance']['dirty'] = bool(subprocess.check_output(
                ['git', 'status', '--porcelain'], cwd=ROOT))
        self.report['environment'] = {
            'os': platform.freedesktop_os_release().get('PRETTY_NAME', platform.system()),
            'machine': platform.machine(), 'python': platform.python_version(),
            'linux_kernel': platform.release(), 'logical_cpus_available': len(os.sched_getaffinity(0)),
            'measurement_scope': 'single development container, loopback; no real Sakura/AWS/MinIO service',
            'moto': None,
        }
        go = os.environ.get('GO_BIN') or shutil.which('go')
        if go:
            self.report['environment']['go'] = subprocess.check_output([go, 'version'], text=True).strip()
        if self.args.backend == 'local':
            self.store = {'type': 'local', 'path': str(self.work / 'objects')}
        else:
            moto = find_moto('Install scripts/requirements-e2e.txt or set MOTO_SERVER')
            self.report['environment']['moto'] = moto_version(moto)
            bucket = 'vmtier-serve-test'
            endpoint = start_moto_bucket(self.procs, moto, bucket, self.env)
            self.s3_proxy = S3CompatibilityProxy(endpoint)
            self.store = {
                'type': 's3', 'endpoint': self.s3_proxy.url, 'region': 'us-east-1',
                'bucket': bucket, 'prefix': 'serve', 'requests_per_second': 80,
                'max_concurrent_requests': 8, 'max_queued_requests': 64,
            }
        self.object_get, self.object_set = make_object_ops(self.store, self.args.backend)

    def _seed_clusters_and_config(self):
        self.ref = Cluster(self.procs, 'reference', self.args.replicas)
        self.hot = Cluster(self.procs, 'hot', self.args.replicas)
        self.ref.start('full')
        self.hot.start('full')
        self.horizon = fixture_horizon(int(time.time() * 1000))
        self.start, self.boundary, self.end = (self.horizon[key] for key in ('start_ms', 'boundary_ms', 'end_ms'))
        self.age_ms = self.horizon['archive_age_ms']
        self.tenants = ['1:2', '7:9']
        count = 0
        for i, tenant in enumerate(self.tenants):
            data = fixture(self.start, self.boundary, self.end, i)
            count += remote_write(self.ref.insert, tenant, data)
            remote_write(self.hot.insert, tenant, data)
        self.ref.flush()
        self.hot.flush()
        self.report['fixture'] = {
            **self.horizon, 'input_samples': count,
            'tenants': self.tenants, 'series_per_tenant': 16, 'scrape_interval_ms': 30000,
            'special_cases': ['irregular gaps', 'counter reset', 'stale marker', 'NaN',
                              '+Inf', '-Inf', 'duplicate/conflicting timestamps',
                              'millisecond boundary', 'empty/absent labels'],
        }
        for tenant in self.tenants:
            params = {'query': 'cold_only', 'time': (self.boundary - 600000) / 1000}
            compare(api(self.ref.select, tenant, 'query', params),
                    api(self.hot.select, tenant, 'query', params), 'initial data parity')
        self.report['checks'].append('reference and pre-archive Hot contain the same old data')
        self.source_proxy = ControlledSource(self.hot.select)
        self.catalog_dir = self.work / 'catalog'
        self.catalog_id = 'serve-e2e'
        self.database = self.catalog_dir / 'catalog.db'
        self.cfg = {
            'store': self.store, 'catalog': {'type': 'sqlite', 'path': str(self.catalog_dir), 'id': self.catalog_id},
            'tenants': self.tenants, 'sources': [{'id': 'hot', 'url': self.source_proxy.url}],
            'archive_age': f'{self.age_ms}ms', 'hot_retention': '240h', 'lateness': '30m',
            'safety_margin': '30m', 'window': '1h', 'lateness_enforced': True,
            'coverage_start_ms': self.start, 'service': {'archive_interval': '100ms'},
        }
        if self.args.pack_max_blocks:
            self.cfg['max_pack_blocks'] = self.args.pack_max_blocks
        self.report['fixture']['max_pack_blocks'] = self.args.pack_max_blocks or 100000
        if self.args.index_encoding:
            self.cfg['archive_index_encoding'] = self.args.index_encoding
        self.report['fixture']['archive_index_encoding'] = self.args.index_encoding or 'binary'
        if self.args.disk_cache:
            self.indexes = self.work / 'indexes'
            self.indexes.mkdir(mode=0o700)
            self.cfg['disk_cache'] = dict(dir=str(self.indexes), max_bytes=256 << 20, max_entries=4096,
                                          max_io=8, max_fills=4, max_buffer_bytes=128 << 20,
                                          read_timeout_ms=100, query_wait_ms=500, eviction='lru')
            self.report['disk_cache'] = self.cfg['disk_cache']
            self.disk_stages = self.report['disk_stages'] = {}
        self.config_path = self.work / 'config.json'
        self.config_path.write_text(json.dumps(self.cfg, indent=2))
        self.rpc_port, self.http_port = free_port(), free_port()

    def _verify_source_outage_and_catchup(self):
        # Missing state must not be initialized implicitly by the daemon.
        self.procs.command_stats(self.serve_command(), self.work / 'serve-missing.log', self.env, False)
        assert not self.database.exists()
        self.procs.command_stats([self.binary, 'catalog', 'init', '-config', self.config_path],
                                 self.work / 'catalog-init.log', self.env)
        assert snapshot(self.database)['state']['generation'] == 0
        self.report['checks'].append('serve refuses missing state; SQLite initialization is explicit')
        self.process = self.start_service('serve-source-outage', ready=False)
        assert self.source_proxy.failed.wait(10), 'scheduler never attempted unavailable source'
        assert_http_failure(lambda: request(f'http://127.0.0.1:{self.http_port}/ready'), 'source outage readiness', status=503)
        # The load balancer check follows the catalog, not the missing coverage.
        request(f'http://127.0.0.1:{self.http_port}/serving')
        assert snapshot(self.database)['state']['generation'] == 0
        self.cold_select = free_port()
        start_select(self.procs, 'cold-only-select', self.cold_select, [self.rpc_port])
        failure_query = {'query': 'cold_only', 'time': (self.boundary - 600000) / 1000, 'timeout': '3s'}
        assert_http_failure(lambda: api(self.cold_select, self.tenants[0], 'query', failure_query), 'unarchived required coverage')
        self.report['checks'].append('source outage leaves zero coverage and fails readiness and required Cold queries; the load balancer check stays successful')

        # Stop during a native stream, before the first commit, then resume from disk.
        self.source_proxy.pause = True
        self.source_proxy.unavailable = False
        assert self.source_proxy.started.wait(10), 'scheduler never reached paused native stream'
        self.report['interrupted_shutdown_seconds'] = self.stop_service(self.process)
        assert snapshot(self.database)['state']['generation'] == 0
        self.source_proxy.release.set()
        self.source_proxy.unavailable_tenants = {self.tenants[0]}
        self.process = self.start_service('serve-resumed-independent-streams', ready=False)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            partial = snapshot(self.database)
            if next(row['end_ms'] for row in partial['coverage'] if row['tenant'] == self.tenants[1]) == self.boundary:
                break
            assert self.process.poll() is None, 'serve exited during independent-stream catch-up'
            time.sleep(.1)
        else:
            raise AssertionError('healthy tenant did not advance while another source stream failed')
        assert partial['state']['generation'] == 3
        assert next(row['end_ms'] for row in partial['coverage'] if row['tenant'] == self.tenants[0]) == self.start
        assert_http_failure(lambda: request(f'http://127.0.0.1:{self.http_port}/ready'), 'partial tenant coverage', status=503)
        assert_http_failure(lambda: api(self.cold_select, self.tenants[0], 'query', failure_query), 'failed tenant coverage')
        compare(api(self.ref.select, self.tenants[1], 'query', failure_query),
                api(self.cold_select, self.tenants[1], 'query', failure_query), 'independent healthy tenant')
        self.report['checks'].append('healthy tenant reaches coverage and remains queryable while another source stream fails')
        self.source_proxy.unavailable_tenants = set()
        wait_ready(self.process, self.http_port, self.work)
        self.stable = snapshot(self.database)
        assert self.stable['state']['generation'] == 6
        assert len(self.stable['windows']) == 6
        if self.args.pack_max_blocks:
            assert all(row['pack_count'] > 1 for row in self.stable['windows']), 'Fixture did not force multiple packs per logical window'
        else:
            assert len(self.stable['packs']) == 6
        # The key suffix names the encoding of each committed index.
        suffix = '.json' if self.args.index_encoding == 'json' else '.idx'
        assert all(row['index_key'].endswith(suffix) for row in self.stable['packs']), 'committed index has another encoding'
        assert all(row['end_ms'] == self.boundary for row in self.stable['coverage'])
        assert all(row['end_ms'] <= self.boundary for row in self.stable['windows'])
        assert_stream_totals(self.stable['coverage'], self.stable['windows'], self.stable['packs'])
        self.report['archive_metrics'] = metrics(self.http_port)
        assert self.report['archive_metrics']['vmtier_archive_committed_windows_total'] == 6
        assert self.report['archive_metrics']['vmtier_archive_samples_total'] > 0
        assert self.report['archive_metrics']['vmtier_archive_bytes_total'] > 0
        self.report['checks'].append('SIGTERM during native export publishes nothing; restart automatically archives six stream windows')
        self.report['catalog'] = {
            'schema': self.stable['state']['schema_version'], 'generation': 6,
            'windows': len(self.stable['windows']), 'packs': len(self.stable['packs']),
            'coverage': self.stable['coverage'],
        }
        self.report['object_bytes'] = {
            'pack': sum(len(self.object_get(p['data_key'])) for p in self.stable['packs']),
            'index': sum(len(self.object_get(p['index_key'])) for p in self.stable['packs']),
        }

    def _verify_ownership_and_cold_spike(self):
        # The supported offline APIs and a second daemon must honor lifetime ownership.
        self.procs.command_stats([self.binary, 'catalog', 'backup', '-config', self.config_path,
                                  '-out', self.work / 'forbidden-live-backup'], self.work / 'backup-owned.log', self.env, False)
        self.procs.command_stats(self.serve_command(rpc=free_port(), http=free_port()),
                                 self.work / 'serve-second-owner.log', self.env, False)
        self.procs.command_stats([self.binary, 'verify', '-config', self.config_path],
                                 self.work / 'verify-owned.log', self.env, False)
        self.procs.command_stats([self.binary, 'status', '-config', self.config_path],
                                 self.work / 'inspect-owned.log', self.env, False)
        assert not (self.work / 'forbidden-live-backup').exists()
        assert snapshot(self.database) == self.stable
        self.report['checks'].append('live owner excludes offline inspect/verify/backup and a second serve process without changing catalog')

        params = {'query': 'cold_only', 'time': (self.boundary - 600000) / 1000}
        before = metrics(self.http_port)
        actual = api(self.cold_select, self.tenants[0], 'query', params)
        compare(api(self.ref.select, self.tenants[0], 'query', params), actual, 'SQLite native gateway spike')
        assert actual['result']
        assert metrics(self.http_port).get(RANGE_KEY, 0) > before.get(RANGE_KEY, 0)
        self.report['checks'].append('stock vmselect reads committed SQLite native packs through independent Cold RPC and Range GET')
        assert_cold_excludes_young(self.cold_select, self.tenants, self.boundary, self.end)
        self.report['checks'].append('Cold raw export excludes young samples at and after the exact boundary millisecond')

        rebuild_hot_recent(self.hot, self.tenants, self.start, self.boundary, self.end, verify_empty=True)
        self.report['checks'].append('fresh Hot contains recent data only; both tenants have empty old-range raw exports')
        self.exports = self.source_proxy.native_requests
        self.report['restart_shutdown_seconds'] = self.stop_service(self.process)

    def _verify_contract_rejections_and_differential(self):
        # These changes remain syntactically valid but violate the pinned authority.
        variants = [('archive_age', dict(self.cfg, archive_age=f'{self.age_ms + 60000}ms')),
                    ('lateness', dict(self.cfg, lateness='45m')),
                    ('coverage-start', dict(self.cfg, coverage_start_ms=self.start + 3600000)),
                    ('source', dict(self.cfg, sources=[{'id': 'hot', 'url': f'http://127.0.0.1:{free_port()}'}]))]
        changed_store = dict(self.store)
        changed_store['path' if self.args.backend == 'local' else 'prefix'] = (
            str(self.work / 'wrong-objects') if self.args.backend == 'local' else 'wrong-prefix')
        variants.append(('blob-locator', dict(self.cfg, store=changed_store)))
        variants.append(('identity', dict(self.cfg, catalog=dict(self.cfg['catalog'], id='wrong-id'))))
        for label, changed in variants:
            path = self.work / f'changed-{label}.json'
            path.write_text(json.dumps(changed))
            self.procs.command_stats(self.serve_command(path), self.work / f'reject-{label}.log', self.env, False)
            assert snapshot(self.database) == self.stable
        self.process = self.start_service('serve-restarted-after-hot-removal')
        assert snapshot(self.database) == self.stable and self.source_proxy.native_requests == self.exports
        self.report['checks'].append('restart preserves coverage and avoids reexport; changed policy/coverage origin/source/blob locator/identity are rejected')

        self.top_select = free_port()
        start_tiered_select(self.procs, 'tiered-select', self.top_select,
                            self.hot.storage_read + [self.rpc_port], self.args.labels_api_duration)
        count = 0
        for tenant in self.tenants:
            for label, (lo, hi) in {'cold': (self.start + 600000, self.boundary - 600000),
                                    'hot': (self.boundary + 600000, self.end),
                                    'boundary': (self.boundary - 900000, self.boundary + 900000)}.items():
                for expr in expressions(self.boundary):
                    params = {'query': expr, 'start': lo / 1000, 'end': hi / 1000, 'step': '60s'}
                    expected, ref_ms = timed(lambda: api(self.ref.select, tenant, 'query_range', params))
                    actual, tier_ms = timed(lambda: api(self.top_select, tenant, 'query_range', params))
                    compare(expected, actual, f'{tenant} {label} range {expr}')
                    self.report['query_timings_ms'].setdefault(label + '_reference', []).append(ref_ms)
                    self.report['query_timings_ms'].setdefault(label + '_tiered', []).append(tier_ms)
                    count += 1
                for expr in expressions(self.boundary):
                    params = {'query': expr, 'time': hi / 1000}
                    compare(api(self.ref.select, tenant, 'query', params),
                            api(self.top_select, tenant, 'query', params),
                            f'{tenant} {label} instant {expr}')
                    count += 1
        assert count == 360
        self.report['differential_checks'] = count
        self.report['checks'].append('360 exact instant/range comparisons passed across Cold, Hot and the boundary')
        self.report['metadata_measurements'] = []
        check_metadata(self.ref.select, self.top_select, self.http_port, self.tenants, self.start, self.end,
                       'disk_only' if self.args.disk_cache else 'uncached', 0, self.report['metadata_measurements'])
        self.report['checks'].append('Cold label names/values and series discovery match the reference for both tenants')
        self.report['final_metrics'] = metrics(self.http_port)
        if self.args.backend == 's3':
            assert self.report['final_metrics'].get('vmtier_s3_attempts_total', 0) > 0
            assert 'vmtier_s3_waited_requests_total' in self.report['final_metrics']
            assert self.report['final_metrics'].get('vmtier_s3_rejected_requests_total', 0) == 0
            self.report['checks'].append('shared S3 transport exposes admitted attempts and wait metrics without queue rejection')

    def _verify_cache_and_service_outage(self):
        self.stop_service(self.process)
        self.cfg['cache_bytes'] = 32 << 20
        self.config_path.write_text(json.dumps(self.cfg, indent=2))
        self.process = self.start_service('serve-cache-enabled')
        cache_params = {'query': 'cold_only[30m]', 'time': (self.start + 7200000) / 1000}
        a = metrics(self.http_port)
        cold, cold_ms = timed(lambda: api(self.top_select, self.tenants[0], 'query', cache_params))
        b = metrics(self.http_port)
        warm, warm_ms = timed(lambda: api(self.top_select, self.tenants[0], 'query', cache_params))
        c = metrics(self.http_port)
        assert cold['result'] and cold['result'][0]['values'], 'empty cache probe'
        self.report['probe_samples'] = sum(len(row['values']) for row in cold['result'])
        compare(cold, warm, 'immutable cache repeat')
        compare(api(self.ref.select, self.tenants[0], 'query', cache_params), cold, 'cache reference')
        assert b.get(RANGE_KEY, 0) > a.get(RANGE_KEY, 0)
        assert c.get(RANGE_KEY, 0) == b.get(RANGE_KEY, 0)
        self.report['cache_measurement'] = {
            'cold_latency_ms': cold_ms, 'warm_latency_ms': warm_ms,
            'cold_range_gets': b.get(RANGE_KEY, 0) - a.get(RANGE_KEY, 0),
            'warm_range_gets': c.get(RANGE_KEY, 0) - b.get(RANGE_KEY, 0),
            'warm_blob_bytes': c.get(BYTE_KEY, 0) - b.get(BYTE_KEY, 0),
            'cache_limit_bytes': self.cfg['cache_bytes'], 'vm_result_cache': 'disabled',
        }
        self.report['checks'].append('warm immutable cache returns equal data with no additional Range GETs')
        # The queries of this process read the committed indexes in their
        # encoding and no other.
        reads = {encoding: c.get(f'vmtier_query_index_reads_total{{encoding="{encoding}"}}', 0) for encoding in ('json', 'binary')}
        used = self.args.index_encoding or 'binary'
        other = 'json' if used == 'binary' else 'binary'
        assert reads[used] > 0 and reads[other] == 0, f'index reads by encoding: {reads}'
        self.report['cache_measurement']['index_reads'] = reads
        self.report['checks'].append(f'queries read {used} pack indexes')
        if self.args.disk_cache:
            # A warm block must remain readable with the entire store down.
            with tempfile.TemporaryDirectory(dir=self.work) as tmp, unavailable_blobs(self.store, tmp, self.s3_proxy):
                before = metrics(self.http_port)
                compare(cold, api(self.top_select, self.tenants[0], 'query', cache_params), 'warm block outage')
                after = metrics(self.http_port)
                assert after[GET_KEY] == before[GET_KEY] and after[RANGE_KEY] == before[RANGE_KEY]
                assert after['vmtier_cache_hits_total'] > before['vmtier_cache_hits_total']
                self.report['warm_block_outage'] = disk_delta(before, after)
        if self.args.measure_warm_metadata:
            check_metadata(self.ref.select, self.top_select, self.http_port, self.tenants, self.start, self.end,
                           'prime', self.cfg['cache_bytes'], self.report['metadata_measurements'])
            check_metadata(self.ref.select, self.top_select, self.http_port, self.tenants, self.start, self.end,
                           'warm', self.cfg['cache_bytes'], self.report['metadata_measurements'])
            self.report['checks'].append('warm metadata measurements preserve exact reference parity')
        self.stop_service(self.process)
        assert_http_failure(lambda: api(self.top_select, self.tenants[0], 'query', dict(cache_params, timeout='3s')), 'stopped service')
        self.cfg['cache_bytes'] = 0
        self.config_path.write_text(json.dumps(self.cfg, indent=2))
        self.process = self.start_service('serve-fault-tests')
        if self.args.disk_cache:
            before = self._settled_cache()
            assert before['vmtier_disk_cache_entries'] > 0
        recovered, elapsed, retries = wait_query_reconnect(lambda: api(self.top_select, self.tenants[0], 'query', cache_params))
        compare(cold, recovered, 'restart restores previously warm query')
        if self.args.disk_cache:
            after = self._settled_cache()
            self.report['disk_first_read'] = check_disk_read(before, after)
            compare(cold, api(self.top_select, self.tenants[0], 'query', cache_params), 'disk repeat')
            self.report['disk_repeat'] = check_disk_read(after, self._settled_cache())
        self.report['frontend_reconnect'] = {
            'seconds': elapsed, 'cached_dial_error_retries': retries,
            'cached_dial_error_retry_budget_seconds': 5,
        }
        self.report['checks'].append('service outage propagates as query failure; restart restores reads from persistent SQLite state')

    def _disk_outage(self, query, marker, first_window):
        # An absent selector needs only the disk indexes. The matching query
        # needs a block, then (after simulated file loss) a full index GET.
        tenant = self.tenants[0]
        params = {'query': 'absent_from_all_packs', 'time': (self.start + 1800000) / 1000}
        expected = api(self.ref.select, tenant, 'query', params)
        assert not expected['result']
        before = self._settled_cache()
        compare(expected, api(self.cold_select, tenant, 'query', params), 'index-only outage')
        after = self._settled_cache()
        delta = disk_delta(before, after)
        assert delta[HIT_KEY] > 0 and delta[GET_KEY] == delta[RANGE_KEY] == 0, delta
        self.report['index_only_outage'] = delta
        self.report['resident_outage'] = assert_running_blob_failure(
            query, self.process, lambda: metrics(self.http_port), marker, range_read=True)
        stats = self._settled_cache()
        self.report['resident_outage'].update(check_disk_read(after, stats))
        pack = next(p for p in self.stable['packs'] if p['window_id'] == first_window['id'] and p['ordinal'] == 0)
        names = [name for name, digest in cache_manifest(self.indexes).items() if digest == pack['index_sha256']]
        assert len(names) == 1, names
        (self.indexes / names[0]).rename(self.work / 'missing-index')

    def _verify_faults_and_shutdown(self):
        first_window = next(w for w in self.stable['windows'] if w['tenant'] == self.tenants[0] and w['start_ms'] == self.start)
        damaged_key = next(p['data_key'] for p in self.stable['packs'] if p['window_id'] == first_window['id'])
        original = self.object_get(damaged_key)
        fail_params = {'query': 'count_over_time({__name__!=""}[30m]) keep_metric_names',
                       'time': (self.start + 1800000) / 1000, 'timeout': '3s'}
        for label, content in [('missing', None), ('truncated', original[:8]),
                               ('checksum', bytes([original[0] ^ 1]) + original[1:])]:
            self.object_set(damaged_key, content)
            try:
                markers = {'missing': 'object not found', 'checksum': 'immutable object checksum mismatch',
                           'truncated': 'truncated S3 range' if self.s3_proxy else 'range exceeds object length'}
                assert_http_failure(lambda: api(self.top_select, self.tenants[0], 'query', fail_params),
                                    label, marker=markers[label])
            finally:
                self.object_set(damaged_key, original)
            compare(api(self.ref.select, self.tenants[0], 'query', fail_params),
                    api(self.top_select, self.tenants[0], 'query', fail_params), label + ' recovery')
        assert snapshot(self.database) == self.stable
        self.report['checks'].append('missing/truncated/checksum-invalid payloads fail queries; restored bytes recover without catalog mutation')
        assert self.cfg['cache_bytes'] == 0
        outage_params = dict(fail_params, timeout='15s')
        expected = api(self.ref.select, self.tenants[0], 'query', outage_params)
        compare(expected, api(self.top_select, self.tenants[0], 'query', outage_params), 'blob outage baseline')
        request(f'http://127.0.0.1:{self.http_port}/health')
        request(f'http://127.0.0.1:{self.http_port}/ready')
        before_proxy = self.s3_proxy.snapshot() if self.s3_proxy else None
        with unavailable_blobs(self.store, self.work, self.s3_proxy) as marker:
            if self.args.disk_cache:
                self._disk_outage(lambda: api(self.top_select, self.tenants[0], 'query', outage_params),
                                  marker, first_window)
            evidence = assert_running_blob_failure(
                lambda: api(self.top_select, self.tenants[0], 'query', outage_params),
                self.process, lambda: metrics(self.http_port), marker)
            request(f'http://127.0.0.1:{self.http_port}/health')
            request(f'http://127.0.0.1:{self.http_port}/ready')
            assert snapshot(self.database) == self.stable
        compare(expected, api(self.top_select, self.tenants[0], 'query', outage_params), 'blob outage recovery')
        assert snapshot(self.database) == self.stable and self.source_proxy.native_requests == self.exports
        if self.s3_proxy:
            evidence['proxy_failed_gets'] = self.s3_proxy.snapshot()['unavailable_get_requests'] - before_proxy['unavailable_get_requests']
            assert evidence['proxy_failed_gets'] > 0
        evidence.update(cache_bytes=0, process_pid=self.process.pid,
                        coverage_unchanged=True, healthy_and_ready_during_outage=True,
                        exact_baseline_and_recovery=True)
        self.report['blob_outage'] = evidence
        self.report['checks'].append('running service attempts blob GET and returns its error; health/coverage readiness stay successful and exact reads recover without publication changes')
        assert_cold_delete_unsupported(self.cold_select, self.tenants[0])
        self.report['checks'].append('Cold delete remains explicitly unsupported')
        self.stop_service(self.process)
        assert snapshot(self.database) == self.stable and self.source_proxy.native_requests == self.exports
        self.procs.command_stats([self.binary, 'catalog', 'backup', '-config', self.config_path,
                                  '-out', self.work / 'final-backup'], self.work / 'backup-after-stop.log', self.env)
        self.procs.command_stats([self.binary, 'verify', '-config', self.config_path],
                                 self.work / 'verify-after-stop.log', self.env)
        self.report['checks'].append('clean shutdown releases ownership for offline backup/verify and leaves completed windows unchanged')
        # The offline scrub must find the same damage that fails a query.
        for label, content in [('missing', None), ('truncated', original[:8]),
                               ('checksum', bytes([original[0] ^ 1]) + original[1:])]:
            self.object_set(damaged_key, content)
            try:
                self.procs.command_stats([self.binary, 'verify', '-config', self.config_path],
                                         self.work / f'verify-{label}.log', self.env, False)
            finally:
                self.object_set(damaged_key, original)
        self.procs.command_stats([self.binary, 'verify', '-config', self.config_path],
                                 self.work / 'verify-restored.log', self.env)
        assert snapshot(self.database) == self.stable
        self.report['checks'].append('offline verify fails on a missing/truncated/checksum-invalid payload and passes again on the restored bytes')

    def _verify_compaction(self):
        self.procs.command_stats([self.binary, 'compact', '-config', self.config_path, '-window', '2h', '-min-age', '0s'],
                                 self.work / 'compact.log', self.env)
        compacted = snapshot(self.database)
        suffix = '.json' if self.args.index_encoding == 'json' else '.idx'
        assert len(compacted['windows']) == 4, f'expected 4 windows after 2h compaction, got {len(compacted["windows"])}'
        assert compacted['state']['generation'] == self.stable['state']['generation'] + 2
        assert_stream_totals(compacted['coverage'], compacted['windows'], compacted['packs'])
        old_keys = {p['data_key'] for p in self.stable['packs']} | {p['index_key'] for p in self.stable['packs']}
        new_keys = {p['data_key'] for p in compacted['packs']} | {p['index_key'] for p in compacted['packs']}
        superseded = old_keys - new_keys
        assert len(superseded) >= 8, f'expected superseded keys for 4 source windows, got {len(superseded)}'
        retired = pending_retired_keys(self.database)
        assert superseded.issubset(retired), f'superseded keys missing from retired ledger: {superseded - retired}'
        # Superseded objects stay readable until deferred GC; remove them now to
        # prove post-compaction queries do not depend on any source pack.
        for key in sorted(superseded):
            assert self.object_get(key), f'superseded object missing before GC: {key}'
            self.object_set(key, None)
        assert all(row['index_key'].endswith(suffix) for row in compacted['packs']), 'compacted index has another encoding'
        self.procs.command_stats([self.binary, 'verify', '-config', self.config_path],
                                 self.work / 'verify-after-compact.log', self.env)
        if self.args.disk_cache:
            stale = self._check_stale_indexes(self.stable, superseded)
        self.process = self.start_service('serve-after-compaction')
        probe = {'query': 'cold_only', 'time': (self.boundary - 600000) / 1000}
        wait_query_reconnect(lambda: api(self.top_select, self.tenants[0], 'query', probe))
        count = 0
        for tenant in self.tenants:
            for label, (lo, hi) in {'cold': (self.start + 600000, self.boundary - 600000),
                                    'hot': (self.boundary + 600000, self.end),
                                    'boundary': (self.boundary - 900000, self.boundary + 900000)}.items():
                for expr in expressions(self.boundary):
                    params = {'query': expr, 'start': lo / 1000, 'end': hi / 1000, 'step': '60s'}
                    compare(api(self.ref.select, tenant, 'query_range', params),
                            api(self.top_select, tenant, 'query_range', params),
                            f'compacted {tenant} {label} range {expr}')
                    count += 1
                for expr in expressions(self.boundary):
                    params = {'query': expr, 'time': hi / 1000}
                    compare(api(self.ref.select, tenant, 'query', params),
                            api(self.top_select, tenant, 'query', params),
                            f'compacted {tenant} {label} instant {expr}')
                    count += 1
        assert count == 360
        check_metadata(self.ref.select, self.top_select, self.http_port, self.tenants, self.start, self.end,
                       'compacted', 0, self.report['metadata_measurements'])
        if self.args.disk_cache:
            self._verify_updated_cache(stale)
        self.stop_service(self.process)
        self.retired_before_backfill = pending_retired_keys(self.database)
        self.report['compaction'] = {
            'target_window': '2h',
            'windows_before': len(self.stable['windows']),
            'windows_after': len(compacted['windows']),
            'packs_before': len(self.stable['packs']),
            'packs_after': len(compacted['packs']),
            'superseded_keys_retired': len(superseded),
            'differential_checks': count,
        }
        self.report['checks'].append('2h compaction retires superseded keys and preserves 360 exact instant/range queries and metadata after superseded objects are removed')

    def _backfill(self, label, tenant, *flags, expect_success=True):
        log = self.work / f'backfill-{label}.log'
        self.procs.command_stats([self.binary, 'backfill', '-config', self.config_path, '-tenant', tenant,
                                  '-start', self.start, '-end', self.boundary, *flags], log, self.env, expect_success)
        # The result is the first line; a refusal follows it on standard error.
        return json.loads(log.read_text().splitlines()[0])

    def _wait_reference_all_series(self, tenant, names, all_series, lo, hi):
        """Wait until the reference serves the written series to the all-series selector.

        Stock VM serves a new series to a query that names it some seconds
        before it serves it to the all-series selector (ADR 0010, ADR 0023).
        The reference is ready when, for each written metric name, its series
        in the all-series answer equal the answer of the query that names it.
        Only the reference is read, so the comparisons that follow stay exact.
        """
        params = {'start': lo / 1000, 'end': hi / 1000, 'step': '15s'}
        named_expr = 'count_over_time({__name__="%s"}[1h]) keep_metric_names'
        began, attempts = time.monotonic(), 0
        while True:
            attempts += 1
            found = api(self.ref.select, tenant, 'query_range', dict(params, query=all_series))['result']
            missing = []
            for name in names:
                named = api(self.ref.select, tenant, 'query_range', dict(params, query=named_expr % name))['result']
                served = [r for r in found if r['metric'].get('__name__') == name]
                if not named or normalize(served) != normalize(named):
                    missing.append(name)
            if not missing:
                return {'attempts': attempts, 'seconds': round(time.monotonic() - began, 3)}
            assert time.monotonic() - began < 60, \
                f'the reference does not serve {missing} of {tenant} to {all_series} after 60s'
            time.sleep(1)

    def _verify_backfill(self):
        tenant, other = self.tenants
        # An administrator writes old samples after their windows were published
        # and compacted: a new series, and new timestamps of a stored series.
        # Hot was rebuilt with recent data only, so the export holds nothing
        # else, and every stored sample must survive from Cold alone.
        late_times = list(range(self.start + 15000, self.boundary, 60000))
        added = [({'__name__': 'backfilled', 'job': 'late'}, [(t, float(i)) for i, t in enumerate(late_times)]),
                 ({'__name__': 'cold_only', 'cold_label': 'archived', 'instance': 'a'}, [(t, 101.0) for t in late_times])]
        count = remote_write(self.ref.insert, tenant, added)
        remote_write(self.hot.insert, tenant, added)
        self.ref.flush()
        self.hot.flush()
        before = snapshot(self.database)
        # Stock VM serves a new series to the all-series selector of the export
        # and of the oracle some seconds after the write (ADR 0010). Until then
        # a dry run reports fewer samples; the administrator waits for all.
        deadline = time.monotonic() + 60
        attempts = 0
        while True:
            dry = self._backfill('dry-run', tenant, '-dry-run')
            attempts += 1
            if dry['added_samples'] == count or time.monotonic() > deadline:
                break
            time.sleep(1)
        assert dry['dry_run'] and dry['replaced_windows'] == 2 and dry['added_samples'] == count, dry
        assert snapshot(self.database) == before and not pending_retired_keys(self.database) - self.retired_before_backfill
        result = self._backfill('run', tenant)
        # The tenant's range is one compacted 2h span and one 1h window; the new series is new in both.
        assert result['windows'] == 2 and result['replaced_windows'] == 2, result
        assert result['added_samples'] == count and result['added_series'] == 2, result
        after = snapshot(self.database)
        assert after['state']['generation'] == before['state']['generation'] + 2
        bounds = lambda snap, t: [(w['start_ms'], w['end_ms']) for w in snap['windows'] if w['tenant'] == t]
        assert bounds(after, tenant) == bounds(before, tenant) and bounds(after, other) == bounds(before, other)
        assert [w for w in after['windows'] if w['tenant'] == other] == [w for w in before['windows'] if w['tenant'] == other]
        assert [(c['start_ms'], c['end_ms']) for c in after['coverage']] == [(c['start_ms'], c['end_ms']) for c in before['coverage']]
        assert_stream_totals(after['coverage'], after['windows'], after['packs'])
        keys = lambda snap: {p['data_key'] for p in snap['packs']} | {p['index_key'] for p in snap['packs']}
        superseded = keys(before) - keys(after)
        assert superseded and superseded.issubset(pending_retired_keys(self.database))
        # Queries after the backfill must not depend on a superseded object.
        for key in sorted(superseded):
            assert self.object_get(key), f'superseded object missing before GC: {key}'
            self.object_set(key, None)
        self.procs.command_stats([self.binary, 'verify', '-config', self.config_path],
                                 self.work / 'verify-after-backfill.log', self.env)
        if self.args.disk_cache:
            stale = self._check_stale_indexes(before, superseded)
        self.process = self.start_service('serve-after-backfill')
        probe = {'query': 'cold_only', 'time': (self.boundary - 600000) / 1000}
        wait_query_reconnect(lambda: api(self.cold_select, tenant, 'query', probe))
        checks = 0
        lo, hi = self.start + 600000, self.boundary - 600000
        all_series = 'count_over_time({__name__!=""}[1h]) keep_metric_names'
        reference_waits = self._wait_reference_all_series(tenant, [s['__name__'] for s, _ in added], all_series, lo, hi)
        # The Cold-only frontend proves that Cold holds the added samples and
        # kept the stored ones; Hot cannot answer for it.
        for t in self.tenants:
            for expr in ['backfilled', 'cold_only', 'churn', 'count_over_time(backfilled[1h])',
                         'count_over_time(cold_only[1h])',
                         all_series]:
                params = {'query': expr, 'start': lo / 1000, 'end': hi / 1000, 'step': '15s'}
                expected = api(self.ref.select, t, 'query_range', params)
                compare(expected, api(self.cold_select, t, 'query_range', params), f'backfilled Cold-only {t} {expr}')
                if expr == 'backfilled':
                    assert bool(expected['result']) == (t == tenant), f'backfilled series of {t}'
                checks += 1
        for t in self.tenants:
            for label, (qlo, qhi) in {'cold': (lo, hi), 'boundary': (self.boundary - 900000, self.boundary + 900000)}.items():
                for expr in expressions(self.boundary) + ['backfilled']:
                    params = {'query': expr, 'start': qlo / 1000, 'end': qhi / 1000, 'step': '60s'}
                    compare(api(self.ref.select, t, 'query_range', params),
                            api(self.top_select, t, 'query_range', params), f'backfilled {t} {label} range {expr}')
                    checks += 1
        # Hot still holds the late samples. Compare Cold alone through the
        # last archived millisecond, including the tail outside the range grid.
        raw_counts = {}
        for t in self.tenants:
            expected = raw_samples(self.ref.select, t, self.start, self.boundary)
            compare(expected, raw_samples(self.cold_select, t, self.start, self.boundary), f'backfilled raw {t}')
            raw_counts[t] = len(expected)
            timestamps = [ts for labels, ts, _ in expected if json.loads(labels)['__name__'] == 'backfilled']
            assert timestamps == (late_times if t == tenant else []), 'reference missing late samples'
        # Stock metadata has day granularity. Restrict the Cold-only oracle
        # to old series so recent-only labels cannot contaminate the reference.
        check_metadata(self.ref.select, self.cold_select, self.http_port, self.tenants, self.start,
                       self.boundary - 1, 'backfilled_cold', 0, self.report['metadata_measurements'],
                       selector='{__name__=~"cold_only|backfilled"}')
        check_metadata(self.ref.select, self.top_select, self.http_port, self.tenants, self.start,
                       self.end, 'backfilled_tiered', 0, self.report['metadata_measurements'])
        if self.args.disk_cache:
            self._verify_updated_cache(stale)
        self.stop_service(self.process)
        # A second run finds nothing to add and writes nothing.
        stable = snapshot(self.database)
        again = self._backfill('again', tenant)
        assert again['windows'] == 2 and again['replaced_windows'] == 0 and snapshot(self.database) == stable, again
        # Hot now holds another value for a stored sample: the window is
        # refused and left as it is.
        # The value is greater than every stored one, so the deduplicator
        # cannot drop it. Until Hot serves it, the command finds nothing.
        remote_write(self.hot.insert, tenant, [({'__name__': 'churn', 'generation': 'old'}, [(self.start + 30000, 1e9)])])
        self.hot.flush()
        for attempt in range(60):
            try:
                refused = self._backfill('conflict', tenant, expect_success=False)
                break
            except AssertionError:
                if attempt == 59:
                    raise
                assert snapshot(self.database) == stable
                time.sleep(1)
        assert refused['replaced_windows'] == 0 and snapshot(self.database) == stable, refused
        assert 'only adds samples' in (self.work / 'backfill-conflict.log').read_text()
        self.report['backfill'] = {
            'raw_samples_by_tenant': raw_counts, 'added_samples': count, 'replaced_windows': result['replaced_windows'],
            'dry_runs_until_hot_served_the_samples': attempts,
            'reference_all_series_waits': reference_waits,
            'superseded_keys_retired': len(superseded), 'differential_checks': checks,
        }
        self.report['checks'].append('manual backfill adds late samples to a compacted span and a window from a Hot that holds only them, keeps every stored sample (Cold-only and tiered exact comparisons after the superseded objects are removed), is idempotent, and refuses a conflicting value')

    def _finalize_checks(self):
        if self.s3_proxy:
            counters = self.s3_proxy.snapshot()
            assert counters['conditional_requests_rejected'] == 0
            assert counters['etag_headers_removed'] > 0 and counters['range_requests'] > 0
            assert counters['put_requests'] > 0 and counters['put_content_md5'] == counters['put_requests']
            assert counters['bad_content_md5'] == 0
            self.report['s3_compatibility_proxy'] = counters
            self.report['checks'].append('S3 traffic passes conditional-request rejection and ETag removal; every PUT has valid Content-MD5')
        summarize_timings(self.report['query_timings_ms'])
        assert int(time.time() * 1000) < self.horizon['next_eligible_at_ms'], 'Fixture exceeded its 30-minute eligibility horizon'
        self.report['status'] = 'passed'

    def run(self):
        try:
            self._setup_environment_and_store()
            self._seed_clusters_and_config()
            self._verify_source_outage_and_catchup()
            self._verify_ownership_and_cold_spike()
            self._verify_contract_rejections_and_differential()
            self._verify_cache_and_service_outage()
            self._verify_faults_and_shutdown()
            self._verify_compaction()
            self._verify_backfill()
            self._finalize_checks()
        except Exception as error:
            self.report['status'], self.report['failure'] = 'failed', str(error)
            raise
        finally:
            self.procs.close()
            if self.source_proxy:
                self.source_proxy.close()
            if self.s3_proxy:
                self.s3_proxy.close()
            if 'fixture' in self.report:
                self.report['fixture']['finished_at_ms'] = int(time.time() * 1000)
            self.report['recorded_at_utc'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            (self.work / 'results.json').write_text(json.dumps(self.report, indent=2, sort_keys=True) + '\n')
            print(json.dumps({k: v for k, v in self.report.items() if k not in ('final_metrics', 'provenance')}, indent=2))


def run(work, args):
    _ServeE2ERunner(work, args).run()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--backend', choices=['local', 's3'], default='local')
    parser.add_argument('--replicas', choices=[1, 2], type=int, default=1)
    parser.add_argument('--workdir', type=Path)
    parser.add_argument('--gomaxprocs', type=positive_int, help='GOMAXPROCS for workload children (default: outer GOMAXPROCS, else 2)')
    parser.add_argument('--labels-api-duration', choices=['5s', '30s'], default='30s', help='stock tiered vmselect labels API deadline')
    parser.add_argument('--disk-cache', action='store_true', help='exercise persistent index reuse and outage behavior')
    parser.add_argument('--measure-warm-metadata', action='store_true', help='prime and measure repeated metadata calls with the immutable cache enabled')
    parser.add_argument('--pack-max-blocks', type=positive_int, help='Lower the pack block limit to force multi-pack service windows (for example 4)')
    parser.add_argument('--index-encoding', choices=['json', 'binary'], help='archive_index_encoding of the service (default: omitted, which is binary)')
    args = parser.parse_args()
    if args.pack_max_blocks and args.pack_max_blocks > 100000:
        parser.error('--pack-max-blocks must be at most 100000')
    work = args.workdir or Path(tempfile.mkdtemp(prefix='vmtier-serve-e2e-'))
    if work.exists() and any(work.iterdir()):
        parser.error('--workdir must be new or empty; existing evidence is preserved')
    work.mkdir(parents=True, exist_ok=True)
    print(f'Artifacts: {work}', flush=True)
    run(work, args)


if __name__ == '__main__':
    main()
