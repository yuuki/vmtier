#!/usr/bin/env python3
"""Disposable PostgreSQL/S3/HAProxy HA-runtime qualification with stock VM.

Requires VMTIER_TEST_POSTGRES_DSN (a disposable loopback PostgreSQL database),
psql, HAProxy, Moto and the four prebuilt VM/vmtier binaries. Only an isolated,
random schema is created/dropped. The outer HAProxy models an external stable
L4 load balancer; this test does not qualify that load balancer's own redundancy.
"""
import argparse
import concurrent.futures
import csv
import datetime
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import uuid

from blob_outage import assert_running_blob_failure
from e2e_common import (
    ROOT,
    Cluster,
    Processes,
    api,
    assert_stream_totals,
    check_metadata,
    compare,
    coverage_ranges,
    expressions,
    fixture,
    fixture_horizon,
    free_port,
    metrics,
    moto_version,
    positive_int,
    provenance,
    rebuild_hot_recent,
    remote_write,
    start_moto_bucket,
)
from e2e_serve import ControlledSource, snapshot, start_tiered_select, wait_ready
from s3_compat_proxy import S3CompatibilityProxy


class ObservedS3Proxy(S3CompatibilityProxy):
    """Observe actual HTTP attempts, including SDK retries, at the bucket edge."""
    def __init__(self, endpoint):
        super().__init__(endpoint)
        self.attempt_times = []
        self.inflight = self.peak_inflight = 0
        original = self.server.RequestHandlerClass
        owner = self

        class Handler(original):
            def _observed(self):
                with owner.lock:
                    owner.attempt_times.append(time.monotonic())
                    owner.inflight += 1
                    owner.peak_inflight = max(owner.peak_inflight, owner.inflight)
                try:
                    self._forward()
                finally:
                    with owner.lock:
                        owner.inflight -= 1
            do_GET = do_PUT = do_HEAD = do_DELETE = do_POST = _observed

        self.server.RequestHandlerClass = Handler

    def admission_measurement(self):
        with self.lock:
            times, peak = list(self.attempt_times), self.peak_inflight
        left = maximum = 0
        for right, stamp in enumerate(times):
            while stamp - times[left] >= 1:
                left += 1
            maximum = max(maximum, right - left + 1)
        return {'observed_http_attempts': len(times), 'peak_proxy_inflight': peak,
                'max_attempts_in_sliding_second': maximum}


def executable(name, env_name, fallback):
    result = os.environ.get(env_name) or shutil.which(name)
    if not result and Path(fallback).is_file():
        result = fallback
    if not result:
        raise RuntimeError(f'Install {name} or set {env_name}')
    return result


def wait_until(predicate, label, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            value = predicate()
        except ConnectionRefusedError:
            value = False
        if value:
            return value
        time.sleep(.1)
    raise AssertionError(f'Timed out waiting for {label}')


def recover_query(expected, fn, label, timeout=20):
    began, failures = time.monotonic(), 0
    while True:
        try:
            actual = fn()
        except urllib.error.HTTPError as error:
            # Only transport/query errors may be retried. A successful partial
            # or numerically incorrect result is always an immediate failure.
            if error.code < 500 or time.monotonic() - began >= timeout:
                raise
            failures += 1
            time.sleep(.1)
            continue
        compare(expected, actual, label)
        return {'seconds': time.monotonic() - began, 'http_failures_before_recovery': failures}


def write_proxy(path, listen, backends, health_ports=None):
    stats_port = free_port()
    lines = ['global', '  maxconn 256', '  nbthread 1', f'  stats socket ipv4@127.0.0.1:{stats_port} level user', 'defaults', '  mode tcp',
             '  timeout connect 1s', '  timeout check 3s', '  timeout client 60s', '  timeout server 60s',
             'frontend cold', f'  bind 127.0.0.1:{listen}', '  default_backend gateways',
             'backend gateways', '  balance first']
    if health_ports:
        lines += ['  option httpchk GET /serving', '  http-check expect status 200']
    for i, port in enumerate(backends):
        health = f' port {health_ports[i]}' if health_ports else ''
        lines.append(f'  server node{i} 127.0.0.1:{port} check{health} inter 1s fall 2 rise 1 on-marked-down shutdown-sessions')
    path.write_text('\n'.join(lines) + '\n')
    return stats_port


def proxy_stats(port):
    with socket.create_connection(('127.0.0.1', port), timeout=3) as connection:
        connection.sendall(b'show stat\n')
        chunks = []
        while True:
            chunk = connection.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
    return {row['svname']: row for row in csv.DictReader(io.StringIO(b''.join(chunks).decode().lstrip('# ')))
            if row['# pxname' if '# pxname' in row else 'pxname'] == 'gateways'}


def normalized_catalog(value):
    """Compare portable metadata; backend row IDs/schema/authority ID differ."""
    state = value['state']
    windows = []
    for window in sorted(value['windows'] or [], key=lambda row: row['generation']):
        refs = [{key: val for key, val in ref.items() if key != 'window_id'}
                for ref in sorted(value['packs'] or [], key=lambda row: row['ordinal'])
                if ref['window_id'] == window['id']]
        windows.append({**{key: val for key, val in window.items() if key != 'id'}, 'packs': refs})
    return {'vm_version': state['vm_version'], 'generation': state['generation'],
            'contract': json.loads(state['contract_json']), 'blob': json.loads(state['blob_json']),
            'coverage': sorted(value['coverage'], key=lambda row: (row['tenant'], row['source_id'])),
            'windows': windows}


def assert_fixture_layout(windows, total_packs, start, boundary, window_ms,
                          tenants, empty_tenant=None, require_multiple=False):
    """Assert complete logical coverage independently of physical pack rotation."""
    expected = {(tenant, 'hot', stamp) for tenant in tenants
                for stamp in range(start, boundary, window_ms)}
    actual = [(window['tenant'], window['source_id'], window['start_ms']) for window in windows]
    assert len(actual) == len(expected) and set(actual) == expected, 'incomplete or duplicate fixture windows'
    assert sorted(window['generation'] for window in windows) == list(range(1, len(expected) + 1)), 'noncontiguous publication generations'
    empty = 0
    counts = []
    for window in windows:
        assert window['end_ms'] == window['start_ms'] + window_ms, 'incorrect logical window end'
        count = window['pack_count']
        if window['tenant'] == empty_tenant and window['start_ms'] == start:
            assert count == 0, 'verified empty window acquired payload references'
            empty += 1
        else:
            assert count >= (2 if require_multiple else 1), 'nonempty fixture window did not satisfy pack layout'
        counts.append(count)
    assert sum(counts) == total_packs, 'pack rows differ from committed window counts'
    assert empty == (1 if empty_tenant in tenants else 0)
    return {'windows': len(windows), 'packs': total_packs, 'empty_windows': empty,
            'pack_counts': counts, 'forced_multiple_packs': require_multiple}


class _PostgresE2ERunner:
    def __init__(self, work, args):
        self.work = work
        self.args = args
        self.procs = Processes(work, args.gomaxprocs)
        self.binary = ROOT / '.bin/vmtier'
        self.source = None
        self.proxy = None
        self.schema = 'vmtier_ha_' + uuid.uuid4().hex
        self.created = False
        self.env = {'AWS_ACCESS_KEY_ID': 'vmtier-test', 'AWS_SECRET_ACCESS_KEY': 'vmtier-test-secret'}
        self.report = {
            'architecture': 'PostgreSQL catalog; two fenced serve candidates; two HAProxy gateways behind a stable L4 fixture',
            'started_at_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
            'comparison': 'exact timestamps, labels and numeric strings; no tolerance or partial results',
            'tiered_vm_labels_api_max_duration': args.labels_api_duration,
            'cache_bytes': 0,
            'proxy_health_check': {'interval_seconds': 1, 'timeout_seconds': 3, 'fall': 2, 'rise': 1},
            'limitations': ['single PostgreSQL server, no DB promotion in this harness',
                            'outer L4 fixture is single; production needs a redundant managed LB or fenced VIP',
                            'loopback Moto; no real Sakura/provider qualification',
                            'functional streaming/multipack parity; source fixture buffers export bodies and does not qualify streaming memory bounds'],
            'migrated_sqlite': args.migrate_sqlite, 'checks': [], 'runtime': self.procs.runtime,
        }

    def sql(self, statement, isolated_schema=True):
        result = subprocess.run(
            [self.psql, '-XAt', '-v', 'ON_ERROR_STOP=1', '-d', self.isolated if isolated_schema else self.dsn, '-c', statement],
            capture_output=True, text=True, timeout=15)
        if result.returncode:
            raise AssertionError('PostgreSQL fixture operation failed: ' + result.stderr[-3000:])
        return result.stdout.strip()

    def start_service(self, i, suffix=''):
        return self.procs.start(
            f'serve-{i}{suffix}',
            [self.binary, 'serve', '-config', self.config, '-listen',
             f'127.0.0.1:{self.rpc_ports[i]}', '-http', f'127.0.0.1:{self.http_ports[i]}'],
            f'http://127.0.0.1:{self.http_ports[i]}/health', self.env)

    def leader(self):
        active = [i for i, process in enumerate(self.services) if process.poll() is None and
                  metrics(self.http_ports[i]).get('vmtier_archive_leader') == 1]
        return active[0] + 1 if len(active) == 1 else False

    def state(self):
        return json.loads(self.sql(
            "SELECT json_build_object('generation',(SELECT generation FROM catalog_state),"
            "'coverage',(SELECT json_agg(c ORDER BY tenant,source_id) FROM coverage c),"
            "'window_layout',(SELECT json_agg(w ORDER BY generation) FROM windows w),"
            "'pack_sizes',(SELECT json_agg(json_build_object('window_id',window_id,"
            "'data_bytes',data_bytes,'index_bytes',index_bytes)) FROM packs),"
            "'windows',(SELECT count(*) FROM windows),'packs',(SELECT count(*) FROM packs))"))

    def _init_postgres_and_s3(self):
        self.dsn = os.environ.get('VMTIER_TEST_POSTGRES_DSN', '')
        parsed = urllib.parse.urlsplit(self.dsn)
        if parsed.scheme not in ('postgres', 'postgresql') or parsed.hostname not in ('127.0.0.1', 'localhost', '::1'):
            raise RuntimeError('VMTIER_TEST_POSTGRES_DSN must be an explicit disposable loopback PostgreSQL URI')
        self.psql = executable('psql', 'PSQL', '/workspace/tools/postgres17/root/usr/lib/postgresql/17/bin/psql')
        self.haproxy = executable('haproxy', 'HAPROXY', '/workspace/tools/haproxy/root/usr/sbin/haproxy')
        moto = executable('moto_server', 'MOTO_SERVER', '/workspace/tools/moto-venv/bin/moto_server')
        query = urllib.parse.parse_qs(parsed.query)
        query['options'] = [('-csearch_path=' + self.schema)]
        # search_path is accepted by lib/pq but not libpq/psql as a URI keyword.
        query.pop('search_path', None)
        self.isolated = urllib.parse.urlunsplit(parsed._replace(query=urllib.parse.urlencode(query, doseq=True)))
        self.env['VMTIER_POSTGRES_DSN'] = self.isolated
        self.sql('CREATE SCHEMA ' + self.schema, False)
        self.created = True
        self.report['provenance'] = provenance()
        self.report['provenance']['harness_sha256']['e2e_postgres.py'] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        self.report['environment'] = {'python': platform.python_version(), 'moto': moto_version(moto)}
        self.report['haproxy_version'] = subprocess.check_output([self.haproxy, '-v'], text=True).splitlines()[0]
        bucket = 'vmtier-ha-test'
        endpoint = start_moto_bucket(self.procs, moto, bucket, self.env)
        self.proxy = ObservedS3Proxy(endpoint)
        self.store = {
            'type': 's3', 'endpoint': self.proxy.url, 'region': 'us-east-1', 'bucket': bucket,
            'prefix': 'ha', 'requests_per_second': 80, 'max_concurrent_requests': 8, 'max_queued_requests': 64,
        }

    def _seed_clusters_and_catalog(self):
        self.ref = Cluster(self.procs, 'reference', self.args.replicas)
        self.hot = Cluster(self.procs, 'hot', self.args.replicas)
        self.ref.start('full')
        self.hot.start('full')
        self.horizon = fixture_horizon(int(time.time() * 1000))
        self.start, self.boundary, self.end = (self.horizon[key] for key in ('start_ms', 'boundary_ms', 'end_ms'))
        self.tenants = ['1:2', '7:9']
        for i, tenant in enumerate(self.tenants):
            data = fixture(self.start, self.boundary, self.end, i)
            if self.args.migrate_sqlite and i == 0:
                # A real source-verified empty window must survive migration.
                data = [(labels, [(stamp, value) for stamp, value in samples
                                  if stamp >= self.start + self.horizon['window_ms']]) for labels, samples in data]
            remote_write(self.ref.insert, tenant, data)
            remote_write(self.hot.insert, tenant, data)
        self.ref.flush()
        self.hot.flush()
        self.report['fixture'] = dict(self.horizon, tenants=self.tenants, vm_storage_replicas=self.args.replicas)
        self.report['fixture']['max_pack_blocks'] = self.args.pack_max_blocks or 100000
        self.empty_tenant = self.tenants[0] if self.args.migrate_sqlite else None
        self.source = ControlledSource(self.hot.select)
        self.cfg = {
            'store': self.store, 'catalog': {'type': 'postgres', 'dsn_env': 'VMTIER_POSTGRES_DSN', 'id': 'ha-e2e'},
            'tenants': self.tenants, 'sources': [{'id': 'hot', 'url': self.source.url}],
            'archive_age': f'{self.horizon["archive_age_ms"]}ms', 'hot_retention': '240h', 'lateness': '30m',
            'safety_margin': '30m', 'window': '1h', 'lateness_enforced': True, 'coverage_start_ms': self.start,
            'cache_bytes': 0, 'service': {'archive_interval': '100ms', 'archive_lease_ttl': '3s', 'max_replicas': 2},
        }
        if self.args.pack_max_blocks:
            self.cfg['max_pack_blocks'] = self.args.pack_max_blocks
        self.config = self.work / 'config.json'
        self.config.write_text(json.dumps(self.cfg, indent=2) + '\n')
        self.source_snapshot = None
        if self.args.migrate_sqlite:
            self._import_sqlite_catalog()
        else:
            self.procs.command_stats([self.binary, 'catalog-init', '-backend', 'postgres', '-config', self.config, '-id', 'ha-e2e'],
                                     self.work / 'catalog-init.log', self.env)

    def _import_sqlite_catalog(self):
        self.sqlite_dir = self.work / 'sqlite-source'
        sqlite_config = self.work / 'sqlite-source.json'
        sqlite_cfg = json.loads(json.dumps(self.cfg))
        sqlite_cfg['catalog'] = {'type': 'sqlite', 'path': str(self.sqlite_dir), 'id': 'ha-sqlite-source'}
        sqlite_cfg['service'] = {'archive_interval': '100ms'}
        sqlite_config.write_text(json.dumps(sqlite_cfg, indent=2) + '\n')
        self.procs.command_stats([self.binary, 'catalog-init', '-backend', 'sqlite', '-config', sqlite_config,
                                  '-path', self.sqlite_dir, '-id', 'ha-sqlite-source'],
                                 self.work / 'sqlite-init.log', self.env)
        sqlite_rpc, sqlite_http = free_port(), free_port()
        self.source.unavailable_tenants = {self.tenants[1]}
        self.source.unavailable = False
        sqlite_owner = self.procs.start(
            'sqlite-source',
            [self.binary, 'serve', '-config', sqlite_config,
             '-listen', f'127.0.0.1:{sqlite_rpc}', '-http', f'127.0.0.1:{sqlite_http}'],
            f'http://127.0.0.1:{sqlite_http}/health', self.env)
        wait_until(lambda: snapshot(self.sqlite_dir / 'catalog.db')['state']['generation'] == 3,
                   'SQLite partial-prefix publication')
        self.procs.stop(sqlite_owner)
        assert sqlite_owner.returncode == 0
        self.source_snapshot = snapshot(self.sqlite_dir / 'catalog.db')
        self.source.unavailable = True
        puts_before = self.proxy.snapshot()['put_requests']
        self.procs.command_stats([self.binary, 'catalog-import-postgres', '-config', self.config,
                                  '-from', self.sqlite_dir, '-source-id', 'ha-sqlite-source'],
                                 self.work / 'sqlite-to-postgres-import.log', self.env)
        imported = json.loads(self.sql(
            "SELECT json_build_object('state',(SELECT row_to_json(s) FROM catalog_state s),"
            "'coverage',(SELECT json_agg(c) FROM coverage c),"
            "'windows',(SELECT json_agg(w) FROM windows w),"
            "'packs',(SELECT json_agg(p) FROM packs p))"))
        compare(normalized_catalog(self.source_snapshot), normalized_catalog(imported), 'SQLite import portable metadata')
        assert imported['state']['catalog_id'] == 'ha-e2e' != self.source_snapshot['state']['catalog_id']
        layout = assert_fixture_layout(imported['windows'], len(imported['packs']), self.start, self.boundary,
                                       self.horizon['window_ms'], self.tenants[:1], self.empty_tenant,
                                       bool(self.args.pack_max_blocks))
        assert int(self.sql('SELECT count(*) FROM object_keys')) == 2 * len(imported['packs'])
        self.procs.command_stats([self.binary, 'verify', '-config', self.config],
                                 self.work / 'verify-imported-payloads.log', self.env)
        assert self.proxy.snapshot()['put_requests'] == puts_before
        assert snapshot(self.sqlite_dir / 'catalog.db') == self.source_snapshot
        self.report['migration'] = {
            'source_id': 'ha-sqlite-source', 'destination_id': 'ha-e2e',
            'preserved_generation': 3, 'preserved_windows': 3, 'preserved_packs': layout['packs'],
            'preserved_empty_windows': layout['empty_windows'], 'additional_blob_puts': 0,
            'pack_layout': layout,
            'portable_metadata_equal': True, 'payload_verification': 'passed',
        }
        self.report['checks'].append('stopped SQLite owner imports into a new PostgreSQL identity with identical contract, locator, coverage, digests and refs; verified empty window and payloads preserved without blob PUTs')

    def _verify_archiver_failover(self):
        self.rpc_ports, self.http_ports = [free_port(), free_port()], [free_port(), free_port()]
        self.services = [self.start_service(i) for i in range(2)]
        active = wait_until(self.leader, 'one archiver lease holder') - 1
        self.source.unavailable_tenants = {self.tenants[1]}
        self.source.unavailable = False
        wait_until(lambda: self.state()['generation'] == 3, 'healthy tenant coverage while other source is unavailable')
        before = self.state()
        initial_token = int(self.sql('SELECT token FROM archive_lease'))
        assert before['windows'] == 3
        assert_fixture_layout(before['window_layout'], before['packs'], self.start, self.boundary,
                              self.horizon['window_ms'], self.tenants[:1], self.empty_tenant,
                              bool(self.args.pack_max_blocks))
        # No Cold retention is configured, so every stream starts at the coverage origin.
        compare([{'tenant': tenant, 'source_id': 'hot', 'start_ms': self.start, 'end_ms': self.boundary if i == 0 else self.start}
                 for i, tenant in enumerate(self.tenants)], coverage_ranges(before['coverage']), 'partial stream coverage')
        assert_stream_totals(before['coverage'], before['window_layout'], before['pack_sizes'])
        began = time.monotonic()
        self.services[active].kill()
        self.services[active].wait(timeout=5)
        self.source.unavailable_tenants.clear()
        successor = wait_until(self.leader, 'lease expiry and successor acquisition', 15) - 1
        assert successor != active
        successor_token = int(self.sql('SELECT token FROM archive_lease'))
        assert successor_token > initial_token
        wait_ready(self.services[successor], self.http_ports[successor], self.work)
        assert self.state()['generation'] == 6
        self.report['archiver_takeover'] = {
            'seconds_to_complete_remaining_windows': time.monotonic() - began,
            'generation_before': 3, 'generation_after': 6, 'lease_ttl_seconds': 3,
            'fencing_token_before': initial_token, 'fencing_token_after': successor_token,
        }
        self.report['checks'].append('SIGKILL lease holder during partial coverage; standby acquires expired lease and commits remaining windows exactly once')
        self.services[active] = self.start_service(active, '-restarted')
        for i in range(2):
            wait_ready(self.services[i], self.http_ports[i], self.work)
        self.stable = self.state()
        assert self.stable['windows'] == 6
        self.report['pack_layout'] = assert_fixture_layout(
            self.stable['window_layout'], self.stable['packs'], self.start, self.boundary,
            self.horizon['window_ms'], self.tenants, self.empty_tenant, bool(self.args.pack_max_blocks))
        compare([{'tenant': tenant, 'source_id': 'hot', 'start_ms': self.start, 'end_ms': self.boundary} for tenant in self.tenants],
                coverage_ranges(self.stable['coverage']), 'complete stream coverage')
        # Totals kept across the failover and the second archiver equal the packs.
        assert_stream_totals(self.stable['coverage'], self.stable['window_layout'], self.stable['pack_sizes'])

    def _verify_gateway_and_proxy_failover(self):
        # Separate HAProxy processes give one logical Cold node to vmselect.
        edge_ports, edge_processes, edge_stats = [free_port(), free_port()], [], []
        for i, port in enumerate(edge_ports):
            path = self.work / f'haproxy-edge-{i}.cfg'
            edge_stats.append(write_proxy(path, port, self.rpc_ports, self.http_ports))
            edge_processes.append(self.procs.start(f'haproxy-edge-{i}', [self.haproxy, '-db', '-f', path]))
        self.endpoint_port = free_port()
        front = self.work / 'haproxy-l4-fixture.cfg'
        front_stats = write_proxy(front, self.endpoint_port, edge_ports)
        self.procs.start('haproxy-l4-fixture', [self.haproxy, '-db', '-f', front])
        wait_until(lambda: proxy_stats(front_stats)['node0']['status'] == 'UP' and
                   proxy_stats(edge_stats[0])['node0']['status'] == 'UP', 'preferred proxy and gateway health')
        cold_select = free_port()
        start_tiered_select(self.procs, 'cold-only-select', cold_select, [self.endpoint_port], self.args.labels_api_duration)
        self.baseline_query = {'query': 'cold_only', 'time': (self.boundary - 600000) / 1000, 'timeout': '3s'}
        self.expected = api(self.ref.select, self.tenants[0], 'query', self.baseline_query)
        recover_query(self.expected, lambda: api(cold_select, self.tenants[0], 'query', self.baseline_query), 'initial stable endpoint')
        # Prove both gateway processes can serve the same committed catalog.
        self.direct_selects = []
        for i, rpc in enumerate(self.rpc_ports):
            port = free_port()
            start_tiered_select(self.procs, f'direct-select-{i}', port, [rpc], self.args.labels_api_duration)
            self.direct_selects.append(port)
            compare(self.expected, api(port, self.tenants[0], 'query', self.baseline_query), f'direct gateway {i}')
        self.report['checks'].append('both read gateways return exact Cold results from the same catalog through independent RPC connections')

        # Read failover is independent of leader election: HAProxy initially
        # prefers node0. Kill that gateway while stock-vmselect has live pools.
        before_gateway_requests = metrics(self.http_ports[0]).get('vmtier_query_requests_total', 0)
        compare(self.expected, api(cold_select, self.tenants[0], 'query', self.baseline_query), 'preferred gateway before failure')
        assert metrics(self.http_ports[0]).get('vmtier_query_requests_total', 0) > before_gateway_requests
        self.services[0].kill()
        self.services[0].wait(timeout=5)
        self.report['gateway_failover'] = recover_query(
            self.expected, lambda: api(cold_select, self.tenants[0], 'query', self.baseline_query), 'gateway loss')
        wait_until(lambda: self.leader() == 2, 'surviving gateway holds archive lease', 15)
        assert self.state() == self.stable
        self.report['checks'].append('stock-vmselect reconnects to the surviving gateway at the unchanged Cold endpoint; coverage is unchanged')
        assert int(proxy_stats(front_stats)['node0']['scur']) > 0, 'proxy failure must interrupt a live client path'
        edge_processes[0].kill()
        edge_processes[0].wait(timeout=5)
        self.report['proxy_failover'] = recover_query(
            self.expected, lambda: api(cold_select, self.tenants[0], 'query', self.baseline_query), 'HAProxy instance loss')
        self.report['checks'].append('loss of one HAProxy instance recovers through the second proxy behind the stable L4 fixture')
        self.services[0] = self.start_service(0, '-reader-returned')
        wait_ready(self.services[0], self.http_ports[0], self.work)

    def _verify_differential_and_metadata(self):
        rebuild_hot_recent(self.hot, self.tenants, self.start, self.boundary, self.end, verify_empty=False)
        top = free_port()
        start_tiered_select(self.procs, 'tiered-select', top,
                            self.hot.storage_read + [self.endpoint_port], self.args.labels_api_duration)
        count = 0
        for tenant in self.tenants:
            for label, (lo, hi) in {'cold': (self.start + 600000, self.boundary - 600000),
                                    'hot': (self.boundary + 600000, self.end),
                                    'boundary': (self.boundary - 900000, self.boundary + 900000)}.items():
                for expression in expressions(self.boundary):
                    for method, params in [('query_range', {'query': expression, 'start': lo / 1000, 'end': hi / 1000, 'step': '60s'}),
                                           ('query', {'query': expression, 'time': hi / 1000})]:
                        compare(api(self.ref.select, tenant, method, params), api(top, tenant, method, params),
                                f'{tenant} {label} {method} {expression}')
                        count += 1
        assert count == 360
        self.diff_count = count
        self.report['differential_checks'] = count
        # A dedicated tiered client pins the gateway whose counters are sampled;
        # the public endpoint can retain pools to either healthy gateway.
        metadata_select = free_port()
        start_tiered_select(self.procs, 'metadata-select', metadata_select,
                            self.hot.storage_read + [self.rpc_ports[1]], self.args.labels_api_duration)
        self.report['metadata_measurements'] = []
        check_metadata(self.ref.select, metadata_select, self.http_ports[1], self.tenants, self.start, self.end,
                       'uncached', self.cfg['cache_bytes'], self.report['metadata_measurements'])
        for tenant in self.tenants:
            for path in ('labels', 'label/cold_label/values', 'label/__name__/values', 'series'):
                params = {'start': self.start / 1000, 'end': self.end / 1000, 'match[]': '{__name__!=""}'}
                expected_meta, actual = api(self.ref.select, tenant, path, params), api(top, tenant, path, params)
                if expected_meta and isinstance(expected_meta[0], str):
                    expected_meta, actual = sorted(expected_meta), sorted(actual)
                compare(expected_meta, actual, f'{tenant} stable endpoint metadata {path}')
        self.report['checks'].append('360 exact Cold/Hot/boundary queries and both tenants metadata match full-data reference after gateway/proxy failover')

    def _verify_s3_budget_and_finalize(self):
        for port in self.direct_selects:
            recover_query(self.expected, lambda port=port: api(port, self.tenants[0], 'query', self.baseline_query),
                          'direct RPC pool after restart')
        before_attempts = [metrics(port).get('vmtier_s3_attempts_total', 0) for port in self.http_ports]
        before_proxy = self.proxy.snapshot()
        self.proxy.unavailable.set()
        try:
            def failing_query(i):
                return assert_running_blob_failure(
                    lambda: api(self.direct_selects[i], self.tenants[0], 'query', dict(self.baseline_query, timeout='8s')),
                    self.services[i], lambda: metrics(self.http_ports[i]), 'VMTierInjectedBlobOutage')
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                outage_evidence = list(pool.map(failing_query, range(2)))
        finally:
            self.proxy.unavailable.clear()
        attempted = [metrics(port).get('vmtier_s3_attempts_total', 0) - before_attempts[i]
                     for i, port in enumerate(self.http_ports)]
        failed_gets = self.proxy.snapshot()['unavailable_get_requests'] - before_proxy['unavailable_get_requests']
        assert all(value >= 2 for value in attempted), f'SDK retries not observed for both clients: {attempted}'
        assert sum(attempted) == failed_gets, (attempted, failed_gets)
        for port in self.direct_selects:
            compare(self.expected, api(port, self.tenants[0], 'query', self.baseline_query), 'S3 recovery')
        observation = self.proxy.admission_measurement()
        # Proxy handler completion can trail body delivery very briefly. Allow
        # two handlers of measurement skew. These are observed workload bounds;
        # config unit tests independently verify static per-process division.
        assert observation['peak_proxy_inflight'] <= self.store['max_concurrent_requests'] + 2, observation
        assert observation['max_attempts_in_sliding_second'] <= (
            self.store['requests_per_second'] + self.store['max_concurrent_requests'] + 2), observation
        self.report['s3_budget'] = {
            'cluster': {k: self.store[k] for k in ('requests_per_second', 'max_concurrent_requests', 'max_queued_requests')},
            'max_replicas': 2,
            'per_process': {'requests_per_second': 40, 'max_concurrent_requests': 4, 'max_queued_requests': 32},
            'outage_attempts_per_process_including_retries': attempted, 'proxy_failed_gets': failed_gets,
            'outage_queries': outage_evidence,
            'scope': 'observed workload bounds, not a saturation proof; static allocation is also covered by config tests',
            'measurement_tolerance': '2 handler completions for concurrency; concurrency+2 arrivals for one-second transport jitter',
            **observation,
        }
        self.report['checks'].append('both candidates S3 retries pass transport admission; summed admitted attempts equal observed failed GETs and aggregate observed rate/concurrency stay within stated bounds')
        assert self.state() == self.stable
        if self.args.migrate_sqlite:
            assert snapshot(self.sqlite_dir / 'catalog.db') == self.source_snapshot
            self.report['migration']['source_unchanged_after_postgres_advance'] = True
            self.report['migration']['post_cutover_differential_checks'] = self.diff_count
            self.report['checks'].append('PostgreSQL catch-up and exact queries succeed after Hot old data removal; stopped SQLite source remains unchanged')
        self.report['catalog'] = self.stable
        self.report['s3_compatibility_proxy'] = self.proxy.snapshot()
        assert self.report['s3_compatibility_proxy']['conditional_requests_rejected'] == 0
        assert self.report['s3_compatibility_proxy']['bad_content_md5'] == 0
        assert int(time.time() * 1000) < self.horizon['next_eligible_at_ms']
        self.report['status'] = 'passed'

    def run(self):
        try:
            self._init_postgres_and_s3()
            self._seed_clusters_and_catalog()
            self._verify_archiver_failover()
            self._verify_gateway_and_proxy_failover()
            self._verify_differential_and_metadata()
            self._verify_s3_budget_and_finalize()
        except Exception as error:
            self.report['status'], self.report['failure'] = 'failed', str(error)
            if isinstance(error, urllib.error.HTTPError):
                self.report['failure_http'] = {
                    'status': error.code, 'url': error.url,
                    'body': error.read().decode(errors='replace'),
                }
            raise
        finally:
            self.procs.close()
            if self.source:
                self.source.close()
            if self.proxy:
                self.proxy.close()
            if self.created:
                try:
                    self.sql('DROP SCHEMA ' + self.schema + ' CASCADE', False)
                except Exception as error:
                    self.report['cleanup_failure'] = str(error)
                    self.report['status'] = 'failed'
            self.report['recorded_at_utc'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            (self.work / 'results.json').write_text(json.dumps(self.report, indent=2, sort_keys=True) + '\n')
            print(json.dumps({k: v for k, v in self.report.items() if k not in ('runtime', 'provenance')}, indent=2))
            if 'cleanup_failure' in self.report and 'failure' not in self.report:
                raise RuntimeError('Test schema cleanup failed; see results.json')


def run(work, args):
    _PostgresE2ERunner(work, args).run()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workdir', type=Path)
    parser.add_argument('--migrate-sqlite', action='store_true', help='archive and stop SQLite, import metadata, then qualify the PostgreSQL cutover')
    parser.add_argument('--replicas', choices=(1, 2), default=1, type=int, help='Hot/reference VM storage replication')
    parser.add_argument('--gomaxprocs', type=positive_int)
    parser.add_argument('--labels-api-duration', choices=('5s', '30s'), default='30s', help='stock tiered vmselect labels API deadline')
    parser.add_argument('--pack-max-blocks', type=positive_int, help='Force physical pack rotation (for example 4), while preserving logical windows')
    args = parser.parse_args()
    if args.pack_max_blocks and args.pack_max_blocks > 100000:
        parser.error('--pack-max-blocks must be at most 100000')
    work = (args.workdir or Path(tempfile.mkdtemp(prefix='vmtier-postgres-e2e-'))).resolve()
    if work.exists() and any(work.iterdir()):
        parser.error('--workdir must be new or empty')
    work.mkdir(parents=True, exist_ok=True)
    print(f'Artifacts: {work}', flush=True)
    run(work, args)


if __name__ == '__main__':
    main()
