#!/usr/bin/env python3
"""Offline backup/restore recovery and process-crash checks against stock VM.

Only disposable loopback processes and local objects are used. The expired-source
case reconstructs an empty Hot fixture; it is not natural VM retention expiry.
"""
import argparse
import datetime
import hashlib
import http.server
import json
from pathlib import Path
import platform
import signal
import threading
import time
import urllib.error
import urllib.parse

from e2e_common import (
    HTTP,
    ROOT,
    Cluster,
    Processes,
    api,
    assert_stream_totals,
    compare,
    coverage_ranges,
    expressions,
    fixture,
    free_port,
    positive_int,
    provenance,
    remote_write,
    request,
    start_select,
)
from e2e_serve import snapshot, wait_ready


class RecoverySource:
    """Pause the independent raw oracle after native packs have been uploaded."""
    def __init__(self, hot_port):
        self.pause_raw = False
        self.started, self.release = threading.Event(), threading.Event()
        self.requests = []
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                owner.requests.append(self.path)
                query = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                if owner.pause_raw and query.get('query', [''])[0].startswith('{__name__!="" or __name__=""}['):
                    owner.pause_raw = False
                    owner.started.set()
                    if not owner.release.wait(60):
                        return
                try:
                    with HTTP.open(f'http://127.0.0.1:{hot_port}' + self.path, timeout=30) as upstream:
                        body = upstream.read()
                        self.send_response(upstream.status)
                        self.send_header('Content-Type', upstream.headers.get('Content-Type', ''))
                        self.send_header('Content-Length', str(len(body)))
                        self.end_headers()
                        self.wfile.write(body)
                except urllib.error.HTTPError as error:
                    self.send_response(error.code)
                    self.end_headers()
                    self.wfile.write(error.read())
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


def object_manifest(directory):
    # Record stat identity as well as content: backup and restore must not
    # rewrite identical bytes either. This is local-fixture evidence, not an S3
    # LIST recovery path.
    return {str(path.relative_to(directory)): {
        'bytes': path.stat().st_size, 'mtime_ns': path.stat().st_mtime_ns,
        'inode': path.stat().st_ino, 'sha256': hashlib.sha256(path.read_bytes()).hexdigest()}
        for path in sorted(directory.rglob('*')) if path.is_file()}


def write_config(work, name, cfg):
    path = work / (name + '.json')
    path.write_text(json.dumps(cfg, indent=2) + '\n')
    return path


def coverage_failure(fn, expected_status=422):
    """Require the coverage error, not an unrelated connection/query failure."""
    try:
        fn()
    except urllib.error.HTTPError as error:
        body = error.read().decode()
        assert error.code == expected_status, (error.code, body)
        assert 'unarchived required interval' in body, body
        return {'http_status': error.code, 'body': body}
    raise AssertionError('missing suffix unexpectedly returned successfully')


def readiness_failure(port):
    try:
        request(f'http://127.0.0.1:{port}/ready')
    except urllib.error.HTTPError as error:
        body = error.read().decode()
        assert error.code == 503 and 'archive coverage' in body and 'required' in body, (error.code, body)
        return {'http_status': error.code, 'body': body}
    raise AssertionError('missing suffix unexpectedly became ready')


class _RecoveryE2ERunner:
    def __init__(self, work, args):
        self.work = work.resolve()
        self.args = args
        self.procs = Processes(self.work, args.gomaxprocs)
        self.binary = ROOT / '.bin/vmtier'
        self.source = None
        self.hour = 3600000
        self.tenants = ['1:2', '7:9']
        self.report = {
            'started_at_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
            'status': 'running', 'backend': 'local', 'replicas': args.replicas,
            'vm_revision': '02bcbd7e56a1d341b31dfb74d96d631e8df323f7',
            'comparison': 'exact labels, timestamps and numeric strings; no tolerance',
            'checks': [], 'runtime': self.procs.runtime, 'differential_checks': {},
            'limitations': ['loopback local filesystem; no real provider',
                            'SIGKILL is not physical power-loss durability',
                            'expired-source absence is reconstructed, not natural VM retention expiry'],
        }

    def command(self, label, cmd_args):
        return self.procs.command_stats([self.binary, *cmd_args], self.work / (label + '.log'))

    def stop(self, process):
        self.procs.stop(process)
        assert process.returncode == 0, f'unclean shutdown: {process.returncode}'

    def start_serve(self, label, config, ready=True):
        rpc, http = free_port(), free_port()
        process = self.procs.start(
            label,
            [self.binary, 'serve', '-config', config, '-listen', f'127.0.0.1:{rpc}', '-http', f'127.0.0.1:{http}'],
            f'http://127.0.0.1:{http}/health')
        if ready:
            wait_ready(process, http, self.work)
        return process, rpc, http

    def compare_stage(self, label, cold, tiered, split):
        count = 0
        for tenant in self.tenants:
            for interval, port, lo, hi in [('cold', cold, self.start + 600000, split - 600000),
                                           ('boundary', tiered, split - 900000, split + 900000)]:
                # The Cold-only frontend cannot answer an explicit @ at
                # the first Hot millisecond; keep that expression inside
                # the archived interval, while the tiered case spans it.
                for expr in expressions(split - 600000 if interval == 'cold' else split):
                    params = {'query': expr, 'start': lo / 1000, 'end': hi / 1000, 'step': '60s'}
                    expected = api(self.ref.select, tenant, 'query_range', params)
                    compare(expected, api(port, tenant, 'query_range', params), f'{label} {tenant} {interval} {expr}')
                    count += 1
        self.report['differential_checks'][label] = count

    def _seed_clusters_and_original_catalog(self):
        self.report['provenance'] = provenance()
        self.report['provenance']['harness_sha256']['e2e_recovery.py'] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
        self.report['environment'] = {
            'os': platform.platform(), 'python': platform.python_version(),
            'scope': 'disposable managed container; stock VM memory.allowedBytes=128MiB per process',
        }
        self.ref = Cluster(self.procs, 'reference', self.args.replicas)
        self.hot = Cluster(self.procs, 'hot', self.args.replicas)
        self.ref.start('full')
        self.hot.start('full')
        floor = int(time.time() * 1000) // self.hour * self.hour
        self.start, self.boundary, self.end = floor - 6 * self.hour, floor - 3 * self.hour, floor - self.hour
        samples = 0
        for i, tenant in enumerate(self.tenants):
            data = fixture(self.start, self.boundary, self.end, i)
            samples += remote_write(self.ref.insert, tenant, data)
            remote_write(self.hot.insert, tenant, data)
        self.ref.flush()
        self.hot.flush()
        self.source = RecoverySource(self.hot.select)
        # A real wall-clock boundary makes the old backup stale during this run.
        # No production clock override or mutable archive contract is involved.
        created = int(time.time() * 1000)
        self.next_eligible = created + self.args.rollover_delay * 1000
        age = self.next_eligible - self.boundary - self.hour
        self.report['fixture'] = {
            'tenants': self.tenants, 'series_per_tenant': 16, 'input_samples': samples,
            'start_ms': self.start, 'initial_boundary_ms': self.boundary, 'end_ms': self.end,
            'window_ms': self.hour, 'archive_age_ms': age,
            'next_eligible_at_ms': self.next_eligible, 'configured_hot_retention_ms': 240 * self.hour,
            'stock_hot_retention': '30d', 'dedup_interval': '1ms', 'result_cache': 'disabled',
        }
        self.objects = self.work / 'objects'
        self.original_dir, self.original_id = self.work / 'original', 'recovery-original-sqlite'
        self.service_cfg = {
            'store': {'type': 'local', 'path': str(self.objects)},
            'catalog': {'type': 'sqlite', 'path': str(self.original_dir), 'id': self.original_id},
            'tenants': self.tenants, 'sources': [{'id': 'hot', 'url': self.source.url}],
            'archive_age': f'{age}ms', 'hot_retention': '240h', 'lateness': '30m',
            'safety_margin': '30m', 'window': '1h', 'lateness_enforced': True,
            'coverage_start_ms': self.start, 'service': {'archive_interval': '100ms'},
        }
        self.original_config = write_config(self.work, 'original-config', self.service_cfg)
        self.command('catalog-init', ['catalog', 'init', '-config', self.original_config])

    def _verify_original_archive_and_backup(self):
        # The service archives the three windows that are eligible now for
        # both tenants; the fourth becomes eligible at next_eligible.
        process, rpc, _ = self.start_serve('serve-original', self.original_config)
        self.original = snapshot(self.original_dir / 'catalog.db')
        assert self.original['state']['generation'] == len(self.original['windows']) == 6
        assert all(row['end_ms'] == self.boundary for row in self.original['coverage'])
        assert_stream_totals(self.original['coverage'], self.original['windows'], self.original['packs'])
        cold, top = free_port(), free_port()
        start_select(self.procs, 'original-cold-select', cold, [rpc])
        start_select(self.procs, 'original-tiered-select', top, self.hot.storage_read + [rpc])
        self.compare_stage('original-before-backup', cold, top, self.boundary)
        self.stop(process)
        assert snapshot(self.original_dir / 'catalog.db') == self.original
        before_objects = object_manifest(self.objects)
        self.backup_at = time.time()
        self.backup = self.work / 'backup'
        self.command('catalog-backup', ['catalog', 'backup', '-config', self.original_config, '-out', self.backup])
        assert int(time.time() * 1000) < self.next_eligible, 'fixture rollover occurred before the initial backup; increase --rollover-delay'
        assert object_manifest(self.objects) == before_objects
        assert snapshot(self.original_dir / 'catalog.db') == self.original
        self.report['original'] = {
            'id': self.original_id, 'generation': self.original['state']['generation'],
            'coverage': self.original['coverage'], 'unchanged_objects': before_objects,
            'owner_stopped_before_backup': True,
        }
        self.report['checks'].append('serve archives the eligible windows; Cold and boundary results match stock reference; offline backup of the stopped catalog changes no object byte/stat and no catalog row')

    def _verify_backup_restore_and_crash_recovery(self):
        process, _, http = self.start_serve('serve-original-advancing', self.original_config)
        # Poll real time in short increments; the first eligible suffix is one
        # extra hour per tenant, while the archived contract remains unchanged.
        while int(time.time() * 1000) <= self.next_eligible:
            assert process.poll() is None
            time.sleep(.1)
        wait_ready(process, http, self.work)
        advanced = snapshot(self.original_dir / 'catalog.db')
        assert advanced['state']['generation'] == 8
        assert all(row['end_ms'] == self.boundary + self.hour for row in advanced['coverage'])
        self.stop(process)
        old_owner_stopped = time.monotonic()
        restored_dir, restored_id = self.work / 'restored', 'recovery-restored-sqlite'
        # The restore creates the catalog that this configuration names.
        restored_config = write_config(
            self.work, 'restored-config',
            dict(self.service_cfg, catalog={'type': 'sqlite', 'path': str(restored_dir), 'id': restored_id}))
        self.command('catalog-restore', ['catalog', 'restore', '-config', restored_config, '-backup', self.backup])
        restored = snapshot(restored_dir / 'catalog.db')
        assert restored['state']['catalog_id'] == restored_id != self.original_id
        assert restored['coverage'] == self.original['coverage'] and restored['windows'] == self.original['windows']
        assert restored['packs'] == self.original['packs']
        recovery_started = time.monotonic()
        self.source.pause_raw = True
        before_crash_objects = object_manifest(self.objects)
        process, rpc, http = self.start_serve('serve-restored-precommit', restored_config, ready=False)
        assert self.source.started.wait(15), 'raw verification did not pause'
        staged = object_manifest(self.objects)
        orphan_keys = sorted(set(staged) - set(before_crash_objects))
        assert len(orphan_keys) >= 2, 'no pack and index staged before raw verification'
        assert snapshot(restored_dir / 'catalog.db') == restored
        missing_ready_error = readiness_failure(http)
        missing_select = free_port()
        start_select(self.procs, 'missing-suffix-select', missing_select, [rpc])
        missing_suffix_error = coverage_failure(lambda: api(
            missing_select, self.tenants[0], 'query',
            {'query': 'temperature', 'time': (self.boundary + 600000) / 1000}))
        process.kill()
        process.wait(timeout=10)
        assert process.returncode == -signal.SIGKILL
        assert snapshot(restored_dir / 'catalog.db') == restored
        self.source.release.set()
        self.report['precommit_crash'] = {
            'signal': 'SIGKILL', 'exit_code': process.returncode,
            'phase': 'native packs uploaded/read back; independent raw verification response blocked',
            'generation_before': restored['state']['generation'],
            'generation_after': snapshot(restored_dir / 'catalog.db')['state']['generation'],
            'unpublished_object_keys': orphan_keys, 'missing_suffix_error': missing_suffix_error,
            'readiness_error': missing_ready_error,
        }
        process, rpc, http = self.start_serve('serve-restored-catchup', restored_config)
        recovered = snapshot(restored_dir / 'catalog.db')
        # The catch-up re-archives the missing window from Hot; its packs, and
        # so its stream's totals, need not repeat the first archive's bytes.
        assert coverage_ranges(recovered['coverage']) == coverage_ranges(advanced['coverage'])
        assert_stream_totals(recovered['coverage'], recovered['windows'], recovered['packs'])
        assert recovered['state']['generation'] == 8
        published = {row[field] for row in recovered['packs'] for field in ('data_key', 'index_key')}
        assert not published.intersection(orphan_keys)
        assert set(object_manifest(self.objects)).issuperset(orphan_keys), 'fixture must preserve ignored orphans'
        self.report['recovery'] = {
            'backup_age_seconds': time.time() - self.backup_at,
            'backup_generation': self.original['state']['generation'],
            'original_advanced_generation': advanced['state']['generation'],
            'restored_generation': recovered['state']['generation'],
            'old_id': self.original_id, 'new_id': restored_id,
            'catchup_seconds_including_crash': time.monotonic() - recovery_started,
            'downtime_seconds': time.monotonic() - old_owner_stopped,
            'missing_stream_windows': 2, 'missing_interval_ms_per_tenant': self.hour,
            'configured_retention_headroom_seconds_at_restart': (self.boundary + 240 * self.hour - int(time.time() * 1000)) / 1000,
            'old_owner_stopped_before_restore': True, 'coverage': recovered['coverage'],
        }
        cold, top = free_port(), free_port()
        start_select(self.procs, 'restored-cold-select', cold, [rpc])
        start_select(self.procs, 'restored-tiered-select', top, self.hot.storage_read + [rpc])
        self.compare_stage('restored-after-catchup', cold, top, self.boundary + self.hour)
        requests_before = len(self.source.requests)
        process.kill()
        process.wait(timeout=10)
        assert process.returncode == -signal.SIGKILL
        process, rpc, http = self.start_serve('serve-committed-restart', restored_config)
        assert snapshot(restored_dir / 'catalog.db') == recovered
        assert len(self.source.requests) == requests_before
        cold, top = free_port(), free_port()
        start_select(self.procs, 'committed-cold-select', cold, [rpc])
        start_select(self.procs, 'committed-tiered-select', top, self.hot.storage_read + [rpc])
        self.compare_stage('committed-after-sigkill', cold, top, self.boundary + self.hour)
        assert len(self.source.requests) == requests_before
        self.stop(process)
        self.report['committed_crash'] = {
            'signal': 'SIGKILL', 'generation_after_restart': recovered['state']['generation'],
            'source_requests_after_restart': len(self.source.requests) - requests_before,
            'catalog_snapshot_unchanged': True,
        }
        self.report['checks'].append('older offline backup restores under a new ID; readiness and missing-suffix queries fail until exact Hot-retained catch-up')
        self.report['checks'].append('SIGKILL after staging leaves orphan objects unpublished; retry ignores them; committed windows survive SIGKILL and are not re-exported')

    def _verify_expired_backup_refusal(self):
        # Short-window negative fixture: real elapsed policy time, followed by
        # an explicitly reconstructed empty Hot. Stock VM cannot expire history
        # naturally on this timescale (its minimum retention is 24h).
        expired_start = int(time.time()) * 1000 - 5000
        expired_tenant = '55:8'
        remote_write(self.hot.insert, expired_tenant, [({'__name__': 'recovery_probe'}, [(expired_start + 100, 7.0)])])
        self.hot.flush()
        expired_cfg = dict(
            self.service_cfg, tenants=[expired_tenant],
            archive_age='2s', hot_retention='20s', lateness='0s', safety_margin='1s', window='1s',
            coverage_start_ms=expired_start)
        expired_original = self.work / 'expired-original'
        expired_original_config = write_config(
            self.work, 'expired-original-config',
            dict(expired_cfg, catalog={'type': 'sqlite', 'path': str(expired_original), 'id': 'expired-original'}))
        self.command('expired-init', ['catalog', 'init', '-config', expired_original_config])
        # The service archives the probe window and the empty windows after it
        # while Hot still holds them. The backup records where it stopped.
        process, _, _ = self.start_serve('serve-expired-original', expired_original_config)
        self.stop(process)
        expired_coverage = snapshot(expired_original / 'catalog.db')['coverage']
        assert len(expired_coverage) == 1 and expired_coverage[0]['end_ms'] >= expired_start + 1000
        expired_end = expired_coverage[0]['end_ms']
        expired_backup = self.work / 'expired-backup'
        expired_backup_at = time.time()
        self.command('expired-backup', ['catalog', 'backup', '-config', expired_original_config, '-out', expired_backup])
        self.hot.stop()
        self.hot.start('empty-expiry-fixture')
        empty = request(
            f'http://127.0.0.1:{self.hot.select}/select/{expired_tenant}/prometheus/api/v1/export?' +
            urllib.parse.urlencode({'match[]': '{__name__!=""}', 'start': expired_start / 1000, 'end': time.time()})).strip()
        assert not empty
        expiry_deadline = expired_end + 20000 - 1000
        while int(time.time() * 1000) <= expiry_deadline:
            time.sleep(.1)
        expired_restored = self.work / 'expired-restored'
        expired_service_config = write_config(
            self.work, 'expired-restored-config',
            dict(expired_cfg, catalog={'type': 'sqlite', 'path': str(expired_restored), 'id': 'expired-restored'}))
        self.command('expired-restore', ['catalog', 'restore', '-config', expired_service_config, '-backup', expired_backup])
        before_expired = snapshot(expired_restored / 'catalog.db')
        source_requests = len(self.source.requests)
        process, rpc, http = self.start_serve('serve-expired-restored', expired_service_config, ready=False)
        deadline = time.monotonic() + 10
        marker = 'archive start is expired or inside the Hot retention safety margin'
        while marker not in (self.work / 'serve-expired-restored.log').read_text():
            assert process.poll() is None and time.monotonic() < deadline
            time.sleep(.1)
        expired_ready_error = readiness_failure(http)
        expired_select = free_port()
        start_select(self.procs, 'expired-cold-select', expired_select, [rpc])
        # Raw export preserves the requested millisecond interval. Recent
        # instant queries can be shifted by stock vmselect's latency offset.
        expired_suffix_error = coverage_failure(lambda: request(
            f'http://127.0.0.1:{expired_select}/select/{expired_tenant}/prometheus/api/v1/export?' +
            urllib.parse.urlencode({'match[]': 'recovery_probe', 'start': expired_end / 1000,
                                    'end': (expired_end + 1000) / 1000})), expected_status=400)
        assert snapshot(expired_restored / 'catalog.db') == before_expired
        assert len(self.source.requests) == source_requests
        self.stop(process)
        self.report['expired_backup'] = {
            'old_id': 'expired-original', 'new_id': 'expired-restored',
            'backup_age_seconds': time.time() - expired_backup_at,
            'coverage_end_ms': expired_end, 'retention_ms': 20000, 'safety_ms': 1000,
            'retention_safety_deadline_ms': expiry_deadline, 'observed_at_ms': int(time.time() * 1000),
            'headroom_after_safety_seconds': (expiry_deadline - int(time.time() * 1000)) / 1000,
            'generation_before': before_expired['state']['generation'],
            'generation_after': snapshot(expired_restored / 'catalog.db')['state']['generation'],
            'source_requests': len(self.source.requests) - source_requests, 'empty_hot_raw_export_bytes': len(empty),
            'refusal': marker, 'missing_suffix_error': expired_suffix_error, 'readiness_error': expired_ready_error,
            'source_absence_method': 'explicit empty Hot reconstruction; not natural retention expiry',
        }
        self.report['checks'].append('expired restored checkpoint refuses before source requests, stays unready, fails missing-suffix query and preserves coverage')

    def run(self):
        try:
            self._seed_clusters_and_original_catalog()
            self._verify_original_archive_and_backup()
            self._verify_backup_restore_and_crash_recovery()
            self._verify_expired_backup_refusal()
            self.report['status'] = 'passed'
        except Exception as error:
            self.report['status'], self.report['error'] = 'failed', repr(error)
            raise
        finally:
            self.procs.close()
            if self.source:
                self.source.close()
            self.report['finished_at_utc'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            (self.work / 'report.json').write_text(json.dumps(self.report, indent=2, sort_keys=True) + '\n')


def run(work, args):
    _RecoveryE2ERunner(work, args).run()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workdir', type=Path, required=True)
    parser.add_argument('--gomaxprocs', type=positive_int)
    parser.add_argument('--replicas', type=int, choices=[1, 2], default=1)
    parser.add_argument('--rollover-delay', type=positive_int, default=60,
                        help='seconds until a real wall-clock archive eligibility transition')
    args = parser.parse_args()
    args.workdir.mkdir(parents=True, exist_ok=False)
    run(args.workdir, args)
