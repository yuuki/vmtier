#!/usr/bin/env python3
"""Disposable stock-VM integration/differential test. Python standard library only.

The harness creates its own data directories, launches its own processes, and never
connects to production VictoriaMetrics. Logs and measured results stay in --workdir.
"""
import argparse
import datetime
import json
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse

from blob_outage import assert_running_blob_failure, unavailable_blobs
from e2e_common import (  # noqa: F401 - re-exported for harness scripts and unit tests
    ALLOCATED_PORTS,
    COVERAGE_RANGE_COLUMNS,
    HTTP,
    ROOT,
    STALE,
    Cluster,
    Processes,
    SourceProxy,
    api,
    assert_cold_delete_unsupported,
    assert_cold_excludes_young,
    assert_no_legacy_catalog,
    assert_stream_totals,
    check_metadata,
    check_required_binaries,
    command_stats,
    compare,
    coverage_ranges,
    expressions,
    field,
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
    snappy_literal,
    start_moto_bucket,
    start_select,
    summarize_timings,
    test_s3_request,
    timed,
    varint,
)
from s3_compat_proxy import S3CompatibilityProxy

RANGE_KEY = 'vmtier_object_range_requests_total'
BYTE_KEY = 'vmtier_object_download_bytes_total'


def check_vm_only(work, replicas, gomaxprocs=None):
    procs = Processes(work, gomaxprocs)
    try:
        cluster = Cluster(procs, 'fixture-validation', replicas)
        cluster.start('full')
        now = int(time.time()) // 3600 * 3600000
        start, boundary, end = now - 6 * 3600000, now - 3 * 3600000, now - 3600000
        counts = {}
        for i, tenant in enumerate(['1:2', '7:9']):
            counts[tenant] = remote_write(cluster.insert, tenant, fixture(start, boundary, end, i))
        cluster.flush()
        result = api(cluster.select, '1:2', 'query', {'query': 'cold_only', 'time': (start + 3600000) / 1000})
        assert result['result'], result
        native = request(f'http://127.0.0.1:{cluster.select}/select/1:2/prometheus/api/v1/export/native?' +
                         urllib.parse.urlencode({'match[]': '{__name__!=""}', 'start': start / 1000,
                                                 'end': (boundary - 1) / 1000}))
        (work / 'spike.native').write_bytes(native)
        print(json.dumps({'fixture_counts': counts, 'native_bytes': len(native), 'data_start_ms': start,
                          'boundary_ms': boundary, 'data_end_ms': end, 'cold_query': result}, indent=2))
    finally:
        procs.close()
        (work / 'runtime.json').write_text(json.dumps(procs.runtime, indent=2) + '\n')


class _E2ERunner:
    def __init__(self, work, args):
        self.work = work.resolve()
        self.args = args
        self.procs = Processes(self.work, args.gomaxprocs)
        self.bin_path = ROOT / '.bin/vmtier'
        self.tenants = ['1:2', '7:9']
        self.test_env = {'AWS_ACCESS_KEY_ID': 'vmtier-test', 'AWS_SECRET_ACCESS_KEY': 'vmtier-test-secret'}
        self.source_proxy = None
        self.s3_proxy = None
        self.reports = {
            'backend': args.backend, 'replicas': args.replicas,
            'architecture': 'v2: independent persistent catalog authority; ordinary PUT/GET/Range blobs',
            'started_at_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
            'vm_revision': '02bcbd7e56a1d341b31dfb74d96d631e8df323f7',
            'dedup_interval': '1ms', 'vm_result_cache': 'disabled',
            'tiered_vm_labels_api_max_duration': args.labels_api_duration,
            'comparison': 'exact timestamps, labels and numeric strings; no tolerance',
            'checks': [], 'query_timings_ms': {}, 'runtime': self.procs.runtime,
        }

    def start_catalog(self, label):
        return self.procs.start(label, [self.bin_path, 'legacy', 'catalog-server', '-path', self.catalog_path, '-id', self.catalog_id,
                                        '-http', f'127.0.0.1:{self.catalog_port}'],
                                self.catalog_url + '/v1/catalog', self.test_env)

    def catalog_get(self):
        return request(self.catalog_url + '/v1/catalog')

    def start_gateway(self, label):
        return self.procs.start(label, [self.bin_path, 'legacy', 'gateway', '-config', self.cfg_path,
                                        '-listen', f'127.0.0.1:{self.gateway_port}', '-http', f'127.0.0.1:{self.gateway_http}'],
                                f'http://127.0.0.1:{self.gateway_http}/ready', self.test_env)

    def archive(self, config=None, first=None, last=None, label='archive', success=True):
        config = self.cfg_path if config is None else config
        first = self.start if first is None else first
        last = self.boundary if last is None else last
        return self.procs.command_stats(
            [self.bin_path, 'legacy', 'archive', '-config', config, '-start', str(first), '-end', str(last)],
            self.work / f'{label}.log', self.test_env, success)

    def _setup_environment_and_store(self):
        check_required_binaries()
        self.reports['provenance'] = provenance(('e2e.py', 'e2e_common.py', 's3_compat_proxy.py'))
        self.reports['environment'] = {
            'os': platform.freedesktop_os_release().get('PRETTY_NAME', platform.system()),
            'machine': platform.machine(), 'linux_kernel': platform.release(),
            'python': platform.python_version(),
            'logical_cpus_available': len(os.sched_getaffinity(0)),
            'memory_total_gib': int(next(line.split()[1] for line in Path('/proc/meminfo').read_text().splitlines()
                                         if line.startswith('MemTotal:'))) / (1024 ** 2),
            'measurement_scope': 'single managed development container, loopback; no real Sakura/AWS/MinIO service',
            'moto': None,
        }
        go_bin = os.environ.get('GO_BIN') or shutil.which('go')
        if go_bin:
            self.reports['environment']['go'] = subprocess.check_output([go_bin, 'version'], text=True).strip()
        self.horizon = fixture_horizon(int(time.time() * 1000))
        self.start, self.boundary, self.end = (self.horizon[key] for key in ('start_ms', 'boundary_ms', 'end_ms'))
        self.reports['fixture'] = {
            **self.horizon,
            'scrape_interval_ms': 30000, 'tenants': self.tenants,
            'series_per_tenant': 16, 'labels': 'fixed 2 instances, 2 zones; churn old/new',
            'special_cases': ['irregular gaps', 'counter reset', 'stale marker', 'NaN',
                              '+Inf', '-Inf', 'duplicate and conflicting timestamps',
                              'millisecond boundary', 'empty/absent labels'],
        }
        if self.args.backend == 'local':
            self.store = {'type': 'local', 'path': str(self.work / 'objects')}
        else:
            moto = find_moto('Install scripts/requirements-e2e.txt; set MOTO_SERVER to its moto_server')
            self.reports['environment']['moto'] = moto_version(moto)
            bucket = 'vmtier-test'
            endpoint = start_moto_bucket(self.procs, moto, bucket, self.test_env)
            self.s3_proxy = S3CompatibilityProxy(endpoint)
            self.store = {'type': 's3', 'endpoint': self.s3_proxy.url, 'region': 'us-east-1',
                          'bucket': bucket, 'prefix': 'e2e'}
        self.object_get, self.object_set = make_object_ops(self.store, self.args.backend)

    def _setup_catalog_and_clusters(self):
        self.catalog_path = self.work / 'catalog-authority'
        self.catalog_port = free_port()
        self.catalog_url = f'http://127.0.0.1:{self.catalog_port}'
        self.catalog_id = 'vmtier-e2e-authority'
        self.procs.command_stats([self.bin_path, 'legacy', 'init', '-path', self.catalog_path, '-id', self.catalog_id],
                                 self.work / 'catalog-init.log', self.test_env)
        self.catalog_process = self.start_catalog('catalog-service')
        initial_manifest = json.loads(self.catalog_get())
        assert initial_manifest['generation'] == 0 and initial_manifest['id'] == self.catalog_id
        self.reports['catalog_authority'] = {'type': 'independent-http-service', 'id': self.catalog_id,
                                             's3_conditional_writes': False, 's3_etag_required': False}
        self.ref = Cluster(self.procs, 'reference', self.args.replicas)
        self.hot = Cluster(self.procs, 'hot', self.args.replicas)
        self.ref.start('full')
        self.hot.start('full')
        sample_count = 0
        for i, tenant in enumerate(self.tenants):
            fixture_data = fixture(self.start, self.boundary, self.end, i)
            sample_count += remote_write(self.ref.insert, tenant, fixture_data)
            remote_write(self.hot.insert, tenant, fixture_data)
        self.ref.flush()
        self.hot.flush()
        self.reports['fixture']['input_samples'] = sample_count
        for tenant in self.tenants:
            compare(api(self.ref.select, tenant, 'query', {'query': 'cold_only', 'time': (self.boundary - 600000) / 1000}),
                    api(self.hot.select, tenant, 'query', {'query': 'cold_only', 'time': (self.boundary - 600000) / 1000}),
                    'identical initial ingestion')
        self.reports['checks'].append('reference and pre-archive Hot both contain identical old data')
        self.source_proxy = SourceProxy(self.hot.select)
        self.cfg = {
            'store': self.store, 'catalog': {'type': 'http', 'url': self.catalog_url, 'id': self.catalog_id},
            'tenants': self.tenants, 'sources': [{'id': 'hot', 'url': self.source_proxy.url}],
            'archive_age': f"{self.horizon['archive_age_ms']}ms", 'hot_retention': '240h', 'lateness': '30m',
            'safety_margin': '30m', 'window': '1h', 'lateness_enforced': True,
            'coverage_start_ms': self.start,
        }
        self.cfg_path = self.work / 'config.json'
        self.cfg_path.write_text(json.dumps(self.cfg, indent=2))

    def _verify_archive_and_contracts(self):
        invalid_cfg = dict(self.cfg, lateness_enforced=False)
        (self.work / 'invalid.json').write_text(json.dumps(invalid_cfg))
        self.archive(self.work / 'invalid.json', label='invalid-lateness', success=False)
        self.reports['checks'].append('unenforced late-write contract rejected')
        missing_cfg = dict(self.cfg, sources=[{'id': 'hot', 'url': f'http://127.0.0.1:{free_port()}'}])
        (self.work / 'missing-source.json').write_text(json.dumps(missing_cfg))
        self.archive(self.work / 'missing-source.json', label='missing-source', success=False)
        self.reports['checks'].append('unreachable export source rejected before coverage commit')
        self.source_proxy.interrupt = True
        interrupted = self.procs.start('archive-interrupted', [self.bin_path, 'legacy', 'archive', '-config', self.cfg_path,
                                       '-start', str(self.start), '-end', str(self.boundary)], env=self.test_env)
        assert self.source_proxy.started.wait(10), 'Archive never reached injected native stream pause'
        interrupted.kill()
        interrupted.wait(timeout=10)
        self.source_proxy.release.set()
        catalog_before = json.loads(self.catalog_get())
        assert catalog_before['generation'] == 0 and not catalog_before['entries'], 'Interrupted export published coverage'
        self.reports['checks'].append('SIGKILL during native stream leaves no committed coverage; fresh archive resumes')
        self.reports['archive'] = self.archive()
        stats = json.loads((self.work / 'archive.log').read_text().splitlines()[0])
        self.reports['archive'].update(stats)
        self.reports['archive']['samples_per_second'] = stats['samples'] / self.reports['archive']['wall_seconds']
        self.manifest_bytes = self.catalog_get()
        self.manifest = json.loads(self.manifest_bytes)
        total_pack, total_index = 0, 0
        for entry in self.manifest['entries']:
            assert entry['end_ms'] <= self.boundary
            index_bytes = self.object_get(entry['index_key'])
            total_index += len(index_bytes)
            total_pack += len(self.object_get(entry['data_key']))
        self.reports['object_bytes'] = {
            'pack': total_pack, 'index': total_index,
            'catalog_authority_manifest': len(self.manifest_bytes),
            'packs': len(self.manifest['entries']),
        }
        self.procs.command_stats([self.bin_path, 'verify', '-config', self.cfg_path], self.work / 'verify.log', self.test_env)
        self.reports['checks'].append('age-selected native export uploaded, verified and committed')
        self.reports['archive_repeat'] = self.archive(label='archive-repeat')
        assert self.catalog_get() == self.manifest_bytes, 'Replay changed committed catalog'
        self.procs.command_stats([self.bin_path, 'legacy', 'archive', '-config', self.cfg_path], self.work / 'archive-automatic.log', self.test_env)
        assert self.catalog_get() == self.manifest_bytes, 'Automatic scheduler re-exported committed coverage'
        self.procs.command_stats([self.bin_path, 'status', '-config', self.cfg_path], self.work / 'inspect.log', self.test_env)
        self.reports['checks'].append('same archive windows replay safely and verify succeeds')
        shifted_cfg = dict(self.cfg, coverage_start_ms=self.start + 3600000)
        (self.work / 'shifted-origin.json').write_text(json.dumps(shifted_cfg))
        self.archive(self.work / 'shifted-origin.json', first=self.start + 3600000, label='shifted-origin', success=False)
        assert self.catalog_get() == self.manifest_bytes, 'Mismatched coverage origin changed authority'
        self.reports['checks'].append('committed catalog rejects a changed coverage origin instead of masking holes')
        for field_name, changed in [('archive_age', '2h'), ('lateness', '45m')]:
            changed_path = self.work / f'changed-{field_name}.json'
            changed_path.write_text(json.dumps(dict(self.cfg, **{field_name: changed})))
            self.archive(changed_path, label=f'changed-{field_name}', success=False)
            assert self.catalog_get() == self.manifest_bytes, f'Changed {field_name} mutated committed authority'
        self.reports['checks'].append('committed catalog rejects changes to archive age and allowed lateness')
        assert_no_legacy_catalog(self.object_get)

    def _verify_cold_spike_and_rebuild_hot(self):
        self.gateway_port, self.gateway_http = free_port(), free_port()
        self.gateway_process = self.start_gateway('gateway')
        self.cold_select = free_port()
        start_select(self.procs, 'cold-only-select', self.cold_select, [self.gateway_port])
        params = {'query': 'cold_only', 'time': (self.boundary - 600000) / 1000}
        before = metrics(self.gateway_http)
        result = api(self.cold_select, self.tenants[0], 'query', params)
        assert result['result'], 'Cold compatibility spike returned no data'
        compare(api(self.ref.select, self.tenants[0], 'query', params), result, 'native portable -> gateway wire -> stock vmselect')
        after = metrics(self.gateway_http)
        assert after.get(RANGE_KEY, 0) > before.get(RANGE_KEY, 0), f'Cold spike did not fetch block ranges: {after}'
        self.reports['checks'].append('native portable pack independently served to unmodified stock vmselect (query + Range GET)')
        params_range = {'query': 'cold_only', 'start': (self.start + 600000) / 1000,
                        'end': (self.boundary - 600000) / 1000, 'step': '60s'}
        compare(api(self.ref.select, self.tenants[0], 'query_range', params_range),
                api(self.cold_select, self.tenants[0], 'query_range', params_range), 'cold-only query_range spike')
        assert_cold_excludes_young(self.cold_select, self.tenants, self.boundary, self.end)
        self.reports['checks'].append('Cold-only raw export excludes all young samples, including the exact boundary millisecond')
        # A real fresh Hot storage directory proves old samples are no longer queryable.
        rebuild_hot_recent(self.hot, self.tenants, self.start, self.boundary, self.end, verify_empty=True)
        self.reports['checks'].append('fresh Hot storage contains recent samples only; raw old-range export is empty for both tenants')
        # Reconnect persisted catalog and objects after gateway restart.
        self.procs.stop(self.gateway_process)
        self.gateway_process = self.start_gateway('gateway-restarted')
        self.top_select = free_port()
        # Cold metadata validates full blocks; the default five-second label
        # deadline can expire on an uncached S3 scan without a result mismatch.
        start_select(self.procs, 'tiered-select', self.top_select,
                     self.hot.storage_read + [self.gateway_port], labels_api_duration=self.args.labels_api_duration)

    def _verify_differential_and_benchmarks(self):
        exprs = expressions(self.boundary)
        ranges = {'cold': (self.start + 600000, self.boundary - 600000),
                  'hot': (self.boundary + 600000, self.end),
                  'boundary': (self.boundary - 900000, self.boundary + 900000)}
        diff_count = 0
        for tenant in self.tenants:
            for label, (a, b) in ranges.items():
                for expression in exprs:
                    params = {'query': expression, 'start': a / 1000, 'end': b / 1000, 'step': '60s'}
                    expected, ref_ms = timed(lambda: api(self.ref.select, tenant, 'query_range', params))
                    actual, tier_ms = timed(lambda: api(self.top_select, tenant, 'query_range', params))
                    compare(expected, actual, f'{tenant} {label} query_range {expression}')
                    self.reports['query_timings_ms'].setdefault(label + '_reference', []).append(ref_ms)
                    self.reports['query_timings_ms'].setdefault(label + '_tiered', []).append(tier_ms)
                    diff_count += 1
                for expression in exprs:
                    params = {'query': expression, 'time': b / 1000}
                    compare(api(self.ref.select, tenant, 'query', params), api(self.top_select, tenant, 'query', params),
                            f'{tenant} {label} query {expression}')
                    diff_count += 1
        self.reports['differential_checks'] = diff_count
        self.reports['checks'].append(f'{diff_count} exact differential instant/range queries passed across Cold, Hot and boundary')
        self.reports['metadata_measurements'] = []
        check_metadata(self.ref.select, self.top_select, self.gateway_http, self.tenants, self.start, self.end,
                       'uncached', 0, self.reports['metadata_measurements'])
        self.reports['checks'].append('label names/values and series discovery include Cold; tenant-separated values match reference')
        self.reports['dedicated_latency_ms'] = {}
        for label, expr, lo, hi in [('hot_only', 'hot_only', self.boundary + 900000, self.end),
                                    ('cold_only', 'cold_only', self.start + 900000, self.boundary - 900000),
                                    ('cross_boundary', 'rate(requests_total[10m])', self.boundary - 900000, self.boundary + 900000)]:
            params = {'query': expr, 'start': lo / 1000, 'end': hi / 1000, 'step': '60s'}
            baseline, tiered = [], []
            for _ in range(5):
                expected, ref_ms = timed(lambda: api(self.ref.select, self.tenants[0], 'query_range', params))
                actual, tier_ms = timed(lambda: api(self.top_select, self.tenants[0], 'query_range', params))
                compare(expected, actual, f'dedicated benchmark {label}')
                baseline.append(ref_ms)
                tiered.append(tier_ms)
            self.reports['dedicated_latency_ms'][label] = {
                'query': expr, 'repetitions': 5,
                'reference_median': statistics.median(baseline), 'tiered_median': statistics.median(tiered),
                'gateway_cache_bytes': 0, 'vm_result_cache': 'disabled', 'server_and_os': 'warm',
            }
        self.reports['final_metrics'] = metrics(self.gateway_http)

    def _verify_cache_and_catalog_outage(self):
        # Measure immutable-object caching independently of vmselect result caching.
        self.procs.stop(self.gateway_process)
        self.cfg['cache_bytes'] = 32 << 20
        self.cfg_path.write_text(json.dumps(self.cfg, indent=2))
        self.gateway_process = self.start_gateway('gateway-cache-enabled')
        cache_params = {'query': 'cold_only[30m]', 'time': (self.start + 7200000) / 1000}
        cache_before = metrics(self.gateway_http)
        cold_result, cold_ms = timed(lambda: api(self.top_select, self.tenants[0], 'query', cache_params))
        cache_mid = metrics(self.gateway_http)
        warm_result, warm_ms = timed(lambda: api(self.top_select, self.tenants[0], 'query', cache_params))
        cache_after = metrics(self.gateway_http)
        compare(cold_result, warm_result, 'cached immutable blocks')
        compare(api(self.ref.select, self.tenants[0], 'query', cache_params), cold_result, 'cache oracle')
        first_ranges = cache_mid.get(RANGE_KEY, 0) - cache_before.get(RANGE_KEY, 0)
        second_ranges = cache_after.get(RANGE_KEY, 0) - cache_mid.get(RANGE_KEY, 0)
        assert first_ranges > 0 and second_ranges == 0, 'Cache failed to reuse block ranges'
        raw_samples = sum(len(series['values']) for series in cold_result['result'])
        assert raw_samples > 0
        cold_bytes = cache_mid.get(BYTE_KEY, 0) - cache_before.get(BYTE_KEY, 0)
        self.reports['cache_measurement'] = {
            'query': cache_params['query'], 'cold_latency_ms': cold_ms, 'warm_latency_ms': warm_ms,
            'cold_range_gets': first_ranges, 'warm_range_gets': second_ranges,
            'cold_blob_download_bytes_including_index': cold_bytes,
            'warm_blob_download_bytes': cache_after.get(BYTE_KEY, 0) - cache_mid.get(BYTE_KEY, 0),
            'returned_raw_samples': raw_samples,
            'blob_read_amplification_including_index': cold_bytes / (raw_samples * 16),
            'read_amplification_denominator': 'returned raw timestamp+float64 pairs, 16 bytes/sample',
            'cache_limit_bytes': self.cfg['cache_bytes'], 'vm_result_cache': 'disabled',
        }
        self.reports['checks'].append('immutable block cache reuses data with zero additional Range GETs; values unchanged')
        if self.args.measure_warm_metadata:
            check_metadata(self.ref.select, self.top_select, self.gateway_http, self.tenants, self.start, self.end,
                           'prime', self.cfg['cache_bytes'], self.reports['metadata_measurements'])
            check_metadata(self.ref.select, self.top_select, self.gateway_http, self.tenants, self.start, self.end,
                           'warm', self.cfg['cache_bytes'], self.reports['metadata_measurements'])
            self.reports['checks'].append('warm metadata measurements preserve exact reference parity')
        # A warm blob cache cannot replace the authoritative control-plane read.
        self.procs.stop(self.catalog_process)
        outage_params = dict(cache_params, timeout='3s')
        try:
            api(self.top_select, self.tenants[0], 'query', outage_params)
        except urllib.error.HTTPError as exc:
            assert exc.code >= 400
        else:
            raise AssertionError('Warm-cache query succeeded while catalog authority was unavailable')
        try:
            request(f'http://127.0.0.1:{self.gateway_http}/ready', timeout=10)
        except urllib.error.HTTPError as exc:
            assert exc.code >= 400
        else:
            raise AssertionError('Gateway readiness ignored unavailable catalog authority')
        self.catalog_process = self.start_catalog('catalog-service-restarted')
        assert self.catalog_get() == self.manifest_bytes, 'Catalog restart lost committed generation'
        compare(cold_result, api(self.top_select, self.tenants[0], 'query', cache_params), 'catalog restart with warm blob cache')
        self.reports['checks'].append('warm-cache queries and readiness fail on catalog outage; durable authority restart restores reads')

    def _verify_faults_and_blob_outage(self):
        self.procs.stop(self.gateway_process)
        self.cfg['cache_bytes'] = 0
        self.cfg_path.write_text(json.dumps(self.cfg, indent=2))
        self.gateway_process = self.start_gateway('gateway-fault-tests')
        damaged_key = self.manifest['entries'][0]['data_key']
        original = self.object_get(damaged_key)
        fail_params = {'query': 'count_over_time({__name__!=""}[30m]) keep_metric_names',
                       'time': (self.start + 1800000) / 1000, 'timeout': '3s'}
        compare(api(self.ref.select, self.tenants[0], 'query', fail_params),
                api(self.top_select, self.tenants[0], 'query', fail_params), 'healthy pre-fault baseline')
        for label, damaged in [('missing', None), ('truncated', original[:8]),
                               ('checksum', bytes([original[0] ^ 1]) + original[1:])]:
            self.object_set(damaged_key, damaged)
            try:
                try:
                    api(self.top_select, self.tenants[0], 'query', fail_params)
                except urllib.error.HTTPError as error:
                    assert error.code >= 400
                else:
                    raise AssertionError(f'{label} payload produced successful query')
                self.procs.command_stats([self.bin_path, 'verify', '-config', self.cfg_path],
                                         self.work / f'verify-{label}.log', self.test_env, expect_success=False)
            finally:
                self.object_set(damaged_key, original)
        compare(api(self.ref.select, self.tenants[0], 'query', fail_params),
                api(self.top_select, self.tenants[0], 'query', fail_params), 'object restoration')
        self.reports['checks'].append('missing/truncated/checksum-invalid objects fail query and verify; restored objects recover')
        assert_cold_delete_unsupported(self.cold_select, self.tenants[0])
        self.reports['checks'].append('Cold delete API explicitly rejects unsupported mutation')
        self.procs.stop(self.catalog_process)
        unavailable_catalog_path = self.work / 'catalog-authority-held'
        self.catalog_path.rename(unavailable_catalog_path)
        self.procs.command_stats([self.bin_path, 'legacy', 'catalog-server', '-path', self.catalog_path, '-id', self.catalog_id,
                                  '-http', f'127.0.0.1:{self.catalog_port}'],
                                 self.work / 'catalog-missing.log', self.test_env, expect_success=False)
        assert not self.catalog_path.exists(), 'Missing authority was silently initialized'
        unavailable_catalog_path.rename(self.catalog_path)
        self.catalog_process = self.start_catalog('catalog-service-restored')
        assert self.catalog_get() == self.manifest_bytes
        self.reports['checks'].append('catalog startup refuses missing authority state; no implicit empty genesis')
        # Establish a successful frontend connection, then interrupt only blob
        # access. No gateway restart, cached dial failure, or arbitrary sleep can
        # satisfy this assertion. Allow the bounded SDK retries to finish.
        assert self.cfg['cache_bytes'] == 0
        outage_params = dict(fail_params, timeout='15s')
        expected = api(self.ref.select, self.tenants[0], 'query', outage_params)
        compare(expected, api(self.top_select, self.tenants[0], 'query', outage_params), 'blob outage baseline')
        before_catalog = self.catalog_get()
        request(f'http://127.0.0.1:{self.gateway_http}/health')
        request(f'http://127.0.0.1:{self.gateway_http}/ready')
        before_proxy = self.s3_proxy.snapshot() if self.s3_proxy else None
        with unavailable_blobs(self.store, self.work, self.s3_proxy) as marker:
            evidence = assert_running_blob_failure(
                lambda: api(self.top_select, self.tenants[0], 'query', outage_params),
                self.gateway_process, lambda: metrics(self.gateway_http), marker)
            request(f'http://127.0.0.1:{self.gateway_http}/health')
            request(f'http://127.0.0.1:{self.gateway_http}/ready')
            assert self.catalog_get() == before_catalog
        compare(expected, api(self.top_select, self.tenants[0], 'query', outage_params), 'blob outage recovery')
        assert self.catalog_get() == before_catalog == self.manifest_bytes
        if self.s3_proxy:
            evidence['proxy_failed_gets'] = self.s3_proxy.snapshot()['unavailable_get_requests'] - before_proxy['unavailable_get_requests']
            assert evidence['proxy_failed_gets'] > 0
        evidence.update(cache_bytes=0, process_pid=self.gateway_process.pid,
                        coverage_unchanged=True, healthy_and_ready_during_outage=True,
                        exact_baseline_and_recovery=True)
        self.reports['blob_outage'] = evidence
        self.reports['checks'].append('running Cold gateway attempts blob GET and returns its error; health/coverage readiness stay successful and exact reads recover without publication changes')

    def _finalize_checks(self):
        summarize_timings(self.reports['query_timings_ms'])
        if self.s3_proxy:
            proxy_counts = self.s3_proxy.snapshot()
            assert proxy_counts['conditional_requests_rejected'] == 0, proxy_counts
            assert proxy_counts['etag_headers_removed'] > 0, proxy_counts
            assert proxy_counts['put_requests'] > 0, proxy_counts
            assert proxy_counts['put_content_md5'] == proxy_counts['put_requests'], proxy_counts
            assert proxy_counts['bad_content_md5'] == 0, proxy_counts
            self.reports['s3_compatibility_proxy'] = proxy_counts
            self.reports['checks'].append('all S3 traffic passed a conditional-request-rejecting, ETag-stripping proxy with valid Content-MD5 PUTs')
        assert int(time.time() * 1000) < self.horizon['next_eligible_at_ms'], 'Fixture exceeded its 30-minute eligibility horizon'
        self.reports['status'] = 'passed'

    def run(self):
        try:
            self._setup_environment_and_store()
            self._setup_catalog_and_clusters()
            self._verify_archive_and_contracts()
            self._verify_cold_spike_and_rebuild_hot()
            self._verify_differential_and_benchmarks()
            self._verify_cache_and_catalog_outage()
            self._verify_faults_and_blob_outage()
            self._finalize_checks()
        except Exception as exc:
            self.reports['status'], self.reports['failure'] = 'failed', str(exc)
            raise
        finally:
            self.procs.close()
            if self.source_proxy:
                self.source_proxy.close()
            if self.s3_proxy:
                self.s3_proxy.close()
            if 'fixture' in self.reports:
                self.reports['fixture']['finished_at_ms'] = int(time.time() * 1000)
            self.reports['recorded_at_utc'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            (self.work / 'results.json').write_text(json.dumps(self.reports, indent=2, sort_keys=True))
            print(json.dumps({k: v for k, v in self.reports.items() if k not in ['final_metrics']}, indent=2), flush=True)


def run(work, args):
    _E2ERunner(work, args).run()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workdir', type=Path)
    parser.add_argument('--gomaxprocs', type=positive_int, help='GOMAXPROCS for workload children (default: outer GOMAXPROCS, else 2)')
    parser.add_argument('--labels-api-duration', choices=['5s', '30s'], default='30s', help='stock tiered vmselect labels API deadline')
    parser.add_argument('--measure-warm-metadata', action='store_true', help='prime and measure repeated metadata calls with the immutable cache enabled')
    parser.add_argument('--backend', choices=['local', 's3'], default='local')
    parser.add_argument('--replicas', type=int, choices=[1, 2], default=1)
    parser.add_argument('--vm-only', action='store_true', help='Validate stock fixture ingestion/export before vmtier integration')
    args = parser.parse_args()
    work = args.workdir or Path(tempfile.mkdtemp(prefix='vmtier-e2e-'))
    if work.exists() and any(work.iterdir()):
        parser.error('--workdir must be a new or empty directory; previous evidence is preserved')
    work.mkdir(parents=True, exist_ok=True)
    print(f'Artifacts: {work}', flush=True)
    if args.vm_only:
        check_vm_only(work, args.replicas, args.gomaxprocs)
    else:
        run(work, args)


if __name__ == '__main__':
    main()
