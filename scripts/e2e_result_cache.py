#!/usr/bin/env python3
"""Stock vmselect result cache enabled over Hot and Cold, against stock VM.

One top-level vmselect keeps its rollup result cache for the whole run while an
archive transition, a stopped gateway, a restored catalog with a coverage gap,
an object outage and a Hot history drop happen behind it. Every answer is
compared with a reference cluster whose vmselect has the cache disabled, and
with a second top-level vmselect over the same nodes that has the cache
disabled (ADR 0019).

Only disposable loopback processes and local objects are used. The Hot history
drop reconstructs Hot; it is not natural VM retention expiry.
"""
import argparse
import datetime
import json
from pathlib import Path
import platform
import time
import urllib.error
import urllib.parse

from blob_outage import unavailable_blobs
from e2e_common import (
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
    metrics,
    normalize,
    positive_int,
    provenance,
    remote_write,
    request,
    start_select,
)
from e2e_recovery import RecoverySource, write_config
from e2e_serve import snapshot, wait_query_reconnect, wait_ready

MINUTE = 60000
HOUR = 3600000
LATENESS = '30m'
COVERAGE_ERROR = 'unarchived required interval'
COUNTERS = {
    'requests': 'vm_rollup_result_cache_requests_total',
    'full_hits': 'vm_rollup_result_cache_full_hits_total',
    'partial_hits': 'vm_rollup_result_cache_partial_hits_total',
    'misses': 'vm_rollup_result_cache_miss_total',
}
ENTRIES = 'vm_cache_entries{type="promql/rollupResult"}'
# Stock VM serves /metrics from a copy that is up to one second old, and
# refreshes its cache size gauges at most once in two seconds.
METRICS_REFRESH_SECONDS = 1.1
STATS_REFRESH_SECONDS = 3.3
# Instant rollups whose window reaches -search.minWindowForInstantRollupOptimization
# (3h): stock vmselect answers a repeat from a cached value and two short edge
# reads. The chosen series make that arithmetic exact. avg_over_time is left
# out: with the cache enabled stock vmselect evaluates it as sum/count, which
# drops the metric name that the cache-disabled evaluation keeps.
# Selectors of the shared expression list that match no series. Stock vmselect
# never stores an empty series list, so the cache cannot answer them.
EMPTY_SELECTORS = [
    '{__name__=~"cold_only|temperature",job!~"^.*$"}',
    '{__name__=~"cold_only|temperature",job!~"demo|"}',
]
INSTANT_EXPRESSIONS = [
    'sum_over_time(factor[4h])', 'count_over_time(temperature[4h])',
    'max_over_time(temperature[4h])', 'min_over_time(temperature[4h])',
]


def failure(fn, marker=None):
    """Require an HTTP error (with the marker, if given), never a success."""
    try:
        fn()
    except urllib.error.HTTPError as error:
        body = error.read().decode()
        assert error.code >= 400, error.code
        if marker is not None:
            assert marker in body, f'expected {marker!r} in the error: {body}'
        return {'http_status': error.code, 'body': body[:600]}
    raise AssertionError('the query succeeded where an error was required')


class _ResultCacheRunner:
    def __init__(self, work, args):
        self.work = work.resolve()
        self.args = args
        self.procs = Processes(self.work, args.gomaxprocs)
        self.binary = ROOT / '.bin/vmtier'
        self.source = None
        self.tenants = ['1:2', '7:9']
        self.rpc, self.http = free_port(), free_port()
        self.cached, self.fresh, self.short = free_port(), free_port(), free_port()
        self.report = {
            'started_at_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
            'status': 'running', 'backend': 'local', 'replicas': args.replicas,
            'vm_revision': '02bcbd7e56a1d341b31dfb74d96d631e8df323f7',
            'comparison': 'exact labels, timestamps and numeric strings; no tolerance',
            'reference': 'stock cluster with all samples; its vmselect has -search.disableCache',
            'checks': [], 'stages': {}, 'runtime': self.procs.runtime,
            'limitations': ['loopback local filesystem and SQLite; no real provider and no PostgreSQL failover',
                            'the Hot history drop is reconstructed, not natural VM retention expiry',
                            'admission refusals are not injected; they use the same RPC error path',
                            'the fixture is small; this is not a performance measurement'],
        }

    # Processes -----------------------------------------------------------

    def command(self, label, cmd_args):
        return self.procs.command_stats([self.binary, *cmd_args], self.work / (label + '.log'))

    def start_serve(self, label, config, ready=True):
        # The same listen addresses for every generation: the top-level
        # vmselect processes keep their -storageNode list for the whole run.
        process = self.procs.start(
            label,
            [self.binary, 'serve', '-config', config, '-listen', f'127.0.0.1:{self.rpc}',
             '-http', f'127.0.0.1:{self.http}'],
            f'http://127.0.0.1:{self.http}/health')
        if ready:
            wait_ready(process, self.http, self.work)
        return process

    def stop(self, process):
        self.procs.stop(process)
        assert process.returncode == 0, f'unclean shutdown: {process.returncode}'

    def reconnect(self):
        """Let both frontends dial the restarted gateway again."""
        probe = {'query': 'cold_only', 'time': (self.start + HOUR) / 1000, 'nocache': '1'}
        for port in (self.fresh, self.cached):
            wait_query_reconnect(lambda port=port: api(port, self.tenants[0], 'query', probe))

    # Queries -------------------------------------------------------------

    def intervals(self):
        b = self.boundary
        return {
            'cold': (self.start + 10 * MINUTE, b - 10 * MINUTE, '60s'),
            'boundary': (b - 15 * MINUTE, b + 15 * MINUTE, '60s'),
            # Covers the window that is Hot-only at first and archived later.
            'transition': (b - 30 * MINUTE, b + 75 * MINUTE, '60s'),
            'wide': (self.start + 10 * MINUTE, self.end - 10 * MINUTE, '60s'),
        }

    def range_params(self, expr, interval):
        lo, hi, step = interval
        return {'query': expr, 'start': lo / 1000, 'end': hi / 1000, 'step': step}

    def counters(self):
        time.sleep(METRICS_REFRESH_SECONDS)
        values = metrics(self.cached)
        return {name: values.get(key, 0) for name, key in COUNTERS.items()}

    def entries(self):
        time.sleep(STATS_REFRESH_SECONDS)
        return metrics(self.cached).get(ENTRIES, 0)

    def sweep(self, label, names, fresh=True, at=None):
        """Compare range queries on the cached frontend with the reference.

        at is the time of the `@` expression; it defaults to the first boundary.
        """
        before, count, empty = self.counters(), 0, 0
        intervals = self.intervals()
        for tenant in self.tenants:
            for name in names:
                for expr in expressions(self.boundary if at is None else at):
                    params = self.range_params(expr, intervals[name])
                    expected = api(self.ref.select, tenant, 'query_range', params)
                    compare(expected, api(self.cached, tenant, 'query_range', params),
                            f'{label} cached {tenant} {name} {expr}')
                    if fresh:
                        compare(expected, api(self.fresh, tenant, 'query_range', params),
                                f'{label} fresh {tenant} {name} {expr}')
                    count += 1
                    empty += not expected['result']
        after = self.counters()
        # Stock vmselect does not cache an empty series list: those repeat as misses.
        # The two selectors that match no series are evaluated again in every pass.
        stage = {'range_comparisons': count, 'empty_reference_results': empty,
                 'uncached_empty_queries': len(self.tenants) * len(names) * len(EMPTY_SELECTORS),
                 'intervals': list(names), 'fresh_frontend_compared': fresh,
                 'cache': {name: after[name] - before[name] for name in COUNTERS}}
        self.report['stages'][label] = stage
        return stage

    def partial(self, label, end_minutes):
        """A 120s-step family: a longer end makes the cache answer only a prefix."""
        before, count = self.counters(), 0
        interval = (self.boundary - 20 * MINUTE, self.boundary + end_minutes * MINUTE, '120s')
        for tenant in self.tenants:
            for expr in expressions(self.boundary):
                params = self.range_params(expr, interval)
                expected = api(self.ref.select, tenant, 'query_range', params)
                compare(expected, api(self.cached, tenant, 'query_range', params), f'{label} {tenant} {expr}')
                count += 1
        after = self.counters()
        stage = {'range_comparisons': count, 'end_minutes_after_boundary': end_minutes,
                 'cache': {name: after[name] - before[name] for name in COUNTERS}}
        self.report['stages'][label] = stage
        return stage

    def instants(self, label, minutes, stored=True):
        """Compare long instant rollups; after the first time they must use the stored value."""
        before, count = self.counters(), 0
        for tenant in self.tenants:
            for expr in INSTANT_EXPRESSIONS:
                params = {'query': expr, 'time': (self.boundary + minutes * MINUTE) / 1000}
                expected = api(self.ref.select, tenant, 'query', params)
                compare(expected, api(self.cached, tenant, 'query', params), f'{label} {tenant} {expr}')
                count += 1
        after = self.counters()
        stage = {'instant_comparisons': count, 'minutes_after_boundary': minutes,
                 'cache': {name: after[name] - before[name] for name in COUNTERS}}
        self.report['stages'][label] = stage
        expected = {'partial_hits': count, 'misses': 0} if stored else {'partial_hits': 0, 'misses': count}
        assert {name: stage['cache'][name] for name in expected} == expected, (label, stage)
        return stage

    def served_from_cache(self, label, name, marker=None):
        """Repeat cached queries while Cold cannot answer them.

        A success must equal the reference. A failure must be an error (with
        the marker, if given): the cache does not hold the instant read of an
        `@` modifier, and stock vmselect never caches an empty series list.
        """
        served, failed = 0, []
        for expr in expressions(self.boundary):
            params = self.range_params(expr, self.intervals()[name])
            expected = api(self.ref.select, self.tenants[0], 'query_range', params)
            try:
                actual = api(self.cached, self.tenants[0], 'query_range', params)
            except urllib.error.HTTPError as error:
                body = error.read().decode()
                assert marker is None or marker in body, body
                failed.append(expr)
                continue
            compare(expected, actual, f'{label} {name} {expr}')
            served += 1
        uncached = [f'temperature @ {self.boundary / 1000}', *EMPTY_SELECTORS]
        assert failed == uncached, f'{label}: expected only {uncached} to fail, got {failed}'
        return {'interval': name, 'served_equal_to_reference': served, 'failed_with_error': failed}

    def refused(self, label, expr, marker=None):
        """A query the cache never held must fail on both frontends and store nothing."""
        params = self.range_params(expr, self.intervals()['boundary'])
        entries = self.entries()
        before = self.counters()
        evidence = {
            'query': expr,
            'fresh': failure(lambda: api(self.fresh, self.tenants[0], 'query_range', params), marker),
            'cached': failure(lambda: api(self.cached, self.tenants[0], 'query_range', params), marker),
            'cached_repeat': failure(lambda: api(self.cached, self.tenants[0], 'query_range', params), marker),
        }
        after = self.counters()
        assert after['full_hits'] == before['full_hits'] and after['partial_hits'] == before['partial_hits'], \
            f'{label}: a failed query was answered from the cache'
        assert after['misses'] - before['misses'] == 2, f'{label}: the repeat was not a cache miss'
        evidence['cache_entries_before'], evidence['cache_entries_after'] = entries, self.entries()
        assert evidence['cache_entries_after'] == entries, f'{label}: a failed query added cache entries'
        self.pending_refused.append((label, expr))
        return evidence

    def confirm_refused(self):
        """After recovery the earlier failures are still misses and now equal the reference."""
        for label, expr in self.pending_refused:
            params = self.range_params(expr, self.intervals()['boundary'])
            before = self.counters()
            compare(api(self.ref.select, self.tenants[0], 'query_range', params),
                    api(self.cached, self.tenants[0], 'query_range', params), f'{label} after recovery {expr}')
            after = self.counters()
            assert after['misses'] - before['misses'] == 1 and after['full_hits'] == before['full_hits'], \
                f'{label}: the failed query had left a cache entry'
        self.pending_refused = []

    # Stages --------------------------------------------------------------

    def _seed(self):
        self.report['provenance'] = provenance(('e2e_result_cache.py', 'e2e_common.py', 'e2e_recovery.py',
                                                'e2e_serve.py', 'blob_outage.py'))
        self.report['environment'] = {
            'os': platform.platform(), 'python': platform.python_version(),
            'scope': 'disposable managed container; stock VM memory.allowedBytes=128MiB per process',
        }
        self.ref = Cluster(self.procs, 'reference', self.args.replicas)
        self.hot = Cluster(self.procs, 'hot', self.args.replicas)
        self.ref.start('full')
        self.hot.start('full')
        floor = int(time.time() * 1000) // HOUR * HOUR
        self.start, self.boundary, self.end = floor - 6 * HOUR, floor - 3 * HOUR, floor - HOUR
        samples = 0
        for i, tenant in enumerate(self.tenants):
            data = fixture(self.start, self.boundary, self.end, i)
            samples += remote_write(self.ref.insert, tenant, data)
            remote_write(self.hot.insert, tenant, data)
        self.ref.flush()
        self.hot.flush()
        self.source = RecoverySource(self.hot.select)
        # A real wall-clock boundary: the fourth window becomes eligible during the run.
        created = int(time.time() * 1000)
        self.next_eligible = created + self.args.rollover_delay * 1000
        age = self.next_eligible - self.boundary - HOUR
        self.objects = self.work / 'objects'
        self.original_dir = self.work / 'original'
        self.service_cfg = {
            'store': {'type': 'local', 'path': str(self.objects)},
            'catalog': {'type': 'sqlite', 'path': str(self.original_dir), 'id': 'result-cache-original'},
            'tenants': self.tenants, 'sources': [{'id': 'hot', 'url': self.source.url}],
            'archive_age': f'{age}ms', 'hot_retention': '240h', 'lateness': LATENESS,
            'safety_margin': '30m', 'window': '1h', 'lateness_enforced': True,
            'coverage_start_ms': self.start, 'service': {'archive_interval': '100ms'},
        }
        self.report['fixture'] = {
            'tenants': self.tenants, 'series_per_tenant': 16, 'input_samples': samples,
            'start_ms': self.start, 'initial_boundary_ms': self.boundary, 'end_ms': self.end,
            'window_ms': HOUR, 'archive_age_ms': age, 'lateness': LATENESS,
            'next_eligible_at_ms': self.next_eligible, 'dedup_interval': '1ms',
            'cached_frontend': f'result cache enabled, -search.cacheTimestampOffset={LATENESS}',
            'fresh_frontend': '-search.disableCache over the same Hot and Cold nodes',
            'vmtier_cache_bytes': 0,
        }
        self.original_config = write_config(self.work, 'original-config', self.service_cfg)
        self.command('catalog-init', ['catalog', 'init', '-config', self.original_config])
        self.pending_refused = []

    def _populate_before_archive(self):
        self.process = self.start_serve('serve-original', self.original_config)
        self.original = snapshot(self.original_dir / 'catalog.db')
        assert all(row['end_ms'] == self.boundary for row in self.original['coverage'])
        nodes = self.hot.storage_read + [self.rpc]
        start_select(self.procs, 'fresh-select', self.fresh, nodes)
        self.cached_process = start_select(self.procs, 'cached-select', self.cached, nodes,
                                           result_cache_offset=LATENESS)
        names = list(self.intervals())
        first = self.sweep('populate', names)
        assert first['cache']['misses'] > 0, first
        repeat = self.sweep('repeat-before-archive', names, fresh=False)
        assert repeat['cache']['full_hits'] > 0 and repeat['cache']['misses'] == repeat['uncached_empty_queries'], repeat
        self.partial('partial-family-populate', 10)
        self.instants('instant-populate', 20, stored=False)
        assert snapshot(self.original_dir / 'catalog.db') == self.original, \
            'the fourth window was archived before the cache was filled; increase --rollover-delay'
        self.report['checks'].append(
            'cache filled while the fourth window is Hot-only; first pass misses, repeat is all full hits; '
            'both equal the cache-disabled reference')

    def _gateway_stopped_and_backup(self):
        self.stop(self.process)
        params = self.range_params('requests_total', self.intervals()['boundary'])
        evidence = {
            'fresh': failure(lambda: api(self.fresh, self.tenants[0], 'query_range', params)),
            'cached_new_query': failure(lambda: api(
                self.cached, self.tenants[0], 'query_range',
                self.range_params('max_over_time(temperature[7m])', self.intervals()['boundary']))),
            'cached': self.served_from_cache('gateway-stopped', 'boundary'),
        }
        self.backup = self.work / 'backup'
        self.command('catalog-backup', ['catalog', 'backup', '-config', self.original_config, '-out', self.backup])
        assert int(time.time() * 1000) < self.next_eligible, \
            'the rollover occurred before the backup; increase --rollover-delay'
        self.report['gateway_stopped'] = evidence
        self.report['checks'].append(
            'with the gateway stopped the cache-disabled frontend and a new query fail; '
            'answers the cache holds are served and equal the reference')

    def _archive_transition(self):
        self.process = self.start_serve('serve-original-advancing', self.original_config)
        while int(time.time() * 1000) <= self.next_eligible:
            assert self.process.poll() is None
            time.sleep(.1)
        wait_ready(self.process, self.http, self.work)
        self.advanced = snapshot(self.original_dir / 'catalog.db')
        assert all(row['end_ms'] == self.boundary + HOUR for row in self.advanced['coverage'])
        self.reconnect()
        stage = self.sweep('after-archive', list(self.intervals()))
        assert stage['cache']['full_hits'] > 0 and stage['cache']['misses'] == stage['uncached_empty_queries'], stage
        longer = self.partial('partial-after-archive', 50)
        assert longer['cache']['partial_hits'] > 0, longer
        self.instants('instant-after-archive', 30)
        self.report['checks'].append(
            'after the fourth window is published, answers cached while it was Hot-only equal the reference '
            'and a fresh evaluation; longer ranges merge cached prefixes with new reads')

    def _restored_catalog_gap(self):
        self.stop(self.process)
        restored_dir = self.work / 'restored'
        self.restored_config = write_config(
            self.work, 'restored-config',
            dict(self.service_cfg,
                 catalog={'type': 'sqlite', 'path': str(restored_dir), 'id': 'result-cache-restored'}))
        self.command('catalog-restore', ['catalog', 'restore', '-config', self.restored_config,
                                         '-backup', self.backup])
        restored = snapshot(restored_dir / 'catalog.db')
        assert restored['state']['catalog_id'] == 'result-cache-restored'
        assert restored['coverage'] == self.original['coverage']
        # Hold the catch-up at its raw verification: coverage stays one window short.
        self.source.pause_raw = True
        self.process = self.start_serve('serve-restored-gap', self.restored_config, ready=False)
        assert self.source.started.wait(15), 'raw verification did not pause'
        self.reconnect()
        assert snapshot(restored_dir / 'catalog.db') == restored
        gap = {
            'coverage_end_ms': self.boundary, 'required_end_ms': self.boundary + HOUR,
            'new_query': self.refused('coverage-gap', 'max_over_time(temperature[9m])', COVERAGE_ERROR),
            # The cached prefix ends before the gap; the uncached tail needs it.
            'partial_hit_needing_gap': failure(lambda: api(
                self.cached, self.tenants[0], 'query_range',
                self.range_params('requests_total', (self.boundary - 20 * MINUTE, self.boundary + 56 * MINUTE,
                                                     '120s'))), COVERAGE_ERROR),
            'cached': self.served_from_cache('coverage-gap', 'transition', COVERAGE_ERROR),
        }
        # A range below the gap is complete in Cold: both frontends answer it.
        # An `@` at the boundary reads the gap, so it moves below it here.
        below = self.sweep('gap-cold-interval', ['cold'], at=self.boundary - 10 * MINUTE)
        assert below['cache']['full_hits'] > 0, below
        assert snapshot(restored_dir / 'catalog.db') == restored
        self.report['coverage_gap'] = gap
        self.report['checks'].append(
            'restored catalog one window short: new queries and uncached tails fail with the coverage error '
            'on both frontends and add no cache entry; answers the cache holds are served and equal the reference')
        self.source.release.set()
        wait_ready(self.process, self.http, self.work)
        recovered = snapshot(restored_dir / 'catalog.db')
        assert coverage_ranges(recovered['coverage']) == coverage_ranges(self.advanced['coverage'])
        assert_stream_totals(recovered['coverage'], recovered['windows'], recovered['packs'])
        self.confirm_refused()
        stage = self.sweep('restored-after-catchup', list(self.intervals()))
        assert stage['cache']['full_hits'] > 0 and stage['cache']['misses'] == stage['uncached_empty_queries'], stage
        self.partial('partial-restored', 50)
        self.instants('instant-restored', 40)
        self.report['restore'] = {'old_id': 'result-cache-original', 'new_id': 'result-cache-restored',
                                  'coverage': recovered['coverage']}
        self.report['checks'].append(
            'after catch-up under the new catalog ID, cached answers equal the reference and a fresh evaluation, '
            'and the queries that failed in the gap are cache misses that now equal the reference')

    def _object_outage(self):
        with unavailable_blobs(self.service_cfg['store'], self.work) as marker:
            evidence = {
                'new_query': self.refused('object-outage', 'min_over_time(temperature[9m])', marker),
                'cached': self.served_from_cache('object-outage', 'boundary', marker),
            }
        self.confirm_refused()
        self.report['object_outage'] = evidence
        self.report['checks'].append(
            'with every object unavailable a new query fails with the object error on both frontends and adds '
            'no cache entry; it is a miss that equals the reference once the objects return')

    def _hot_history_drop_and_restart(self):
        split = self.boundary + HOUR
        # The same samples as before, without those below the split. (The shared
        # rebuild helper would also move the fixture's counter reset to the split.)
        self.hot.stop()
        self.hot.start('recent-only')
        for i, tenant in enumerate(self.tenants):
            remote_write(self.hot.insert, tenant, fixture(self.start, self.boundary, self.end, i), start=split)
        self.hot.flush()
        for tenant in self.tenants:
            old = request(f'http://127.0.0.1:{self.hot.select}/select/{tenant}/prometheus/api/v1/export?' +
                          urllib.parse.urlencode({'match[]': '{__name__!=""}', 'start': self.start / 1000,
                                                  'end': (split - 1) / 1000})).strip()
            assert not old, f'archived samples remain in the recreated Hot: {old[:500]}'
        stage = self.sweep('after-hot-drop', list(self.intervals()))
        assert stage['cache']['full_hits'] > 0 and stage['cache']['misses'] == stage['uncached_empty_queries'], stage
        self.partial('partial-after-hot-drop', 70)
        self.instants('instant-after-hot-drop', 45)
        # A clean stop saves the cache under -cacheDataPath; the same path loads it.
        self.procs.stop(self.cached_process)
        assert self.cached_process.returncode == 0
        self.cached_process = start_select(self.procs, 'cached-select', self.cached,
                                           self.hot.storage_read + [self.rpc], result_cache_offset=LATENESS)
        stage = self.sweep('after-frontend-restart', list(self.intervals()), fresh=False)
        assert stage['cache']['full_hits'] > 0 and stage['cache']['misses'] == stage['uncached_empty_queries'], stage
        self.report['checks'].append(
            'after Hot loses every archived sample, answers cached while Hot held them equal the reference '
            'and a fresh evaluation, also from the cache a restarted frontend loads from disk')

    def _late_sample_needs_the_offset(self):
        """A sample inside the lateness bound must not meet a cached answer."""
        nodes = self.hot.storage_read + [self.rpc]
        start_select(self.procs, 'short-offset-select', self.short, nodes, result_cache_offset='1s')
        tenant = self.tenants[0]
        t0 = (int(time.time() * 1000) - 12 * MINUTE) // MINUTE * MINUTE
        on_time = [({'__name__': 'late_probe', 'kind': 'on_time'}, [(t0 + i * MINUTE, 1.0) for i in range(6)])]
        late = [({'__name__': 'late_probe', 'kind': 'late'}, [(t0 + MINUTE, 2.0), (t0 + 2 * MINUTE, 2.0)])]
        params = {'query': 'late_probe', 'start': (t0 - 2 * MINUTE) / 1000,
                  'end': (t0 + 8 * MINUTE) / 1000, 'step': '60s'}

        def write(series):
            for cluster in (self.ref, self.hot):
                remote_write(cluster.insert, tenant, series)
                cluster.flush()

        def settled(series_count):
            """Return the reference answer once both clusters serve the write.

            flush() waits a fixed time for vminsert's buffered write. On a
            loaded runner the write can reach a cluster after the flush, and
            its samples become searchable a moment later. Hot is read without
            a cache, so the checks that follow fail only for the result cache.
            """
            deadline = time.monotonic() + 60
            while True:
                expected = api(self.ref.select, tenant, 'query_range', params)
                if len(expected['result']) == series_count and \
                        normalize(api(self.fresh, tenant, 'query_range', params)) == normalize(expected):
                    return expected
                assert time.monotonic() < deadline, f'{series_count} series did not become searchable in both clusters'
                for cluster in (self.ref, self.hot):
                    cluster.flush()

        write(on_time)
        expected = settled(1)
        for port in (self.cached, self.short):
            compare(expected, api(port, tenant, 'query_range', params), 'before the late sample')
        # Ten to twelve minutes old: allowed by the 30-minute lateness bound.
        write(late)
        expected = settled(2)
        compare(expected, api(self.cached, tenant, 'query_range', params), 'offset equal to the lateness')
        compare(expected, api(self.fresh, tenant, 'query_range', params), 'cache disabled')
        stale = api(self.short, tenant, 'query_range', params)
        assert normalize(stale) != normalize(expected), \
            'a 1s offset was expected to keep the answer cached before the late sample'
        compare(expected, api(self.short, tenant, 'query_range', dict(params, nocache='1')), 'nocache=1')
        self.report['late_sample'] = {
            'lateness': LATENESS, 'sample_age_minutes': '10 to 12',
            'offset_equal_to_lateness': 'equals the reference',
            'offset_1s': 'stale: the late series is missing from the cached range',
            'offset_1s_series': len(stale['result']), 'reference_series': len(expected['result']),
            'offset_1s_nocache': 'equals the reference',
        }
        self.report['checks'].append(
            'a sample that arrives inside the lateness bound is in the answer with '
            '-search.cacheTimestampOffset equal to the bound and missing with a 1s offset')

    def run(self):
        try:
            self._seed()
            self._populate_before_archive()
            self._gateway_stopped_and_backup()
            self._archive_transition()
            self._restored_catalog_gap()
            self._object_outage()
            self._hot_history_drop_and_restart()
            self._late_sample_needs_the_offset()
            self.stop(self.process)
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
    _ResultCacheRunner(work, args).run()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workdir', type=Path, required=True)
    parser.add_argument('--gomaxprocs', type=positive_int)
    parser.add_argument('--replicas', type=int, choices=[1, 2], default=1)
    parser.add_argument('--rollover-delay', type=positive_int, default=120,
                        help='seconds until a real wall-clock archive eligibility transition')
    args = parser.parse_args()
    args.workdir.mkdir(parents=True, exist_ok=False)
    run(args.workdir, args)
