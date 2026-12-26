#!/usr/bin/env python3
"""Normalized and exported archive forms against a full-history stock cluster.

A Hot cluster and a reference cluster receive the same writes. Two vmtier
services archive the same Hot windows, one in the normalized form (ADR 0021)
and one with the exported blocks unchanged. A third one archives through a stock
vmselect that refuses to select more than a few series, so that it exports each
window in groups of series (ADR 0039), and a fourth one archives the fixed
shards of that source. Every answer of stock vmselect over
either archive is compared with the reference, which keeps all samples and has
no Cold tier.

The fixture adds the cases that normalization must not change: replicas that
hold the same rows, replicas that hold conflicting rows, blocks that cross a
window boundary, stale markers, windows without samples, counters with resets,
a series with more rows in a window than one block holds, and Hot rows that
overlap archived rows.

Only disposable loopback processes and local objects are used. The Hot history
drop reconstructs Hot; it is not natural VM retention expiry.
"""
import argparse
import datetime
import hashlib
import json
from pathlib import Path
import platform
import time
import urllib.error
import urllib.parse

from e2e_common import (
    ROOT,
    STALE,
    Cluster,
    Processes,
    api,
    assert_stream_totals,
    check_required_binaries,
    compare,
    expressions,
    fixture,
    fixture_horizon,
    free_port,
    metrics,
    positive_int,
    provenance,
    read_pack_index,
    remote_write,
    request,
    start_select,
)
from e2e_serve import snapshot, wait_ready

MINUTE = 60000
HOUR = 3600000
INTERVAL = 30000
# The interval of the dense series: 14,400 rows in a window, more than the
# 8,192 rows of one block.
DENSE_INTERVAL = 250
# The series that the source of the grouped archive lets one request select.
GROUP_SERIES = 3
# The fixed shards of the sharded archive: the leaves of this tree.
SHARD_TREE = {
    'label': '__name__', 'prefixes': ['c', 'd'],
    'with': {'label': 'case', 'prefixes': ['s', 'v']},
    'without': {'label': '__name__', 'prefixes': ['o', 't']},
}
SHARDS = 4
# The tenant whose archived windows hold no samples.
EMPTY_TENANT = '3:3'
EXTRA_EXPRESSIONS = [
    'conflict', 'gap_series', 'resets_total', 'overlap', 'count_over_time(dense[10m])', 'max_over_time(dense[1m])',
    'increase(resets_total[10m])', 'resets(resets_total[1h])', 'changes(conflict[10m])',
    'count_over_time(conflict[10m])', 'max_over_time(conflict[10m])', 'min_over_time(conflict[10m])',
    'stale_samples_over_time(conflict[10m])', 'count_over_time(duplicates[10m])',
    'sum by (case) (count_over_time(overlap[15m]))', 'last_over_time(gap_series[90m])',
    'tfirst_over_time(millisecond_boundary[2h])', 'tlast_over_time(millisecond_boundary[2h])',
]


def node_series(start, boundary, node):
    """Series that one storage node receives; the other node receives other rows.

    The rows lie in the archived range. At a shared timestamp the pinned
    deduplication keeps the greatest number, and a number before a stale marker.
    """
    times = list(range(start, boundary, INTERVAL))
    series = [
        # A different number on each node; the greater one alternates.
        ({'__name__': 'conflict', 'case': 'values'},
         [(t, float(100 + i) if (i + node) % 2 else float(100 + i) + .5) for i, t in enumerate(times)]),
        # A stale marker on one node and a number on the other, and at every
        # seventh timestamp a stale marker on both.
        ({'__name__': 'conflict', 'case': 'stale'},
         [(t, STALE if i % 7 == 0 or (i + node) % 2 else float(i)) for i, t in enumerate(times)]),
        # Rows that only one node holds, and every third row on both.
        ({'__name__': 'conflict', 'case': 'partial'},
         [(t, float(i)) for i, t in enumerate(times) if i % 3 == 0 or i % 2 == node]),
        # Integers on one node and nine decimal digits on the other: the two
        # exported blocks have different decimal scales.
        ({'__name__': 'conflict', 'case': 'scales'},
         [(t, float(i % 50) if node else round(i % 50 + .123456789, 9)) for i, t in enumerate(times)]),
        # Infinities against numbers and against each other.
        ({'__name__': 'conflict', 'case': 'infinite'},
         [(t, (float('inf'), float('-inf'), float(i))[(i + node) % 3]) for i, t in enumerate(times)]),
        # One millisecond apart: both rows stay, because the interval is 1 ms.
        ({'__name__': 'conflict', 'case': 'adjacent'},
         [(t + node, float(node + 1)) for t in times]),
    ]
    return series


def shared_series(start, boundary):
    """Series that every replica receives, written in addition to the shared fixture."""
    times = list(range(start, boundary, INTERVAL))
    # One reset half an hour into the first window, and one at a window start.
    reset_at = (HOUR // (2 * INTERVAL), 2 * HOUR // INTERVAL)
    counter, value = [], 0.0
    for i, t in enumerate(times):
        value = 0.0 if i in reset_at else value + 7
        counter.append((t, value))
    return [
        # Samples in the first and the last archived hour only: the window
        # between them has no sample of this series.
        ({'__name__': 'gap_series'}, [(t, 1.0) for t in times if t < start + HOUR or t >= boundary - HOUR]),
        ({'__name__': 'resets_total', 'job': 'demo'}, counter),
        # More rows in each window than one block holds.
        ({'__name__': 'dense'}, [(t, (i % 4000) * .25) for i, t in enumerate(range(start, boundary, DENSE_INTERVAL))]),
        # Archived rows that later Hot rows overlap; see late_series.
        ({'__name__': 'overlap', 'case': 'higher'}, [(t, 10.0) for t in times]),
        ({'__name__': 'overlap', 'case': 'lower'}, [(t, 10.0) for t in times]),
        ({'__name__': 'overlap', 'case': 'stale'}, [(t, 10.0) for t in times]),
        ({'__name__': 'overlap', 'case': 'number_over_stale'},
         [(t, STALE if i % 2 else 10.0) for i, t in enumerate(times)]),
    ]


def late_series(start, boundary):
    """Rows written after the archive, at timestamps that the archive holds."""
    times = list(range(start, boundary, INTERVAL))[::2]
    return [
        ({'__name__': 'overlap', 'case': 'higher'}, [(t, 20.0) for t in times]),
        ({'__name__': 'overlap', 'case': 'lower'}, [(t, 5.0) for t in times]),
        ({'__name__': 'overlap', 'case': 'stale'}, [(t, STALE) for t in times]),
        ({'__name__': 'overlap', 'case': 'number_over_stale'},
         [(t + INTERVAL, 30.0) for t in times if t + INTERVAL < boundary]),
        # Rows above and below the row that the archive chose from two replicas.
        ({'__name__': 'conflict', 'case': 'values'},
         [(t, 100.25 + i * 2 if i % 2 else 1000.0) for i, t in enumerate(times)]),
    ]


def index_rows(store, packs):
    """Rows, blocks and bytes that the committed packs hold, read from their indexes.

    The blocks of a series are compared across all packs of its window: two of
    them overlap when one starts at or before the end of an earlier one.
    """
    total = {'rows': 0, 'blocks': 0, 'series': 0, 'data_bytes': 0, 'index_bytes': 0,
             'blocks_outside_window': 0, 'overlapping_blocks': 0, 'series_with_several_blocks': 0,
             'most_block_rows': 0}
    by_series = {}
    for ref in packs:
        index = read_pack_index((store / ref['index_key']).read_bytes())
        total['data_bytes'] += ref['data_bytes']
        total['index_bytes'] += ref['index_bytes']
        total['series'] += len(index['series'])
        names = [series['labels'].get('__name__', '').encode() for series in index['series']]
        assert (ref['min_name'], ref['max_name']) == tuple('\\x' + name.hex() for name in (min(names), max(names))), ref
        for series in index['series']:
            key = (ref['window_id'], json.dumps(series['labels'], sort_keys=True))
            for block in series['blocks']:
                total['rows'] += block['rows']
                total['blocks'] += 1
                total['most_block_rows'] = max(total['most_block_rows'], block['rows'])
                if block['min_timestamp'] < index['start_ms'] or block['max_timestamp'] >= index['end_ms']:
                    total['blocks_outside_window'] += 1
                by_series.setdefault(key, []).append((block['min_timestamp'], block['max_timestamp']))
    for blocks in by_series.values():
        blocks.sort()
        total['series_with_several_blocks'] += len(blocks) > 1
        total['overlapping_blocks'] += sum(later[0] <= earlier[1] for earlier, later in zip(blocks, blocks[1:]))
    return total


def has_result(data):
    """Whether an API answer or a raw export holds at least one series or value."""
    return bool(data['result'] if isinstance(data, dict) else data)


def raw_export(port, tenant, start, end):
    """Every raw sample of a tenant in [start, end], as sorted export lines."""
    body = request(f'http://127.0.0.1:{port}/select/{tenant}/prometheus/api/v1/export?' +
                   urllib.parse.urlencode({'match[]': '{__name__!=""}', 'start': start / 1000, 'end': end / 1000}))
    lines = []
    for line in body.decode().splitlines():
        if line:
            item = json.loads(line)
            lines.append(json.dumps(item, sort_keys=True))
    return sorted(lines)


class _NormalizationRunner:
    def __init__(self, work, args):
        self.work = work.resolve()
        self.args = args
        self.procs = Processes(self.work, args.gomaxprocs)
        self.binary = ROOT / '.bin/vmtier'
        self.tenants = ['1:2', '7:9', EMPTY_TENANT]
        self.services = {}
        self.comparisons = 0
        self.nonempty = 0
        self.report = {
            'started_at_utc': datetime.datetime.now(datetime.timezone.utc).isoformat(),
            'status': 'running', 'backend': 'local', 'replicas': 2,
            'vm_revision': '02bcbd7e56a1d341b31dfb74d96d631e8df323f7',
            'comparison': 'exact labels, timestamps and numeric strings; no tolerance',
            'reference': 'stock cluster with all samples and no Cold tier',
            'checks': [], 'forms': {}, 'runtime': self.procs.runtime,
            'limitations': ['loopback local filesystem and SQLite; no real provider',
                            'the Hot history drop is reconstructed, not natural VM retention expiry',
                            'the fixture is small; this is not a performance measurement'],
        }

    def node_inserts(self, cluster):
        """One stock vminsert for each storage node, to give the nodes different rows."""
        ports = []
        for i, write in enumerate(cluster.storage_write):
            port = free_port()
            cluster.procs.append(self.procs.start(
                f'{cluster.name}-node-insert-{i}',
                [ROOT / '.bin/vminsert', f'-httpListenAddr=127.0.0.1:{port}',
                 f'-storageNode=127.0.0.1:{write}', '-replicationFactor=1', '-memory.allowedBytes=128MiB'],
                f'http://127.0.0.1:{port}/health'))
            ports.append(port)
        return ports

    def ingest(self):
        horizon = fixture_horizon(int(time.time() * 1000))
        self.start, self.boundary, self.end = horizon['start_ms'], horizon['boundary_ms'], horizon['end_ms']
        self.deadline_ms = horizon['next_eligible_at_ms']
        self.age_ms = horizon['archive_age_ms']
        self.report['fixture'] = dict(horizon, tenants=self.tenants, empty_tenant=EMPTY_TENANT)
        self.ref = Cluster(self.procs, 'ref', 2)
        self.hot = Cluster(self.procs, 'hot', 2)
        written = 0
        for cluster in (self.ref, self.hot):
            cluster.start('full')
            nodes = self.node_inserts(cluster)
            for i, tenant in enumerate(self.tenants):
                if tenant == EMPTY_TENANT:
                    # Only rows that are too young to archive.
                    remote_write(cluster.insert, tenant, fixture(self.start, self.boundary, self.end, i),
                                 start=self.boundary)
                    continue
                written += remote_write(cluster.insert, tenant, fixture(self.start, self.boundary, self.end, i))
                written += remote_write(cluster.insert, tenant, shared_series(self.start, self.boundary))
                for node, port in enumerate(nodes):
                    written += remote_write(port, tenant, node_series(self.start, self.boundary, node))
            cluster.flush()
        self.report['fixture']['written_rows_per_cluster'] = written // 2
        for tenant in self.tenants:
            window = {'start': self.start, 'end': self.end}
            expected = raw_export(self.ref.select, tenant, **window)
            assert expected == raw_export(self.hot.select, tenant, **window), f'{tenant}: Hot differs from the reference'
        self.report['checks'].append('the reference and Hot return the same raw samples before archiving')
        self.check_conflicts_exist()

    def check_conflicts_exist(self):
        """Require that the storage nodes of the reference really hold conflicting rows."""
        tenant, steps = self.tenants[0], (self.boundary - self.start) // INTERVAL
        series = {}
        for line in raw_export(self.ref.select, tenant, self.start, self.boundary - 1):
            item = json.loads(line)
            if item['metric']['__name__'] == 'conflict':
                series[item['metric']['case']] = item['values']
        # Each node alone holds the greater number at every second timestamp.
        assert series['values'] == [100 + i + .5 for i in range(steps)], series['values'][:8]
        # A number replaces the stale marker of the other node; a marker on
        # both nodes stays (the export writes it as null).
        assert [value is None for value in series['stale']] == [i % 7 == 0 for i in range(steps)], series['stale'][:16]
        assert len(series['partial']) == steps and len(series['adjacent']) == 2 * steps
        assert series['scales'] == [round(i % 50 + .123456789, 9) for i in range(steps)], series['scales'][:8]
        self.report['checks'].append(
            'the storage nodes hold conflicting rows: the reference returns the greater number, and a number before a stale marker')

    def archive(self, form, name=None, source_port=None, shards=None):
        name = name or form
        source = {'id': 'hot', 'url': f'http://127.0.0.1:{source_port or self.hot.select}'}
        if shards:
            source['shards'] = shards
        streams = len(self.tenants) * (SHARDS if shards else 1)
        root = self.work / name
        store, catalog_dir = root / 'objects', root / 'catalog'
        root.mkdir()
        cfg = {
            'store': {'type': 'local', 'path': str(store)},
            'catalog': {'type': 'sqlite', 'path': str(catalog_dir), 'id': 'normalization-' + name},
            'tenants': self.tenants, 'sources': [source],
            'archive_age': f'{self.age_ms}ms', 'hot_retention': '240h', 'lateness': '30m',
            'safety_margin': '30m', 'window': '1h', 'lateness_enforced': True,
            'coverage_start_ms': self.start, # Several workers archive the shards at the same time.
            'service': {'archive_interval': '100ms', 'archive_workers': 3 if shards else 1},
            'archive_normalization': form,
        }
        if self.args.pack_max_blocks:
            cfg['max_pack_blocks'] = self.args.pack_max_blocks
        if self.args.block_rows:
            cfg['max_block_rows'] = self.args.block_rows
        config = root / 'config.json'
        config.write_text(json.dumps(cfg, indent=2) + '\n')
        self.procs.command_stats([self.binary, 'catalog', 'init', '-config', config], root / 'init.log')
        rpc, http = free_port(), free_port()
        process = self.procs.start(
            'serve-' + name,
            [self.binary, 'serve', '-config', config, '-listen', f'127.0.0.1:{rpc}', '-http', f'127.0.0.1:{http}'],
            f'http://127.0.0.1:{http}/health')
        wait_ready(process, http, self.work)
        state = snapshot(catalog_dir / 'catalog.db')
        windows = streams * (self.boundary - self.start) // HOUR
        assert len(state['windows']) == windows, f'{form}: {len(state["windows"])} windows, want {windows}'
        assert all(row['end_ms'] == self.boundary for row in state['coverage']), state['coverage']
        assert_stream_totals(state['coverage'], state['windows'], state['packs'])
        stored = index_rows(store, state['packs'])
        observed = metrics(http)
        counters = {key: int(observed[key]) for key in (
            'vmtier_archive_samples_total', 'vmtier_archive_source_samples_total',
            'vmtier_archive_stored_samples_total', 'vmtier_archive_normalized_windows_total',
            'vmtier_archive_normalization_fallbacks_total', 'vmtier_archive_committed_windows_total',
            'vmtier_archive_series_groups_total')}
        assert counters['vmtier_archive_committed_windows_total'] == windows, counters
        assert counters['vmtier_archive_stored_samples_total'] == stored['rows'], (counters, stored)
        assert counters['vmtier_archive_normalization_fallbacks_total'] == 0, counters
        # No pack belongs to the tenant whose windows are empty.
        empty = {window['id'] for window in state['windows'] if window['tenant'] == EMPTY_TENANT}
        assert len(empty) == streams // len(self.tenants) * (self.boundary - self.start) // HOUR
        assert not [ref for ref in state['packs'] if ref['window_id'] in empty], 'an empty window published a pack'
        self.services[name] = {'process': process, 'rpc': rpc, 'http': http, 'store': store, 'state': state}
        self.report['forms'][name] = {'windows': windows, 'packs': len(state['packs']), 'stored': stored,
                                      'counters': counters}
        return stored, counters

    def check_forms(self):
        normalized, normalized_counters = self.archive('lossless')
        exported, exported_counters = self.archive('off')
        logical = normalized_counters['vmtier_archive_samples_total']
        assert logical == exported_counters['vmtier_archive_samples_total'], 'the forms verified different sample counts'
        expected = sum(len(raw_values) for tenant in self.tenants
                       for raw_values in self.reference_values(tenant))
        assert logical == expected, f'archived {logical} samples, the reference holds {expected}'
        assert normalized['rows'] == logical, (normalized, logical)
        assert normalized['blocks_outside_window'] == 0 and normalized['overlapping_blocks'] == 0, normalized
        # The dense series needs two blocks in each window of each tenant with
        # archived samples, so the overlap check compares real pairs of blocks.
        dense_windows = (len(self.tenants) - 1) * (self.boundary - self.start) // HOUR
        assert normalized['series_with_several_blocks'] >= dense_windows, normalized
        # The dense series fills blocks, so its largest block shows the limit.
        assert normalized['most_block_rows'] == (self.args.block_rows or 8192), normalized
        assert normalized_counters['vmtier_archive_normalized_windows_total'] == \
            normalized_counters['vmtier_archive_committed_windows_total']
        assert exported_counters['vmtier_archive_normalized_windows_total'] == 0
        # The exported form keeps replica copies and rows of other windows. It
        # drops only a block that has no row inside the window. The two
        # services export at different times, and Hot merges its parts in the
        # background, so their exported row counts can differ.
        assert exported['rows'] <= exported_counters['vmtier_archive_source_samples_total']
        assert exported['rows'] >= 2 * logical and exported['blocks_outside_window'] > 0, (exported, logical)
        assert normalized_counters['vmtier_archive_source_samples_total'] >= 2 * logical
        self.report['logical_samples'] = logical
        self.report['rows_per_logical_sample'] = {'lossless': normalized['rows'] / logical,
                                                  'off': exported['rows'] / logical}
        self.report['checks'].append(
            'the normalized packs hold one row for each verified sample, inside their window and in blocks that do not overlap; '
            'the exported packs hold the replica copies and the rows of neighbouring windows')

    def reference_values(self, tenant):
        """The raw value lists of every reference series in the archived range."""
        for line in raw_export(self.ref.select, tenant, self.start, self.boundary - 1):
            yield json.loads(line)['values']

    def query_expressions(self, end):
        """The shared expressions that need no sample after end, and those of this fixture."""
        shared = [expr for expr in expressions(self.boundary) if ' @ ' not in expr or end >= self.boundary]
        return shared + [f'temperature @ {(self.boundary - HOUR) / 1000}'] + EXTRA_EXPRESSIONS

    def compare_one(self, expected, actual, context):
        """Compare one answer with the reference, and report whether it holds data."""
        compare(expected, actual, context)
        self.comparisons += 1
        self.nonempty += has_result(expected)
        return has_result(expected)

    def compare_queries(self, port, context, start, end):
        """Compare the raw samples and every expression of one frontend with the reference."""
        # An instant query near the end of the range, and when the range also
        # covers Hot, one inside the archived range.
        instants = sorted({end - 7 * MINUTE, min(end, self.boundary - 1) - 7 * MINUTE})
        for tenant in self.tenants:
            raw = self.compare_one(raw_export(self.ref.select, tenant, start, end),
                                   raw_export(port, tenant, start, end), f'{context}: raw samples of {tenant}')
            ranges = archived_instants = 0
            for expr in self.query_expressions(end):
                params = {'query': expr, 'start': start / 1000, 'end': end / 1000, 'step': '60s', 'nocache': '1'}
                ranges += self.compare_one(api(self.ref.select, tenant, 'query_range', params),
                                           api(port, tenant, 'query_range', params), f'{context}: {expr} of {tenant}')
                for at in instants:
                    instant = {'query': expr, 'time': at / 1000, 'nocache': '1'}
                    found = self.compare_one(api(self.ref.select, tenant, 'query', instant),
                                             api(port, tenant, 'query', instant),
                                             f'{context}: instant {expr} at {at} of {tenant}')
                    archived_instants += found and at < self.boundary
            # A comparison of two empty answers proves little: most answers of
            # a tenant with archived samples must hold data.
            if tenant != EMPTY_TENANT:
                expressions_count = len(self.query_expressions(end))
                assert raw and 2 * ranges > expressions_count and 2 * archived_instants > expressions_count, (
                    f'{context}: {tenant} compared mostly empty answers', raw, ranges, archived_instants)
            # The label index of stock VM has a granularity of one day, so the
            # reference also returns the labels of series that have samples
            # only after the archived range. Compare the metadata only when
            # the frontend also reads Hot.
            for path in ('labels', 'label/__name__/values', 'label/case/values', 'series') if end >= self.boundary else ():
                params = {'match[]': '{__name__!=""}', 'start': start / 1000, 'end': end / 1000}
                self.compare_one(api(self.ref.select, tenant, path, params), api(port, tenant, path, params),
                                 f'{context}: {path} of {tenant}')

    def check_groups(self):
        """Archive through a vmselect that refuses requests for more than a few series."""
        port = free_port()
        limits = [f'-search.{flag}={GROUP_SERIES}' for flag in ('maxUniqueTimeseries', 'maxExportSeries')]
        # Its index statistics leave names and values out of each list, as they
        # do by default for more than 1,000 of them.
        limits.append('-search.maxTSDBStatusTopNSeries=3')
        start_select(self.procs, 'limited-select', port, self.hot.storage_read, flags=limits)
        try:
            raw_export(port, self.tenants[0], self.start, self.boundary - 1)
        except urllib.error.HTTPError:
            pass
        else:
            raise AssertionError('the limited source exported all series, so that nothing is split')
        grouped, counters = self.archive('lossless', 'grouped', port)
        whole = self.report['forms']['lossless']
        assert whole['counters']['vmtier_archive_series_groups_total'] == whole['windows'], whole
        windows = (len(self.tenants) - 1) * (self.boundary - self.start) // HOUR
        assert counters['vmtier_archive_series_groups_total'] > 2 * windows, counters
        assert counters['vmtier_archive_samples_total'] == whole['counters']['vmtier_archive_samples_total'], counters
        assert grouped['rows'] == whole['stored']['rows'], (grouped, whole['stored'])
        self.report['checks'].append(
            'a source that lets a request select few series is archived in groups, with the samples of the whole export')
        self.check_shards(port)
        self.check_shard_proposal(self.hot.select)

    def check_shards(self, port):
        """Archive the fixed shards of the same limited source, each in groups."""
        sharded, counters = self.archive('lossless', 'sharded', port, SHARD_TREE)
        whole = self.report['forms']['lossless']
        assert counters['vmtier_archive_samples_total'] == whole['counters']['vmtier_archive_samples_total'], counters
        assert (sharded['rows'], sharded['series']) == (whole['stored']['rows'], whole['stored']['series']), (sharded, whole)
        # Some shard has more series than one request may select.
        assert counters['vmtier_archive_series_groups_total'] > self.report['forms']['sharded']['windows'], counters
        state = self.services['sharded']['state']
        filled = {window['source_id'] for window in state['windows'] for ref in state['packs'] if ref['window_id'] == window['id']}
        assert filled == {f'hot.{i:04d}' for i in range(SHARDS)}, f'only {filled} have series'
        self.report['checks'].append(
            'the shards of a source hold together the series and samples of the whole export, and each has some')

    def check_cold_only(self):
        for form, service in self.services.items():
            port = free_port()
            start_select(self.procs, f'cold-select-{form}', port, [service['rpc']])
            self.compare_queries(port, f'Cold only, {form}', self.start, self.boundary - 1)
        self.report['checks'].append(
            'stock vmselect over each archive alone returns the raw samples and the query results of the reference')

    def check_full_overlap(self):
        """Hot still holds every archived row, on both replicas."""
        for form, service in self.services.items():
            port = free_port()
            start_select(self.procs, f'overlap-select-{form}', port, [*self.hot.storage_read, service['rpc']])
            self.compare_queries(port, f'Hot and Cold hold the archived rows, {form}', self.start, self.end)
        self.report['checks'].append(
            'with every archived row also in Hot, stock vmselect over Hot and Cold returns the raw samples, the query results and the metadata of the reference')

    def check_shard_proposal(self, port):
        """Propose shards for two tenants that no other check reads.

        The command measures a day that is over, which the fixture has not.
        """
        day = int(time.time()) // 86400 - 1
        named, equal = '8:8', '9:9'
        series = {
            named: [{'__name__': f'metric_{name}', 'case': str(i)} for name in 'abcde' for i in range(3)] + [{'job': 'nameless'}],
            # The source counts only the first 1,000 of these values.
            equal: [{'__name__': 'equal', 'id': hashlib.sha256(str(i).encode()).hexdigest()} for i in range(5000)],
        }
        for tenant, labels in series.items():
            remote_write(self.hot.insert, tenant, [(each, [(day * 86400_000 + HOUR, 1.0)]) for each in labels])
        self.hot.flush()

        def shards(name, tenants, limit, tree=None, expect_success=True):
            config = self.work / f'shards-{name}.json'
            cfg = json.loads((self.services['lossless']['store'].parent / 'config.json').read_text())
            source = {'id': 'hot', 'url': f'http://127.0.0.1:{port}'}
            cfg.update(tenants=tenants, sources=[source | ({'shards': tree} if tree else {})])
            config.write_text(json.dumps(cfg))
            log = self.work / f'shards-{name}.log'
            self.procs.command_stats([self.binary, 'shards', '-config', config, '-max-series', limit,
                                      '-replication-factor', 2], log, expect_success=expect_success)
            return json.JSONDecoder().raw_decode(log.read_text()[log.read_text().index('{\n'):])[0]

        whole = [{'tenant': tenant, 'series': len(labels)} for tenant, labels in series.items()]
        # Stock VM counts a new series some seconds after its write. Until then
        # the command can fail, because the source has no series.
        began, counted = time.monotonic(), None
        while counted is None or counted['tenants'] != whole:
            assert time.monotonic() - began < 60, f'the source does not count the written series after 60s: {counted}'
            try:
                counted = shards('counted', [named, equal], 10**6)
            except AssertionError:
                counted = None
            if counted is None or counted['tenants'] != whole:
                time.sleep(1)
        assert counted['proposed'] and not counted['shards'] and 'tree' not in counted, counted

        report = {'named': shards('named', [named], 4), 'equal': shards('equal', [equal], 1000), 'both': shards('both', [named, equal], 1000)}
        for name, limit, least in (('named', 4, 4), ('equal', 1000, 5)):
            sizes = [shard['series'] for shard in report[name]['shards']]
            assert least <= len(sizes) <= 2 * least and max(sizes) <= limit and sum(sizes) == len(series[report[name]['tenants'][0]['tenant']]), report[name]
        measured = shards('measured', [named], 4, report['named']['tree'])
        assert not measured['proposed'] and measured['shards'] == report['named']['shards'], (report, measured)
        coarse = shards('coarse', [named], 4, {'label': '__name__', 'prefixes': ['zz']}, expect_success=False)
        assert 'more series' in coarse['error'] and [s['series'] for s in coarse['shards']] == [0, 16], coarse
        self.report['shard_proposal'] = report
        self.report['checks'].append(
            'the proposed shards of a source are small enough and few, hold all series, and are measured again with the same numbers')

    def _audit(self, config, label, tenant, expect_success=True):
        log = self.work / f'audit-{label}-{tenant.replace(":", "-")}.log'
        self.procs.command_stats([self.binary, 'audit', '-config', config, '-tenant', tenant,
                                  '-start', self.start, '-end', self.boundary], log, expect_success=expect_success)
        # The report is the first line; an error follows it on standard error.
        return json.loads(log.read_text().splitlines()[0])

    def check_audit(self):
        """The audit finds series that only Hot has, and nothing before they are written.

        Its source lists at most two series at once, so that the audit divides
        larger metrics. The written series stay in Hot until
        check_conflicting_overlap recreates it.
        """
        port = free_port()
        start_select(self.procs, 'audit-select', port, self.hot.storage_read, flags=['-search.maxSeries=2'])
        self.archive('lossless', 'audited', port)
        service = self.services.pop('audited')
        self.procs.stop(service['process'])
        assert service['process'].returncode == 0, service['process'].returncode
        config = service['store'].parent / 'config.json'
        # The same source with shards, which are audited together.
        self.archive('lossless', 'audited-shards', port, SHARD_TREE)
        service = self.services.pop('audited-shards')
        self.procs.stop(service['process'])
        assert service['process'].returncode == 0, service['process'].returncode
        sharded = service['store'].parent / 'config.json'
        windows = (self.boundary - self.start) // HOUR
        for tenant in self.tenants:
            together = self._audit(sharded, 'sharded', tenant)
            assert together['shards'] == SHARDS and together['complete'] and together['missing_series'] == 0, together
            report = self._audit(config, 'whole', tenant)
            assert report['complete'] and report['missing_series'] == 0 and len(report['windows']) == windows, report
            published = [w['published_series'] for w in report['windows']]
            assert all(n == 0 if tenant == EMPTY_TENANT else n > 10 for n in published), report
            assert all(w['listed_series'] == w['published_series'] + w['listed_without_samples']
                       for w in report['windows']), report
            assert together['windows'] == report['windows'], (together, report)

        tenant, first = self.tenants[0], self.start + HOUR
        times = range(self.start, first, INTERVAL)
        extra = [{'__name__': 'conflict', 'case': 'not archived'}, {'__name__': 'conflict'},
                 {'__name__': 'not_archived', 'odd label "é"': 'a\\b"\n,}'}, {'job': 'nameless'},
                 # The source takes this label for a query of paths.
                 {'__name__': 'conflict', '__graphite__': 'a.b'},
                 # The source decodes this name in the path of a request.
                 *({'__name__': 'not_archived_either', 'U__pod': str(i)} for i in range(3))]
        remote_write(self.hot.insert, tenant, [(labels, [(t, 1.0) for t in times]) for labels in extra])
        self.hot.flush()
        # Stock VM lists a new series some seconds after its write (ADR 0010).
        began = time.monotonic()
        while True:
            report = self._audit(config, 'missing', tenant, expect_success=False)
            assert report['complete'], report
            assert [w['missing_series'] for w in report['windows'][1:]] == [0] * (windows - 1), report
            examples = report['windows'][0].get('missing_examples', [])
            assert all(e['labels'] in extra and e['samples'] == len(times) for e in examples), report
            if len(examples) == len(extra):
                break
            assert time.monotonic() - began < 60, f'the audit does not find all series after 60s: {report}'
            time.sleep(1)
        assert report['missing_series'] == len(extra), report
        together = self._audit(sharded, 'sharded-missing', tenant, expect_success=False)
        assert together['complete'] and together['missing_series'] == len(extra), together
        self.procs.command_stats([self.binary, 'backfill', '-config', config, '-tenant', tenant,
                                  '-start', self.start, '-end', first], self.work / 'audit-backfill.log')
        repaired = self._audit(config, 'repaired', tenant)
        assert repaired['complete'] and repaired['missing_series'] == 0, repaired
        assert repaired['windows'][0]['published_series'] == \
            report['windows'][0]['published_series'] + len(extra), (report, repaired)
        self.report['audit'] = {'missing': report, 'repaired': repaired}
        self.report['checks'].append(
            'the audit finds each series that only Hot has, reports no other, and passes after a backfill; '
            'it reports the same for a source with shards')

    def wait_hot_all_series(self, late):
        """Wait until the recreated Hot serves its written series to the all-series selector.

        Every series is new to the recreated Hot. Stock VM serves a new series
        to a selector that names it some seconds before it serves it to the
        all-series selector (ADR 0010, ADR 0023), and the comparisons that
        follow export every series with {__name__!=""}. Hot is ready when, for
        each tenant, the all-series export equals the exports of the written
        metric names, and each written name is served. Only Hot is read, so
        the comparisons that follow stay exact.
        """
        began, attempts = time.monotonic(), 0
        while True:
            attempts += 1
            missing = []
            for i, tenant in enumerate(self.tenants):
                written = [labels for labels, samples in fixture(self.start, self.boundary, self.end, i)
                           if any(t >= self.boundary for t, _ in samples)]
                if tenant != EMPTY_TENANT:
                    written += [labels for labels, _ in late]
                names = sorted({labels['__name__'] for labels in written})
                named = {}
                for name in names:
                    body = request(f'http://127.0.0.1:{self.hot.select}/select/{tenant}/prometheus/api/v1/export?' +
                                   urllib.parse.urlencode({'match[]': '{__name__="%s"}' % name,
                                                           'start': self.start / 1000, 'end': self.end / 1000}))
                    named[name] = sorted(json.dumps(json.loads(line), sort_keys=True)
                                         for line in body.decode().splitlines() if line)
                served = sorted(line for lines in named.values() for line in lines)
                if raw_export(self.hot.select, tenant, self.start, self.end) != served or \
                        not all(named.values()):
                    missing.append(tenant)
            if not missing:
                self.report['hot_all_series_wait'] = {'attempts': attempts,
                                                      'seconds': round(time.monotonic() - began, 3)}
                return
            assert time.monotonic() - began < 60, \
                f'the recreated Hot does not serve the written series of {missing} to {{__name__!=""}} after 60s'
            time.sleep(1)

    def check_conflicting_overlap(self):
        """Hot loses the archived rows and receives other rows at archived timestamps."""
        self.hot.stop()
        self.hot.start('recent-only')
        for i, tenant in enumerate(self.tenants):
            remote_write(self.hot.insert, tenant, fixture(self.start, self.boundary, self.end, i), start=self.boundary)
        late = late_series(self.start, self.boundary)
        for tenant in self.tenants:
            if tenant != EMPTY_TENANT:
                for cluster in (self.ref, self.hot):
                    remote_write(cluster.insert, tenant, late)
        self.ref.flush()
        self.hot.flush()
        self.wait_hot_all_series(late)
        before = {form: snapshot(service['store'].parent / 'catalog' / 'catalog.db')
                  for form, service in self.services.items()}
        for form, service in self.services.items():
            assert before[form] == service['state'], f'{form}: the catalog changed after the archive'
            port = free_port()
            start_select(self.procs, f'late-select-{form}', port, [*self.hot.storage_read, service['rpc']])
            self.compare_queries(port, f'Hot rows conflict with archived rows, {form}', self.start, self.end)
        # The new Hot holds no archived row of the series that received no
        # late row, so those samples came from Cold. This query runs last: an
        # empty answer of Hot before the late rows are written hides them from
        # later queries of the same range.
        for tenant in self.tenants:
            left = request(f'http://127.0.0.1:{self.hot.select}/select/{tenant}/prometheus/api/v1/export?' +
                           urllib.parse.urlencode({'match[]': '{__name__=~"dense|gap_series|resets_total|temperature"}',
                                                   'start': self.start / 1000, 'end': (self.boundary - 1) / 1000}))
            assert not left.strip(), f'archived samples remain in the recreated Hot: {left[:500]}'
        self.report['checks'].append(
            'Hot rows that are greater, smaller or stale at archived timestamps merge with each archive as they merge in the reference; '
            'the recreated Hot holds no archived row of the other series')

    def run(self):
        report_path = self.work / 'results.json'
        try:
            check_required_binaries()
            self.report['provenance'] = provenance(('e2e_normalization.py', 'e2e_common.py', 'e2e_serve.py'))
            self.report['platform'] = platform.platform()
            self.ingest()
            self.check_forms()
            self.check_groups()
            self.check_cold_only()
            self.check_full_overlap()
            self.check_audit()
            self.check_conflicting_overlap()
            assert int(time.time() * 1000) < self.deadline_ms, 'run exceeded the 30-minute fixed archive horizon'
            self.report['exact_comparisons'] = self.comparisons
            self.report['comparisons_with_data'] = self.nonempty
            self.report['status'] = 'passed'
        except Exception as error:
            self.report['status'], self.report['failure'] = 'failed', str(error)[:4000]
            raise
        finally:
            self.procs.close()
            self.report['finished_at_utc'] = datetime.datetime.now(datetime.timezone.utc).isoformat()
            report_path.write_text(json.dumps(self.report, indent=2, sort_keys=True) + '\n')
            print(json.dumps({'status': self.report['status'], 'failure': self.report.get('failure'),
                              'results': str(report_path), 'exact_comparisons': self.comparisons,
                              'comparisons_with_data': self.nonempty,
                              'rows_per_logical_sample': self.report.get('rows_per_logical_sample')}, indent=2),
                  flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--workdir', type=Path, required=True)
    parser.add_argument('--pack-max-blocks', type=positive_int,
                        help='per-pack block limit; a small value forces several packs in a window')
    parser.add_argument('--block-rows', type=positive_int,
                        help='row limit of a normalized block; a small value divides the blocks of a series')
    parser.add_argument('--gomaxprocs', type=positive_int)
    args = parser.parse_args()
    if args.workdir.exists() and any(args.workdir.iterdir()):
        parser.error('--workdir must be new or empty; existing evidence is preserved')
    args.workdir.mkdir(parents=True, exist_ok=True)
    _NormalizationRunner(args.workdir, args).run()


if __name__ == '__main__':
    main()
