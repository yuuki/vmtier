#!/usr/bin/env python3
"""Build a fresh archive from two stopped vmstorage directory backups."""
import argparse
import json
import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import with_postgres
from e2e_common import ROOT, Cluster, Processes, api, compare, free_port, remote_write, start_select, test_s3_request


def exercise(work, procs, dsn):
    binary = ROOT / '.bin/vmtier'
    hour = 3600000
    end = (int(time.time() * 1000) // hour - 2) * hour
    origin, split, handoff = end - 6 * hour, end - 4 * hour, end - 2 * hour
    cfg, plan = work / 'config.json', work / 'history.json'
    catalog = work / 'catalog'
    tenant = '1:2'
    live = Cluster(procs, 'live', 1)
    restored = Cluster(procs, 'restore', 2)

    def sources(cluster):
        return [{'id': 'hot', 'url': f'http://127.0.0.1:{cluster.select}'}]

    store = dict(type='local', path=str(work / 'objects'))
    env = dict(os.environ, AWS_ACCESS_KEY_ID='vmtier-test', AWS_SECRET_ACCESS_KEY='vmtier-test-secret')
    if moto := os.environ.get('MOTO_SERVER'):
        port = str(free_port())
        endpoint = 'http://127.0.0.1:' + port
        procs.start('s3', [moto, '-H', '127.0.0.1', '-p', port], endpoint, env)
        test_s3_request(endpoint + '/history-test', 'PUT', b'')
        store = dict(type='s3', endpoint=endpoint, bucket='history-test', prefix='new')
    target = dict(type='sqlite', path=str(catalog), id='new')
    service = {}
    if dsn:
        if not moto:
            raise ValueError('--postgres requires MOTO_SERVER')
        target = dict(type='postgres', id='new', dsn_env='HISTORY_DSN')
        env['HISTORY_DSN'] = dsn
        service = dict(max_replicas=2, archive_lease_ttl='3s')
        store.update(requests_per_second=80, max_concurrent_requests=8, max_queued_requests=64)
    cfg.write_text(json.dumps(dict(
        catalog=target, service=service,
        store=store, tenants=[tenant],
        sources=sources(live), archive_age='2h', hot_retention='6h', window='1h',
        safety_margin='15m', lateness='30m', coverage_start_ms=origin, lateness_enforced=True)))
    ranges = [('A', origin, split), ('B', split, handoff)]
    plan.write_text(json.dumps(dict(catalog_id='new', vm_version='v1.156.0-cluster', generations=[
        dict(id=name, inventory='copy-'+name, completeness_verified=False, start_ms=start,
             end_ms=stop, restore_retention='720h', sources=sources(restored))
        for name, start, stop in ranges])))

    def run(cmd, *args):
        return subprocess.check_output([binary, cmd, *args, '-config', cfg], env=env, timeout=60)

    def overlap(name, boundary, mode):
        run('history-overlap', '-plan', plan, '-generation', name, '-tenant', tenant,
            '-source', 'hot', '-closed', '-start', str(boundary-1), '-end', str(boundary+1),
            mode, work / (name + '.evidence'))

    rows = [(t, i) for i, t in enumerate(range(origin, end, hour // 2))]
    rows.extend([(split-1, 30), (handoff-1, 40)])
    rows.sort()

    def write(cluster, samples):
        remote_write(cluster.insert, tenant, [({'__name__': 'history_test'}, samples)])
        cluster.flush()
        # A successful write can precede visibility to the archive selector.
        deadline = time.monotonic() + 60
        expected = [[t / 1000, str(v)] for t, v in samples]
        while True:
            params = {'query': '{__name__!=""}[7h]', 'time': end / 1000}
            found = api(cluster.select, tenant, 'query', params)['result']
            if len(found) == 1 and found[0]['values'] == expected:
                break
            if time.monotonic() >= deadline:
                raise AssertionError(f'{cluster.name} did not serve all samples: {found}')
            time.sleep(0.5)

    for name, start, stop in ranges:
        restored.start('original'+name)
        write(restored, [(t, v) for t, v in rows if start-1 <= t <= stop])
        restored.stop()
        for i in range(restored.replicas):
            shutil.copytree(work / f'restore-storage-{i}-original{name}', work / f'restore-storage-{i}-{name}')
        restored.start(name)
        if name == 'B':
            overlap('A', split, '-compare')
        overlap(name, stop, '-save')
        restored.stop()
    live.start('current')
    write(live, [(t, v) for t, v in rows if t >= handoff-1])
    overlap('B', handoff, '-compare')
    confirmed = json.loads(plan.read_text())
    for generation in confirmed['generations']:
        generation['completeness_verified'] = True
    plan.write_text(json.dumps(confirmed))
    run('catalog', 'init')
    for name, start, stop in ranges:
        restored.start(name)
        status = json.loads(run('import-history', '-plan', plan, '-generation', name))
        assert status['coverage'][0]['end_ms'] == stop, status
        restored.stop()
    run('verify')
    rpc, http, cold = free_port(), free_port(), free_port()
    procs.start('service', [binary, 'serve', '-config', cfg, '-listen', f'127.0.0.1:{rpc}',
                            '-http', f'127.0.0.1:{http}'], f'http://127.0.0.1:{http}/ready', env)
    start_select(procs, 'cold', cold, [rpc])
    result = api(cold, tenant, 'query', {'query': 'history_test[6h]', 'time': (end-1)/1000})
    compare([[t/1000, str(v)] for t, v in rows], result['result'][0]['values'], 'history and Hot catch-up')
    reference = Cluster(procs, 'reference', 1)
    reference.start('full')
    write(reference, rows)
    for boundary in (split, handoff):
        params = {'query': 'rate(history_test[1h])', 'time': (boundary + hour // 4) / 1000}
        expected = api(reference.select, tenant, 'query', params)
        assert expected['result'], expected
        compare(expected, api(cold, tenant, 'query', params), 'rate across handoff')
    params = {'match[]': 'history_test', 'start': origin / 1000, 'end': (end - 1) / 1000}
    compare(api(reference.select, tenant, 'series', params), api(cold, tenant, 'series', params), 'series')
    print('Two restored generations and live catch-up passed')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--postgres', action='store_true')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        processes = Processes(Path(directory))
        dsn, stop = with_postgres.start() if args.postgres else (None, None)
        try:
            exercise(Path(directory), processes, dsn)
        finally:
            processes.close()
            if stop:
                stop()
