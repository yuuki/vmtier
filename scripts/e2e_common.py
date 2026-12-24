"""Shared stock-VM E2E test harness primitives. Python standard library only.

All processes, temporary data directories, and fault injectors are loopback-only
and scoped to a caller-supplied work directory.
"""
import argparse
import base64
import datetime
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import resource
import shutil
import socket
import statistics
import struct
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # loopback tests only
ALLOCATED_PORTS = set()
STALE = struct.unpack('<d', struct.pack('<Q', 0x7ff0000000000002))[0]
BINARY_INDEX_MAGIC = b'VMTIDX\x00\x01'


def _uvarint(data, at):
    value = shift = 0
    while True:
        byte = data[at]
        at += 1
        value |= (byte & 0x7f) << shift
        if byte < 0x80:
            return value, at
        shift += 7


def read_pack_index(data):
    """Decode a pack index of either encoding into the layout of the JSON index.

    A binary index (ADR 0022) is decoded without the service, so that a suite
    which inspects stored indexes is a second reader of the format. The result
    has no native names and no checksums of blocks.
    """
    if not data.startswith(BINARY_INDEX_MAGIC):
        return json.loads(data)
    header_len = struct.unpack_from('<I', data, 8)[0]
    assert hashlib.sha256(data[:header_len - 32]).digest() == data[header_len - 32:header_len], 'index header checksum'
    at = 12
    version, = struct.unpack_from('<I', data, at)
    at += 4
    texts = []
    for _ in range(2):
        length, = struct.unpack_from('<H', data, at)
        texts.append(data[at + 2:at + 2 + length].decode())
        at += 2 + length
    account, project, start, end, size = struct.unpack_from('<IIqqq', data, at)
    at += 32
    pack_sha = data[at:at + 32].hex()
    at += 32
    series_count, block_count, symbol_count, _ = struct.unpack_from('<IIII', data, at)
    at += 16
    sections = []
    for _ in range(4):
        offset, length = struct.unpack_from('<QQ', data, at)
        section = data[offset:offset + length]
        assert hashlib.sha256(section).digest() == data[at + 16:at + 48], 'index section checksum'
        sections.append(section)
        at += 48
    symbols_raw, series_raw, blocks_raw, _ = sections

    def entries(section, count):
        offsets = struct.unpack_from(f'<{count + 1}I', section, 0)
        body = section[(count + 1) * 4:]
        return [body[offsets[i]:offsets[i + 1]] for i in range(count)]

    symbols = [raw.decode() for raw in entries(symbols_raw, symbol_count)]
    assert len(blocks_raw) == block_count * 64, 'index block section'
    series = []
    for raw in entries(series_raw, series_count):
        group, at = _uvarint(raw, 0)
        tags, at = _uvarint(raw, at)
        labels = {'__name__': symbols[group]}
        for _ in range(tags):
            key, at = _uvarint(raw, at)
            value, at = _uvarint(raw, at)
            labels[symbols[key]] = symbols[value]
        first, at = _uvarint(raw, at)
        count, at = _uvarint(raw, at)
        blocks = []
        for i in range(first, first + count):
            offset, length, rows, low, high = struct.unpack_from('<QIIqq', blocks_raw, i * 64)
            blocks.append({'offset': offset, 'length': length, 'rows': rows, 'min_timestamp': low, 'max_timestamp': high})
        series.append({'labels': labels, 'blocks': blocks})
    return {'version': version, 'vm_version': texts[0], 'vm_revision': texts[1],
            'tenant': {'account_id': account, 'project_id': project},
            'start_ms': start, 'end_ms': end, 'size': size, 'sha256': pack_sha, 'series': series}

# The coverage columns that hold a stream's range. The others are committed
# totals derived from the packs (ADR 0012), which a re-archived window may
# change, so range comparisons leave them out.
COVERAGE_RANGE_COLUMNS = ('tenant', 'source_id', 'start_ms', 'end_ms')


def request(url, data=None, headers=None, timeout=30):
    req = urllib.request.Request(url, data=data, headers=headers or {})
    with HTTP.open(req, timeout=timeout) as r:
        return r.read()


def api(port, tenant, path, params=None):
    url = f'http://127.0.0.1:{port}/select/{tenant}/prometheus/api/v1/{path}'
    if params:
        url += '?' + urllib.parse.urlencode(params, doseq=True)
    value = json.loads(request(url))
    if value.get('status') != 'success' or value.get('isPartial'):
        raise AssertionError(f'Unexpected response: {value}')
    return value['data']


def test_s3_request(url, method='GET', data=None):
    # SigV4 with public, test-only credentials; production calls use the AWS Go SDK.
    parsed = urllib.parse.urlsplit(url)
    path = urllib.parse.quote(urllib.parse.unquote(parsed.path), safe='/~')
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    day = stamp[:8]
    digest = hashlib.sha256(data or b'').hexdigest()
    signed = 'host;x-amz-content-sha256;x-amz-date'
    canonical_headers = f'host:{parsed.netloc}\nx-amz-content-sha256:{digest}\nx-amz-date:{stamp}\n'
    canonical = f'{method}\n{path}\n{parsed.query}\n{canonical_headers}\n{signed}\n{digest}'
    scope = f'{day}/us-east-1/s3/aws4_request'
    to_sign = f'AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}'
    key = b'AWS4vmtier-test-secret'
    for value in [day, 'us-east-1', 's3', 'aws4_request']:
        key = hmac.new(key, value.encode(), hashlib.sha256).digest()
    signature = hmac.new(key, to_sign.encode(), hashlib.sha256).hexdigest()
    headers = {
        'Content-Type': 'application/octet-stream',
        'Content-MD5': base64.b64encode(hashlib.md5(data or b'').digest()).decode(),
        'X-Amz-Date': stamp,
        'X-Amz-Content-Sha256': digest,
        'Authorization': f'AWS4-HMAC-SHA256 Credential=vmtier-test/{scope}, SignedHeaders={signed}, Signature={signature}',
    }
    req = urllib.request.Request(url, method=method, data=data, headers=headers)
    with HTTP.open(req, timeout=30) as response:
        return response.read()


def free_port():
    while True:
        with socket.socket() as s:
            s.bind(('127.0.0.1', 0))
            port = s.getsockname()[1]
        if port not in ALLOCATED_PORTS:
            ALLOCATED_PORTS.add(port)
            return port


def varint(n):
    out = bytearray()
    while n >= 128:
        out.append((n & 127) | 128)
        n >>= 7
    out.append(n)
    return bytes(out)


def field(n, b):
    return varint(n << 3 | 2) + varint(len(b)) + b


def snappy_literal(raw):
    # Valid raw Snappy stream using literal-only encoding; compressor-independent.
    out = bytearray(varint(len(raw)))
    for i in range(0, len(raw), 65536):
        b = raw[i:i + 65536]
        n = len(b) - 1
        if n < 60:
            out.append(n << 2)
        else:
            width = (n.bit_length() + 7) // 8
            out.append((59 + width) << 2)
            out.extend(n.to_bytes(width, 'little'))
        out.extend(b)
    return bytes(out)


def remote_write(port, tenant, series, start=None):
    ts_messages = []
    count = 0
    for labels, samples in series:
        samples = [(t, v) for t, v in samples if start is None or t >= start]
        if not samples:
            continue
        msg = b''.join(field(1, field(1, k.encode()) + field(2, v.encode()))
                       for k, v in sorted(labels.items()))
        msg += b''.join(field(2, b'\x09' + struct.pack('<d', v) + b'\x10' + varint(t))
                        for t, v in samples)
        ts_messages.append(field(1, msg))
        count += len(samples)
    request(f'http://127.0.0.1:{port}/insert/{tenant}/prometheus/api/v1/write',
            snappy_literal(b''.join(ts_messages)),
            {'Content-Type': 'application/x-protobuf', 'Content-Encoding': 'snappy',
             'X-Prometheus-Remote-Write-Version': '0.1.0'})
    return count


def fixture(start, boundary, end, tenant_index):
    times = list(range(start, end + 1, 30000))
    scale = tenant_index + 1
    series = []
    for instance in ['a', 'b']:
        offset = (instance == 'b') * 17
        labels = {'job': 'demo', 'instance': instance, 'zone': 'east' if instance == 'a' else 'west', 'aaa': 'priority-order', 'z': 'tail'}
        series.append((dict(labels, __name__='requests_total'),
                       [(t, float((i if t < boundary + 60000 else i - 362) * scale + offset))
                        for i, t in enumerate(times)]))
        series.append((dict(labels, __name__='temperature'),
                       [(t, round(math.sin(i / 7) * 12.5 + scale * 20 + offset, 9))
                        for i, t in enumerate(times)]))
        series.append((dict(labels, __name__='factor'), [(t, float(scale)) for t in times]))
    series += [
        ({'__name__': 'irregular', 'job': 'demo'},
         [(t + (i % 3) * 1000, float(i % 11)) for i, t in enumerate(times) if i % 7 not in (2, 3)]),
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
         [(t, STALE if i in (200, 360) else 3.0 * scale) for i, t in enumerate(times) if not 200 < i < 220]),
        ({'__name__': 'duplicates'},
         [(t, v) for t in times for v in (1.0 * scale, 1.0 * scale, 2.0 * scale)]),
        ({'__name__': 'millisecond_boundary'},
         [(boundary - 1, 11.0 * scale), (boundary, 12.0 * scale), (boundary + 1, 13.0 * scale)]),
    ]
    return series


def fixture_horizon(clock_ms):
    """Keep a fixed complete-window boundary for 30 minutes of real wall time."""
    hour = 3600000
    floor = clock_ms // hour * hour
    boundary = floor - 3 * hour
    return {'start_ms': floor - 6 * hour, 'boundary_ms': boundary,
            'end_ms': floor - hour, 'window_ms': hour,
            'created_at_ms': clock_ms, 'archive_age_ms': clock_ms - boundary - hour // 2,
            'next_eligible_at_ms': clock_ms + hour // 2}


def positive_int(value):
    value = int(value)
    if value <= 0:
        raise argparse.ArgumentTypeError('must be a positive integer')
    return value


def expressions(boundary):
    return [
        'requests_total', 'temperature', 'cold_only', 'hot_only', 'irregular', 'special', 'stale_series',
        'duplicates', 'churn', 'millisecond_boundary',
        'rate(requests_total[10m])', 'increase(requests_total[20m])',
        'avg_over_time(temperature[7m])', 'sum_over_time(irregular[10m])',
        'sum by (job) (rate(requests_total[10m]))',
        'temperature / on(instance,job,zone) factor',
        'temperature offset 2h', 'avg_over_time(rate(requests_total[3m])[10m:1m])',
        f'temperature @ {boundary / 1000}',
        '{__name__=~"temperature|cold_only",instance!="b"}',
        '{__name__="requests_total",zone=~"east|west"}',
        '{__name__="requests_total",zone!~"west"}',
        '{__name__="empty_label",maybe=""}', '{__name__="empty_label",absent=""}',
        '{__name__="empty_label",absent!="x"}', '{__name__="empty_label",absent=~".*"}',
        '{__name__="empty_label",absent!~"x"}',
        '{__name__=~"cold_only|temperature",job!~".*"}',
        '{__name__=~"cold_only|temperature",job!~"^.*$"}',
        '{__name__=~"cold_only|temperature",job!~"demo|"}',
    ]


def check_required_binaries():
    for name in ('vmstorage', 'vminsert', 'vmselect', 'vmtier'):
        if not (ROOT / '.bin' / name).is_file():
            raise RuntimeError(f'Missing .bin/{name}; build it first')


def provenance(harness_scripts=('e2e_serve.py', 'e2e_common.py', 's3_compat_proxy.py')):
    """Return binary, Go source tree, and harness SHA-256 provenance.

    The default harness_scripts tuple keeps zero-arg provenance() compatible
    with e2e_serve.py and sibling harnesses that import it from e2e_serve.
    """
    digest = hashlib.sha256()
    paths = sorted(list((ROOT / 'cmd').rglob('*.go')) + list((ROOT / 'internal').rglob('*.go')) +
                   [ROOT / 'go.mod', ROOT / 'go.sum'])
    for path in paths:
        digest.update(str(path.relative_to(ROOT)).encode() + b'\0' + path.read_bytes() + b'\0')
    return {
        'executor_hostname': socket.gethostname(),
        'binary_sha256': {name: hashlib.sha256((ROOT / '.bin' / name).read_bytes()).hexdigest()
                          for name in ('vmtier', 'vmstorage', 'vminsert', 'vmselect')},
        'harness_sha256': {name: hashlib.sha256((ROOT / 'scripts' / name).read_bytes()).hexdigest()
                           for name in harness_scripts},
        'go_source_tree_sha256': digest.hexdigest(),
        'go_source_tree_hash_scope': 'sorted cmd/**/*.go, internal/**/*.go, go.mod and go.sum; path NUL bytes NUL',
    }


def find_moto(error_message='Install scripts/requirements-e2e.txt or set MOTO_SERVER'):
    moto = os.environ.get('MOTO_SERVER') or shutil.which('moto_server')
    if not moto and Path('/workspace/tools/moto-venv/bin/moto_server').exists():
        moto = '/workspace/tools/moto-venv/bin/moto_server'
    if not moto:
        raise RuntimeError(error_message)
    return moto


def moto_version(moto):
    python = Path(moto).resolve().parent / 'python'
    if python.is_file():
        return subprocess.check_output(
            [python, '-c', 'from importlib.metadata import version; print(version("moto"))'], text=True).strip()
    return None


def start_moto_bucket(procs, moto, bucket, env):
    s3_port = free_port()
    endpoint = f'http://127.0.0.1:{s3_port}'
    procs.start('moto-s3', [moto, '-H', '127.0.0.1', '-p', str(s3_port)], endpoint, env)
    # Moto is a loopback test double; only this harness creates its test bucket.
    with HTTP.open(urllib.request.Request(endpoint + '/' + bucket, method='PUT', data=b'')) as response:
        response.read()
    return endpoint


def make_object_ops(store, backend):
    """Return (object_get, object_set) closures for temporary harness object stores."""
    def object_url(key):
        return store['endpoint'] + '/' + store['bucket'] + '/' + store['prefix'] + '/' + key

    def object_get(key):
        if backend == 'local':
            return (Path(store['path']) / key).read_bytes()
        return test_s3_request(object_url(key))

    def object_set(key, data):
        # Deliberate corruption touches only this harness's temporary object store.
        if backend == 'local':
            path = Path(store['path']) / key
            if data is None:
                path.unlink()
            else:
                path.write_bytes(data)
        else:
            test_s3_request(object_url(key), 'DELETE' if data is None else 'PUT', data)
            if data is not None:
                assert object_get(key) == data, 'Test S3 mutation failed to persist exact bytes'

    return object_get, object_set


def assert_cold_excludes_young(cold_select, tenants, boundary, end):
    for tenant in tenants:
        young_raw = request(f'http://127.0.0.1:{cold_select}/select/{tenant}/prometheus/api/v1/export?' +
                            urllib.parse.urlencode({'match[]': '{__name__!=""}', 'start': boundary / 1000,
                                                    'end': end / 1000})).strip()
        assert not young_raw, f'Cold reader leaked samples beyond committed window: {young_raw[:500]}'


def rebuild_hot_recent(hot, tenants, start, boundary, end, verify_empty=True):
    """Replace Hot with a fresh directory containing only samples at/after boundary."""
    hot.stop()
    hot.start('recent-only')
    for i, tenant in enumerate(tenants):
        remote_write(hot.insert, tenant, fixture(start, boundary, end, i), start=boundary)
    hot.flush()
    if verify_empty:
        for tenant in tenants:
            raw = request(f'http://127.0.0.1:{hot.select}/select/{tenant}/prometheus/api/v1/export?' +
                          urllib.parse.urlencode({'match[]': '{__name__!=""}', 'start': start / 1000,
                                                  'end': (boundary - 1) / 1000})).strip()
            assert not raw, f'Old samples remain in recreated Hot: {raw[:500]}'


def assert_cold_delete_unsupported(cold_select, tenant):
    try:
        request(f'http://127.0.0.1:{cold_select}/delete/{tenant}/prometheus/api/v1/admin/tsdb/delete_series?' +
                urllib.parse.urlencode({'match[]': 'cold_only'}), data=b'')
    except urllib.error.HTTPError as exc:
        body = exc.read().decode().lower()
        assert 'unsupported' in body or 'not supported' in body, body
    else:
        raise AssertionError('Cold delete falsely reported success')


def summarize_timings(query_timings_ms):
    for key, values in list(query_timings_ms.items()):
        ordered = sorted(values)
        query_timings_ms[key] = {
            'count': len(values),
            'median': statistics.median(values),
            'p95': ordered[min(len(ordered) - 1, int(.95 * len(ordered)))],
        }


class Processes:
    def __init__(self, work, gomaxprocs=None):
        self.work, self.items = work, []
        outer = os.environ.get('GOMAXPROCS')
        self.gomaxprocs = str(positive_int(gomaxprocs if gomaxprocs is not None else outer or 2))
        self.runtime = {'outer_GOMAXPROCS': outer, 'selected_GOMAXPROCS': self.gomaxprocs,
                        'selection': 'argument' if gomaxprocs is not None else 'environment' if outer else 'default',
                        'policy': 'CLI --gomaxprocs > outer GOMAXPROCS > 2; applied to all workload children',
                        'processes': []}

    def child_environment(self, env):
        # Test credentials may be supplied separately; runtime selection is explicit.
        return {**os.environ, **(env or {}), 'GOMAXPROCS': self.gomaxprocs}

    def record(self, name, command, kind):
        record = {'name': name, 'kind': kind, 'command': [str(x) for x in command],
                  'environment': {'GOMAXPROCS': self.gomaxprocs}}
        self.runtime['processes'].append(record)
        return record

    def command_stats(self, command, log_path, env=None, expect_success=True):
        record = self.record(log_path.stem, command, 'one-shot')
        return command_stats(command, log_path, self.child_environment(env), expect_success, record)

    def start(self, name, command, ready_url=None, env=None):
        log = open(self.work / f'{name}.log', 'wb')
        record = self.record(name, command, 'managed')
        try:
            p = subprocess.Popen([str(x) for x in command], stdout=log, stderr=subprocess.STDOUT,
                                 env=self.child_environment(env), cwd=ROOT)
        except Exception as error:
            log.close()
            record['launch_error'] = str(error)
            raise
        record['pid'] = p.pid
        self.items.append((name, p, log))
        if ready_url:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                if p.poll() is not None:
                    raise RuntimeError(f'{name} exited {p.returncode}: {(self.work / (name + ".log")).read_text()[-6000:]}')
                try:
                    request(ready_url, timeout=1)
                    break
                except (OSError, urllib.error.URLError):
                    time.sleep(.1)
            else:
                raise RuntimeError(f'{name} not ready; see {self.work / (name + ".log")}')
        return p

    def stop(self, p):
        if p.poll() is None:
            p.terminate()
            try:
                p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

    def close(self):
        for name, p, log in reversed(self.items):
            self.stop(p)
            log.close()
            for record in self.runtime['processes']:
                if record.get('pid') == p.pid:
                    record['exit_code'] = p.returncode


class Cluster:
    def __init__(self, processes, name, replicas, retention_period='30d'):
        self.processes, self.name, self.replicas = processes, name, replicas
        self.retention_period = retention_period
        self.storage_http = [free_port() for _ in range(replicas)]
        self.storage_write = [free_port() for _ in range(replicas)]
        self.storage_read = [free_port() for _ in range(replicas)]
        self.insert, self.select = free_port(), free_port()
        self.procs = []
        self.storage_dirs = []
        self.storage_procs = []

    def start(self, generation):
        self.storage_dirs = []
        self.storage_procs = []
        for i in range(self.replicas):
            name = f'{self.name}-storage-{i}-{generation}'
            data_dir = self.processes.work / name
            proc = self.processes.start(name, [ROOT / '.bin/vmstorage',
                f'-httpListenAddr=127.0.0.1:{self.storage_http[i]}',
                f'-vminsertAddr=127.0.0.1:{self.storage_write[i]}',
                f'-vmselectAddr=127.0.0.1:{self.storage_read[i]}',
                f'-storageDataPath={data_dir}', f'-retentionPeriod={self.retention_period}',
                '-dedup.minScrapeInterval=1ms', '-inmemoryDataFlushInterval=1s',
                '-memory.allowedBytes=128MiB'], f'http://127.0.0.1:{self.storage_http[i]}/health')
            self.procs.append(proc)
            self.storage_dirs.append(data_dir)
            self.storage_procs.append(proc)
        self.procs.append(self.processes.start(f'{self.name}-insert-{generation}', [ROOT / '.bin/vminsert',
            f'-httpListenAddr=127.0.0.1:{self.insert}',
            '-storageNode=' + ','.join(f'127.0.0.1:{p}' for p in self.storage_write),
            f'-replicationFactor={self.replicas}', '-memory.allowedBytes=128MiB'],
            f'http://127.0.0.1:{self.insert}/health'))
        self.procs.append(start_select(self.processes, f'{self.name}-select-{generation}', self.select, self.storage_read))

    def flush(self):
        # vminsert's buffered write must arrive before forcing disk visibility.
        time.sleep(1.2)
        for port in self.storage_http:
            request(f'http://127.0.0.1:{port}/internal/force_flush')

    def stop(self):
        for p in reversed(self.procs):
            self.processes.stop(p)
        self.procs.clear()
        self.storage_procs.clear()


def start_select(processes, name, port, nodes, labels_api_duration=None, result_cache_offset=None, flags=()):
    """Start a stock vmselect; its result cache is disabled unless an offset is given.

    result_cache_offset enables the stock rollup result cache with that
    -search.cacheTimestampOffset (ADR 0019); every other flag stays the same.
    """
    extra = [] if labels_api_duration is None else [f'-search.maxLabelsAPIDuration={labels_api_duration}']
    cache = (['-search.disableCache'] if result_cache_offset is None
             else [f'-search.cacheTimestampOffset={result_cache_offset}'])
    return processes.start(name, [ROOT / '.bin/vmselect',
        f'-httpListenAddr=127.0.0.1:{port}',
        '-storageNode=' + ','.join(f'127.0.0.1:{p}' for p in nodes),
        '-replicationFactor=1', '-globalReplicationFactor=1', '-search.skipSlowReplicas=false', '-search.denyPartialResponse=true',
        *cache, '-dedup.minScrapeInterval=1ms', '-memory.allowedBytes=128MiB',
        f'-cacheDataPath={processes.work / name}', *extra, *flags], f'http://127.0.0.1:{port}/health')


def normalize(value):
    if isinstance(value, dict):
        return {k: normalize(v) for k, v in sorted(value.items())}
    if isinstance(value, list):
        v = [normalize(x) for x in value]
        if v and isinstance(v[0], dict):
            v.sort(key=lambda x: json.dumps(x, sort_keys=True))
        return v
    return value


def coverage_ranges(rows):
    """Return each stream's coverage range without its committed totals."""
    return [{key: row[key] for key in COVERAGE_RANGE_COLUMNS} for row in rows or []]


def assert_stream_totals(coverage, windows, packs):
    """Require each stream's committed totals to equal the packs of its windows."""
    stream_of = {window['id']: (window['tenant'], window['source_id']) for window in windows or []}
    expected = {(row['tenant'], row['source_id']): [0, 0, 0] for row in coverage or []}
    for ref in packs or []:
        totals = expected[stream_of[ref['window_id']]]
        totals[0] += 1
        totals[1] += ref['data_bytes']
        totals[2] += ref['index_bytes']
    actual = {(row['tenant'], row['source_id']):
              [row['committed_packs'], row['committed_data_bytes'], row['committed_index_bytes']]
              for row in coverage or []}
    if actual != expected:
        raise AssertionError(f'stream totals differ from the committed packs: {actual} != {expected}')


def compare(expected, actual, context):
    # Identical codec and stock evaluator: no float tolerance is justified.
    expected, actual = normalize(expected), normalize(actual)
    if expected != actual:
        raise AssertionError(f'{context}\nexpected={json.dumps(expected)[:5000]}\nactual={json.dumps(actual)[:5000]}')


def timed(fn):
    start = time.perf_counter()
    result = fn()
    return result, (time.perf_counter() - start) * 1000


def command_stats(command, log_path, env=None, expect_success=True, runtime_record=None):
    before = resource.getrusage(resource.RUSAGE_CHILDREN)
    start = time.perf_counter()
    try:
        p = subprocess.run([str(x) for x in command], capture_output=True, env=dict(os.environ, **(env or {})), timeout=60)
    except subprocess.TimeoutExpired as error:
        log_path.write_bytes((error.stdout or b'') + (error.stderr or b''))
        if runtime_record is not None:
            runtime_record['timed_out'] = True
        raise
    except OSError as error:
        if runtime_record is not None:
            runtime_record['launch_error'] = str(error)
        raise
    if runtime_record is not None:
        runtime_record['exit_code'] = p.returncode
    wall = time.perf_counter() - start
    after = resource.getrusage(resource.RUSAGE_CHILDREN)
    log_path.write_bytes(p.stdout + p.stderr)
    if expect_success and p.returncode:
        raise AssertionError(f'Command failed {command}: {(p.stdout + p.stderr).decode()[-7000:]}')
    if not expect_success and not p.returncode:
        raise AssertionError(f'Command unexpectedly succeeded {command}')
    return {'wall_seconds': wall, 'cpu_seconds': after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime,
            'max_rss_kib_children': after.ru_maxrss, 'exit_code': p.returncode}


def metrics(port):
    result = {}
    for line in request(f'http://127.0.0.1:{port}/metrics').decode().splitlines():
        if line and not line.startswith('#'):
            key, val = line.rsplit(None, 1)
            try:
                result[key] = float(val)
            except ValueError:
                pass
    return result


def check_metadata(reference_port, tiered_port, metrics_port, tenants, start, end,
                   phase, cache_bytes, measurements, *, selector='{__name__!=""}'):
    """Measure exact metadata comparisons with immutable-cache state explicit."""
    for tenant in tenants:
        for path in ['labels', 'label/cold_label/values', 'label/__name__/values', 'series']:
            params = {'start': start / 1000, 'end': end / 1000, 'match[]': selector}
            expected = api(reference_port, tenant, path, params)
            before = metrics(metrics_port)
            observation = {'tenant': tenant, 'path': path, 'phase': phase,
                           'cache_bytes': cache_bytes, 'vm_result_cache': 'disabled'}
            measurements.append(observation)
            began = time.perf_counter()
            try:
                actual = api(tiered_port, tenant, path, params)
                if expected and isinstance(expected[0], str):
                    expected, actual = sorted(expected), sorted(actual)
                compare(expected, actual, f'{tenant} metadata {path} {phase}')
                observation['status'] = 'passed'
            except Exception as error:
                observation['status'], observation['error'] = 'failed', str(error)
                raise
            finally:
                observation['latency_ms'] = (time.perf_counter() - began) * 1000
                try:
                    after = metrics(metrics_port)
                    for label, counter in [('get_requests', 'vmtier_object_get_requests_total'),
                                           ('range_requests', 'vmtier_object_range_requests_total'),
                                           ('download_bytes', 'vmtier_object_download_bytes_total')]:
                        observation[label] = after.get(counter, 0) - before.get(counter, 0)
                except (OSError, urllib.error.URLError) as error:
                    observation['metrics_error'] = str(error)
