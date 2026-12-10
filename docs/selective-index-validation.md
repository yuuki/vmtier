# Selective pack index: binary against JSON

The binary pack index ([ADR 0022](adr/0022-binary-pack-index.md), issue #85)
stores the directory of a pack with a symbol table and label postings. This
report records what was measured before the encoding was chosen, the results
of the same searches with both encodings, and what the results do not show.

Summary for one tenant with 20,000 series in two packs for each one-hour
window, measured on 2026-12-10:

- The binary indexes have 26.8% of the bytes of the JSON indexes (88.5 MiB
  against 329.8 MiB for 48 packs).
- A warm search for one series over 24 windows takes 3 ms with binary indexes
  and 5.4 s with JSON indexes. The 24 hours of JSON indexes do not fit the
  largest cache allowance (256 MiB), so every search reads them again and
  decodes them again.
- A search over 24 windows charges at least 345 MiB of query work with JSON
  indexes, before it reads a sample. The default allowance is 128 MiB, so
  the default configuration refuses this search. With binary indexes the
  same search charges 88.5 MiB.
- Both encodings return the same rows in every measured case, and with an
  empty cache they issue the same GET requests.
- A search that matches every series gains less: its time is dominated by
  the matching series and their payload, not by the index.

These are observations of one synthetic fixture on a local object directory.
They are not a latency or capacity guarantee.

## Steps of one selective search

Issue #85 asked to measure index parsing, candidate selection and payload
I/O separately. `BenchmarkIndexSteps` does this for one pack at the default
series limit: 10,000 series with eight labels (200 metric names, a `pod`
label with one value for each series), one block of 240 samples for each
series. The selection is `{__name__="..._007",namespace="team-07"}`, which
matches 50 series.

```sh
GOMAXPROCS=3 go test -mod=vendor -run='^$' -bench=BenchmarkIndexSteps \
  -benchmem -benchtime=2s ./internal/pack
```

| Step | JSON index | Binary index |
| --- | ---: | ---: |
| Index object | 7,084,336 bytes | 1,931,948 bytes |
| Decode the index, as a query does | 137.1 ms, 48.6 MB allocated | not needed |
| Select the 50 series | 0.27 ms (scan of the decoded series) | 0.14 ms (open, postings, decode 50 series), 74 KB allocated |
| Decode every series (a search without a usable matcher) | included in the decode | 26.0 ms, 13.8 MB allocated |
| Complete validating decode (`vmtier verify`, compaction) | 137.1 ms | 142.4 ms |
| Encode the index (archiver) | 144.4 ms | 258.0 ms |
| Decode one selected block | 0.016 ms | 0.016 ms |

The [raw output](results/selective-index/index-steps.txt) holds every line.
The binary encoder takes longer than the JSON encoder because it decodes its
own output with the complete decoder before it returns the bytes; the
archiver pays this once for each pack. The complete decode of a binary index
includes the comparison of the postings with the series. Times of this table
vary by about 20% between runs on this shared host.
With the JSON index, the decode is more than 99% of the CPU time of this
search: 137.1 ms against 0.27 ms for the selection and 0.80 ms for 50 blocks.
The selection on a decoded index was never the bottleneck; the decode and the
size of the object were. The binary encoding was chosen to remove the decode
for a selective search and to reduce the object, and the postings make the
selection independent of the number of series that do not match.

## Searches with both encodings

`TestIndexEncodingMeasurement` publishes the same windows twice, once with
each index encoding, and runs the same searches through the Cold reader
(`cold.Reader.Search`, the call that the gateway makes for a sample query and
for the label, label value and series APIs).

```sh
VMTIER_INDEX_MEASUREMENT=24,2,10000,240 \
VMTIER_INDEX_MEASUREMENT_REPORT=$PWD/docs/results/selective-index/measurement.json \
GOMAXPROCS=3 go test -mod=vendor -count=1 -timeout 60m \
  -run TestIndexEncodingMeasurement -v ./internal/cold
```

Fixture and settings:

- One tenant, 24 one-hour windows, two packs for each window, 10,000 series
  for each pack (the default series limit), 240 samples for each series and
  window. The labels are those of the benchmark above.
- 48 packs with 121.8 MiB of payload. JSON indexes: 345,864,599 bytes (6.87
  MiB for each pack). Binary indexes: 92,793,480 bytes (1.84 MiB for each
  pack).
- SQLite catalog. The object store is a local directory, so a GET costs no
  network time. `cache_bytes` is 256 MiB, the largest value that the
  configuration accepts. `max_query_bytes` is 1 GiB, the largest value, so
  that the JSON searches over 24 windows are not refused.
- Each case uses a new reader with an empty cache and runs the search twice:
  "empty cache" is the first run and "warm cache" the second.
  The query work peak is the highest value of the reader over both runs, so
  the "warm cache" tables repeat the value of the "empty cache" tables.
- Go 1.27.4, linux/amd64, `GOMAXPROCS=3`, Intel Xeon 2.10 GHz, 4 CPUs, 15 GiB
  memory. Nothing else ran during the measurement.

Columns:

- **GETs** are whole-object reads of indexes plus Range GETs of payload.
- **Latency** is the time of `Search`, including catalog selection, object
  reads, index work, block checksums and block decoding.
- **Index decode** is the part of the latency spent on decoding indexes and
  selecting series, without object reads
  (`vmtier_query_index_decode_seconds_total`).
- **Query work peak** is the logical charge against `max_query_bytes`
  (`vmtier_query_work_peak_bytes`), not process memory.
- **Go allocation** is the growth of the Go runtime's cumulative allocation
  counter during the search. It measures allocation traffic, not peak heap.

### 24 windows, empty cache

| Query | Series | GETs: index + range (JSON / binary) | Downloaded MiB (JSON / binary) | Latency ms (JSON / binary) | Index decode ms (JSON / binary) | Query work peak MiB (JSON / binary) | Go allocation MiB (JSON / binary) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| no series: `{__name__="absent"}` | 0 | 48 + 0 / 48 + 0 | 329.8 / 88.5 | 5,990.1 / 194.4 | 5,276.1 / 1.18 | 345.5 / 88.5 | 3,284.3 / 297.1 |
| one series: `{pod="service-0007-7d9f8c6b5-00007"}` | 1 | 48 + 24 / 48 + 24 | 329.8 / 88.5 | 5,528.2 / 173.1 | 4,936.7 / 1.68 | 345.7 / 88.7 | 3,284.8 / 297.5 |
| narrow: `{__name__="..._007",namespace="team-07"}` | 100 | 48 + 2,400 / 48 + 2,400 | 330.5 / 89.1 | 5,624.6 / 285.8 | 4,744.3 / 7.82 | 365.7 / 108.8 | 3,320.8 / 337.0 |
| regexp on a label with a value per series: `{pod=~"service-0001-.*"}` | 40 | 48 + 960 / 48 + 960 | 330.1 / 88.7 | 5,622.4 / 207.7 | 4,864.6 / 17.9 | 353.6 / 96.6 | 3,298.8 / 327.6 |
| medium: `{__name__=~"..._00."} (5% of series)` | 1,000 | 48 + 2,400 / 48 + 2,400 | 335.9 / 94.6 | 6,390.1 / 809.7 | 5,267.6 / 61.0 | 548.0 / 291.9 | 3,613.5 / 661.5 |
| negative and equality: `{job!="kubernetes-pods-0",le="3"}` | 1,144 | 48 + 27,456 / 48 + 27,456 | 336.8 / 95.5 | 7,113.3 / 1,612.4 | 5,129.3 / 73.0 | 577.2 / 321.2 | 3,709.9 / 768.6 |
| broad: `{job="kubernetes-pods-0"} (14% of series)` | 2,858 | 48 + 68,592 / 48 + 68,592 | 347.2 / 105.9 | 8,906.4 / 3,460.1 | 4,851.8 / 161.4 | 924.4 / 669.8 | 4,357.6 / 1,475.3 |
| all series: `{cluster=~".+"}` | refused | 11 + 10 / 11 + 10 | 101.0 / 45.6 | 3,665.4 / 1,755.7 | 1,379.1 / 255.7 | 935.3 / 880.3 | 2,176.6 / 1,668.0 |

### 24 windows, warm cache

| Query | Series | GETs: index + range (JSON / binary) | Downloaded MiB (JSON / binary) | Latency ms (JSON / binary) | Index decode ms (JSON / binary) | Query work peak MiB (JSON / binary) | Go allocation MiB (JSON / binary) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| no series: `{__name__="absent"}` | 0 | 48 + 0 / 0 + 0 | 329.8 / 0.0 | 5,239.8 / 3.01 | 4,764.2 / 1.28 | 345.5 / 88.5 | 3,284.2 / 0.4 |
| one series: `{pod="service-0007-7d9f8c6b5-00007"}` | 1 | 48 + 24 / 0 + 0 | 329.8 / 0.0 | 5,408.0 / 3.03 | 4,916.8 / 1.16 | 345.7 / 88.7 | 3,284.6 / 0.7 |
| narrow: `{__name__="..._007",namespace="team-07"}` | 100 | 48 + 2,400 / 0 + 0 | 330.5 / 0.0 | 5,352.0 / 44.9 | 4,707.6 / 8.36 | 365.7 / 108.8 | 3,320.5 / 33.4 |
| regexp on a label with a value per series: `{pod=~"service-0001-.*"}` | 40 | 48 + 960 / 0 + 0 | 330.1 / 0.0 | 5,163.1 / 34.6 | 4,651.3 / 19.5 | 353.6 / 96.6 | 3,298.7 / 28.1 |
| medium: `{__name__=~"..._00."} (5% of series)` | 1,000 | 48 + 2,400 / 0 + 0 | 335.9 / 0.0 | 5,839.3 / 364.2 | 4,832.5 / 63.1 | 548.0 / 291.9 | 3,611.8 / 335.1 |
| negative and equality: `{job!="kubernetes-pods-0",le="3"}` | 1,144 | 48 + 27,456 / 0 + 0 | 336.8 / 0.0 | 6,940.9 / 474.3 | 4,940.9 / 88.4 | 577.2 / 321.2 | 3,708.1 / 393.1 |
| broad: `{job="kubernetes-pods-0"} (14% of series)` | 2,858 | 48 + 68,592 / 0 + 0 | 347.2 / 0.0 | 8,507.7 / 1,164.3 | 4,711.8 / 188.1 | 924.4 / 669.8 | 4,356.2 / 979.9 |
| all series: `{cluster=~".+"}` | refused | 0 + 0 / 0 + 0 | 0.0 / 0.0 | 2,853.0 / 1,579.6 | 1,254.7 / 257.3 | 935.3 / 880.3 | 1,829.0 / 1,494.7 |

### 1 window, empty cache

| Query | Series | GETs: index + range (JSON / binary) | Downloaded MiB (JSON / binary) | Latency ms (JSON / binary) | Index decode ms (JSON / binary) | Query work peak MiB (JSON / binary) | Go allocation MiB (JSON / binary) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| no series: `{__name__="absent"}` | 0 | 2 + 0 / 2 + 0 | 13.7 / 3.7 | 268.8 / 5.36 | 236.4 / 0.04 | 29.4 / 3.7 | 136.9 / 12.4 |
| one series: `{pod="service-0007-7d9f8c6b5-00007"}` | 1 | 2 + 1 / 2 + 1 | 13.7 / 3.7 | 238.7 / 5.69 | 210.7 / 0.06 | 29.4 / 3.7 | 136.9 / 12.4 |
| narrow: `{__name__="..._007",namespace="team-07"}` | 100 | 2 + 100 / 2 + 100 | 13.8 / 3.7 | 254.6 / 11.2 | 224.6 / 0.39 | 30.2 / 4.6 | 138.3 / 14.0 |
| regexp on a label with a value per series: `{pod=~"service-0001-.*"}` | 40 | 2 + 40 / 2 + 40 | 13.8 / 3.7 | 206.7 / 9.14 | 181.7 / 0.69 | 29.7 / 4.1 | 137.5 / 13.7 |
| medium: `{__name__=~"..._00."} (5% of series)` | 1,000 | 2 + 100 / 2 + 100 | 14.0 / 3.9 | 226.0 / 25.1 | 185.7 / 2.30 | 37.8 / 12.9 | 149.8 / 26.7 |
| negative and equality: `{job!="kubernetes-pods-0",le="3"}` | 1,144 | 2 + 1,144 / 2 + 1,144 | 14.0 / 4.0 | 265.7 / 80.1 | 193.6 / 4.77 | 39.0 / 14.3 | 153.7 / 31.2 |
| broad: `{job="kubernetes-pods-0"} (14% of series)` | 2,858 | 2 + 2,858 / 2 + 2,858 | 14.5 / 4.4 | 338.1 / 145.1 | 184.3 / 7.05 | 53.5 / 30.1 | 179.1 / 58.9 |
| all series: `{cluster=~".+"}` | 20,000 | 2 + 2 / 2 + 2 | 18.8 / 8.8 | 526.7 / 310.5 | 253.7 / 40.9 | 198.2 / 188.4 | 404.5 / 312.0 |

### 1 window, warm cache

| Query | Series | GETs: index + range (JSON / binary) | Downloaded MiB (JSON / binary) | Latency ms (JSON / binary) | Index decode ms (JSON / binary) | Query work peak MiB (JSON / binary) | Go allocation MiB (JSON / binary) |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| no series: `{__name__="absent"}` | 0 | 0 + 0 / 0 + 0 | 0.0 / 0.0 | 255.4 / 0.71 | 254.2 / 0.06 | 29.4 / 3.7 | 92.8 / 0.0 |
| one series: `{pod="service-0007-7d9f8c6b5-00007"}` | 1 | 0 + 0 / 0 + 0 | 0.0 / 0.0 | 213.8 / 0.55 | 212.0 / 0.05 | 29.4 / 3.7 | 92.8 / 0.0 |
| narrow: `{__name__="..._007",namespace="team-07"}` | 100 | 0 + 0 / 0 + 0 | 0.0 / 0.0 | 193.8 / 2.16 | 190.9 / 0.33 | 30.2 / 4.6 | 94.0 / 1.4 |
| regexp on a label with a value per series: `{pod=~"service-0001-.*"}` | 40 | 0 + 0 / 0 + 0 | 0.0 / 0.0 | 216.8 / 1.77 | 214.4 / 0.64 | 29.7 / 4.1 | 93.3 / 1.2 |
| medium: `{__name__=~"..._00."} (5% of series)` | 1,000 | 0 + 0 / 0 + 0 | 0.0 / 0.0 | 205.1 / 15.7 | 190.9 / 2.40 | 37.8 / 12.9 | 104.4 / 13.1 |
| negative and equality: `{job!="kubernetes-pods-0",le="3"}` | 1,144 | 0 + 0 / 0 + 0 | 0.0 / 0.0 | 196.8 / 22.1 | 181.1 / 3.98 | 39.0 / 14.3 | 106.3 / 15.5 |
| broad: `{job="kubernetes-pods-0"} (14% of series)` | 2,858 | 0 + 0 / 0 + 0 | 0.0 / 0.0 | 213.8 / 40.5 | 180.4 / 6.72 | 53.5 / 30.1 | 126.9 / 38.3 |
| all series: `{cluster=~".+"}` | 20,000 | 0 + 0 / 0 + 0 | 0.0 / 0.0 | 455.0 / 281.0 | 197.0 / 41.7 | 198.2 / 188.4 | 339.0 / 278.2 |

The [report](results/selective-index/measurement.json) holds every
measurement and the [log](results/selective-index/measurement.log) the test
output.

## Reading the results

- **Index bytes and requests.** With an empty cache both encodings issue the
  same requests: one GET for each index and the same Range GETs. The binary
  encoding does not reduce the number of index GETs. It reduces their bytes
  to about 27%.
- **Warm cache.** For one window, both encodings read nothing from the object
  store. The JSON search still decodes two indexes (about 200 ms); the binary
  search uses the cached bytes in place (0.05 ms to 7 ms for the selective
  searches). Over 24 windows the JSON indexes (330 MiB) exceed the cache
  allowance, so the second JSON search reads all 48 indexes and the payload
  again. The binary indexes and the selected blocks fit, and the second
  search issues no request.
- **Selectivity.** The index decode time of the binary encoding grows with
  the number of matching series: 1.2 ms for one series, 8 ms for 100, 63 ms
  for 1,000 and 188 ms for 2,858 series over 24 windows. The JSON decode time
  is about 4.7 s to 5.3 s for each of these searches.
- **Regular expression on a label with one value for each series.** The
  reader evaluates the expression once for each of the 20,000 distinct `pod`
  values of a window. This costs 18 ms over 24 windows.
- **Negative matcher.** `job!="kubernetes-pods-0"` cannot narrow the search.
  The equality matcher `le="3"` in the same query does, and the complete
  matcher then removes the series of the excluded job.
- **Query work.** The index bytes of every selected pack are charged to the
  query in both encodings. With JSON indexes, the indexes of 24 windows alone
  (345.5 MiB) exceed the default allowance of 128 MiB. With binary indexes
  they charge 88.5 MiB. A broad search over a long range is still limited by
  the work of its series and samples in both encodings.
- **All series.** A search that matches every series of one window takes
  281 ms with binary indexes and 455 ms with JSON indexes, warm. Over 24
  windows both encodings refuse it with the same reason (`decoded_bytes`)
  after about five windows: a search can select at most 100,000 blocks, and
  this search has 480,000.
- **Payload reads dominate broad searches.** The broad search over 24
  windows issues 68,592 Range GETs with either encoding, because its blocks
  are not adjacent in the packs. On an object store this request count, not
  the index, limits the search.

## Correctness checks

The measurement test fails if the two encodings return different rows for
any search, or end a search differently. The other checks of the binary
index are listed in [testing](testing.md#pack-index-encodings):

- Unit tests encode and decode indexes, compare the selection of the
  postings with a scan of the series, change every byte of an index (with and
  without repaired checksums), and apply the limits.
- The Cold reader tests publish the same windows with each encoding and
  compare sample searches and the label, label value and series APIs for 31
  matcher sets, 10 time ranges and two tenants. The matcher sets cover
  equality, regular expressions and negative matchers on present, missing
  and empty labels, alone and combined. A changed, truncated, missing or
  foreign binary index fails the search.
- `FuzzMatcher` checks for arbitrary filters and labels that the prefilters
  keep every series that the matcher accepts. `FuzzBinaryIndex` changes the
  bytes of valid indexes, and `FuzzBuildPacks` requires that every built
  index has the same directory in both encodings.
- The archive test holds both encodings in one catalog, compares the served
  samples with a catalog of JSON indexes only, and compacts in both
  directions.

## Limits of this report

- The object store is a local directory. On S3 each GET adds network time and
  cost: the gain from fewer downloaded bytes and from a warm cache is larger
  there, and the Range GETs of a broad search cost more. No S3 measurement
  was made.
- The fixture is synthetic. Real label sets differ in the number of labels,
  the length of their values and the share of values that are distinct; all
  of these change the size of both encodings.
- One process and one search at a time. Concurrent searches, cache pressure
  from several tenants and process memory (RSS) were not measured.
- The service differential suite against stock vmselect is a separate check;
  see [testing](testing.md#pack-index-encodings) for how to run it. It passed
  on the local object store with both encodings
  (`scripts/e2e_serve.py --backend local`, with and without
  `--index-encoding binary`), including 360 differential checks after a
  compaction. That run used stock binaries built from the Go module cache
  copy of the pinned VictoriaMetrics source, not from `scripts/build-vm.sh`,
  and it did not use S3. CI runs the S3 variant with the binary encoding.
