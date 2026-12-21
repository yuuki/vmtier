# ADR 0033: Latency, error and integrity metrics

## Status

Accepted.

## Context

`/metrics` measured no durations except the S3 budget wait and the decode of
pack directories. It counted all supported RPCs together and did not count
refused RPCs. It counted S3 attempts but not their outcomes, and it did not
publish the upload bytes that the object stores already counted. Changes of the
PostgreSQL archive lease were only logged, and `vmtier_archive_leader` misses a
change between two scrapes. Corrupt Cold bytes and a window whose data
disagreed were counted as ordinary errors.

## Decision

- **Histograms.** `internal/telemetry` keeps fixed-bucket histograms without a
  new dependency. Queries use buckets from 5 ms to 60 s; archive passes and
  windows from 100 ms to 1 h. The buckets are part of the metric contract: a
  change of the buckets is a change of the metric.
- **Query RPCs.** Each supported RPC (`search`, `search_metric_names`,
  `label_names`, `label_values`) has request, error and duration metrics. A
  `search` ends when its iterator closes, so its duration includes the
  transfer to vmselect, and an iterator that ends with an error (a
  cancellation or the request deadline) counts as an error. The existing
  `vmtier_query_requests_total` and `vmtier_query_errors_total` keep their
  meaning. Refused RPCs have their own counter with a fixed `rpc` label list.
- **S3 outcomes.** Every HTTP attempt, SDK retries included, counts once by
  status class or as `transport_error`. 429 and 503 also count as throttled,
  because S3 services answer 503 SlowDown to slow a client.
- **Lease.** Acquisitions, renewal failures and acquisition errors other than
  `ErrLeaseHeld` are counters. Failures during shutdown are not counted. The
  counters do not change the lease protocol.
- **Integrity.** The reader counts each read whose bytes differ from the
  recorded SHA-256, once per object read, also when several queries share the
  read. The archiver marks data disagreements with `ErrVerificationMismatch`:
  the raw source, the oracle counts or the normalized row count differ from the
  native export, or an uploaded object reads back other bytes. The message of
  the error does not change. `vmtier_archive_failed_windows_total` gets the
  reason `verification`, which takes precedence over `timeout` and `canceled`.
  A source that cannot be reached or parsed is not a mismatch.
- **Process.** The goroutine count and the process start time.

## Consequences

- The label value `verification` is new: a dashboard that summed the old three
  reasons misses the mismatches until it sums all reasons.
- Compaction checks keep their plain errors; their failures are counted by
  `vmtier_compaction_failed_passes_total` only.
- The metrics only observe: no admission, lease, publication or read decision
  depends on them.
