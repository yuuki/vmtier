# ADR 0032: `/metrics` writes HELP and TYPE lines

## Status

Accepted.

## Context

`/metrics` answered with `Content-Type: text/plain; version=0.0.4`, but it
wrote only sample lines. Prometheus, vmagent and the OpenTelemetry Collector
read such samples as untyped and without help, so counter metadata was lost.
Some writers also wrote the samples of several metric names in one loop (per
stream and per tenant), so the samples of one name were not together, as the
text format requires.

## Decision

- The writers of a scrape keep writing sample lines into a buffer. Before the
  answer, `exposeMetrics` (`cmd/vmtier/metric_families.go`) puts the samples of
  each metric name together, in the order of their first line, and writes a
  `# HELP` and a `# TYPE` line before them.
- `metricFamilies` lists every metric name with its type (`counter`, `gauge`
  or `histogram`) and one line of help. A metric name ends in `_total` exactly
  when it is a counter. The `_bucket`, `_sum` and `_count` samples of a
  histogram are written under the name of the histogram
  ([ADR 0033](0033-latency-error-and-integrity-metrics.md)).
- The answer has `Content-Type: text/plain; version=0.0.4; charset=utf-8`.
- The metric names, labels and values do not change. A scraper that skips the
  lines that start with `#`, as the scripts in `scripts/` do, reads the same
  samples.
- No new dependency: a test checks the rules of the text format on a full
  scrape, and that each metric name is in `metricFamilies`.

## Consequences

- A new metric needs an entry in `metricFamilies`; without it the tests fail.
- The order of the samples in an answer can differ from the order of the
  writers. The format gives the order no meaning.
- OpenMetrics is not served. An OpenTelemetry Collector can scrape
  `/metrics` with its Prometheus receiver, or receive the same metrics over
  OTLP ([ADR 0036](0036-otlp-metrics-export.md)).
