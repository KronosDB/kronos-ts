---
"@kronos-ts/otlp": minor
---

Metrics are cumulative by default, so Prometheus's OTLP receiver stores them, and every exporter names its process with a `service.instance.id`.

Each flush now sends every series' running total since the exporter started, with a fixed `startTimeUnixNano`, as OTLP defaults to and the OpenTelemetry SDKs do. Prometheus refused the delta sums and histograms with "invalid temporality and type combination" and stored nothing. A POST that fails no longer loses its counts: the next one carries the total. `temporality: "delta"` keeps the old behaviour for a backend that wants deltas.

`service.instance.id` defaults to a random UUID per exporter, so two replicas of a service report two series instead of one. One given in `resource` wins; a pod name makes Prometheus's `instance` label readable.

Breaking:

- Sums and histograms are sent with `aggregationTemporality` CUMULATIVE (2), not DELTA (1), and a series is sent on every flush, not only when it moved. To keep deltas, pass `temporality: "delta"`.
- Under cumulative, `maxSeriesPerMetric` caps the attribute combinations a metric has over the exporter's life, not per flush window. Under `"delta"` it is still per window.
- The resource carries a `service.instance.id` it did not carry before, so each process is its own series (its own `instance` in Prometheus). A query that wants one figure across replicas sums them.
