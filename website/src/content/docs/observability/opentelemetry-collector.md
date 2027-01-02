---
title: OpenTelemetry Collector
section: shared
summary: Send the worker and fleet metrics to an OpenTelemetry backend - the Collector config in deploy/otel-collector/ scrapes the Prometheus endpoints of Perennial and exports OTLP.
related: [metrics, fleet-collector, tracing, deployment]
tags: [observability, opentelemetry, collector, otlp, metrics]
---

# OpenTelemetry Collector

The core serves its metrics as Prometheus endpoints and pushes nothing. For an OpenTelemetry pipeline, an OpenTelemetry Collector scrapes the endpoints with its `prometheus` receiver and exports the series through OTLP. The metrics need no OpenTelemetry dependency in your process.

## The Config

`deploy/otel-collector/collector.yaml` in the repository is the config. It is made for `otel/opentelemetry-collector-contrib` 0.165.0, the image that the container test of the repository runs.

| Job | Scrapes | Address in the file |
|-----|---------|---------------------|
| `perennial-worker` | The metrics endpoint of a worker: the metrics port of `Telemetry` | `localhost:9464` |
| `perennial-fleet` | The fleet metrics: `GET <mount>/metrics` of the web UI | `127.0.0.1:9465` |

Change the targets to fit your deployment:

- With the default host `localhost`, the worker endpoint serves only its own host or network namespace: run the Collector there (a sidecar container). With the host `0.0.0.0` in its `MetricsEndpoint`, a Collector on another host or in another pod reaches the endpoint at `<address>:<port>`. See [Where a Worker Binds](/perennial/observability/deployment/#where-a-worker-binds) and [Metrics](/perennial/observability/metrics/).
- `localhost` can resolve to `::1` first, and the worker then binds `::1`. So the target of a worker is `localhost:<port>`, not `127.0.0.1:<port>`.
- The fleet job scrapes the path `/metrics` of its target. A web UI mounted at `/ops` serves the fleet metrics at `/ops/metrics`: add `metrics_path: /ops/metrics` to the job.

```yaml
scrape_configs:
  - job_name: perennial-worker
    static_configs:
      - targets: ['localhost:9464']
  - job_name: perennial-fleet
    metrics_path: /ops/metrics
    static_configs:
      - targets: ['ops.internal:8080']
```

Set `OTLP_ENDPOINT` to the `HOST:PORT` of the OTLP gRPC receiver of your backend or of a gateway Collector. Run the Collector:

```bash
docker run --rm --network host \
  -v "$PWD/deploy/otel-collector/collector.yaml:/etc/otelcol/collector.yaml:ro" \
  -e OTLP_ENDPOINT=otlp.example.internal:4317 \
  otel/opentelemetry-collector-contrib:0.165.0 --config=/etc/otelcol/collector.yaml
```

### The Pipeline of the File

| Part | Value |
|------|-------|
| Receiver `prometheus` | Static targets, scrape interval 15 s, timeout 10 s |
| Receiver `prometheus/kubernetes` | Pod discovery of fleet collector pods by the label `app.kubernetes.io/component: perennial-metrics` and a container port named `metrics`. With the default host `localhost`, a worker is scraped by a Collector in its pod with the static receiver. A worker with the host `0.0.0.0`, this label and a container port named `metrics` is found by this receiver too. |
| Processor `memory_limiter` | Refuses data while the Collector is above its memory limit (`limit_percentage: 80`, `spike_limit_percentage: 20`, checked each second), so a burst does not end the process |
| Exporter `otlp_grpc` | OTLP over gRPC with TLS, to `${env:OTLP_ENDPOINT}` |

The file expands environment variables as `${env:NAME}`. Write `$$` for a `$` of the Prometheus config, for example `$$1` in a relabel replacement.

## Metric Names in OTLP

The series keep their Prometheus names, for example `perennial_task_attempts_total` and `perennial_task_run_duration_seconds`: `trim_metric_suffixes` is off in the file. The OpenTelemetry name of each metric, for example `perennial.task.attempts`, is on the [Metric Reference](/perennial/observability/metric-reference/).

## Things to Avoid

**Don't scrape two web UI routes of one database.** Each one sends each fleet series again, with a different `service.instance.id`. Scrape one route per database.

**Don't point the Collector at a worker that has no `MetricsEndpoint`.** The worker serves no endpoint without it.
