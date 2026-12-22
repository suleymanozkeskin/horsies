---
title: OpenTelemetry Collector
section: shared
summary: Send the worker and fleet metrics to an OpenTelemetry backend - the Collector config in deploy/otel-collector/ scrapes the Prometheus endpoints of horsies and exports OTLP.
related: [metrics, fleet-collector, tracing, deployment]
tags: [observability, opentelemetry, collector, otlp, metrics]
---

# OpenTelemetry Collector

The core serves its metrics as Prometheus endpoints and pushes nothing. For an OpenTelemetry pipeline, an OpenTelemetry Collector scrapes the endpoints with its `prometheus` receiver and exports the series through OTLP. The metrics need no OpenTelemetry dependency in your process.

## The Config

`deploy/otel-collector/collector.yaml` in the repository is the config. It is made for `otel/opentelemetry-collector-contrib` 0.165.0, the image that the container test of the repository runs.

| Job | Scrapes | Address in the file |
|-----|---------|---------------------|
| `horsies-worker` | The metrics endpoint of a worker: the metrics port of `Telemetry` | `127.0.0.1:9464` |
| `horsies-fleet` | The fleet metrics: `GET <mount>/metrics` of the web UI | `127.0.0.1:9465` |

Change the targets to fit your deployment:

- The worker endpoint binds `localhost` only. The Collector must run on the same host as the worker, or in the same network namespace (a sidecar container). A target on the address of another host or of a pod cannot reach the endpoint. See [Metrics](/horsies/observability/metrics/).
- `localhost` can resolve to `::1` first, and the worker then binds `::1`. Write the target as `localhost:9464`.
- The fleet job scrapes the path `/metrics` of its target. A web UI mounted at `/ops` serves the fleet metrics at `/ops/metrics`: add `metrics_path: /ops/metrics` to the job.

```yaml
scrape_configs:
  - job_name: horsies-worker
    static_configs:
      - targets: ['localhost:9464']
  - job_name: horsies-fleet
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
| Receiver `prometheus/kubernetes` | Pod discovery by the labels `app.kubernetes.io/component: horsies-worker` and `app.kubernetes.io/component: horsies-metrics`, and by a container port with the name `metrics`. It scrapes the address of the pod. A worker of any client binds `localhost` only, so this job reaches no worker. Run a sidecar Collector in each worker pod |
| Processor `memory_limiter` | Refuses data while the Collector is above its memory limit (`limit_percentage: 80`, `spike_limit_percentage: 20`, checked each second), so a burst does not end the process |
| Exporter `otlp_grpc` | OTLP over gRPC with TLS, to `${env:OTLP_ENDPOINT}` |

The file expands environment variables as `${env:NAME}`. Write `$$` for a `$` of the Prometheus config, for example `$$1` in a relabel replacement.

## Metric Names in OTLP

The series keep their Prometheus names, for example `horsies_task_attempts_total` and `horsies_task_run_duration_seconds`: `trim_metric_suffixes` is off in the file. The OpenTelemetry name of each metric, for example `horsies.task.attempts`, is on the [Metric Reference](/horsies/observability/metric-reference/).

## Things to Avoid

**Don't scrape two web UI routes of one database.** Each one sends each fleet series again, with a different `service.instance.id`. Scrape one route per database.

**Don't point the Collector at a worker that has no `metrics_port`.** The worker serves no endpoint without it.
