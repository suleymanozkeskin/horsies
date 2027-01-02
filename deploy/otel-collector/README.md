# OpenTelemetry Collector config

`collector.yaml` scrapes the Prometheus endpoints of Perennial with the `prometheus` receiver, and exports the series through OTLP over gRPC (`otlp_grpc`).

The file is made for `otel/opentelemetry-collector-contrib` 0.165.0. The `deploy-files` job of `.github/workflows/tests-full.yml` validates the file with this image, pinned by digest.

## Targets

| Job | Process | Address in the file |
|---|---|---|
| `perennial-worker` | each worker: the metrics port of the `Telemetry` setting of its `Worker`, on `localhost` | `localhost:9464` |
| `perennial-fleet` | the `/metrics` route of the web handler, which serves the fleet gauges | `127.0.0.1:9465` |

The worker endpoint has no default port: a `Worker` with no metrics port serves no endpoint. A worker binds its endpoint on `localhost`, so the Collector that scrapes it runs in the host or network namespace of the worker. A worker in a Kubernetes pod is reached by a Collector in that pod (a sidecar or a collector container) with the static receiver and the target `localhost:<metrics port>`. Replace the addresses with the addresses of your processes.

- Static targets: receiver `prometheus`. Edit its `targets` lists.
- Kubernetes pods: receiver `prometheus/kubernetes`. Put it in place of `prometheus` in `service.pipelines.metrics.receivers`.
  - Give the fleet collector pod the label `app.kubernetes.io/component: perennial-metrics`.
  - Give the container port of the `/metrics` route the name `metrics`.
  - This receiver scrapes no worker pod: the worker endpoint binds `localhost`. Use the static receiver in a Collector in the worker pod for each worker.
  - Give the service account of the Collector `get`, `list` and `watch` on pods.

Run one fleet collector for each database. Each additional fleet collector sends each fleet series again.

## Export

Set `OTLP_ENDPOINT` to the `HOST:PORT` of the OTLP gRPC receiver of your backend or of a gateway Collector. The exporter uses TLS. For a receiver without TLS, add `tls: {insecure: true}` to `exporters.otlp_grpc`.

## Metric names

The series keep their Prometheus names, for example `perennial_task_attempts_total` and `perennial_task_run_duration_seconds`. The names, kinds and labels are in `core/telemetry/src/telemetry/catalog_snapshot.txt`. The receiver option `trim_metric_suffixes: true` removes the unit and `_total` suffixes.

## Run

```sh
docker run --rm --network host \
  -v "$PWD/deploy/otel-collector/collector.yaml:/etc/otelcol/collector.yaml:ro" \
  -e OTLP_ENDPOINT=otlp.example.internal:4317 \
  otel/opentelemetry-collector-contrib:0.165.0 --config=/etc/otelcol/collector.yaml
```

## Test

The `deploy-files` job of `.github/workflows/tests-full.yml` validates this file with the pinned Collector image (`validate --config`), with `OTLP_ENDPOINT` set. No test runs the Collector against a worker.
