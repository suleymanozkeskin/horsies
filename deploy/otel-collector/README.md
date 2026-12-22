# OpenTelemetry Collector config

`collector.yaml` scrapes the Prometheus endpoints of horsies with the `prometheus` receiver, and exports the series through OTLP over gRPC (`otlp_grpc`).

The file is made for `otel/opentelemetry-collector-contrib` 0.165.0. The `deploy-files` job of `.github/workflows/tests-full.yml` validates the file with this image, pinned by digest.

## Targets

| Job | Process | Address in the file |
|---|---|---|
| `horsies-worker` | each worker: the metrics port of the `Telemetry` setting of its `Worker`, on `localhost` | `127.0.0.1:9464` |
| `horsies-fleet` | the `/metrics` route of the web handler, which serves the fleet gauges | `127.0.0.1:9465` |

The worker endpoint has no default port: a `Worker` with no metrics port serves no endpoint. A worker binds its endpoint on `localhost`, so the Collector that scrapes it runs on the host of the worker. Replace the addresses with the addresses of your processes.

- Static targets: receiver `prometheus`. Edit its `targets` lists.
- Kubernetes pods: receiver `prometheus/kubernetes`. Put it in place of `prometheus` in `service.pipelines.metrics.receivers`.
  - Give each worker pod the label `app.kubernetes.io/component: horsies-worker`.
  - Give the fleet collector pod the label `app.kubernetes.io/component: horsies-metrics`.
  - Give the container port of the endpoint the name `metrics`.
  - The `horsies-worker` job of this receiver scrapes the pod IP. A worker binds its endpoint on `localhost`, so this job does not reach it; scrape a worker pod with the static receiver in a Collector inside the pod.
  - Give the service account of the Collector `get`, `list` and `watch` on pods.

Run one fleet collector for each database. Each additional fleet collector sends each fleet series again.

## Export

Set `OTLP_ENDPOINT` to the `HOST:PORT` of the OTLP gRPC receiver of your backend or of a gateway Collector. The exporter uses TLS. For a receiver without TLS, add `tls: {insecure: true}` to `exporters.otlp_grpc`.

## Metric names

The series keep their Prometheus names, for example `horsies_task_attempts_total` and `horsies_task_run_duration_seconds`. The names, kinds and labels are in `core/src/telemetry/catalog_snapshot.txt`. The receiver option `trim_metric_suffixes: true` removes the unit and `_total` suffixes.

## Run

```sh
docker run --rm --network host \
  -v "$PWD/deploy/otel-collector/collector.yaml:/etc/otelcol/collector.yaml:ro" \
  -e OTLP_ENDPOINT=otlp.example.internal:4317 \
  otel/opentelemetry-collector-contrib:0.165.0 --config=/etc/otelcol/collector.yaml
```

## Test

The `deploy-files` job of `.github/workflows/tests-full.yml` validates this file with the pinned Collector image (`validate --config`), with `OTLP_ENDPOINT` set. No test runs the Collector against a worker.
