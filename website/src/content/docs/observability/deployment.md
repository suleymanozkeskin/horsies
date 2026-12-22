---
title: Observability Deployment
section: shared
summary: Which processes serve metrics, where each one binds, how a scraper and a probe reach them, and how to load the alert rules.
related: [metrics, fleet-collector, dashboards-and-alerts, opentelemetry-collector, ../monitoring/web-ui-deployment]
tags: [observability, deployment, prometheus, probes, collector]
---

# Observability Deployment

Two kinds of process serve metrics. Prometheus or an OpenTelemetry Collector scrapes both.

| Process | Serves | Turn on |
|---------|--------|---------|
| Each worker | `GET /metrics`, `GET /livez`, `GET /readyz` on `localhost` and its own port | The metrics port of `Telemetry` in the app of the worker (Python `metrics_port`, TypeScript `metricsPort`, Rust `.metrics_port(port)`) |
| One web process per database | `GET <mount>/metrics`: the fleet metrics | A web UI with commands off (Python `app.ops.web_ui(allow_commands=False)`, TypeScript `app.ops.webUi({ allowCommands: false })`, Rust `app.ops().web_ui(false)`) mounted in a site. See [Web UI Mount](/horsies/monitoring/web-ui-mount/) |

## Where a Worker Binds

The metrics endpoint of a worker of every client binds the host name `localhost`. No setting and no flag names another host. The endpoint takes the first address that `localhost` resolves to and that binds, in the order of the resolver of the host. It is not reachable from another host, from another pod, or from a container with its own network namespace.

Condition and result: on a macOS host where `localhost` resolves to `::1` first, the endpoint listened on `[::1]:<port>` only, and a request to `http://127.0.0.1:<port>/livez` was refused. A request to `http://localhost:<port>/livez` answered 200. Write the target as `localhost:<port>`, not as `127.0.0.1:<port>`.

| Deployment | How to reach the endpoint |
|------------|---------------------------|
| One host | A Prometheus or a Collector on the same host, with the target `localhost:9464` |
| Containers | Run the scraper in the network namespace of the worker: a sidecar container of the same pod, or `network_mode: service:<worker>` in docker compose |
| Probes | A probe that runs inside the container: `curl --fail --silent http://localhost:9464/readyz` |

A probe that the platform sends to the address of the pod, such as a Kubernetes `httpGet` probe, does not reach a loopback endpoint.

Each worker process needs its own port. Two workers in one network namespace need two ports.

## Scrape Configuration

A Prometheus on the host of the worker, and a Prometheus that scrapes the web process:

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

- Scrape one web process per database. Two web processes give two copies of each fleet series. See [Fleet Collector](/horsies/observability/fleet-collector/).
- The fleet route needs the access that the guard of your site gives. Give the scraper the token, or scrape from inside the network that the guard trusts.
- `deploy/prometheus/README.md` and `deploy/otel-collector/README.md` hold the scrape jobs for the files of the repository. Use `localhost:<port>` as the worker target. In a Kubernetes pod, run the Collector as a sidecar or a container of the worker pod and scrape `localhost:<port>`.

## Alert Rules

Load `deploy/prometheus/horsies-alerts.yaml` in Prometheus with `rule_files`. Check it before you load it:

```bash
promtool check rules deploy/prometheus/horsies-alerts.yaml
promtool test rules deploy/prometheus/horsies-alerts.test.yaml
```

See [Dashboards and Alerts](/horsies/observability/dashboards-and-alerts/) for the rules and the dashboard.

## OpenTelemetry

`deploy/otel-collector/collector.yaml` scrapes the two kinds of target and exports OTLP. See [OpenTelemetry Collector](/horsies/observability/opentelemetry-collector/). The Collector follows the same network rule: it reaches a worker only from the host or the pod of that worker.

## Things to Avoid

**Don't point a remote Prometheus at a worker address.** The endpoint binds `localhost`, and the connection is refused.

**Don't use `/readyz` as a liveness probe.** A worker with a closed claim gate is not ready, but it is not stuck. Use `/livez` for liveness.
