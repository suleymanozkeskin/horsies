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
| Each worker | `GET /metrics`, `GET /livez`, `GET /readyz` on its own host and port | The metrics endpoint of `Telemetry` in the app of the worker (Python `metrics=MetricsEndpoint(port=9464)`, TypeScript `metrics: { port: 9464 }`, Rust `.metrics(MetricsEndpoint::new(9464))`) |
| One web process per database | `GET <mount>/metrics`: the fleet metrics | A web UI with commands off (Python `app.ops.web_ui(access=..., allow_commands=False)`, TypeScript `app.ops.webUi({ access, allowCommands: false })`, Rust `app.ops().web_ui(access, false)`) mounted in a site. See [Web UI Mount](/perennial/monitoring/web-ui-mount/) |

## Where a Worker Binds

The metrics endpoint of a worker binds the `host` of its `MetricsEndpoint`. The default is `localhost`. The endpoint takes the first address that the host name resolves to and that binds, in the order of the resolver of the host.

| `host` | Who reaches the endpoint |
|--------|--------------------------|
| `localhost` (the default) | A process in the same network namespace: the same host, container or pod. Not another host, not another pod, and not a Kubernetes `httpGet` probe |
| `0.0.0.0` | Every host that reaches an IPv4 address of the machine or of the pod |
| `::` | Every host that reaches an IPv6 address of the machine or of the pod |
| A name or an address of the machine | Every host that reaches that address |

The endpoint has no authentication. With a host other than `localhost`, let only the scraper and the probes reach the port, for example with a network policy.

Condition and result for the default host: on a macOS host where `localhost` resolves to `::1` first, the endpoint listened on `[::1]:<port>` only, and a request to `http://127.0.0.1:<port>/livez` was refused. A request to `http://localhost:<port>/livez` answered 200. Write the target as `localhost:<port>`, not as `127.0.0.1:<port>`.

| Deployment | How to reach the endpoint |
|------------|---------------------------|
| One host | The default host. A Prometheus or a Collector on the same host, with the target `localhost:9464` |
| Containers, a scraper of the platform | `host` `0.0.0.0`. The scraper uses the address of the container or of the pod: `<address>:9464` |
| Containers, a scraper beside the worker | The default host. Run the scraper in the network namespace of the worker: a sidecar container of the same pod, or `network_mode: service:<worker>` in docker compose |
| Kubernetes `httpGet` probes | `host` `0.0.0.0`. The kubelet sends the probe to the address of the pod, so it does not reach the default host |
| Probes that run in the container | Each host. With the default host: `curl --fail --silent http://localhost:9464/readyz` |

The probes of a worker with `MetricsEndpoint(port=9464, host="0.0.0.0")` in a Kubernetes pod:

```yaml
livenessProbe:
  httpGet:
    path: /livez
    port: 9464
readinessProbe:
  httpGet:
    path: /readyz
    port: 9464
```

Each worker process needs its own port. Two workers in one network namespace need two ports.

## Scrape Configuration

A Prometheus on the host of the worker, and a Prometheus that scrapes the web process:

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

- Scrape one web process per database. Two web processes give two copies of each fleet series. See [Fleet Collector](/perennial/observability/fleet-collector/).
- The `access` of the web UI mount decides about the fleet route, which needs the level `VIEW`. With `WebAccess.checked_by(rule)`, the rule must give the request of the scraper `VIEW`. With `WebAccess.open_to_every_caller(hosts=[...])`, the list must hold the host name of the scrape target, for example `ops.internal`. Another host gets 421 `HOST_NOT_SERVED`, and the job has `up == 0`.
- `deploy/prometheus/README.md` and `deploy/otel-collector/README.md` hold the scrape jobs for the files of the repository. Use `localhost:<port>` as the worker target for a scraper beside the worker, and `<address>:<port>` for a worker that listens on `0.0.0.0`.

Perennial does not serve PostgreSQL disk, replication, transaction or vacuum signals. Without them, a full disk or a lost synchronous standby is seen only through its effects on the workers. Scrape a PostgreSQL exporter beside the worker and fleet endpoints (and a host exporter for free disk space) for:

- the database size and the free disk of the data volume;
- `pg_stat_replication.sync_state`;
- the age of the oldest transaction;
- the progress of autovacuum.

See [Autovacuum Tuning](/perennial/operations/autovacuum-tuning/) for how an old transaction makes claims slower and how to verify that vacuum keeps up.

## Alert Rules

Load `deploy/prometheus/perennial-alerts.yaml` in Prometheus with `rule_files`. Check it before you load it:

```bash
promtool check rules deploy/prometheus/perennial-alerts.yaml
promtool test rules deploy/prometheus/perennial-alerts.test.yaml
```

See [Dashboards and Alerts](/perennial/observability/dashboards-and-alerts/) for the rules and the dashboard.

## OpenTelemetry

`deploy/otel-collector/collector.yaml` scrapes the two kinds of target and exports OTLP. See [OpenTelemetry Collector](/perennial/observability/opentelemetry-collector/). The Collector follows the same network rule: it reaches a worker with the default host only from the host or the pod of that worker.

## Things to Avoid

**Don't point a remote Prometheus at a worker with the default host.** The endpoint binds `localhost`, and the connection is refused. Set the `host` of the endpoint.

**Don't use `/readyz` as a liveness probe.** A worker with a closed claim gate is not ready, but it is not stuck. Use `/livez` for liveness.
