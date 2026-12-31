# Prometheus alert rules

`perennial-alerts.yaml` holds the alert rules of Perennial. `perennial-alerts.test.yaml` holds their unit tests.

## Scrape

Prometheus scrapes two kinds of target: the metrics endpoint of each worker, and the `/metrics` route of the web handler, which serves the fleet gauges. A deployment that runs no web process has no fleet gauge, and the alerts on them stay quiet. The rules do not name the jobs.

A worker serves its metrics endpoint on the port and the host of the `MetricsEndpoint` in the `Telemetry` setting of its app. The default host is `localhost`: scrape the endpoint from the host of the worker, for example with a Prometheus agent or with the Collector of `deploy/otel-collector/` on that host. For a Prometheus on another host, set the host of the endpoint (`0.0.0.0` is every IPv4 address) and use the address of the worker as the target. The endpoint has no authentication.

```yaml
rule_files:
  - perennial-alerts.yaml

scrape_configs:
  - job_name: perennial-worker # the metrics port of the Worker, on the host of the worker
    static_configs:
      - targets: ['localhost:9464']
  - job_name: perennial-fleet # the /metrics route of the web handler
    static_configs:
      - targets: ['metrics.internal:9465']
```

## Alerts

| Alert | Fires when | For | Severity |
|---|---|---|---|
| `PerennialOldestWaitingTaskTooOld` | the oldest due WAITING task of a queue and execution class waits more than 300 s | 5m | warning |
| `PerennialTaskFailureRatioHigh` | more than 10% of the attempts of a task ended `FAILED` or `WORKER_FAILURE` in 10 minutes, with at least 10 attempts | 5m | warning |
| `PerennialNoLiveWorker` | the fleet collector counts no live worker: every state of `perennial_fleet_workers` is 0 | 5m | critical |
| `PerennialUnservedClass` | a queue and execution class has a due WAITING task or a due wake-up, and no live worker can claim it | 5m | critical |
| `PerennialEventsDropped` | a worker dropped notices in the last 10 minutes | none | warning |
| `PerennialTelemetryDown` | live workers have their metrics endpoint down | 5m | warning |
| `PerennialFleetQueryFailed` | the last run of a query of the fleet collector failed or passed its time limit | 5m | warning |
| `PerennialWorkflowRunQuarantined` | a workflow run was quarantined in the last 10 minutes (the feed counter by reason) | none | warning |
| `PerennialScheduleFireRefused` | the scheduler refused a fire time in the last 10 minutes | none | warning |
| `PerennialHeldEndsRefused` | the held end store of a worker refused an end at its byte bound; the worker stops | none | critical |
| `PerennialReaperPassFailing` | a reaper pass stopped at a failure in the last 10 minutes | none | warning |
| `PerennialRunsWaitForPartition` | runs whose timer passed wait for a missing partition | 2m | warning |
| `PerennialTaskRunsAlone` | a task crashed its child process, and each of its runs runs alone | 5m | warning |
| `PerennialSeriesDropped` | a metric of a worker holds its greatest number of series | none | warning |
| `PerennialFeedSequencerStalled` | the oldest pending feed group waits more than 60 s | 1m | critical |
| `PerennialWorkerBeatsFailing` | a beat of a worker failed in the last 5 minutes | none | warning |
| `PerennialListenerStopped` | the notice listener of a worker stopped | none | critical |

- The backlog alert uses the age of the oldest waiting task. The queue depth (`perennial_queue_tasks{status="WAITING"}`) stops at 100,000 per queue and class. Past that, `perennial_queue_waiting_more_than` holds the lower bound.
- The fleet series are aggregated with `max`, so two web processes give one alert.
- A failed fleet query leaves its gauges without series. The alerts on these gauges then stay quiet, and `PerennialFleetQueryFailed` fires.
- An answered `workers` query writes every state of `perennial_fleet_workers`, 0 for a state with no live worker.
- A worker writes each counter series whose labels all take values fixed in the core at 0 from its start, so `increase()` counts the first event of that series. A counter series with a `task`, `queue`, `workflow` or `schedule` label starts at its first sample, with no 0 before it, and `increase()` does not count a first sample.
- A scrape target that does not answer has `up == 0`. That rule names your job names, so add it yourself.

## A threshold per queue

Give a queue its own threshold with a second rule, and remove that queue from the first rule:

```yaml
- alert: PerennialOldestWaitingTaskTooOld
  expr: max by (queue, execution) (perennial_queue_oldest_waiting_age_seconds{queue!="reports"}) > 300
  # for, labels and annotations as in perennial-alerts.yaml
- alert: PerennialOldestWaitingTaskTooOld
  expr: max by (queue, execution) (perennial_queue_oldest_waiting_age_seconds{queue="reports"}) > 3600
  # for, labels and annotations as in perennial-alerts.yaml
```

## Checks

```sh
promtool check rules deploy/prometheus/perennial-alerts.yaml
promtool test rules deploy/prometheus/perennial-alerts.test.yaml
```

- The `deploy-files` job of `.github/workflows/tests-full.yml` runs both commands with the pinned Prometheus image (v3.16.0).
- `core/telemetry/src/telemetry/deploy_names_tests.rs` checks each metric name and each label of the files in `deploy/` against the catalog (`core/telemetry/src/telemetry/catalog_snapshot.txt`). The Python test `clients/python/tests/unit/test_deploy_files_against_catalog.py` checks each label value of the queries, of the promtool input series and of the expected alert labels, and checks that each alert has a firing case and a quiet case in `perennial-alerts.test.yaml`.
