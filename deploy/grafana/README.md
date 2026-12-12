# Grafana dashboard

`horsies-dashboard.json` (uid `horsies-overview`) shows the fleet, the tasks, the workers and the telemetry of horsies.

- Grafana 12.2 or later: the file has `schemaVersion` 42. CI loads it into Grafana 13.2.6.
- Data source: a Prometheus that scrapes the worker endpoints and the `/metrics` route of the web handler (see `deploy/prometheus/README.md`). Select it in the `Data source` variable.
- Variables `queue` and `task`: the queues of `horsies_task_queue_duration_seconds_count` and the tasks of `horsies_task_attempts_total`. "All" also matches the queues that have none yet. The attempt and run time panels have no `queue` label: the task names one queue.

| Row | Source | Panels |
|---|---|---|
| Fleet | the `/metrics` route of the web handler | live workers, unserved classes, oldest waiting task, failing fleet queries, workers with telemetry down, oldest waiting wake-up; oldest waiting task age; live tasks by status; fleet seats; workers by state; workflows; time since the last run of each schedule; fleet query time and failures |
| Tasks | the worker endpoints | attempts by outcome; failed ratio; error codes of failed attempts; retries; run time; queue wait; slot wait and outcome write; attempts with an unknown end |
| Workers | the worker endpoints | seats; child slots down; children replaced; child boot time; claim passes; released claims; memory; recovery; a table of the workers |
| Telemetry | the worker endpoints | notices dropped; samples dropped at the series bound; on_notice handler errors and drops |
| Event feed | the worker endpoints | feed events moved by kind; groups moved; pending groups and the sequencer stall |

- The fleet panels take `max` over the web processes, so a second web process does not double a value. The worker panels add the workers up.
- The queue depth stops at 100,000 per queue and class. Past that, "Live tasks by status" shows "WAITING more than" with the lower bound. The backlog is the age of the oldest waiting task.

## Install

- Import: Dashboards > New > Import, then upload the file.
- Provisioning: a dashboard provider of type `file` whose `path` holds this file.

## Checks

- `core/src/telemetry/deploy_names_tests.rs` checks that each metric name and each label of each query names only series and labels of the catalog (`core/src/telemetry/catalog_snapshot.txt`). The Python test `test_observability_deploy_files.py` checks the label values and that `schemaVersion` is 42.
- No standalone tool checks a dashboard JSON against its schema version. The `observability-stack` job of `.github/workflows/tests-full.yml` loads the file into Grafana 13.2.6 through provisioning, and runs each query against a Prometheus that scrapes a worker and the fleet collector.
