---
title: Dashboards and Alerts
section: shared
summary: The Grafana dashboard and the Prometheus alert rules in deploy/ of the repository - where they are, how to install them, and what each alert means.
related: [metrics, fleet-collector, metric-reference, deployment]
tags: [observability, grafana, prometheus, alerts, dashboard]
---

# Dashboards and Alerts

The repository holds a Grafana dashboard and a set of Prometheus alert rules for the metric catalog of the core. Both read the series of a Prometheus that scrapes the metrics endpoint of each worker and the `/metrics` route of the web UI.

| File | Holds |
|------|-------|
| `deploy/grafana/perennial-dashboard.json` | The dashboard, uid `perennial-overview` |
| `deploy/prometheus/perennial-alerts.yaml` | The alert rules, group `perennial` |
| `deploy/prometheus/perennial-alerts.test.yaml` | The unit tests of the rules |

A test of the repository (`core/telemetry/src/telemetry/deploy_names_tests.rs`) checks that each metric name and each label in the three files resolves in the [Metric Reference](/perennial/observability/metric-reference/). A unit test of the Python client (`clients/python/tests/unit/test_deploy_files_against_catalog.py`) checks the label values of the dashboard queries, of the rule expressions, of the input series of the promtool file and of the labels that its cases expect.

## The Dashboard

- Grafana 12.2 or later: the file has `schemaVersion` 42.
- Import it (Dashboards > New > Import), or provision it with a dashboard provider of type `file` whose `path` holds the file.
- Select the Prometheus data source in the variable `Data source`. The variables `queue` and `task` take the queues of `perennial_task_queue_duration_seconds_count` and the tasks of `perennial_task_attempts_total`. "All" also matches the queues that have none yet.

| Row | Source | Panels |
|-----|--------|--------|
| Fleet | The [fleet metrics](/perennial/observability/fleet-collector/) | Live workers, unserved classes, oldest waiting task, failing fleet queries, workers with telemetry down, oldest waiting wake-up; oldest waiting task age; live tasks by status; fleet seats; workers by state; workflows; time since the last run of each schedule; fleet query time and failures |
| Tasks | The [worker endpoints](/perennial/observability/metrics/) | Attempts by outcome; failed ratio; error codes of failed attempts; retries; run time; queue wait; slot wait and outcome write; attempts with an unknown end |
| Workers | The worker endpoints | Seats; child slots down; children replaced; child boot time; claim passes; released claims; memory; recovery; a table of the workers |
| Telemetry | The worker endpoints | Notices dropped; samples dropped at the series bound; `on_notice` handler errors and drops; workflow wake-ups by seat end and wake-up time; relay commands, refused held calls and refused schedule fires; held ends |
| Event feed | The worker endpoints | Feed events moved, by kind; groups moved; pending groups and the sequencer stall |

- The fleet panels take `max` over the web processes, so a second web process does not double a value. The worker panels add the workers up.
- The queue depth stops at 100,000 per queue and class. Past that, "Live tasks by status" shows "WAITING more than" with the lower bound. The backlog is the age of the oldest waiting task.
- The attempt and run time panels have no `queue` label: the task names one queue.

## The Alert Rules

Load the rules in Prometheus:

```yaml
rule_files:
  - perennial-alerts.yaml
```

| Alert | Fires when | For | Severity |
|-------|------------|-----|----------|
| `PerennialOldestWaitingTaskTooOld` | The oldest due `WAITING` task of a queue and execution class waits more than 300 s | 5m | warning |
| `PerennialOldestWaitingWakeUpTooOld` | The oldest due wake-up of a queue and execution class waits more than 300 s | 5m | warning |
| `PerennialClaimLatencyHigh` | 1 of 100 tasks of a queue and execution class waits more than 60 s for its claim, with at least 10 claims in 10 minutes | 10m | warning |
| `PerennialTaskFailureRatioHigh` | More than 10% of the attempts of a task ended `FAILED` or `WORKER_FAILURE` in 10 minutes, with at least 10 attempts | 5m | warning |
| `PerennialNoLiveWorker` | The fleet collector reports no live worker | 5m | critical |
| `PerennialWorkerDeclaredDead` | The other workers declared a worker dead in the last 10 minutes | none | warning |
| `PerennialUnservedClass` | A queue and execution class has a due `WAITING` task or a due wake-up, and no live worker can claim it | 5m | critical |
| `PerennialEventsDropped` | A worker dropped notices in the last 10 minutes | none | warning |
| `PerennialTelemetryDown` | Live workers have their metrics endpoint down | 5m | warning |
| `PerennialFleetSeriesAbsent` | Prometheus gets no fleet metrics: no scrape reaches the `/metrics` route of the web UI | 10m | critical |
| `PerennialFleetQueryFailed` | The last run of a query of the fleet metrics failed or passed its time limit | 5m | warning |
| `PerennialWorkflowRunQuarantined` | A workflow run was quarantined in the last 10 minutes | none | warning |
| `PerennialScheduleFireRefused` | The scheduler refused a fire time in the last 10 minutes | none | warning |
| `PerennialScheduleFireDeferred` | A due fire time of a schedule waits, and the schedule fires nothing newer | 10m | warning |
| `PerennialHeldCallRefused` | A held call was refused at its apply in the last 10 minutes, with a code that is no normal race | none | warning |
| `PerennialHeldEndsRefused` | The held end store of a worker refused an end at its byte bound; the worker stops | none | critical |
| `PerennialReaperPassFailing` | A reaper pass stopped at a failure in the last 10 minutes | none | warning |
| `PerennialPinnedRangesHigh` | At least 32 id ranges stay past their retention period, because a run in them is open | 30m | warning |
| `PerennialBeginsRefused` | The database refuses the begin of claimed work in each window of 5 minutes, by SQLSTATE | 10m | warning |
| `PerennialRunsWaitForPartition` | Runs whose timer passed wait for a missing partition | 2m | warning |
| `PerennialChildrenCrashLoop` | A child process of a worker ends by a fault in each window of 5 minutes, by reason | 10m | warning |
| `PerennialTaskRunsAlone` | A task crashed its child process, and each of its runs runs alone | 5m | warning |
| `PerennialSeriesDropped` | A metric of a worker holds its greatest number of series | none | warning |
| `PerennialFeedSequencerStalled` | The oldest pending feed group waits more than 60 s | 1m | critical |
| `PerennialWorkerBeatsFailing` | A beat of a worker failed in the last 5 minutes | none | warning |
| `PerennialListenerStopped` | The notice listener of a worker stopped | none | critical |

### What Each Alert Means

**`PerennialOldestWaitingTaskTooOld`**: a task of this queue and class is due, and no worker claimed it for more than 5 minutes. The workers that serve the class are full, too slow, or gone. Check their seats in use, and `PerennialUnservedClass`.

**`PerennialOldestWaitingWakeUpTooOld`**: a workflow run of this queue and class is due to go on, and no worker claimed its wake-up for more than 5 minutes. Check the seats in use first, then `PerennialUnservedClass`.

**`PerennialClaimLatencyHigh`**: the tasks are claimed, but late: more of them become due than the seats of this queue and class can take. Check the seats in use and the run time of the tasks first, then a cap of the queue. A queue that is meant to wait, for example behind a cap, needs a threshold of its own.

**`PerennialTaskFailureRatioHigh`**: more than 10% of at least 10 attempts of a task ended `FAILED` or `WORKER_FAILURE` in 10 minutes. A cancelled attempt is not a failure. It counts among the attempts. `perennial_task_attempts_total{outcome=~"FAILED|WORKER_FAILURE"}` by `error_code` shows the causes.

**`PerennialNoLiveWorker`**: the fleet collector writes 0 for each worker state when no worker is live, so the rule holds. No task is claimed until a worker starts. The web UI route still answers, so the database is reachable.

**`PerennialWorkerDeclaredDead`**: a worker sent no beat and did not stop cleanly: its process ended, its host is gone, or it does not reach the database. By default a worker counts as dead after 185 s with no beat. The other workers take over its work. Look first for the end of that process: its exit code (5 is a stop of its own after a database outage), an out-of-memory kill, or a lost host. A surviving worker counts the dead one, so the alert needs one.

**`PerennialUnservedClass`**: these tasks and wake-ups stay `WAITING` until a worker that serves the queue and the execution class starts.

**`PerennialEventsDropped`**: the `cause` label tells why. `queue_full`: the handler child reads slower than the worker sends. `child_down`: the handler child is not running. `forwarder_queue_full`, `undecodable_group` and `name_read_failed`: the worker could not forward a notice group from a child. Task outcomes do not change. The `on_notice` handlers miss these notices. See [Lifecycle Events](/perennial/observability/events/).

**`PerennialTelemetryDown`**: the metrics endpoint of the worker does not serve. The workers still run their tasks.

**`PerennialFleetSeriesAbsent`**: without the fleet metrics, the alerts on the backlog, on unserved classes and on live workers cannot fire. The web process does not run, the scrape job is missing, or the access rule of the web UI refuses the scraper. A database that does not answer is not the cause: `PerennialFleetQueryFailed` fires then. Remove this rule when you run no web process on purpose.

**`PerennialFleetQueryFailed`**: the gauges of the query have no series while it fails, so the alerts on them stay quiet. The log of the process of the web UI has the cause.

**`PerennialHeldCallRefused`**: a call of `tx.after_commit`, or a row of an app outbox, was refused at its apply. The caller transaction committed, and the run is not made. The rule leaves out the codes of a normal race, such as `KEY_CONFLICT` and `RUN_LIMIT_FULL`; each other code is a mistake of a call or a deploy. `HeldCallRefusedEvent` of the feed names the call. `KEY_RUN_ENDED_INSIDE_WINDOW` and `KEY_RUN_ENDED_KEY_KEPT_FOREVER` say that a `signal_or_start` was not stored because its key still names an ended run: give the key a shorter window, or another key for each round.

**`PerennialWorkflowRunQuarantined`**: a quarantined run waits for an operator. The history of the run names the reason. The `reason` label of the alert gives it too.

**`PerennialScheduleFireRefused`**: the schedule moves on and never fires the refused slot again. The `cause` label tells what to fix.

**`PerennialScheduleFireDeferred`**: the schedule stays due at the fire time, and no later fire time runs until it fires. The log of the worker has the cause, for example a missing right of the database role. Repair it, and the next tick fires. See [Deferred Fire Times](/perennial/scheduling/scheduler-overview/#deferred-fire-times).

**`PerennialHeldEndsRefused`**: the worker stops by the liveness rule, and recovery writes the rows. Check the database and the size of the results.

**`PerennialReaperPassFailing`**: recovery of lost work waits until a pass finishes. The log of the worker has the cause.

**`PerennialPinnedRangesHigh`**: the purge cannot remove these id ranges, because a run in each of them is still open. The tables grow, and hot statements take more locks. The health check `PINNED_RANGES` fails at 64. Look first for the oldest open workflow run: end it, or give long runs a retention class of their own. `perennial_retention_pinned_oldest_open_age_seconds` has its age.

**`PerennialBeginsRefused`**: workers claim tasks or wake-ups, cannot begin them, and try again. The cause is in the database and not in one run. Look up the `sqlstate` first: `42501` is a missing privilege of the role of the worker, `42P01` and `42703` a missing table or column after a deploy, `25006` a read-only server, `53100` a full disk.

**`PerennialRunsWaitForPartition`**: a partition of these runs is missing in the database, for example after a `DROP TABLE`, and partition maintenance did not make it again. The runs do not end before it is there; other runs go on. The log of the worker names the partition: restore it.

**`PerennialChildrenCrashLoop`**: the worker replaces its child processes again and again after a fault. One crash does not fire it, and neither do planned replacements (`task_count`, `memory_limit`, `fresh_child`, a drain). Look first in the log of the worker for the exit code or the signal of the child: a crash in a native library, an out-of-memory kill, or a task that blocks the event loop (`loop_blocked`). `PerennialTaskRunsAlone` names the task when the worker found it.

**`PerennialTaskRunsAlone`**: `app.tasks.state(name)` gives the cause and the run. Repair the task and call `app.tasks.share_again(name, reason=)`, or declare it `Execution.ISOLATED`. If its runs wait, add an isolated group to the worker. See [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes).

**`PerennialFeedSequencerStalled`**: no worker moves the pending feed groups into the feed, or the sequencer moves them more slowly than they are written, so the readers of the feed fall behind. Check that a worker runs and that the database answers.

**`PerennialSeriesDropped`**: a worker drops the samples of new series. Aggregate over the `task` label or declare fewer names.

**`PerennialWorkerBeatsFailing`**: the worker stops itself when no beat commits for its self-stop time. Check the database and the network of the worker.

**`PerennialListenerStopped`**: the worker stops with its claim wake listener. Check the database connection of the worker.

### Rules of the File

- A counter whose labels are all closed sets has each series at 0 from the start of the worker, so its alert fires on the first event of a label set. A counter with a label whose names the app declares (a task name, a schedule name, a custom error code) starts a series at its first sample, and `increase()` does not count that first sample. So `PerennialScheduleFireRefused` fires from the second refused fire of a schedule and cause in one worker process, and `PerennialTaskFailureRatioHigh` does not count the first attempt of each label set in one worker process.
- The fleet series are aggregated with `max`, so two web processes give one alert. The worker counters are added up with `sum`. The worker gauges `perennial_recovery_runs_waiting_for_partition`, `perennial_tasks_not_shared`, `perennial_feed_sequencer_stalled_for_seconds` and `perennial_retention_pinned_ranges` take `max`, because each worker reports the same runs, tasks, wait or ranges.
- The rules do not name your scrape jobs. A target that does not answer has `up == 0`. Add that rule with your job names.
- The thresholds are starting points that the operator tunes. No measurement sets them; some follow from a default of Perennial, and their line says so. Each one trades alert noise against detection time:
  - 300 s for the oldest waiting task, 5m `for`: a lower value pages on a short burst of work; a higher value pages later on a stuck queue.
  - 300 s for the oldest waiting wake-up: the same as for tasks.
  - 60 s for the claim latency, 10m `for`, at least 10 claims: 12 times the 5 s after which a worker looks for work without a notice, so a lost notice does not reach it. It is a fifth of the 300 s of the backlog alert, so it comes first.
  - 32 pinned ranges, 30m `for`: half of the 64 at which the health check fails.
  - 10 minutes for the absent fleet metrics: a restart of the web process does not fire it.
  - 10m `for` a deferred schedule fire: a worker that starts after an outage tries the database for 331.5 s, with a last wait of up to 38 s, and a fire can wait for its first id ranges then.
  - The crash loop and the refused begins have no count: they need at least one event in each window of 5 minutes for 10 minutes, so one event never fires them.
  - 10% failed with at least 10 attempts in 10m: a lower ratio or count pages on small samples; a higher one misses a task that fails seldom.
  - 60 s for the feed sequencer stall, 1m `for`: a lower value pages on a normal pause of the sequencer; a higher one delays the page for a feed that does not move.
  - The windows of the counter alerts set how long an alert stays firing after the last event: `[1h]` for `PerennialSeriesDropped`, `[5m]` for `PerennialWorkerBeatsFailing`, `PerennialChildrenCrashLoop`, `PerennialBeginsRefused` and `PerennialScheduleFireDeferred`, and 10 minutes for the others.
  - A change of a threshold changes only when the alert fires. It changes no task outcome.
- To give a queue its own threshold, add a second rule for it, and remove the queue from the first rule:

```yaml
- alert: PerennialOldestWaitingTaskTooOld
  expr: max by (queue, execution) (perennial_queue_oldest_waiting_age_seconds{queue!="reports"}) > 300
  # for, labels and annotations as in perennial-alerts.yaml
- alert: PerennialOldestWaitingTaskTooOld
  expr: max by (queue, execution) (perennial_queue_oldest_waiting_age_seconds{queue="reports"}) > 3600
  # for, labels and annotations as in perennial-alerts.yaml
```

### Check the Rules

```bash
promtool check rules deploy/prometheus/perennial-alerts.yaml
promtool test rules deploy/prometheus/perennial-alerts.test.yaml
```

The test file has a case for each alert. It has cases with no series, too.

## Things to Avoid

**Don't alert on `perennial_queue_tasks{status="WAITING"}`.** The count stops at 100,000 per queue and class. Alert on the oldest waiting age, as `PerennialOldestWaitingTaskTooOld` does.

**Don't remove `max` from a fleet expression when you run two web processes.** Each one counts the whole fleet.
