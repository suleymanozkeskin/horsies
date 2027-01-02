---
title: Metrics
section: shared
summary: The metrics endpoint of a worker (the metrics port of Telemetry, /metrics, /livez, /readyz), where it binds, the probe answers, the groups of metrics, the label rules, and the series count.
related: [metric-reference, fleet-collector, opentelemetry-collector, dashboards-and-alerts, deployment]
tags: [observability, metrics, prometheus, probes, labels]
---

# Metrics

Perennial has three sources of metrics. Each metric of the [Metric Reference](/perennial/observability/metric-reference/) names its recorder.

| Source | Metrics | Served by |
|--------|---------|-----------|
| Each worker | Attempts, durations, retries, claims, children, seats, recovery, memory, feed, telemetry drops | The metrics endpoint of the worker: the `MetricsEndpoint` of `Telemetry` |
| Each producer | Task sends, send durations, workflow starts, start durations | The OpenTelemetry meter of the process (Python, TypeScript, and Rust). See [Metric Reference](/perennial/observability/metric-reference/#producer-metrics) |
| The web UI | Queue depth, oldest waiting age, live workers, seats, unserved classes, workflows, schedules | `GET <mount>/metrics`. See [Fleet Collector](/perennial/observability/fleet-collector/) |

The worker records its metrics itself. No client library and no Prometheus package is needed. Producers record `perennial.task.sent`, `perennial.task.send.duration`, `perennial.workflow.started`, and `perennial.workflow.start.duration` directly through the process's OpenTelemetry meter; no endpoint of Perennial serves them.

## Turn On the Endpoint

Set the metrics endpoint in the `Telemetry` of the app that the worker serves. `app.py` of the [Overview](/perennial/observability/overview/) does this in Python with `Telemetry(metrics=MetricsEndpoint(port=9464))`.

| Client | On `localhost` | On every IPv4 address |
|--------|----------------|-----------------------|
| Python | `Telemetry(metrics=MetricsEndpoint(port=9464))` | `Telemetry(metrics=MetricsEndpoint(port=9464, host="0.0.0.0"))` |
| TypeScript | `telemetry: { metrics: { port: 9464 } }` | `telemetry: { metrics: { port: 9464, host: "0.0.0.0" } }` |
| Rust | `Telemetry::new().metrics(MetricsEndpoint::new(9464))` | `Telemetry::new().metrics(MetricsEndpoint::new(9464).host("0.0.0.0"))` |

- The port is 1 to 65535. An app with no metrics endpoint in its `Telemetry` has a worker that serves none.
- The host is a host name or an IP address of 1 to 253 bytes. An IPv6 address has no brackets. A port or a host outside its bound is `VALUE_OUT_OF_BOUND` at `create`.
- The default host is `localhost`: another host does not reach the endpoint, and a Kubernetes `httpGet` probe does not reach it. The endpoint has no authentication. See [Where a Worker Binds](/perennial/observability/deployment/#where-a-worker-binds).
- `localhost` can resolve to more than one address. The worker takes the first address that binds. Where `localhost` lists `::1` first, the worker binds `::1`, and it binds `127.0.0.1` when the bind of `::1` fails.
- The log record `serving the worker metrics on http://[::1]:9464/metrics, /livez and /readyz` names the address. It has the level INFO and the logger `perennial.worker`. Python shows it when the level of the logger is INFO or lower. A TypeScript worker process does not show it. See [Logs](/perennial/observability/logs/#the-lines-of-the-worker).
- The endpoint binds before the worker connects to the database and before its child processes start, and it stays until the drain ended. So the probes answer during a long start.
- Each worker process has its own endpoint. Two workers on one host need two ports.
- A scraper on the same host uses `localhost:9464` as its target when the host is `localhost` or `0.0.0.0`. See [Deployment](/perennial/observability/deployment/).

## Metrics of Your Own Code

The metrics endpoint serves the metrics of Perennial only. A counter that a body changes stays in the memory of its child process: nothing exports it, and it is gone when the child ends. Three ways work:

1. Count ends. `perennial_task_attempts_total` has the labels `task`, `outcome` and `error_code`: declare an error code for each case that you want to count.
2. Count from the events: a handler of [`on_notice`](/perennial/observability/events/) (best effort), or a reader of the feed (no event is missed).
3. Push from the child: set up a metrics client that sends its numbers out in the start hook of a child process (`child_process_start`, TypeScript `childProcessStart`). Each child is a source of its own, so give each one its own instance name. Bind no port there: a worker has more than one child. A child that ends can lose its last numbers. In TypeScript, a body on a thread seat runs in a thread with modules of its own: it does not see what the hook set up.

## The Endpoint

The worker serves the endpoint on an OS thread of its own, so a scrape never runs on the thread that claims tasks.

| Route | Answer |
|-------|--------|
| `GET /metrics` | The metrics of the worker, in the Prometheus text format 0.0.4. 503 with `no metrics yet: the worker starts` until the worker is registered in the database |
| `GET /livez` | 200 when the worker process is live, 503 when its claim loop is stuck |
| `GET /readyz` | 200 when the worker can claim, 503 otherwise |

```bash
curl -s -i http://localhost:9464/readyz
curl -s -i http://localhost:9464/livez
```

```text
HTTP/1.1 200 OK
ready

HTTP/1.1 200 OK
live: the claim loop turns
```

- Each route also answers `HEAD`. Another path answers 404. Another method answers 405.
- `/metrics` answers the content type `text/plain; version=0.0.4; charset=utf-8`. There is no OpenMetrics negotiation.
- A probe answers one line of text that names the state.
- The endpoint binds before the worker connects to the database and before its child processes start. While the database start of the worker fails, `/livez` answers 200 `live: the worker starts`, `/readyz` answers 503 `not ready: the worker starts`, and `/metrics` answers 503 `no metrics yet: the worker starts`.
- The endpoint has no authentication. With the default host `localhost`, only the same machine, container or pod reaches it.

| Bound | Value |
|-------|-------|
| Connections at once | 16. A connection over it is closed with no answer |
| Time to read a request head | 5 seconds. Past it, the connection is closed with no answer |
| Bytes of a request | 8 KiB. A request head that does not fit is answered 431 |

### Liveness: `/livez`

| Phase of the worker | Answer | Line |
|---------------------|--------|------|
| The start | 200 | `live: the worker starts` |
| The claim loop, which turned by its deadline | 200 | `live: the claim loop turns` |
| The claim loop, past the deadline of its next turn | 503 | `not live: the claim loop is ... past the deadline of its next turn` |
| The stop | 200 | `live: the worker stops` |

Before each pass, before each database step of a pass, and before each wait, the claim loop sets the deadline of its next turn. The deadline is the bound of what runs next plus 30 seconds. A database step is bound by the deadline of one statement of the worker: the beat interval, plus the time to cancel the statement. A wait is bound by the poll interval of 5 seconds. From the stop signal on, the answer is the line of the stop.

### Readiness: `/readyz`

| State | Answer | Line |
|-------|--------|------|
| The claim loop runs, the pools have no failure, one or more slots have a serving child, and the claim gate is open | 200 | `ready` |
| The worker starts | 503 | `not ready: the worker starts` |
| The worker stops | 503 | `not ready: the worker stops` |
| The pools failed | 503 | `not ready: the pools of the worker failed` |
| No slot has a serving child | 503 | `not ready: no child serves` |
| The claim gate is closed: the worker lost its liveness, an operator asked it to drain, or the end path asked for a stop | 503 | `not ready: the claim gate of the worker is closed` |

### When the Address Does Not Bind

A bind that fails never stops the worker. The worker runs and claims. It logs `could not bind the metrics endpoint to localhost:PORT: Address already in use (os error 48); the worker runs on, and the endpoint binds again in 4s`, and it binds again after a backoff.

| Failed binds in a row | Wait before the next bind |
|-----------------------|---------------------------|
| 1 | 1 second |
| 2 | 2 seconds |
| 3 | 4 seconds |
| Each next one | Doubled, at most 60 seconds |

While the bind fails, `app.ops.health()` reports `telemetry_state` `DOWN` for the worker. `perennial.fleet.workers.telemetry_down` counts the live workers whose endpoint is down.

## The Metrics

The [Metric Reference](/perennial/observability/metric-reference/) lists every metric with its kind, labels and help text. The worker metrics fall into these groups:

| Group | Metrics |
|-------|---------|
| Task attempts | `perennial.task.attempts`, `perennial.task.attempts.end_not_known`, `perennial.task.begins.refused`, `perennial.task.run.duration`, `perennial.task.queue.duration`, `perennial.task.slot_wait.duration`, `perennial.task.record.duration`, `perennial.task.retries`, `perennial.task.claims.released` |
| End path | `perennial.end_path.retries`, `perennial.end_path.held_bytes`, `perennial.end_path.held_ends`, `perennial.end_path.held_ends.refused`, `perennial.end_path.span_ended` |
| Recovery | `perennial.recovery.rows`, `perennial.recovery.pass.failures`, `perennial.recovery.runs.waiting_for_partition`, `perennial.tasks.not_shared` |
| Workflows | `perennial.workflow.wake_ups`, `perennial.workflow.wake_ups.unwritten`, `perennial.workflow.wake_up.begins.refused`, `perennial.workflow.wake_up.duration`, `perennial.workflow.steps.recorded`, `perennial.workflow.quarantines`, `perennial.workflow.hooks.started`, `perennial.workflow.hooks.not_started`, `perennial.workflow.signals` |
| Schedules and relay | `perennial.schedule.fires.refused`, `perennial.schedule.fires.deferred`, `perennial.relay.commands`, `perennial.held_calls.refused` |
| Children and seats | `perennial.worker.children.started`, `perennial.worker.children.replaced`, `perennial.worker.child.boot.duration`, `perennial.worker.seats`, `perennial.worker.seats.in_use`, `perennial.worker.slots.down` |
| Claim loop and database | `perennial.worker.claim.passes`, `perennial.worker.beats.failed`, `perennial.worker.listener.events`, `perennial.db.pool.oversized_evictions` |
| Memory | `perennial.worker.memory.rss` with the label `process`: `parent`, `children`, `handler_child` |
| Feed | `perennial.feed.events`, `perennial.feed.sequencer.groups`, `perennial.feed.sequencer.stalled_for`, `perennial.feed.pending.groups`, `perennial.runs.ended` |
| Retention | `perennial.retention.pinned.ranges`, `perennial.retention.pinned.oldest_open_age`, `perennial.retention.clock.not_counted` |
| Telemetry | `perennial.telemetry.events.dropped`, `perennial.telemetry.series.dropped`, `perennial.telemetry.handler.errors`, `perennial.telemetry.handler.dropped` |
| Identity | `perennial.worker.info`, always 1, with the labels `version` and `profile`. `profile` holds the name of the `Worker` |

- A Prometheus name is the metric name with `.` replaced by `_`, then the unit suffix, then `_total` for a counter. `perennial.task.attempts` is `perennial_task_attempts_total`.
- A counter whose labels are all closed sets has each of its series at 0 from the start of the worker. A scrape shows those series before any event. Any other series exists from its first sample, and a scrape has no line for a metric that no event has touched.
- `perennial.feed.events`, `perennial.runs.ended`, `perennial.workflow.quarantines`, `perennial.workflow.hooks.started`, `perennial.workflow.hooks.not_started` and `perennial.workflow.signals` are counted by the worker whose feed sequencer moved the event. Only one worker holds the sequencer at a time, so the sum over the workers counts each event once.

- `perennial.workflow.signals` counts each accepted signal once, when its fate is known: `CONSUMED` when a wait takes it, `NOT_CONSUMED_AT_END` when the run ends first. A signal that still waits in the buffer of an open run is in neither. An end request is a stored signal, so it counts too.

## Label Rules

Every label takes values from a closed set that the worker knows at its start. A task run id, a host name and an error message are never label values.

| Label | Values | Any other value |
|-------|--------|-----------------|
| `task` | The tasks of the definitions | `(unregistered)` |
| `queue` | The queues of the worker | `(unknown)` |
| `workflow` | The workflows of the definitions | `(unregistered)` |
| `schedule` | The schedules that code declares | `(unknown)`. Schedules that data owns count together as `(data_schedule)` |
| `error_code` | `""` (no code: a completed attempt), every built-in code, and the codes that the task declares | `undeclared` |
| `version`, `profile` | The version of the process, and the name of the `Worker`: one value each | none |
| Every other label | The values of a closed enum of the core, listed on the [Metric Reference](/perennial/observability/metric-reference/) | none |

A name that cannot be a value of its own is not declared. Its samples count in the series of the fallback value. Such names are:

- the empty name;
- the text of the fallback value, for example a queue named `(unknown)`;
- a name after the first 100,000 names of its set.

The start of the worker goes on. One WARNING record names each such name, at most 32 names, then the count of the others.

## Series Count

A metric holds at most 10,000 series in one worker. A sample of a new series past that bound is dropped and counted in `perennial.telemetry.series.dropped{metric}`.

The task metrics grow with the tasks of the worker. For a worker that runs `P` pairs of task and queue, each in one execution class, the series are at most:

| Metric | Series |
|--------|--------|
| `perennial.task.attempts` | `P × (1 + F + W + C)`: one `COMPLETED` series with no code, one per error code that ended an attempt `FAILED` (`F`) or `WORKER_FAILURE` (`W`), and one `CANCELLED` series when an operator cancelled a running attempt of the task (`C` is 0 or 1) |
| `perennial.task.attempts.end_not_known` | `P` |
| `perennial.task.run.duration` | `P × 4`: one per outcome |
| `perennial.task.retries` | `P × R`: `R` the error codes that scheduled a retry |
| `perennial.task.queue.duration` | The queues × 3 |

One series of a histogram with 21 buckets is 24 lines of the text: 21 buckets, `+Inf`, `_sum` and `_count`. A histogram with 11 buckets is 14 lines per series. The [Metric Reference](/perennial/observability/metric-reference/) gives the lines per series of each histogram.

When each task runs on one queue, the `queue` label of two metrics adds no series: the task gives the queue. These metrics are `perennial_task_retries_total` and `perennial_task_attempts_end_not_known_total`. A scrape config can drop the label from them to save bytes:

```yaml
scrape_configs:
  - job_name: perennial-worker
    static_configs:
      - targets: ['localhost:9464']
    metric_relabel_configs:
      - action: replace
        source_labels: [__name__]
        regex: perennial_task_(retries|attempts_end_not_known)_total
        target_label: queue
        replacement: ''
```

A task sent to `N` queues has `N` times the series. Do not drop `queue` then: two series would get one label set.

Never drop `queue` from `perennial_task_queue_duration_seconds`. It has no `task` label, so two queues would get one label set, and the dashboard panels that group by queue would be empty.

## Things to Avoid

**Don't scrape the queue depth from each worker.** A worker records only its own attempts. The queue depth, the oldest waiting age and the unserved classes are facts of the database: scrape them from the [web UI route](/perennial/observability/fleet-collector/).

**Don't give two workers on one host the same port.** The second worker runs, but its endpoint stays down and binds again with a backoff.

**Don't use `/readyz` as a liveness probe.** A worker with every slot down, or one with a closed claim gate, is not ready, but it is not stuck. A restart does not help it.
