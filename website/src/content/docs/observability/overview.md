---
title: Observability Overview
section: shared
summary: What Perennial gives for metrics, traces, logs, events, dashboards and alerts; the Telemetry setting that turns each part on; and how the parts fit.
related: [metrics, fleet-collector, tracing, logs, events, dashboards-and-alerts, opentelemetry-collector, deployment, metric-reference]
tags: [observability, overview, metrics, tracing, logs, events, prometheus, opentelemetry]
---

# Observability Overview

A worker serves Prometheus metrics. The web UI serves the metrics of the whole fleet. The core writes log records as text or JSON lines. A handler of your own gets the events that the worker commits. A Grafana dashboard and Prometheus alert rules ship in `deploy/`.

## What Ships

| Need | What ships | Turn on |
|------|------------|---------|
| Metrics of one worker | The metrics endpoint of the worker: `GET /metrics`, `GET /livez`, `GET /readyz`. See [Metrics](/perennial/observability/metrics/) | The metrics port of `Telemetry` |
| The state of the fleet | Queue depth, oldest waiting age, live workers, seats, unserved classes, workflows, schedules. See [Fleet Collector](/perennial/observability/fleet-collector/) | `GET <mount>/metrics` of the web UI |
| Metrics in OpenTelemetry | A Collector config that scrapes the endpoints and exports OTLP. See [OpenTelemetry Collector](/perennial/observability/opentelemetry-collector/) | `deploy/otel-collector/collector.yaml` |
| Spans of runs, wake-ups, steps, waits and attempts | See [Tracing](/perennial/observability/tracing/) and [Tracing Setup](/perennial/observability/tracing-setup/) | The OTLP trace endpoint of `Telemetry` |
| Log records | The records of the core, as text lines or JSON lines on stderr. In Python, text records arrive in Python `logging`. See [Logs](/perennial/observability/logs/) and [Log Setup](/perennial/observability/log-setup/) | Python `logging` configuration, or the log format of `Telemetry` |
| Events | Feed events of this worker, in a function of your own. See [Events](/perennial/observability/events/) | `app.ops.on_notice(handler)` (TypeScript `app.ops.onNotice(handler)`, Rust `app.ops().on_notice(handler)`) |
| Dashboard and alerts | See [Dashboards and Alerts](/perennial/observability/dashboards-and-alerts/) | Files in `deploy/` |

## The Telemetry Setting

The `telemetry` argument of the app takes the setting. A `Telemetry` with no field set turns the metrics endpoint and the spans off. These are the forms:

| Client | Form |
|--------|------|
| Python | `AsyncPerennial.create(..., telemetry=Telemetry(metrics=MetricsEndpoint(port=9464), otlp_trace_endpoint=URL, logs=LogFormat.JSON))` |
| TypeScript | `Perennial.create(definitions, { database, telemetry: { metrics: { port: 9464 }, otlpTraceEndpoint: URL, logs: "JSON" } })` |
| Rust | `Config::new(database).telemetry(Telemetry::new().metrics(MetricsEndpoint::new(9464)).otlp_trace_endpoint(URL).logs(LogFormat::Json))` |

The table below uses the Python field names.

| Field | Values | Effect |
|-------|--------|--------|
| `metrics` | `None` (default), or a `MetricsEndpoint` with a `port` (1 to 65535) and a `host` (default `localhost`) | The worker serves its metrics and its health probes on this host and port. `None`: no endpoint. See [Deployment](/perennial/observability/deployment/#where-a-worker-binds). |
| `otlp_trace_endpoint` | `None` (default), or an absolute `http` or `https` URL of 1 to 2,048 bytes | The worker starts a handler child that exports spans over OTLP/HTTP to this URL. See [Tracing Setup](/perennial/observability/tracing-setup/). |
| `logs` | `LogFormat.TEXT` (default) or `LogFormat.JSON` | `TEXT` hands each core record to Python `logging`; in TypeScript and Rust it writes one line of text for each. `JSON` writes one JSON object for each core record. See [Logs](/perennial/observability/logs/). |

`Telemetry` has no other field. The setting belongs to the app of the worker. A process that only sends needs none of it.

## The Program

The pages of this section use this Python program. `tasks.py` holds two tasks. `explode` fails with an unhandled exception.

`tasks.py`:

```python title="tasks.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, TaskResult


@dataclass(frozen=True)
class Invoice:
    number: int


@perennial.task("charge", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def charge(attempt: AsyncAttempt, input: Invoice) -> TaskResult[int]:
    return Ok(input.number)


@perennial.task("explode", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def explode(attempt: AsyncAttempt, input: Invoice) -> TaskResult[int]:
    raise RuntimeError(f"invoice {input.number} cannot be charged")


DEFINITIONS = Definitions(tasks=(charge, explode))
```

`app.py` sets the metrics endpoint to port 9464 on `localhost`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, MetricsEndpoint, Ok, SharedAsyncProcesses, Telemetry, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "obs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
)

TELEMETRY = Telemetry(metrics=MetricsEndpoint(port=9464))


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
        telemetry=TELEMETRY,
    ):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

`producer.py` sends two `charge` tasks and one `explode` task, and waits for each:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from perennial import AsyncPerennial, Completed, Database, Err, NotCompleted, NotRead, NotSent, Ok, Sent, StillOpen

from tasks import DEFINITIONS, Invoice, charge, explode


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        for number in (1, 2):
            match await app.send(charge, Invoice(number=number)):
                case Sent(run):
                    pass
                case other:
                    raise SystemExit(f"send did not commit: {other}")
            match await app.wait(run, max_wait=timedelta(seconds=30)):
                case Completed(value):
                    print(f"charge {number}: completed with {value}")
                case other:
                    raise SystemExit(f"charge did not complete: {other}")

        match await app.send(explode, Invoice(number=3)):
            case Sent(run):
                pass
            case NotSent(reason):
                raise SystemExit(f"send refused ({reason.code}): {reason.detail}")
            case other:
                raise SystemExit(f"send did not commit: {other}")
        match await app.wait(run, max_wait=timedelta(seconds=30)):
            case NotCompleted(reason):
                print(f"explode: not completed ({reason.code})")
            case Completed() | StillOpen() | NotRead():
                raise SystemExit("explode must not complete")


asyncio.run(main())
```

Check the app, start the worker, and run the producer with the same `DATABASE_URL`:

```bash
perennial check app:app
perennial worker app:app
python producer.py
curl -s http://localhost:9464/metrics
```

```text
check passed: 2 definitions, 0 builders
[DEFAULT] queue (task charge): default (priority 50)
[DEFAULT] retry (task charge): none (at most one attempt)
[DEFAULT] retention (task charge): 7 days
[DEFAULT] cancel_grace (task charge): 5 s
[DEFAULT] output_limit (task charge): 1 GiB
[DEFAULT] queue (task explode): default (priority 50)
[DEFAULT] retry (task explode): none (at most one attempt)
[DEFAULT] retention (task explode): 7 days
[DEFAULT] cancel_grace (task explode): 5 s
[DEFAULT] output_limit (task explode): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
charge 1: completed with 1
charge 2: completed with 2
explode: not completed (UNHANDLED_EXCEPTION)
```

The scrape then holds, among other series:

```text
perennial_runs_ended_total{family="task",end="COMPLETED"} 2
perennial_runs_ended_total{family="task",end="FAILED"} 1
perennial_task_attempts_total{task="charge",execution="SHARED_ASYNC",outcome="COMPLETED",error_code=""} 2
perennial_task_attempts_total{task="explode",execution="SHARED_ASYNC",outcome="FAILED",error_code="UNHANDLED_EXCEPTION"} 1
perennial_worker_seats{execution="SHARED_ASYNC"} 8
perennial_worker_seats_in_use{execution="SHARED_ASYNC"} 0
```

## What It Costs When It Is Off

- With `metrics=None` the worker serves no endpoint.
- With `otlp_trace_endpoint=None` and no `on_notice` handler, the worker starts no handler child and builds no event.

## The Rules

1. A failure of telemetry never changes a task outcome and never stops the worker. A metrics port that does not bind leaves the worker running with its endpoint down, and the worker binds it again with a backoff. See [Metrics](/perennial/observability/metrics/#when-the-address-does-not-bind).
2. The worker never waits for telemetry. An event that does not fit the queue of the handler child is dropped and counted.
3. Your handler code does not run in the worker process. An `on_notice` handler runs in the handler child.

## How the Parts Fit

```text
worker process (the core worker)
  claim, placement, end, outcome write, recovery        lifecycle points
    | with a metrics endpoint: atomic counters and histograms
    v
  metric registry <--- read at a scrape --- endpoint thread
                                            GET /metrics  GET /livez  GET /readyz
  feed events that this worker committed ---------> handler child
    (with on_notice handlers, or with otlp_trace_endpoint)
                                                      one queue and one thread per handler

web UI (mounted in your site)
  GET <mount>/metrics: PostgreSQL -> queue, worker, workflow and schedule gauges

Prometheus, or the OpenTelemetry Collector -> OTLP
  scrapes each worker endpoint and the web UI route
```

- The worker records a metric where the fact happens: at its claim, at the placement of a task on a child, at the end of an attempt, at the outcome write, and at each recovery pass.
- The endpoint of a worker serves the metrics of that worker. The web UI route serves the facts of the database, so one scrape of it serves the whole fleet.
