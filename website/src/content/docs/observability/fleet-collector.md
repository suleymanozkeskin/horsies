---
title: Fleet Collector
section: shared
summary: The fleet metrics of one database, served by GET /metrics of the web UI - the read cadence, the bounded queue depth, the oldest waiting age, the failed queries, and the label values.
related: [metrics, metric-reference, dashboards-and-alerts, opentelemetry-collector, ../monitoring/web-ui-mount, ../monitoring/worker-health]
tags: [observability, metrics, prometheus, fleet, queue depth]
---

# Fleet Collector

The fleet collector reads the state of the whole fleet from PostgreSQL and serves it as Prometheus gauges. The gauges are the live tasks of each queue, the age of the oldest waiting task, the live workers and their seats, the classes that no worker serves, the workflows, and the schedules. These are facts of the database, not of one worker.

The collector is not a process of its own. It is the route `GET /metrics` of the monitoring web UI. See [Web UI Mount](/perennial/monitoring/web-ui-mount/).

## Why and When

Alert on a backlog and on a queue that no worker serves. Chart the size of the fleet. Scrape one web UI route for the database: N workers that each served the queue depth would give N copies of one number.

## Scrape the Route

Mount the web UI in a site, as in [Web UI Mount](/perennial/monitoring/web-ui-mount/). The route is `<mount>/metrics`. A site that mounts the UI at `/ops` serves the fleet metrics at `/ops/metrics`.

The route is a read route, so the `access` of the mount decides about it too: a rule must give the scraper `VIEW`, and an open mount must list the host name that the scraper uses. A UI with commands off serves it:

| Client | Form |
|--------|------|
| Python | `app.ops.web_ui(access=..., allow_commands=False)` |
| TypeScript | `app.ops.webUi({ access, allowCommands: false })` |
| Rust | `app.ops().web_ui(access, false)` |

The program below is Python. `fleet_metrics.py` reads the route of an app with no worker, through an in-process ASGI transport. It uses `tasks.py` of the [Overview](/perennial/observability/overview/):

<!-- check: skip partial -- uses tasks.py of the Overview -->
```python title="fleet_metrics.py"
import asyncio
import os
from typing import cast

import httpx
from perennial import AsyncPerennial, Database, Err, Ok, WebAccess
from starlette.types import ASGIApp

from tasks import DEFINITIONS

SHOWN = (
    "perennial_fleet_workers",
    "perennial_fleet_seats",
    "perennial_fleet_query_failed",
    "perennial_queue_tasks",
    "perennial_fleet_unserved_classes",
)


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        access = WebAccess.open_to_every_caller(hosts=["ops.example"])
        web_ui = cast(ASGIApp, app.ops.web_ui(access=access, allow_commands=False))
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=web_ui), base_url="http://ops.example") as client:
            response = await client.get("/metrics")
            print(response.status_code, response.headers["content-type"])
            for line in response.text.splitlines():
                if line.startswith(SHOWN):
                    print(line)


asyncio.run(main())
```

With the worker of the Overview running:

```text
200 text/plain; version=0.0.4; charset=utf-8
perennial_fleet_query_failed{query="class_coverage"} 0
perennial_fleet_query_failed{query="oldest_waiting"} 0
perennial_fleet_query_failed{query="open_waits"} 0
perennial_fleet_query_failed{query="queue_tasks"} 0
perennial_fleet_query_failed{query="schedules"} 0
perennial_fleet_query_failed{query="wake_up_backlog"} 0
perennial_fleet_query_failed{query="workers"} 0
perennial_fleet_query_failed{query="workflows"} 0
perennial_fleet_seats{execution="ISOLATED"} 0
perennial_fleet_seats{execution="SHARED_ASYNC"} 8
perennial_fleet_seats{execution="SHARED_THREAD"} 0
perennial_fleet_seats_in_use{execution="ISOLATED"} 0
perennial_fleet_seats_in_use{execution="SHARED_ASYNC"} 0
perennial_fleet_seats_in_use{execution="SHARED_THREAD"} 0
perennial_fleet_workers{state="serving"} 1
perennial_fleet_workers_telemetry_down 0
perennial_queue_tasks{queue="default",execution="ISOLATED",status="WAITING"} 0
perennial_queue_tasks{queue="default",execution="SHARED_ASYNC",status="WAITING"} 0
```

- The route answers the content type `text/plain; version=0.0.4; charset=utf-8`. There is no OpenMetrics negotiation.
- The route has no other check than the `access` of the mount. See [Web UI Mount](/perennial/monitoring/web-ui-mount/#who-reaches-the-web-ui).
- The worker metrics are not on this route. Each worker serves its own. See [Metrics](/perennial/observability/metrics/).

## When the Collector Reads

The route reads the database at most once per 15 seconds.

| Request | Behaviour |
|---------|-----------|
| The first request, or a request 15 seconds or more after the last read | Runs one read and waits for it. The answer is that read. |
| Any other request | Answers the last read. It reads nothing. |
| Requests while a read runs | Wait for that read. Reads never overlap. |

The fleet queries run only for a scrape of `<mount>/metrics` or a read of `<mount>/api/fleet`, which the page of the web UI uses. From its first request that reaches the database, the web process also counts the due work once each 15 seconds, for the line of the Workers page. Each read runs its queries one after another. A scrape at a shorter interval than 15 seconds sees the same values.

## The Gauges

The metrics, their labels and their values are on the [Metric Reference](/perennial/observability/metric-reference/#fleet-metrics). The rules of each gauge:

| Metric | Rule |
|--------|------|
| `perennial.queue.tasks{queue, execution, status}` | The live task runs. `status` is `WAITING`, `WAITS_FOR_WORKFLOW_RUN`, `CLAIMED`, `RUNNING` or `CANCELLING` |
| `perennial.queue.waiting.more_than{queue, execution}` | A queue and class with more than 100,000 `WAITING` rows. Such a queue and class has no `WAITING` series in `perennial.queue.tasks` |
| `perennial.queue.oldest_waiting.age{queue, execution}` | The age of the oldest due `WAITING` task, in seconds |
| `perennial.workflow.wake_ups.waiting{queue, execution}` | The due workflow wake-ups that wait to be claimed. The count stops at 100,000. A run that sleeps is not counted |
| `perennial.workflow.wake_ups.oldest_waiting.age{queue, execution}` | The age of the oldest due wake-up that waits |
| `perennial.fleet.workers{state}` | The live workers, by state: `serving`, `degraded`, `draining`. A STOPPED worker is not live. A worker that has no snapshot yet counts as `serving`. `degraded` is a live worker with a slot down. Each state has a series: a state with no worker has the value 0 |
| `perennial.fleet.workers.telemetry_down` | The live workers whose metrics endpoint is down |
| `perennial.fleet.seats{execution}` | The seats of the live workers |
| `perennial.fleet.seats.in_use{execution}` | The seats that hold a task or a workflow wake-up |
| `perennial.fleet.unserved_classes{queue, execution}` | 1 for each queue and class with a due `WAITING` task or a due wake-up that no live worker can claim, 0 when one can. A worker with every seat down, or with a drain request, claims nothing. A delayed send and a run that sleeps count only from their time on |
| `perennial.workflows{status}` | The workflow runs that have not ended: `ACTIVE`, `PAUSED`, `QUARANTINED`, `QUARANTINED_WHILE_PAUSED`, `ENDING`, `QUARANTINED_WHILE_ENDING` |
| `perennial.workflow.open_waits{kind}` | The open waits of the workflow runs, by the kind of the step that waits: `SLEEP`, `SIGNAL_WAIT` (a graph node that waits for a signal), `WAIT_FOR_FIRST`, `WAIT_FOR_ALL`, `STOP_STEPS`. A durable function has at most one open wait, a graph one for each node that waits. Each kind has a series: a kind with no open wait has the value 0 |
| `perennial.schedule.last_run.age{schedule}` | The time since the last run of a schedule, in seconds |
| `perennial.fleet.query.duration`, `perennial.fleet.query.errors`, `perennial.fleet.query.failed` | The time, the failures and the last result of each query. See below |

### The Queue Depth Is Bounded

A count of `WAITING` rows of one queue and class stops at 100,000. Past that, `perennial.queue.waiting.more_than` holds the lower bound, and `perennial.queue.tasks` has no `WAITING` series for that queue and class.

Use the age of the oldest waiting task to measure a backlog. It has no bound.

### A Query That Fails

The route runs seven queries: `queue_tasks`, `oldest_waiting`, `wake_up_backlog`, `workers`, `workflows`, `open_waits` and `schedules`. It derives an eighth result, `class_coverage`, from three of them: `oldest_waiting`, `wake_up_backlog` and `workers`. `class_coverage` fails when one of the three fails. A query that fails or passes its time limit fails alone. Each read first reads the names of the queues and of the schedules: when that read fails, all eight results fail with its cause. The gauges of that query have no series: never the value of an earlier read, and never 0. The other queries still answer, and the route answers 200. When the schema gate or the pools of the web process refuse, the route answers 503 with no series: then `perennial_fleet_query_failed` has no series too, and `PerennialFleetQueryFailed` stays quiet.

| Metric | Value |
|--------|-------|
| `perennial.fleet.query.failed{query}` | 1 while the last read of the query failed, 0 when it answered |
| `perennial.fleet.query.errors{query}` | Counts each failed read |
| `perennial.fleet.query.duration{query}` | The time of each read |

Each failed read is one WARNING record in the process of the web UI. Alert on `perennial_fleet_query_failed == 1`: an alert on a gauge with no series stays quiet. So alert on `absent(perennial_fleet_query_failed)` too, as the shipped alert `PerennialFleetSeriesAbsent` does.

## Label Values

- `queue` takes the queues that are registered in the database (the table `perennial_queues`). Any other queue name is `(unknown)`.
- `schedule` takes the names of the schedules that code declares. The schedules that data owns count together as `(data_schedule)`, with the age of the newest run among them.
- One `(unknown)` series stands for every other name. Counts add up, ages take the largest.

## Two Web Processes

Two web processes on one database give two copies of each fleet series, with different `instance` labels. Scrape one, or aggregate the fleet series with `max`. The dashboard and the alert rules of the repository take `max`. See [Dashboards and Alerts](/perennial/observability/dashboards-and-alerts/).

## Things to Avoid

**Don't alert on the queue depth.** It stops at 100,000 per queue and class. Alert on `perennial_queue_oldest_waiting_age_seconds`.

**Don't add up the fleet series of two web processes.** Each one counts the whole fleet. Take `max`.
