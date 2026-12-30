---
title: Health Reads
section: python
summary: Read the state of a run, a page of runs, the health report of the cluster and the database time, with the outcome of each read.
related: [broker-methods, worker-health, web-ui-overview, ../observability/overview]
tags: [monitoring, health, ops, list_runs, state]
---

# Health Reads

A read returns an outcome. It does not raise for an expected failure. A read writes nothing.

| Call | Reads |
|------|-------|
| `app.state(run)` | The state of one run. |
| `app.ops.list_runs(filter, page_size=..., after=None)` | A page of runs. |
| `app.ops.health()` | The workers and the nine health checks of the cluster. |
| `app.ops.database_time()` | The clock of the database. |
| `app.ops.registered_workflow(name, version=None)` | The versions of a workflow that workers registered, each with its queue, its execution mode and the time of its registration. |
| `app.queues.state(name)`, `app.limits.state(name)` | See [Queues, Limits and the Feed](/perennial/monitoring/broker-methods/). |
| `app.schedules.state(name)`, `app.schedules.fires(name, ...)` | See [Schedule Config](/perennial/scheduling/schedule-config/). |

Each read returns `Found(value)` or `NotRead(reason)`. `reason` has a closed `code`: `InvalidCall` for a wrong argument, `DeployError` for a cause that an operator fixes (a missing schema, a refused login), and `TransientError` for a cause that can clear. `app.state` can also give `RunNotFound`, `RunDroppedByRetention`, `RunDroppedOutsideRetention`, `RunNotFoundMayStillCommit` and `RunOfAnotherDefinition`. A transient cause is safe to repeat, because a read changes nothing.

## The Program

`tasks.py`:

```python title="tasks.py"
import asyncio
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Cap, Definitions, Execution, Ok, Queue, RunLimit, TaskResult, WhenFull

REPORTS = Queue("reports", priority=40, cap=Cap.at_most(2))
EXPORT_LIMIT = RunLimit("exports", initial_max_open=1, when_full=WhenFull.WAIT)


@dataclass(frozen=True)
class Job:
    name: str
    seconds: float


@perennial.task("build_report", execution=Execution.SHARED, timeout=timedelta(seconds=30), queue=REPORTS)
async def build_report(attempt: AsyncAttempt, input: Job) -> TaskResult[str]:
    await asyncio.sleep(input.seconds)
    return Ok(f"report {input.name}")


@perennial.task("export_rows", execution=Execution.SHARED, timeout=timedelta(seconds=30), run_limit=EXPORT_LIMIT)
async def export_rows(attempt: AsyncAttempt, input: Job) -> TaskResult[str]:
    await asyncio.sleep(input.seconds)
    return Ok(f"export {input.name}")


DEFINITIONS = Definitions(tasks=(build_report, export_rows))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "monitored-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
    ):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

The queue `reports` allows at most 2 attempts at once. The run limit `exports` allows 1 open run of `export_rows`, and a run beyond it waits.

## Read the Cluster

`monitor.py`:

```python title="monitor.py"
import asyncio
import os
from datetime import timedelta
from typing import Never

from perennial import (
    AsyncPerennial,
    Database,
    Err,
    FeedEmpty,
    FeedStart,
    FeedWindow,
    Found,
    HealthCheckStatus,
    Ok,
    ReaderRegistered,
    RunFilter,
    Sent,
    TaskRunRef,
)

from app import DEFINITIONS
from tasks import Job, build_report, export_rows


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.feed.register("monitor-docs", start=FeedStart.NOW, max_lag=timedelta(hours=1)):
            case ReaderRegistered(position):
                reader_position = position
            case other:
                raise SystemExit(f"register refused: {other}")

        runs: list[TaskRunRef[Job, str, Never]] = []
        for number in range(4):
            match await app.send(build_report, Job(name=f"r{number}", seconds=3.0)):
                case Sent(run):
                    runs.append(run)
                case other:
                    raise SystemExit(f"send refused: {other}")
        match await app.send(export_rows, Job(name="e0", seconds=0.5)):
            case Sent(run):
                runs.append(run)
            case other:
                raise SystemExit(f"send refused: {other}")

        await asyncio.sleep(1.5)

        match await app.queues.state("reports"):
            case Found(queue):
                print(f"queue reports: {queue.state.value}, waiting {queue.waiting}, claimed {queue.claimed}")
            case other:
                raise SystemExit(f"queue state not read: {other}")

        match await app.limits.state("exports"):
            case Found(limit):
                print(f"limit exports: max_open {limit.max_open}, initial {limit.initial_max_open}, when full {limit.when_full.value}")
            case other:
                raise SystemExit(f"limit state not read: {other}")

        match await app.ops.list_runs(RunFilter.open_task_runs(task=build_report), page_size=50):
            case Found(page):
                print(f"open build_report runs: {len(page.items)}")
            case other:
                raise SystemExit(f"runs not read: {other}")

        match await app.ops.health():
            case Found(report):
                for worker in report.workers:
                    print(f"worker {worker.state.value}")
                for check in report.checks:
                    print(f"check {check.name.value}: {check.status.value}")
                failing = [c for c in report.checks if c.status is HealthCheckStatus.FAILING]
                print("failing checks:", len(failing))
            case other:
                raise SystemExit(f"health not read: {other}")

        await asyncio.sleep(5)
        match await app.feed.acknowledge_and_read("monitor-docs", acknowledge_to=reader_position, max_wait=timedelta(seconds=2)):
            case FeedWindow(events, _):
                kinds = sorted({type(item.event).__name__ for item in events})
                print("feed events:", ", ".join(kinds))
            case FeedEmpty():
                print("feed: no event")
            case other:
                raise SystemExit(f"feed not read: {other}")

        await app.feed.unregister("monitor-docs")


asyncio.run(main())
```

Start the worker with `perennial worker app:app`, then run the script.

```text
queue reports: CLAIMING, waiting 2, claimed 2
limit exports: max_open 1, initial 1, when full WAIT
open build_report runs: 4
worker LIVE
check SCHEMA: PASSING
check FUTURE_ID_RANGES: PASSING
check FEED_READER_LAG: PASSING
check TASK_BODY_MISSING: PASSING
check FEED_SEQUENCER_LAG: PASSING
check PINNED_RANGES: PASSING
check ENDING_RUNS: PASSING
check UNSERVED_ROUTES: PASSING
check APP_DATABASE_RELAYS: PASSING
failing checks: 0
feed events: TaskRunEndedEvent, TaskRunSentEvent
```

The report holds each check once. Read a check by its `name`.

## `app.ops.list_runs`

`page_size` is 1 to 1,000. A page has `items`, `next_page` (a `PageCursor` or `None` on the last page) and `position` (the feed position of the snapshot). Pass `next_page` as `after=` for the next page. Go on until `next_page` is `None`. A cursor of one list is refused by another list with `CURSOR_OF_ANOTHER_LIST`.

A `RunFilter` names the list. Each constructor is a static method.

| Filter | Lists |
|--------|-------|
| `RunFilter.open_task_runs(task=None, states=..., before=None)` | The task runs that did not end, the runs of steps included. `states` is a set of `WAITING`, `WAITS_FOR_WORKFLOW_RUN`, `CLAIMED`, `RUNNING` and `CANCELLING`. |
| `RunFilter.ended_task_runs(task=None, ends=..., before=None)` | The task runs that ended. The runs of steps are left out: `steps_of` lists them. |
| `RunFilter.open_workflow_runs(workflow=None, states=..., before=None)` | The workflow runs that did not end and are not quarantined, child runs included. `states` is a set of `ACTIVE`, `PAUSED` and `ENDING`. |
| `RunFilter.ended_workflow_runs(children=, workflow=None, ends=..., before=None)` | The workflow runs that ended. `children` is needed: `ChildRuns.INCLUDED` or `ChildRuns.LEFT_OUT`. |
| `RunFilter.quarantined_workflow_runs(workflow=None, reasons=..., before=None)` | The quarantined workflow runs, also the ones that were paused or ending, child runs included. |
| `RunFilter.children_of(run)` | The child runs of a workflow run, in step order. |
| `RunFilter.steps_of(run)` | The task runs of the steps of a workflow run, in step order. |
| `RunFilter.reruns_of(run)` | The reruns of a run, newest first. |

`task` and `workflow` take the definition or its name. A workflow definition lists the runs of its version. A name lists the runs of every version.

A set that you leave out is every member of it. An empty set is refused with `InvalidCall`. `ends` is a set of `RunEndKind`; `NOT_COMPLETED_ENDS` holds the three ends of a run that did not complete: `FAILED`, `CANCELLED` and `DEADLINE_PASSED`.

`before` holds only runs whose time is before it: the time of the id of an open run, the end of an ended run, and the start of the quarantine of a quarantined run. The lists of open runs come newest first, the lists of ended runs with the last end first.

No filter lists the open and the ended runs together. To see both, read the open list first and the ended list after it: a run that ends in between is in both lists, and none is missed. To follow every change, read the event feed. See [Queues, Run Limits and the Event Feed](/perennial/monitoring/broker-methods/).

A row holds the id of its run and its `form`. Make the ref from both, and act on it: no read for each run is needed.

```python title="pause_listed.py"
from perennial import (
    AsyncPerennial,
    DurableRunRef,
    EncodedWorkflowRunRef,
    Found,
    GraphRunRef,
    NotRead,
    RunFilter,
    RunForm,
    TaskRunSummary,
    WorkflowRunSummary,
)


def ref_of(row: WorkflowRunSummary) -> EncodedWorkflowRunRef:
    match row.form:
        case RunForm.DURABLE_FUNCTION:
            return DurableRunRef.of_id(row.run_id)
        case RunForm.GRAPH:
            return GraphRunRef.of_id(row.run_id)


async def pause_listed(app: AsyncPerennial, workflow: str) -> None:
    match await app.ops.list_runs(RunFilter.open_workflow_runs(workflow=workflow), page_size=100):
        case Found(page):
            for row in page.items:
                match row:
                    case WorkflowRunSummary():
                        print(row.run_id.to_text(), await app.pause(ref_of(row), reason="maintenance"))
                    case TaskRunSummary():
                        pass
        case NotRead(reason):
            print("list not read:", reason.code)
```

`TaskRunRef.of_id(row.run_id)` makes the ref of a `TaskRunSummary`. A ref from `of_id` leaves the values encoded. When you have the definition, `definition.ref(row.run_id)` gives a typed ref.

## `app.ops.health()`

The report has `workers`, `checks` and `refused_held_calls`. See [Worker & Database Health](/perennial/monitoring/worker-health/) for the fields of a worker. A check has a `name`, a `status` (`PASSING` or `FAILING`) and a `detail`.

| Check | Fails when |
|-------|------------|
| `SCHEMA` | The schema of the database does not admit this build. A newer schema that still admits it passes. |
| `FUTURE_ID_RANGES` | A retention class has fewer id ranges ahead than it needs, or the partitions of a class that is kept forever do not exist yet. A send whose range is not open yet is refused with the transient code `ID_RANGE_NOT_OPEN`. This is the readiness check for sends. |
| `FEED_READER_LAG` | A registered feed reader is behind and its saved position is at least 80 percent of its `max_lag` old. At the end of `max_lag` its read answers `FeedGap`. |
| `FEED_SEQUENCER_LAG` | An event group has waited for the sequencer of the event feed for 10 seconds or longer, as the health reads of this process saw it. The sequencer has stopped, or it moves the groups more slowly than they are written. The first health read of a process passes, because it has seen no group before. |
| `PINNED_RANGES` | 64 id ranges are pinned. Each pinned range adds work to every statement. |
| `TASK_BODY_MISSING` | A live worker released tasks because it holds no body for them. |
| `ENDING_RUNS` | A workflow run has been ending for 10 minutes, or its end window ended more than 60 seconds ago and the run has not moved to ending. |
| `UNSERVED_ROUTES` | Due work waits on a queue and an execution mode that no live worker serves, or whose live workers have no seat in service. |
| `APP_DATABASE_RELAYS` | A relay of an app database on a live worker should listen and has no `LISTEN` now: it was never set up, or its connection was lost. The detail names the database and the time since when. The relay polls: it looks for held calls about every 5 seconds. While the app database does not answer, its held calls wait. |

`FUTURE_ID_RANGES` is the readiness check for sends. A worker writes its first state snapshot only after its first partition coverage pass; until then the worker reads as not yet reported (`WorkerWithoutSnapshot`). A send or start during that first boot is refused with `ID_RANGE_NOT_OPEN` (a `TransientError` with retry `LATER`); the refusal clears when the worker's coverage pass ends, so repeat the call after `FUTURE_ID_RANGES` passes. A fire of a schedule by hand during that window is refused with `ID_RANGE_NOT_OPEN`; repeat the call after the pass ends. The scheduler defers its own fire until then. Before any worker has registered its definitions, `FUTURE_ID_RANGES` passes with `0 classes have their ranges ahead`, a send is refused with `TASK_NOT_REGISTERED`, and a start with `WORKFLOW_VERSION_NOT_REGISTERED`. So a program that waits for its first worker waits for both: the entry of the worker is a `WorkerFacts`, and the check passes.

### Refused Held Calls

`refused_held_calls` counts the calls of `tx.after_commit`, and of an app outbox, that were refused at their apply. The transaction of the caller committed, and the run was not made. `window` is how far back the counts go: 24 hours, or less when that time has more than 10,000 refusals. `by_code` has one entry for each refusal code, with `code` and `calls`, the most frequent first. It is a fact, and no check fails for it: a key conflict or a full run limit is a normal result of a call. A deploy code or an invalid call code needs a repair. The metric [`perennial.held_calls.refused`](/perennial/observability/metric-reference/#perennialheld_callsrefused) counts the same refusals.

## `app.state(run)`

`app.state(run)` takes the run that `send` returned (`Sent(run)`) or a run reference of a task or a workflow. A task run gives `TaskRunFacts` with `state`, `task_name`, `queue`, `origin`, `sent_at`, `due_at`, `start_by`, `idempotency_key`, `operation_key`, `priority`, `limit_place` and `trace_id`. The `state` of an ended run is `RunEnded(end=...)`.

## `app.ops.database_time()`

Returns the clock of the database. The scheduler and the leases use this clock. Compare it with the clock of a host to see a skew.
