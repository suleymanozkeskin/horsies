---
title: Running a Worker
section: python
summary: Describe the child processes of a worker, match them to the execution mode of each task, run the worker from the command line, and stop it.
related: [getting-started, first-graph, first-durable-function, ../workers/execution-modes, ../workers/worker-architecture, ../cli]
tags: [quickstart, worker, execution mode, cli]
---

# Running a Worker

A worker is a process that claims runs from the database and executes them in child processes. A `Worker` value describes the child processes. `perennial worker` runs it.

Use a new folder with the setup of [Getting Started](/perennial/quick-start/getting-started/), and stop the worker of the last page with Ctrl+C: this page writes its own `tasks.py` and `app.py`.

## Execution Modes and Child Processes

A task declares where it runs with `execution=` and the kind of its body.

| Declaration | The run gets | Child process group of the worker |
|-------------|--------------|-----------------------------------|
| `Execution.SHARED`, `async def` body | an async seat in a shared child process | `shared_async=SharedAsyncProcesses(...)` |
| `Execution.SHARED`, `def` body | a thread seat in a shared child process | `shared_thread=SharedThreadProcesses(...)` |
| `Execution.ISOLATED`, `async def` or `def` body | a child process that serves one run at a time | `isolated=IsolatedProcesses(...)` |

A worker has one or more of the three groups. A worker with no group is refused with `WORKER_HAS_NO_CHILD_PROCESSES`. A worker with no group for the mode of a task is refused with `WORKER_HAS_NO_SEAT_FOR_TASK_MODE`, unless the worker has an isolated group. An isolated child serves a task of any mode. After a crash of a shared child process, the next attempt of a run needs [an isolated child process](/perennial/workers/execution-modes/#where-the-next-attempt-runs). A worker with no isolated group starts one for it, in the place of one shared seat. With the default `Cluster(suspected_tasks=SuspectedTasks.TEST_ALONE)`, the next attempts of each task that had a run in the crashed child also run alone, and a task that is found as the cause runs alone until 100 attempts end without a crash. Give the worker an isolated group when such work must not wait: see [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes).

A worker that serves a workflow sets `workflows=WorkflowPolicy(wake_up_crash_limit=...)`. A definition set with workflows and a worker without the policy is refused with `WORKFLOW_POLICY_MISSING`.

| Parameter | Group | Meaning |
|-----------|-------|---------|
| `count` | all | The number of child processes. |
| `seats_per_process` | shared | The number of runs that one child process serves at the same time. |
| `max_drain_time` | shared | The bound for a child process with a stuck run (a body that did not stop after its timeout). The child takes no new run, and the worker kills it this time later at the latest. At a stop of the worker, `shutdown_wait_limit` counts, not this time. |
| `database_step_connections` | shared | A number that `perennial check --live` adds to the connections of each child process. Not set, when a workflow of the mode runs a database step: a shared async child has one for each 10 seats, at least 2 and at most 40, and never more than `pool_size`; a shared thread child has as many as its pool for wake-ups. 0 disables database steps. While its transaction is open, a step does not wait for a turn of the event loop, so the steps of one child can begin together: as many as it has of these connections. |
| `recycle_after_count` | all | Recycle a child process after it served this number of runs. The default is no recycling. |
| `recycle_above_memory_bytes` | all | Recycle a child process above this memory size in bytes. The default is no limit. |

## A Worker with All Three Groups

`tasks.py`:

```python title="tasks.py"
import time
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Attempt, Definitions, Execution, Ok, TaskResult


@perennial.task("fetch_title", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def fetch_title(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    return Ok(f"title of {input}")


@perennial.task("resize_image", execution=Execution.SHARED, timeout=timedelta(seconds=15))
def resize_image(attempt: Attempt, input: str) -> TaskResult[str]:
    time.sleep(0.1)
    return Ok(f"resized {input}")


@perennial.task(
    "render_report",
    execution=Execution.ISOLATED,
    timeout=timedelta(minutes=1),
    cancel_grace=timedelta(seconds=2),
)
async def render_report(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    return Ok(f"report {input}")


DEFINITIONS = Definitions(tasks=(fetch_title, resize_image, render_report))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Database,
    Err,
    InvalidConfig,
    IsolatedProcesses,
    Ok,
    SharedAsyncProcesses,
    SharedThreadProcesses,
    Worker,
)

from tasks import DEFINITIONS

WORKER = Worker(
    "all-modes-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=16, max_drain_time=timedelta(seconds=30)),
    shared_thread=SharedThreadProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=30)),
    isolated=IsolatedProcesses(count=2),
)


def build_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    return AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
    )
```

This worker starts one shared child with 16 async seats, one shared child with 4 thread seats, and 2 isolated children. `fetch_title` runs on an async seat. `resize_image` runs on a thread seat. `render_report` runs alone in an isolated child.

`AsyncPerennial.create` refuses a worker that does not fit its definitions. The refusal lists each problem with its code and its detail. A worker with only the async group cannot serve `resize_image`:

```text
WORKER_HAS_NO_SEAT_FOR_TASK_MODE: the profile runs no child for the mode SHARED_THREAD, and no isolated child serves it; 1 definition(s) need it: task resize_image
```

## Timing Settings

These parameters of `Worker` have defaults. Change them only for a reason that you can state.

| Parameter | Default | Bounds | Meaning |
|-----------|---------|--------|---------|
| `claim_lease` | 60 s | 1 s to 1 h | How long a claim of a run holds when its worker does not renew it. A reaper, a loop that each worker runs, then gives the run back to the queue. |
| `beat_interval` | 30 s | 1 s to 2 min | The heartbeat cadence. |
| `self_stop_after` | 120 s | 2 s to 1 h | The time after the send of the last confirmed beat at which the worker stops itself and kills its children, before other workers can declare it dead. |
| `liveness_margin` | 30 s | 1 s to 10 min | The last part of the death span (`self_stop_after + beat_interval + 5 s + liveness_margin`), after the self-stop and the kill of the children. |
| `shutdown_wait_limit` | 300 s | 1 s to 1 h | The drain timeout of the worker. |

See [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/) for what these times do to a crashed worker.

## Run It from the Command Line

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
uv run perennial check app:build_app
uv run perennial worker app:build_app
```

`app:build_app` names the module and the function that returns the result of `AsyncPerennial.create`. The command calls it with no argument, and each child process calls it too. The locator can also name a created app, such as `app:app`. A name without a colon (`app`) means the variable `app` of that module. See [CLI Reference](/perennial/cli/).

| Command | Does |
|---------|------|
| `perennial check <app>` | Validates the definitions. No database connection. |
| `perennial check <app> --live` | Also reads the database and its server settings. |
| `perennial worker <app>` | Runs the worker until a stop. |
| `perennial installation reset <app> --current <uuid>` | Resets the installation id after a restore of a database copy. |

`perennial check` exits with 0 when it lists nothing, with 7 for findings only, and with 8 for at least one problem. `perennial worker` exits with 0 after a stop. Every other code names a cause: see [Exit Codes](/perennial/cli/#exit-codes).

## Run It from Your Own Program

`app.serve()` runs the same worker from a program that you start yourself. Each child process runs the command line of the program again (`sys.orig_argv`). A program that cannot run again is refused with `WORKER_ENTRY_NOT_RERUNNABLE` before any child starts. Examples are an interactive interpreter, `-c`, a script from standard input and a missing script path. Serve one app in one program: a child takes no run when it reaches the `serve` of another app. See [The Files of a Running Worker](/perennial/workers/worker-architecture/#the-files-of-a-running-worker).

A cancel of `await app.serve()` is a stop request: the worker drains, and the cancel goes on after the worker stopped. When the program closes the app while the worker drains, the calls of the running attempts go on, because the worker has connections of its own.

The worker child processes import the same locator. Keep the import of `app.py` free of work that must not run in each child.

## Stop the Worker

Send `SIGTERM` or `SIGINT` to the process. Give the supervisor a stop time of at least the stop time that the worker logs at its start (562 s with the default times). On a platform with a shorter stop time, set `shutdown_wait_limit` so that the drain and the steps after it fit inside the stop time: see [Restart Settings](/perennial/workers/worker-architecture/#restart-settings). The worker drains and exits with the code 0:

```text
worker stopped (STOP_SIGNAL) at 2026-12-18T13:08:47.871180+00:00
```

A program can also cancel `await app.serve()`, for example with `asyncio.timeout` or when another task of its task group fails. The worker then drains as after `SIGTERM`. The cancel is raised only after the worker stopped, so no running attempt is cut by the end of the program. The wait for the running work ends after `shutdown_wait_limit`. A second cancel does not end the drain.

While `app.serve()` runs on the main thread, it takes `SIGINT` and `SIGTERM`. When it ends, the handlers that your program had before are back. A handler that you registered with `loop.add_signal_handler` also runs during the call, so a web server in the same program can stop with the worker.

## Next Steps

- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
- [Web UI Mount](/perennial/monitoring/web-ui-mount/): see your runs in a browser.
- [Choosing an Execution Mode](/perennial/workers/execution-modes/)
- [Worker Architecture](/perennial/workers/worker-architecture/)
- [CLI Reference](/perennial/cli/)
