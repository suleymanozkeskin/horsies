---
title: Running a Worker
section: python
summary: Describe the child processes of a worker, match them to the execution mode of each task, run the worker from the command line, and stop it.
related: [getting-started, first-graph, first-durable-function, ../workers/execution-modes, ../workers/worker-architecture, ../cli]
tags: [quickstart, worker, execution mode, cli]
---

# Running a Worker

A worker is a process that claims runs from the database and executes them in child processes. A `Worker` value describes the child processes. `horsies worker` runs it.

## Execution Modes and Child Processes

A task declares where it runs with `execution=` and the kind of its body.

| Declaration | The run gets | Child process group of the worker |
|-------------|--------------|-----------------------------------|
| `Execution.SHARED`, `async def` body | an async seat in a shared child process | `shared_async=SharedAsyncProcesses(...)` |
| `Execution.SHARED`, `def` body | a thread seat in a shared child process | `shared_thread=SharedThreadProcesses(...)` |
| `Execution.ISOLATED`, `async def` or `def` body | a child process that serves one run at a time | `isolated=IsolatedProcesses(...)` |

A worker has one or more of the three groups. A worker with no group is refused with `WORKER_HAS_NO_CHILD_PROCESSES`. A worker with no group for the mode of a task is refused with `WORKER_HAS_NO_SEAT_FOR_TASK_MODE`, unless the worker has an isolated group. An isolated child serves a task of any mode. Give at least one worker an isolated group: after a crash of a shared child process, the next attempt of a run [waits for one](/horsies/workers/execution-modes/#where-the-next-attempt-runs).

A worker that serves a workflow sets `workflows=WorkflowPolicy(wake_up_crash_limit=...)`. A definition set with workflows and a worker without the policy is refused with `WORKFLOW_POLICY_MISSING`.

| Parameter | Group | Meaning |
|-----------|-------|---------|
| `count` | all | The number of child processes. |
| `seats_per_process` | shared | The number of runs that one child process serves at the same time. |
| `max_drain_time` | shared | The bound for a child process with a stuck run (a body that did not stop after its timeout). The child takes no new run, and the worker kills it this time later at the latest. At a stop of the worker, `shutdown_wait_limit` counts, not this time. |
| `database_step_connections` | shared | A number that `horsies check --live` adds to the connections of each child process. Not set: as many as its pool for wake-ups has, when a workflow of the mode runs a database step. 0 disables database steps. A database step runs with every value. |
| `recycle_after_count` | all | Recycle a child process after it served this number of runs. The default is no recycling. |
| `recycle_above_memory_bytes` | all | Recycle a child process above this memory size in bytes. The default is no limit. |

## A Worker with All Three Groups

`tasks.py`:

```python title="tasks.py"
import time
from datetime import timedelta

import horsies
from horsies import AsyncAttempt, Attempt, Definitions, Execution, Ok, TaskResult


@horsies.task("fetch_title", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def fetch_title(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    return Ok(f"title of {input}")


@horsies.task("resize_image", execution=Execution.SHARED, timeout=timedelta(seconds=15))
def resize_image(attempt: Attempt, input: str) -> TaskResult[str]:
    time.sleep(0.1)
    return Ok(f"resized {input}")


@horsies.task(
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

from horsies import (
    AsyncHorsies,
    Database,
    Err,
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


def build_app() -> AsyncHorsies:
    match AsyncHorsies.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
    ):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid horsies config: {error.problems}")


app = build_app()
```

This worker starts one shared child with 16 async seats, one shared child with 4 thread seats, and 2 isolated children. `fetch_title` runs on an async seat. `resize_image` runs on a thread seat. `render_report` runs alone in an isolated child.

`AsyncHorsies.create` refuses a worker that does not fit its definitions. The refusal lists each problem with its code and its detail. A worker with only the async group cannot serve `resize_image`:

```text
WORKER_HAS_NO_SEAT_FOR_TASK_MODE: the profile runs no child for the mode SHARED_THREAD, and no isolated child serves it; 1 definition(s) need it: task resize_image
```

## Timing Settings

These parameters of `Worker` have defaults. Change them only for a reason that you can state.

| Parameter | Default | Bounds | Meaning |
|-----------|---------|--------|---------|
| `claim_lease` | 60 s | 1 s to 1 h | The claim expiry. |
| `beat_interval` | 30 s | 1 s to 2 min | The heartbeat cadence. |
| `self_stop_after` | 120 s | 2 s to 1 h | The time after which the worker stops itself, before its leases expire. |
| `liveness_margin` | 30 s | 1 s to 10 min | The grace of the reaper beyond `self_stop_after`. |
| `shutdown_wait_limit` | 300 s | 1 s to 1 h | The drain timeout of the worker. |

See [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/) for what these times do to a crashed worker.

## Run It from the Command Line

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/horsies
horsies check app:app
horsies worker app:app
```

`app:app` names the module and the variable of the app. A name without a colon (`app`) means the variable `app` of that module.

| Command | Does |
|---------|------|
| `horsies check <app>` | Validates the definitions. No database connection. |
| `horsies check <app> --live` | Also reads the database and its server settings. |
| `horsies worker <app>` | Runs the worker until a stop. |
| `horsies installation reset <app> --current <uuid>` | Resets the installation id after a restore of a database copy. |

The exit code of `horsies worker`:

| Exit code | Meaning |
|-----------|---------|
| 0 | `STOPPED`. The worker stopped by a stop signal or a drain request. |
| 1 | `CONFIG_INVALID`. The configuration or the call is invalid, or the object of the locator is not an app. |
| 2 | `WORKER_CONFIG_MISSING`. The app has no `Worker`. |
| 3 | `DEPLOYMENT_PROBLEM`. A deployment, schema, registration or child-pool problem, also a stored schema that serves only newer builds, at start or while the worker runs. Change the deployment. |
| 4 | `DATABASE_UNREACHABLE`. A transient cause stopped the worker. The same command may succeed later. |
| 5 | `SELF_STOPPED_BY_LIVENESS`. The liveness watchdog stopped the worker. |
| 6 | `MODULE_IMPORT_FAILED`. Importing the app raised. |
| 64 | `USAGE_INVALID`. The command line is wrong. |
| 70 | `WORKER_DEFECT`. A defect ended the worker. The same command may succeed later. |

The exit code of `horsies check`:

| Exit code | Meaning |
|-----------|---------|
| 0 | No problem and no finding. |
| 1 | Findings and no problem. |
| 2 | At least one problem, or the database refused the check. |
| 3 | A transient error. The same command may succeed later. |
| 5 | Importing the app raised. |
| 64 | The command line is wrong. |
| 70 | An exception stopped the check. |

See [CLI Reference](/horsies/cli/) for the output of each exit code.

## Run It from Your Own Program

`app.serve()` runs the same worker from a program that you start yourself. Each child process runs the command line of the program again (`sys.orig_argv`). A program that cannot run again is refused with `WORKER_ENTRY_NOT_RERUNNABLE` before any child starts. Examples are an interactive interpreter, `-c`, a script from standard input and a missing script path. Serve one app in one program: a child takes no run when it reaches the `serve` of another app. See [The Files of a Running Worker](/horsies/workers/worker-architecture/#the-files-of-a-running-worker).

A cancel of `await app.serve()` is a stop request: the worker drains, and the cancel goes on after the worker stopped. When the program closes the app while the worker drains, the calls of the running attempts go on, because the worker has connections of its own.

The worker child processes import the same locator. Keep the import of `app.py` free of work that must not run in each child.

## Stop the Worker

Send `SIGTERM` or `SIGINT` to the process. A supervisor must give the worker more time to stop than `shutdown_wait_limit`: see [Run the Worker under a Supervisor](/horsies/workers/worker-architecture/#run-the-worker-under-a-supervisor). The worker drains and exits with the code 0:

```text
worker stopped (STOP_SIGNAL) at 2026-12-18T13:08:47.871180+00:00
```

A program can also cancel `await app.serve()`, for example with `asyncio.timeout` or when another task of its task group fails. The worker then drains as after `SIGTERM`. The cancel is raised only after the worker stopped, so no running attempt is cut by the end of the program. The wait for the running work ends after `shutdown_wait_limit`. A second cancel does not end the drain.

## Next Steps

- [Choosing an Execution Mode](/horsies/workers/execution-modes/)
- [Worker Architecture](/horsies/workers/worker-architecture/)
- [CLI Reference](/horsies/cli/)
