---
title: Choosing an Execution Mode
section: python
summary: The three execution modes of a task or workflow (isolated, shared async, shared thread), which child process group runs each, what a crash or a timeout does in each, and how a worker places a mode that it has no group for.
related: [shared-async-tasks, shared-thread-tasks, worker-architecture, concurrency, heartbeats-recovery, ../quick-start/running-a-worker]
tags: [workers, execution, isolated, shared-async, shared-thread, seats, crash]
---

# Choosing an Execution Mode

A task and a workflow declare `execution=` with one word, `Execution.SHARED` or `Execution.ISOLATED`. The kind of the body (`async def` or `def`) completes the choice. The two together give one of three modes. The mode sets which child process group of a worker runs the work.

## The Three Modes

| Declaration | Mode | A seat is | Child process group |
|-------------|------|-----------|---------------------|
| `Execution.SHARED`, `async def` body | shared async | a coroutine on the event loop of a shared child | `SharedAsyncProcesses` |
| `Execution.SHARED`, `def` body | shared thread | a thread in a shared child | `SharedThreadProcesses` |
| `Execution.ISOLATED`, `async def` or `def` body | isolated | one child process for one run | `IsolatedProcesses` |

- A shared child serves `seats_per_process` runs at the same time. The runs share the memory of the process.
- An isolated child serves one run at a time. A new run reuses the child until `recycle_after_count` or `recycle_above_memory_bytes` retires it.
- `horsies check` refuses a declaration that does not fit the body with `EXECUTION_MODE_BODY_KIND_MISMATCH`.
- A `def` body of a shared task takes no `cancel_grace` (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`): a thread cannot be cancelled.

Both workflow forms (graph and durable function) declare `execution=` too. A wake-up of a workflow, which runs the builder or the body, takes a seat of the mode of the workflow in the same way as a task attempt does. Wake-ups and attempts of one mode share the seats of that mode.

## Choose by the Work

| The work | Mode |
|----------|------|
| Waits on the network or a database, with an async client | `Execution.SHARED`, `async def` |
| Waits on the network or a database, with a blocking client | `Execution.SHARED`, `def` |
| CPU work in C code that releases the GIL | `Execution.SHARED`, `def` |
| CPU work in pure Python on a standard build | `Execution.ISOLATED` |
| Work that needs a process of its own: a native library with global state, a memory spike, code that may crash the process | `Execution.ISOLATED` |

## How a Worker Places a Mode That It Has No Group For

A worker gives a run more isolation than it asked for, never less.

- A worker with a group for the mode of a run claims the run into the seats of that group.
- A worker with no shared group, but with an isolated group, claims shared runs into its isolated seats. Each such run is the only run in its child process at that time.
- A run of an isolated task is never claimed into a shared seat.
- `AsyncHorsies.create` refuses a worker that has no group for a mode that a definition needs and no isolated group: `WORKER_HAS_NO_SEAT_FOR_TASK_MODE`.

`SUPPORTED_EXECUTION_KINDS` lists the kinds that the client runs. The Python client runs all three for tasks and for both workflow forms.

## What a Crash or a Timeout Does in Each Mode

The program below runs five runs one after the other against one worker with one shared async child, one shared thread child and one isolated child.

`tasks.py`:

```python title="tasks.py"
import asyncio
import os
import time
from dataclasses import dataclass
from datetime import timedelta

import horsies
from horsies import AsyncAttempt, Attempt, Definitions, Execution, Ok, TaskResult


@dataclass(frozen=True)
class Pause:
    seconds: float


@horsies.task("fetch", execution=Execution.SHARED, timeout=timedelta(seconds=10))
async def fetch(attempt: AsyncAttempt, input: Pause) -> TaskResult[str]:
    await asyncio.sleep(input.seconds)
    return Ok("fetched")


@horsies.task("fetch_then_die", execution=Execution.SHARED, timeout=timedelta(seconds=10))
async def fetch_then_die(attempt: AsyncAttempt, input: Pause) -> TaskResult[str]:
    await asyncio.sleep(input.seconds)
    os._exit(9)


@horsies.task("hash_blocking", execution=Execution.SHARED, timeout=timedelta(seconds=2))
def hash_blocking(attempt: Attempt, input: Pause) -> TaskResult[str]:
    time.sleep(input.seconds)
    return Ok("hashed")


@horsies.task("render", execution=Execution.ISOLATED, timeout=timedelta(seconds=10))
async def render(attempt: AsyncAttempt, input: Pause) -> TaskResult[str]:
    os._exit(9)


DEFINITIONS = Definitions(tasks=(fetch, fetch_then_die, hash_blocking, render))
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
    "modes-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=5)),
    shared_thread=SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=5)),
    isolated=IsolatedProcesses(count=1),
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

`producer.py`:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from horsies import AsyncHorsies, Completed, Database, Err, NotCompleted, Ok, Sent, Task

from tasks import DEFINITIONS, Pause, fetch, fetch_then_die, hash_blocking, render


async def run_one(app: AsyncHorsies, task: Task[Pause, str, object], seconds: float) -> None:
    match await app.send(task, Pause(seconds)):
        case Sent(run):
            pass
        case other:
            raise SystemExit(f"send did not commit: {other}")
    match await app.wait(run, max_wait=timedelta(seconds=60)):
        case Completed(value):
            print(f"{task.name}: completed {value}")
        case NotCompleted(reason):
            print(f"{task.name}: {reason.code.value}")
        case other:
            raise SystemExit(f"wait gave no end: {other}")


async def main() -> None:
    match AsyncHorsies.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid horsies config: {error.problems}")

    async with app:
        await run_one(app, render, 0)
        await run_one(app, fetch_then_die, 0.1)
        await run_one(app, fetch, 0.1)
        await run_one(app, fetch_then_die, 0.1)
        await run_one(app, hash_blocking, 5)


asyncio.run(main())
```

With the worker running (`horsies worker app:app`), `python producer.py` prints:

```text
render: ATTEMPT_CRASHED_ITS_CHILD_PROCESS
fetch_then_die: ATTEMPT_CRASHED_ITS_CHILD_PROCESS
fetch: completed fetched
fetch_then_die: ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED
hash_blocking: TASK_STUCK
```

| Event | Code of the run | Why |
|-------|-----------------|-----|
| An isolated child dies while it runs a task | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` | One run was in the child: the child is the culprit. |
| A shared child that has run nothing yet dies with one run in it | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` | A fresh child with one run: the run is the culprit. |
| A shared child that already ran work dies with one run in it | `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED` | An earlier run could have left the cause. No run is blamed. A retry of the run runs in a fresh child process. |
| A shared child dies with two or more runs in it | `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` for every run | The culprit is unknown. Each run is a suspect. A retry of a suspect waits for an isolated seat and runs alone. |
| A thread body is still running at its deadline | `TASK_STUCK` | A thread cannot be cancelled. The worker kills the child when no run in it has time left. |
| An `async def` body ends at a cancel after its timeout | `TASK_TIMEOUT` | The worker cancels the coroutine. A coroutine that does not end gets a second cancel. |

A retry of a lost run needs the code in the `on=` of its `Retry`. See [Retry Policy](/horsies/tasks/retry-policy/) and [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/).

## Next Steps

- [Shared Async Tasks](/horsies/workers/shared-async-tasks/)
- [Shared Thread Tasks](/horsies/workers/shared-thread-tasks/)
- [Worker Architecture](/horsies/workers/worker-architecture/)
- [Concurrency](/horsies/workers/concurrency/)
