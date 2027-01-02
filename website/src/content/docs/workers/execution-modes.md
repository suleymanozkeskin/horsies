---
title: Choosing an Execution Mode
section: shared
summary: The three execution modes of a task or workflow (isolated, shared async, shared thread), which child process group runs each, what a crash or a timeout does in each, and how a worker places a mode that it has no group for.
related: [shared-async-tasks, shared-thread-tasks, worker-architecture, concurrency, heartbeats-recovery, ../quick-start/running-a-worker]
tags: [workers, execution, isolated, shared-async, shared-thread, seats, crash]
---

# Choosing an Execution Mode

A task and a workflow declare where they run. The declaration and the kind of the body together give one of three modes. The mode sets which child process group of a worker runs the work. Each client writes the declaration in its own way.

| Mode | Python | TypeScript | Rust |
|------|--------|------------|------|
| Shared async | `execution=Execution.SHARED` with an `async def` body | `execution: "SHARED_ASYNC"` | `Execution::Shared` on a `Task` (async body) |
| Shared thread | `execution=Execution.SHARED` with a `def` body | `execution: "SHARED_THREAD"` | `Execution::Shared` on a `BlockingTask` (blocking body) |
| Isolated | `execution=Execution.ISOLATED` with an `async def` or `def` body | `execution: "ISOLATED"` | `Execution::Isolated` on a `Task` or a `BlockingTask` |

- Python: the kind of the body (`async def` or `def`) completes the choice, so a declaration always fits its body.
- TypeScript: every body is async, so the word itself names the seat (`"SHARED_ASYNC"` or `"SHARED_THREAD"`).
- Rust: the trait of the definition (`Task` or `BlockingTask`, `DurableFunction` or `BlockingDurableFunction`) gives the kind of the body.

The code examples on this page are Python.

## The Three Modes

| Declaration | Mode | A seat is | Child process group |
|-------------|------|-----------|---------------------|
| `Execution.SHARED`, `async def` body | shared async | a coroutine on the event loop of a shared child | `SharedAsyncProcesses` |
| `Execution.SHARED`, `def` body | shared thread | a thread in a shared child | `SharedThreadProcesses` |
| `Execution.ISOLATED`, `async def` or `def` body | isolated | a child process that serves one run at a time | `IsolatedProcesses` |

- A shared child serves `seats_per_process` runs at the same time. The runs share the memory of the process.
- An isolated child serves one run at a time. A new run reuses the child until `recycle_after_count` or `recycle_above_memory_bytes` retires it. An idle child that ran something is also replaced when a waiting run needs a new child process: for example the last attempt of an isolated task with retries, or [the test of a suspected task](#a-task-that-crashes-shared-child-processes).
- Python: a `def` body runs on a thread that lives longer than the body. A `threading.local` value that the body sets is there for a later body on the same thread, as in every thread pool.
- Python: a body starts with each context variable at its default, also when another body, the start hook or the import of your app set it.
- A shared thread task takes no cancel grace, because a thread cannot be cancelled.
  - Python: a `def` body of a shared task with `cancel_grace` is refused with `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`.
  - TypeScript: the type of `"SHARED_THREAD"` has no `cancelGrace` key.
  - Rust: `cancel_grace` on a shared `BlockingTask` is a check problem, `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`.

Both workflow forms (graph and durable function) declare `execution=` too. A wake-up of a workflow, which runs the builder or the body, takes a seat of the mode of the workflow in the same way as a task attempt does. Wake-ups and attempts of one mode share the seats of that mode.

## Choose by the Work

| The work | Mode |
|----------|------|
| Waits on the network or a database, with an async client | shared async |
| Waits on the network or a database, with a blocking client | shared thread |
| CPU work in C code that releases the GIL (Python) | shared thread |
| CPU work in pure Python on a standard build (Python) | isolated |
| Work that needs a process of its own: a native library with global state, a memory spike, code that may crash the process | isolated |

## How a Worker Places a Mode That It Has No Group For

A worker gives a run more isolation than it asked for, never less.

- A worker with a group for the mode of a run claims the run into the seats of that group.
- A worker with no shared group, but with an isolated group, claims shared runs into its isolated seats. Each such run is the only run in its child process at that time.
- A run of an isolated task is never claimed into a shared seat.
- A run keeps the mode that its task had when the run was sent. A deploy can change the mode of a task while runs of it wait (in Python: from `async def` to `def`). When a worker of the new build claims such a run and the seats of the old mode do not run the new body, the run goes to an isolated seat.
- Some work must run alone although its definition is shared: the next wake-up of a workflow run after a wake-up that killed its child process, and the retry of a task attempt that did. A worker with no isolated group starts one isolated child for such work.
  - A worker has at most one such child. It takes the place of one shared seat, so the worker never executes more runs at once than it has seats. When all seats are taken, the next free seat is kept for it.
  - The child starts within about 5 seconds after the work is due, and ends when no such work waits. The worker logs the queue on which the work waits.
  - An isolated group gives such work more than one process at a time. While work waits, the check `UNSERVED_ROUTES` of the [health read](/perennial/monitoring/health-reads/) names its queue with the mode `ISOLATED`.
- `AsyncPerennial.create` refuses a worker that has no group for a mode that a definition needs and no isolated group: `WORKER_HAS_NO_SEAT_FOR_TASK_MODE`.
- The retry of an attempt that ended with a code of the table [Where the Next Attempt Runs](#where-the-next-attempt-runs) runs in an isolated child only. On a worker with no isolated group, that is the one child of the rule above. A worker with no isolated group logs one warning at its start when a task that it serves retries on `TASK_STUCK`, `TASK_STUCK_AFTER_RETURN`, `TASK_BLOCKED_EVENT_LOOP` or `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`, and the warning names the tasks.

`SUPPORTED_EXECUTION_KINDS` lists the kinds that the client runs.

- The Python client runs all three for tasks and for both workflow forms.
- The Rust client lists all three.
- The TypeScript client runs all three for tasks. A workflow on `"SHARED_THREAD"` is refused with `EXECUTION_MODE_NOT_SUPPORTED_BY_CLIENT`.

## What a Crash or a Timeout Does in Each Mode

The Python program below runs five runs one after the other against one worker with one shared async child, one shared thread child and one isolated child. The codes in the table hold for every client.

`tasks.py`:

```python title="tasks.py"
import asyncio
import os
import time
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Attempt, Definitions, Execution, Ok, TaskResult


@dataclass(frozen=True)
class Pause:
    seconds: float


@perennial.task("fetch", execution=Execution.SHARED, timeout=timedelta(seconds=10))
async def fetch(attempt: AsyncAttempt, input: Pause) -> TaskResult[str]:
    await asyncio.sleep(input.seconds)
    return Ok("fetched")


@perennial.task("fetch_then_die", execution=Execution.SHARED, timeout=timedelta(seconds=10))
async def fetch_then_die(attempt: AsyncAttempt, input: Pause) -> TaskResult[str]:
    await asyncio.sleep(input.seconds)
    os._exit(9)


@perennial.task("hash_blocking", execution=Execution.SHARED, timeout=timedelta(seconds=2))
def hash_blocking(attempt: Attempt, input: Pause) -> TaskResult[str]:
    time.sleep(input.seconds)
    return Ok("hashed")


@perennial.task("render", execution=Execution.ISOLATED, timeout=timedelta(seconds=10))
async def render(attempt: AsyncAttempt, input: Pause) -> TaskResult[str]:
    os._exit(9)


DEFINITIONS = Definitions(tasks=(fetch, fetch_then_die, hash_blocking, render))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import (
    AsyncPerennial,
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

`producer.py`:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta
from typing import Never

from perennial import AsyncPerennial, Completed, Database, Err, NotCompleted, Ok, Sent, Task

from tasks import DEFINITIONS, Pause, fetch, fetch_then_die, hash_blocking, render


async def run_one(app: AsyncPerennial, task: Task[Pause, str, Never], seconds: float) -> None:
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
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        await run_one(app, render, 0)
        await run_one(app, fetch_then_die, 0.1)
        await run_one(app, fetch, 0.1)
        await run_one(app, fetch_then_die, 0.1)
        await run_one(app, hash_blocking, 5)


asyncio.run(main())
```

With the worker running (`perennial worker app:app`), `python producer.py` prints:

```text
render: ATTEMPT_CRASHED_ITS_CHILD_PROCESS
fetch_then_die: ATTEMPT_CRASHED_ITS_CHILD_PROCESS
fetch: completed fetched
fetch_then_die: ATTEMPT_CRASHED_ITS_CHILD_PROCESS
hash_blocking: TASK_STUCK
```

The first crash of `fetch_then_die` was alone in a fresh child, so the task runs alone from then on (see [A Task That Crashes Shared Child Processes](#a-task-that-crashes-shared-child-processes)). Its second run goes to the isolated child, which has run nothing since `render` crashed the one before it.

| Event | Code of the run | Why |
|-------|-----------------|-----|
| A fresh isolated child dies while it runs a task | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` | One run was in the child, and the child had run nothing before: the run is the culprit. |
| A reused isolated child dies while it runs a task | `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED` | An earlier run could have left the cause. No run is blamed. |
| A shared child that has run nothing yet dies with one run in it | `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` | A fresh child with one run: the run is the culprit. |
| A child goes above its memory limit | None: its runs end as usual | The worker reads the memory after a run ends, gives the child no new run and replaces it. No client of 0.10.0 gives `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT`. |
| A child ends at a defect of Perennial before any body began in it (exit 86), or sends a frame of another protocol version | `ATTEMPT_LOST_SEAT_DEFECT` for every run | Perennial is the cause. No run is blamed, and the runs do not leave their seats. |
| A child ends at a defect of Perennial after a body began in it (its core stopped, 80; the engine of a wake-up panicked, 84; a frame of the worker does not read, 72), or sends a frame that breaks the protocol | As a death of the child: `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` for a run alone in a fresh child | A body can have caused it, so the lone run of a fresh child is blamed, and the end keeps the exit. |
| A shared child that already ran work dies with one run in it | `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED` | An earlier run could have left the cause. No run is blamed. |
| A shared child dies with two or more runs in it | `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` for every run | The culprit is unknown. Each run is a suspect. A suspect runs again only when its retry policy lists this code in `on=`. Otherwise the run ends failed. |
| An isolated body is still running at its timeout | `TASK_TIMEOUT` | The body can read the stop request for `cancel_grace` (5 seconds with `LEAVE_TO_BODY`). Then the worker kills the child. |
| A thread body runs past its timeout | `TASK_STUCK` or `TASK_TIMEOUT` | A thread cannot be cancelled. The child takes no new run. The worker kills it when only stuck runs remain in it, or `max_drain_time` later at the latest. A body that still runs then ends `TASK_STUCK`. A body that returns before that ends `TASK_TIMEOUT`. |
| An `async def` body on a shared seat ends after its timeout | `TASK_TIMEOUT` | The body can read the stop request for `cancel_grace`. Then Python cancels the coroutine, and Rust drops the future. |
| An `async def` body on a shared seat goes on after that cancel | `TASK_STUCK` | The child takes no new run. The worker kills it when its other runs have ended, and after `max_drain_time` at the latest. |
| A body returned, and the encode and the send of its result make no progress | `TASK_STUCK_AFTER_RETURN` | The timeout ended with the return of the body. The worker kills the child when no new work was reported for the time window of the end. |

A retry of a lost run needs the code in the `on=` of its `Retry`. See [Retry Policy](/perennial/tasks/retry-policy/) and [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/).

### Where the Next Attempt Runs

After a crash, the next attempt of a shared task leaves the shared seats, so that it cannot end other runs a second time:

| Code of the attempt | The next attempt runs |
|---------------------|-----------------------|
| `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`, `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED` | Once in an isolated child process |
| `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT`, `TASK_BLOCKED_EVENT_LOOP`, `TASK_STUCK`, `TASK_STUCK_AFTER_RETURN`, and a second `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` | In isolated child processes for the rest of the run |
| Every other code | On a seat of its own mode |

The wake-ups of a workflow run follow the same rule. They need no retry policy: the engine starts the next wake-up itself.

A worker with shared groups only starts one isolated child process for this work, in the place of one shared seat. The child ends when no such work waits. An isolated group of your own, for example `isolated=IsolatedProcesses(count=1)`, keeps every shared seat for the other runs. The next attempt or wake-up waits only when no worker serves its queue. `perennial check --live` reports waiting work that no worker serves as `WAITING_WORK_ON_UNSERVED_ROUTE`.

### A Task That Crashes Shared Child Processes

The rules above follow one run. Perennial also follows the task, because a new run of a crashing task would end its neighbours again.

A crash of a shared child process with two or more runs in it does not name its cause: every task with a run in the process is a suspect. Perennial finds the cause with a test:

1. After the crash, the next attempt of each suspected task runs alone in a new child process. The move happens before the body starts, so no body runs twice. A task has as many tests at once as it had crashes, and its other attempts share a process meanwhile.
2. A task that crashes there is the cause. Each of its attempts runs alone from then on.
3. A task that ends its tests without a crash shares a process as before. A task that was in several crashes must pass more tests: 1, 2, 4, up to 32. After 32 passed tests it starts again at 1. A crash in a process that did not run the task changes nothing for it.

A task is known as the cause at once when its run crashes a fresh child process alone (`ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, the cause `CRASHED_ALONE`), blocks the event loop of its child process (`TASK_BLOCKED_EVENT_LOOP`), or does not stop (`TASK_STUCK`).

A task that runs alone shares a process again after 100 attempts in a row that end without a crash. After a repair, you do not have to wait for them:

| | Python | TypeScript | Rust |
|---|---|---|---|
| Read where the attempts of a task run | `app.tasks.state(name)` | `app.tasks.state(name)` | `app.tasks().state(name)` |
| Let the task share a process again | `app.tasks.share_again(name, reason=)` | `app.tasks.shareAgain(name, { reason })` | `app.tasks().share_again(name, reason)` |
| Let each new attempt run alone, until you share the task again | `app.tasks.run_alone(name, reason=)` | `app.tasks.runAlone(name, { reason })` | `app.tasks().run_alone(name, reason)` |

- A run in the crashed process still ends as its retry policy says. A run without a retry for `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` ends failed, because a second run could repeat its effects.
- A task that runs alone can fall behind. A worker without an isolated group runs one such attempt at a time. Add `isolated=IsolatedProcesses(count=...)` to the worker.
- `perennial check --live` reports the task as `TASK_RUNS_ALONE`. The metric is `perennial.tasks.not_shared`, and the feed has the event `TaskPlacementChangedEvent`.
- A crash that needs two tasks together is not found: each task passes its tests alone. The crashes stay in the feed as `ChildProcessIncidentEvent`.
- The wake-ups of a workflow keep the rule for one run. A workflow is not tested by its name.
- `Cluster(suspected_tasks=SuspectedTasks.KEEP_SHARED)` turns the tests off for the whole database. Then only the rules for one run apply. `app.tasks.run_alone` still works.

## When a Seat Is Free Again

A seat is free again when the body and the work that it started have ended, or when the child process is gone. Before that, no other run starts on the seat. No retry of the attempt starts on any seat, and no later wake-up runs the code of the workflow run.

The work that a body started is:

- Python: the asyncio tasks that an `async def` body creates, and its calls in the default executor of the loop (`asyncio.to_thread`, `loop.run_in_executor(None, ...)`). The tasks and the calls of such a task count too.
- TypeScript: the timers that a body creates, but not on a `"SHARED_THREAD"` seat. See [Cancellation](/perennial/typescript/tasks/cancellation/#work-left-by-an-async-body).
- Rust: none. A task that the body starts with `tokio::spawn` is not part of its run.

A thread, an executor or a process that a body starts itself is not part of its run.

A body can return, or raise, while work that it started goes on. The attempt then ends with what the body gave, but only after the work has ended or its child is gone. The work has the `cancel_grace` of the task (default 5 s). After that it is cancelled three times, 0.1 s apart.

| The work that the body left | On a shared async seat | In an isolated child |
|-----------------------------|------------------------|----------------------|
| It ends within `cancel_grace`. | The child serves on. | A new child replaces the child. |
| It ends when it is cancelled. | The child takes no new run, and a new child replaces it. | A new child replaces the child. |
| It goes on after the last cancel. | The child takes no new run. The worker kills it when its other runs have ended, and after `max_drain_time` at the latest. | The worker kills the child. |

A body on a shared async seat that goes on after a cancel or a timeout starts the same clock. In both cases, a run beside it that needs longer than `max_drain_time` is killed with the child and ends `NEIGHBOUR_STUCK`.

- A body that awaits all its work leaves none, and costs no child.
- Every isolated run that leaves work costs its child.
- A thread cannot be cancelled. A body that gives up a call in a thread, as `asyncio.wait_for(asyncio.to_thread(call), timeout=5)` does, leaves that call.

The body of a durable function follows the same rule in each wake-up. See [How a Run Executes](/perennial/concepts/workflows/durable-functions/#how-a-run-executes).

## When a Child Is Recycled by Its Memory

`recycle_above_memory_bytes` (TypeScript `recycleAboveMemoryBytes`, Rust `.recycle_above_memory_bytes(bytes)`) retires a child process when its resident memory reaches the size. Each group has its own setting. With no setting, memory never recycles a child.

- The child reads its resident memory when a run ends, and sends the size with the end of the run. There is no timer: a child that runs nothing is not recycled. At the start of the worker, each child also reads its size once. A limit at or below that size refuses the start with `CHILD_BASELINE_OVER_LIMIT`.
- A run in progress is not stopped. An isolated child retires after the run that reached the size. A shared child takes no new run, its other runs finish in their own time (each within its timeout), and then it retires. When one of its runs is stuck, the worker kills the child when only stuck runs remain, or after `max_drain_time` at the latest.
- A size that the child cannot read never recycles it.
- The worker starts a new child in the place of the retired one.

## Next Steps

- [Shared Async Tasks](/perennial/workers/shared-async-tasks/)
- [Shared Thread Tasks](/perennial/workers/shared-thread-tasks/)
- [Worker Architecture](/perennial/workers/worker-architecture/)
- [Concurrency](/perennial/workers/concurrency/)
