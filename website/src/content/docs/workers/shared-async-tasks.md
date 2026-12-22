---
title: Shared Async Tasks
section: python
summary: An async def task with Execution.SHARED runs as a coroutine on an async seat of a shared child process. What shares the child, the timeout, a blocked event loop, and the limits of the group.
related: [execution-modes, shared-thread-tasks, worker-architecture, concurrency, child-process-hooks]
tags: [workers, async, shared, seats, timeout, event loop]
---

# Shared Async Tasks

A task declared with `execution=Execution.SHARED` and an `async def` body runs as a coroutine on an async seat. A seat belongs to a shared async child process. One child serves `seats_per_process` seats at the same time on one event loop.

```python
import horsies
from datetime import timedelta
from horsies import AsyncAttempt, Execution, Ok, TaskResult


@horsies.task("fetch_title", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def fetch_title(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    return Ok(f"title of {input}")
```

The worker needs the group `shared_async=SharedAsyncProcesses(count=..., seats_per_process=..., max_drain_time=...)`, or an isolated group that serves the task alone (see [Choosing an Execution Mode](/horsies/workers/execution-modes/)).

## The Group

| Parameter | Bound | Meaning |
|-----------|-------|---------|
| `count` | 1 to 1,024 | The number of shared async child processes. |
| `seats_per_process` | 1 to 1,000 | The runs that one child serves at the same time. |
| `max_drain_time` | required | The bound for a child with a stuck run. The child takes no new run. The worker kills it when only stuck runs remain, or this time after the first run got stuck. |
| `database_step_connections` | default 0, at most `Database.pool_size` | A number that `horsies check --live` adds to the connections of each child. A [database step](/horsies/concepts/workflows/durable-functions/#database-steps) uses the pool of its child with every value, also with 0. |
| `recycle_after_count` | default none | The child retires after it served this number of runs. |
| `recycle_above_memory_bytes` | default none | The child retires above this memory size. |

The seats of the mode are `count * seats_per_process`. Attempts and workflow wake-ups of this mode share them.

## What the Runs of a Child Share

The coroutines of one child share one process, one event loop and one memory. One run that blocks the loop delays the others. One run that kills the process ends all runs in it.

- A body must not block the event loop. Use `await` for I/O, or make the task a `def` task.
- A `def` body in an `async` function (`time.sleep`, a blocking client) blocks the loop.
- The loop of a child that does not turn for 5 seconds is blocked. The worker kills the child.
- `asyncio.to_thread` uses the default executor of the loop. All seats of the child share its threads. Python gives it `min(32, CPUs + 4)` threads, whatever the number of seats. For more threads, call `asyncio.get_running_loop().set_default_executor(...)` in an `async def` [start hook](/horsies/workers/child-process-hooks/).
- The codes that the runs of a killed child get are in [Choosing an Execution Mode](/horsies/workers/execution-modes/#what-a-crash-or-a-timeout-does-in-each-mode).

## The Timeout

`timeout` is the longest time of one attempt (1 second to 49.7 days). When an attempt passes it:

1. The body gets a stop request with the cause `TIMEOUT_PASSED`. `attempt.stop_request()` gives it. The coroutine runs on.
2. A coroutine that has not ended `cancel_grace` after that (default 5 s) is cancelled: `asyncio.CancelledError` is raised at its current `await`.
3. The attempt ends `TASK_TIMEOUT`, whatever the body returns after the timeout.

A body that sleeps 5 s, with `timeout` 2 s and `cancel_grace` 1 s, gets the cancel about 3 s after its begin (`timeout` plus `cancel_grace`). A body that reads the stop request and returns ends sooner. A child in which horsies cancelled a coroutine takes no new run, and the worker replaces it when its other runs have ended.

Do not catch `asyncio.CancelledError` to go on. horsies cancels such a body again. A body that still runs after the last cancel is stuck. The worker kills the child when only stuck runs remain in it, and the attempt ends `TASK_STUCK`.

A stop request from outside the attempt (an operator cancel, a cancel by another run, or the end of the workflow run that owns the run) works in the same way: the body reads it with `attempt.stop_request()`, and the cancel of the coroutine comes `cancel_grace` later.

## Tasks That the Body Leaves

An `async def` attempt ends when its body and every asyncio task that the body started have ended. When the body returns and such a task still runs:

1. The attempt keeps what the body returned, and it keeps its seat.
2. horsies waits for the tasks, up to `cancel_grace` (default 5 s). A timeout that passes in this time changes nothing.
3. horsies cancels the tasks that still run, and the attempt ends. The child takes no new run, and the worker replaces it when its other runs have ended.

The rule covers the tasks of `asyncio.create_task`, `asyncio.ensure_future`, `asyncio.gather` and a task group, and the tasks that those tasks start. It does not cover work in a thread (`asyncio.to_thread`): the attempt ends without it. An isolated `async def` attempt follows the same rule.

- Await each task that the result needs.
- Open a connection pool or a long-lived client in the [start hook](/horsies/workers/child-process-hooks/) of the child process, not in a body on its first use. A pool keeps tasks of its own on the loop, and they count as tasks of the body that opened it. That attempt waits out the grace, horsies cancels the tasks of the pool, and the child process is replaced. The next child opens the pool in a body again, and the same happens.
- For work that goes on after the attempt, send another task with `attempt.app.send(...)`.

## Connections

A task-only child opens no database connection. The calls of an attempt (`attempt.output.write`, `attempt.publish`, `attempt.read_published`, `attempt.app`) go through the worker process, which commits each one before the call returns.

## Next Steps

- [Shared Thread Tasks](/horsies/workers/shared-thread-tasks/)
- [Child-Process Hooks](/horsies/workers/child-process-hooks/)
- [Concurrency](/horsies/workers/concurrency/)
