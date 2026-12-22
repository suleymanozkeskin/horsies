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
| `max_drain_time` | required | The time that a child that drains waits for its runs before the worker kills it. |
| `database_step_connections` | default 0 | The database connections of a child for database steps. 0 disables database steps on this group. |
| `recycle_after_count` | default none | The child retires after it served this number of runs. |
| `recycle_above_memory_bytes` | default none | The child retires above this memory size. |

The seats of the mode are `count * seats_per_process`. Attempts and workflow wake-ups of this mode share them.

## What the Runs of a Child Share

The coroutines of one child share one process, one event loop and one memory. One run that blocks the loop delays the others. One run that kills the process ends all runs in it.

- A body must not block the event loop. Use `await` for I/O, or make the task a `def` task.
- A `def` body in an `async` function (`time.sleep`, a blocking client) blocks the loop.
- The loop of a child that does not turn for 5 seconds is blocked. The worker kills the child. A pause of the whole worker (a frozen container or host) does not count.
- The codes that the runs of a killed child get are in [Choosing an Execution Mode](/horsies/workers/execution-modes/#what-a-crash-or-a-timeout-does-in-each-mode).

## The Timeout

`timeout` is the longest time of one attempt (1 second to 49.7 days). When an attempt passes it:

1. The worker cancels the coroutine: `asyncio.CancelledError` is raised at its current `await`.
2. A coroutine that has not ended `cancel_grace` after that (default 5 s) gets a second cancel.
3. The attempt ends `TASK_TIMEOUT`.

A body that sleeps 5 s, with `timeout` 2 s and `cancel_grace` 1 s, that catches the first cancel and goes on, ends `TASK_TIMEOUT` about 3 s after its begin (`timeout` plus `cancel_grace`). A body that does not catch the cancel ends at the first cancel. A child that still holds a run that does not end after the second cancel is killed; the codes of its runs follow [Choosing an Execution Mode](/horsies/workers/execution-modes/#what-a-crash-or-a-timeout-does-in-each-mode).

A stop request that comes from outside the attempt (an operator cancel, or the end of the workflow run that owns the run) is visible to the body as `attempt.stop_request()`. `cancel_grace` is the time between that request and the cancel of the coroutine.

## Connections

A task-only child opens no database connection. The calls of an attempt (`attempt.output.write`, `attempt.publish`, `attempt.read_published`, `attempt.app`) go through the worker process, which commits each one before the call returns.

## Next Steps

- [Shared Thread Tasks](/horsies/workers/shared-thread-tasks/)
- [Child-Process Hooks](/horsies/workers/child-process-hooks/)
- [Concurrency](/horsies/workers/concurrency/)
