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
import perennial
from datetime import timedelta
from perennial import AsyncAttempt, Execution, Ok, TaskResult


@perennial.task("fetch_title", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def fetch_title(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    return Ok(f"title of {input}")
```

The worker needs the group `shared_async=SharedAsyncProcesses(count=..., seats_per_process=..., max_drain_time=...)`, or an isolated group that serves the task alone (see [Choosing an Execution Mode](/perennial/workers/execution-modes/)).

## The Group

| Parameter | Bound | Meaning |
|-----------|-------|---------|
| `count` | 1 to 1,024 | The number of shared async child processes. |
| `seats_per_process` | 1 to 1,000 | The runs that one child serves at the same time. |
| `max_drain_time` | required | The bound for a child with a stuck run. The child takes no new run. The worker kills it when only stuck runs remain, or this time after the first run got stuck. |
| `database_step_connections` | default not set | The database connections of a child for database steps. Not set: one for each 10 seats, at least 2 and at most 40, and never more than `pool_size`, when a workflow of the mode of the group runs a database step. 0 disables database steps on this group, and a workflow that runs one is refused with `WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS`. |
| `recycle_after_count` | default none | The child retires after it served this number of runs. |
| `recycle_above_memory_bytes` | default none | The child retires above this memory size. |

The seats of the mode are `count * seats_per_process`. Attempts and workflow wake-ups of this mode share them.

## What the Runs of a Child Share

The coroutines of one child share one process, one event loop and one memory. One run that blocks the loop delays the others. One run that kills the process ends all runs in it.

- A body must not block the event loop. Use `await` for I/O, or make the task a `def` task.
- A blocking call in an `async def` body (`time.sleep`, a blocking client) blocks the loop.
- Bodies that start at the same time start one after the other, and the loop turns between two starts. The same holds for bodies whose Perennial calls are answered at the same time. So many short bodies do not add up to one block. Bodies that wait for the same moment with `asyncio.sleep` do add up.
- The timeout of a run counts from the begin of its body: the time in which the body waits for the loop to begin it does not count.
- A database step waits for a held loop with its transaction open: when `idle_in_transaction_session_timeout` of the server is shorter than that wait, the server ends the transaction and the step runs again.
- The loop of a child that does not turn for 5 seconds is blocked. The worker kills the child. A pause of the whole worker (a frozen container or host) does not count. The run that holds the loop ends `TASK_BLOCKED_EVENT_LOOP`, also when an asyncio task that its body started holds it. The runs beside it end `NEIGHBOUR_BLOCKED_LOOP`. The worker writes one ERROR record with the source line that held the loop: `the event loop of a shared child did not turn at /srv/app/tasks.py:31 in fetch; killing the child`. The encode of the returned value runs on the loop and counts too: return a very large value from a `def` task or an isolated task.
- The default executor of the loop (`asyncio.to_thread`) has one thread for each async seat of the child, 2 at least and 32 at most.
- `sys.exit()` in a body is an exception of that body: only its attempt ends, with `UNHANDLED_EXCEPTION`. `os._exit()` ends the child and every run in it.
- `asyncio.to_thread` uses the default executor of the loop. All seats of the child share its threads. For another size, call `asyncio.get_running_loop().set_default_executor(...)` in an `async def` [start hook](/perennial/workers/child-process-hooks/).
- The codes that the runs of a killed child get are in [Choosing an Execution Mode](/perennial/workers/execution-modes/#what-a-crash-or-a-timeout-does-in-each-mode).

## The Timeout

`timeout` is the longest time of one attempt (1 second to 49.7 days). When an attempt passes it:

1. `attempt.stop_request()` gives `StopRequested` with the cause `TIMEOUT_PASSED`. The coroutine goes on, so the body can close what it opened. The attempt ends `TASK_TIMEOUT`, whatever the body returns now.
2. A coroutine that has not ended `cancel_grace` after that (default 5 s) is cancelled: `asyncio.CancelledError` is raised at its current `await`. A coroutine that catches it and goes on is cancelled two more times, 0.1 s apart. The child takes no new run, and a new child replaces it.
3. A coroutine that goes on after the last cancel is stuck. The worker kills the child when its other runs have ended, and after `max_drain_time` at the latest. The attempt ends `TASK_STUCK`.

With `timeout` 2 s and `cancel_grace` 1 s, a body that sleeps 5 s is cancelled 3 s after its begin and ends `TASK_TIMEOUT`. The codes of the other runs of a killed child are in [Choosing an Execution Mode](/perennial/workers/execution-modes/#what-a-crash-or-a-timeout-does-in-each-mode).

An operator cancel, and the end of the workflow run that owns the run, reach the body in the same way: first `attempt.stop_request()`, then, after `cancel_grace`, the cancel of the coroutine. The run ends cancelled when the body has ended, or when its child process is gone.

## Tasks That the Body Leaves

An attempt ends when its coroutine and the work that it started have ended: the asyncio tasks that it created, and its calls in the default executor of the loop (`asyncio.to_thread`, `loop.run_in_executor(None, ...)`). A thread cannot be cancelled. A call that still runs after the last cancel makes the attempt stuck, so a retry never starts beside the call. A thread or an executor that the body makes itself is not part of the attempt.

Work that goes on after the body returned has `cancel_grace` to end. Then it is cancelled, the child takes no new run, and a new child replaces it. The attempt keeps what its body returned. See [When a Seat Is Free Again](/perennial/workers/execution-modes/#when-a-seat-is-free-again).

- Await each task that the result needs.
- Open a connection pool or a long-lived client in the [start hook](/perennial/workers/child-process-hooks/) of the child process, not in a body on its first use. A pool keeps tasks of its own on the loop, and they count as tasks of the body that opened it. That attempt waits out the grace, Perennial cancels the tasks of the pool, and the child process is replaced. The next child opens the pool in a body again, and the same happens.
- For work that goes on after the attempt, send another task with `attempt.app.send(...)`.

## Connections

A task-only child opens no database connection. The calls of an attempt (`attempt.output.write`, `attempt.publish`, `attempt.read_published`, `attempt.app`) go through the worker process, which commits each one before the call returns.

## Next Steps

- [Shared Thread Tasks](/perennial/workers/shared-thread-tasks/)
- [Child-Process Hooks](/perennial/workers/child-process-hooks/)
- [Concurrency](/perennial/workers/concurrency/)
