---
title: Shared Thread Tasks
section: python
summary: A def task with Execution.SHARED runs on a thread seat of a shared child process. What a thread seat can and cannot do, the deadline, and the limits of the group.
related: [execution-modes, shared-async-tasks, worker-architecture, concurrency, child-process-hooks]
tags: [workers, thread, shared, seats, timeout]
---

# Shared Thread Tasks

A task declared with `execution=Execution.SHARED` and a `def` body runs on a thread seat. A seat belongs to a shared thread child process. One child serves `seats_per_process` threads at the same time.

```python
import time
from datetime import timedelta

import perennial
from perennial import Attempt, Execution, Ok, TaskResult


@perennial.task("resize_image", execution=Execution.SHARED, timeout=timedelta(seconds=15))
def resize_image(attempt: Attempt, input: str) -> TaskResult[str]:
    time.sleep(0.1)
    return Ok(f"resized {input}")
```

The worker needs the group `shared_thread=SharedThreadProcesses(count=..., seats_per_process=..., max_drain_time=...)`, or an isolated group that serves the task alone.

## The Group

`SharedThreadProcesses` takes the parameters of [`SharedAsyncProcesses`](/perennial/workers/shared-async-tasks/#the-group). The bound of `seats_per_process` is 1 to 256. `count` is 1 to 1,024.

## What the Runs of a Child Share

The threads of one child share one process: the variables of the modules, the caches and the clients. Up to `seats_per_process` bodies run at the same time, also bodies of one task.

- Guard a value that a body changes with a lock, or keep the value inside the call.
- Share a client between bodies only when its library allows it.
- A run that kills the process ends all runs in it.

## What a Thread Seat Cannot Do

A thread cannot be cancelled.

- A shared `def` task takes no `cancel_grace`: `perennial check` refuses it with `CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`.
- A body that runs past its `timeout` is stuck. The child stops taking new runs, and the worker kills it when only stuck runs remain or at `max_drain_time`. The stuck run ends `TASK_STUCK`. A body that returns late, before the kill, ends `TASK_TIMEOUT`.
- A blocking client must have its own time limit below the `timeout` of the task, so that the body ends before the kill.

## Next Steps

- [Choosing an Execution Mode](/perennial/workers/execution-modes/)
- [Concurrency](/perennial/workers/concurrency/)
