---
title: Event Handlers
section: python
summary: app.ops.on_notice registers a function in a worker that is called for each lifecycle event that the worker records, in a handler child process apart from the tasks. For events that must not be lost, read the feed instead.
related: [child-process-hooks, worker-architecture, ../monitoring/worker-health]
tags: [workers, events, handlers, notice, feed]
---

# Event Handlers

`app.ops.on_notice(handler)` registers a function `handler(event: FeedEvent) -> None`. The worker calls it for the lifecycle events that its own process records: the end of a task run, the end and the state changes of a workflow run, a signal that a run accepted or consumed, the end of a wake-up, a quarantine, a child process incident, a refused schedule fire. `FeedEvent` is the union of these event types. The program below received `TaskRunEndedEvent`.

| Rule | Value |
|------|-------|
| Where it runs | A handler child process of the worker. It has no seats. The task children never run handlers. |
| Delivery | Best effort. The callback sees the events of its own worker process only, and a worker that stops or crashes can drop events. For delivery that does not lose events, register a feed reader with `app.feed`. The events of a workflow wake-up come when the wake-up is over. Work that its body left can delay them up to the time limit of the wake-up; the feed has them before that. |
| Form | A `def` function. An `async def` or a generator function is a defect (`PerennialDefect`) at the call of `on_notice`, because nothing awaits it. |
| Registration | Before `serve()`, on an app that has a `Worker`. At most 32 handlers. A call without a `Worker`, after `serve()`, or past the 32nd handler is a defect (`PerennialDefect`). |
| Failure | A handler that raises or blocks does not change a run outcome and does not stop the worker. |

## Example

`tasks.py`:

```python title="tasks.py"
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, TaskResult


@perennial.task("ping", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def ping(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    return Ok(f"pong {input}")


DEFINITIONS = Definitions(tasks=(ping,))
```

`app.py`:

```python title="app.py"
import os
import sys
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Database,
    Err,
    FeedEvent,
    Ok,
    SharedAsyncProcesses,
    Worker,
)

from tasks import DEFINITIONS


def log_notice(event: FeedEvent) -> None:
    sys.stderr.write(f"process {os.getpid()} notice: {type(event).__name__}\n")


WORKER = Worker(
    "hooks-worker",
    shared_async=SharedAsyncProcesses(count=2, seats_per_process=4, max_drain_time=timedelta(seconds=10)),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER):
        case Ok(app):
            app.ops.on_notice(log_notice)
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

from perennial import AsyncPerennial, Completed, Database, Err, Ok, Sent

from tasks import DEFINITIONS, ping


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.send(ping, "a"):
            case Sent(run):
                pass
            case other:
                raise SystemExit(f"send did not commit: {other}")
        match await app.wait(run, max_wait=timedelta(seconds=30)):
            case Completed(value):
                print(value)
            case other:
                raise SystemExit(f"ping did not complete: {other}")


asyncio.run(main())
```

With the worker running (`perennial worker app:app`), `python producer.py` prints `pong a`, and the worker logs one line for the end of the run. The process id is the id of the handler child, not the worker:

```text
process 84441 notice: TaskRunEndedEvent
```

## Next Steps

- [Child-Process Hooks](/perennial/workers/child-process-hooks/)
- [Worker & Database Health](/perennial/monitoring/worker-health/)
