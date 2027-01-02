---
title: Child-Process Hooks
section: python
summary: ChildProcessStart runs one function in every new child process of a worker before the child takes work - for setup that belongs to the process, such as a warm-up or the disposal of connections that the parent opened.
related: [worker-architecture, shared-async-tasks, event-handlers, ../quick-start/running-a-worker]
tags: [workers, hooks, child process, startup]
---

# Child-Process Hooks

`Worker(child_process_start=ChildProcessStart(function, max_duration=...))` names one function that every new child process of the worker runs once, before it reports itself ready and before it takes work. The function is a `def` or an `async def` function with no arguments.

| Rule | Value |
|------|-------|
| Where it runs | Each child process: shared async, shared thread and isolated, the first ones and every replacement. The handler child of [Event Handlers](/perennial/workers/event-handlers/) runs it too. |
| When | After the child imported the app and before it takes work. |
| Event loop | An `async def` hook runs on the event loop of the child, the loop of its `async def` bodies. So an async client that the hook builds belongs to that loop. A `def` hook runs on a thread. |
| Bound | `max_duration` (required). A hook that passes it fails. |
| Failure | A hook that raises or passes `max_duration` stops the child. The worker refuses to start: `perennial worker` prints `worker refused (CHILD_START_HOOK_FAILED)` and exits with the code 9 (`DEPLOYMENT_PROBLEM_MAY_CLEAR`), so its supervisor starts it again. A hook that fails in a replacement child stops a running worker with the same line and exit code. A hook that fails only in the handler child does not stop the worker: that child stays down until the worker restarts, and the events for the handlers are dropped. |

There is no hook for the end of a child. A child that stops in order runs its `atexit` handlers and flushes its standard streams, for at most 10 seconds. A child that the worker kills does neither.

Use the hook for work that each child process needs once, before its first task: open a connection pool, warm a cache, load a model. Keep what it builds in a variable of a module that the bodies import. Do not open an async pool in a body on its first use: its background tasks then count as tasks of that body, and the attempt waits for them. See [Tasks That the Body Leaves](/perennial/workers/shared-async-tasks/#tasks-that-the-body-leaves). A child process imports the app itself. With `child_preload=ChildPreload.APP` on Linux, it is a fork of a process that imported the app once, and the hook still runs in each child. It shares no memory and no connection with the worker process. Keep imports of the app module free of work that opens connections: the worker process and every child import the same module.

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
    ChildProcessStart,
    Database,
    Err,
    Ok,
    SharedAsyncProcesses,
    Worker,
)

from tasks import DEFINITIONS


def prepare_child() -> None:
    sys.stderr.write(f"child {os.getpid()} is ready\n")


WORKER = Worker(
    "hooks-worker",
    shared_async=SharedAsyncProcesses(count=2, seats_per_process=4, max_drain_time=timedelta(seconds=10)),
    child_process_start=ChildProcessStart(prepare_child, max_duration=timedelta(seconds=10)),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER):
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

With the worker running (`perennial worker app:app`), the worker logs one line per child (the process ids differ), and `python producer.py` prints `pong a`:

```text
child 83773 is ready
child 83774 is ready
```

A hook that raises stops the worker at the start. The cause follows on each line:

```text
Worker cannot start a child: the child_process_start hook failed: <cause>
worker refused (CHILD_START_HOOK_FAILED): the child_process_start hook failed: <cause>
```

The exit code of that command is 3 (`DEPLOYMENT_PROBLEM`).

## Next Steps

- [Worker Architecture](/perennial/workers/worker-architecture/)
- [Event Handlers](/perennial/workers/event-handlers/)
