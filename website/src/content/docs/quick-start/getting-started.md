---
title: Getting Started
section: python
summary: Install horsies, define one task, run a worker, and send the task from a producer.
related: [running-a-worker, first-graph, first-durable-function, ../concepts/task-lifecycle]
tags: [quickstart, installation, tutorial, task, worker]
---

# Getting Started

This page builds a program with one task. The program has three files. `tasks.py` defines the task. `app.py` builds the app of the worker. `producer.py` sends the task and waits for its result.

## Prerequisites

- PostgreSQL 16 to 18. An empty database is enough. The first worker installs the schema. Older servers are refused with `DATABASE_SERVER_VERSION_UNSUPPORTED`.
- Python 3.13 or later.
- No libpq. The core of horsies opens every connection of horsies itself. See [psycopg and libpq](/horsies/configuration/broker-connections/#psycopg-and-libpq).

## Install

```bash
uv add horsies
```

Prebuilt wheels exist for Linux x86_64 and aarch64 (`manylinux_2_28`) and macOS arm64. On other platforms, pip and uv build horsies from the source distribution. The build needs a Rust toolchain and a C compiler.

Importing `horsies` starts no thread and opens no database connection.

## 1. Define the Task

`tasks.py`:

```python title="tasks.py"
from dataclasses import dataclass
from datetime import timedelta

import horsies
from horsies import AsyncAttempt, Definitions, Execution, Ok, TaskResult


@dataclass(frozen=True)
class GreetInput:
    name: str


@horsies.task("greet", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def greet(attempt: AsyncAttempt, input: GreetInput) -> TaskResult[str]:
    return Ok(f"hello, {input.name}")


DEFINITIONS = Definitions(tasks=(greet,))
```

- `@horsies.task` takes three required arguments: the name of the task, `execution` and `timeout`. The name `greet` is the name that the database stores.
- `Execution.SHARED` runs the task on a seat in a shared child process. An `async def` body gets an async seat. A `def` body gets a thread seat. `Execution.ISOLATED` runs the task alone in its own child process. See [Choosing an Execution Mode](/horsies/workers/execution-modes/).
- `timeout` is from 1 second to 49.7 days.
- The body takes the attempt and one input value. The input is a dataclass. The type of the input and the type of the result are the contract of the task. horsies holds every value to them.
- `attempt` holds facts of this attempt: `attempt.number`, `attempt.fencing_token` and `attempt.operation_key`.
- The body returns `Ok(value)`. A task with a declared error returns `Err(error)` as well. `TaskResult[str]` declares no error.
- `Definitions` is the registry of the program. Each definition that a process runs or sends belongs in it.

## 2. Build the App of the Worker

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from horsies import AsyncHorsies, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(
        count=1,
        seats_per_process=8,
        max_drain_time=timedelta(seconds=30),
    ),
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

- `AsyncHorsies.create` returns `Ok(app)` or `Err(InvalidConfig)`. `error.problems` lists each problem with its code, its subject, its detail and its place in the code. It opens no connection.
- `Worker` describes the child processes of the worker. This worker starts one shared child process with 8 async seats. See [Running a Worker](/horsies/quick-start/running-a-worker/).
- An app without `worker=` can send and read but cannot serve.
- The module-level name `app` is what the command line loads: `app:app`.

## 3. Check the App

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/horsies
horsies check app:app
```

```text
check passed: 1 definitions, 0 builders
[DEFAULT] queue (task greet): default (priority 50)
[DEFAULT] retry (task greet): none (at most one attempt)
[DEFAULT] retention (task greet): 7 days
[DEFAULT] cancel_grace (task greet): 5 s
```

`horsies check` validates the definitions without a database connection. The exit code is 0 for no finding, 1 for findings only, and 2 for a problem. `horsies check app:app --live` also reads the database and its server settings. A database with no schema gives the exit code 2 until a worker has installed the schema.

## 4. Run the Worker

```bash
horsies worker app:app
```

The worker installs the schema if the database has none, registers the definitions, starts its child processes and claims tasks. It runs until it gets `SIGINT` or `SIGTERM`. Then it drains and prints `worker stopped (STOP_SIGNAL)` with the time.

A new database refuses each send until a worker with the task has started: with `DATABASE_SCHEMA_OBJECT_MISSING` or `TASK_NOT_REGISTERED` before the start, and with `ID_RANGE_NOT_OPEN` during it. A refused send wrote nothing. So a program that starts its worker and sends at once can repeat the send until it answers `Sent`. A program that waits first reads `app.ops.health()`: the worker is ready for sends when its entry is a `WorkerFacts` and the check `FUTURE_ID_RANGES` passes. See [Health Reads](/horsies/monitoring/health-reads/).

## 5. Send the Task and Wait

`producer.py`:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from horsies import (
    AsyncHorsies,
    Completed,
    Database,
    Err,
    MaybeSent,
    NotCompleted,
    NotRead,
    NotSent,
    Ok,
    Sent,
    StillOpen,
)

from tasks import DEFINITIONS, GreetInput, greet


async def main() -> None:
    match AsyncHorsies.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid horsies config: {error.problems}")

    async with app:
        match await app.send(greet, GreetInput(name="world")):
            case Sent(run):
                pass
            case NotSent(reason):
                raise SystemExit(f"send refused ({reason.code}): {reason.detail}")
            case MaybeSent() as maybe:
                raise SystemExit(f"send outcome unknown ({maybe.reason.code}): run {maybe.run.id.to_text()} may exist")

        match await app.wait(run, max_wait=timedelta(seconds=30)):
            case Completed(greeting):
                print(greeting)
            case NotCompleted(reason):
                raise SystemExit(f"greet did not complete ({reason.code}): {reason.detail}")
            case StillOpen(state):
                raise SystemExit(f"greet is still open: {state}")
            case NotRead(reason):
                raise SystemExit(f"wait refused ({reason.code}): {reason.detail}")


asyncio.run(main())
```

In a second terminal, with the same `DATABASE_URL`:

```bash
python producer.py
```

```text
hello, world
```

Each call returns an outcome. It does not raise for an expected failure.

| Call | Outcome | Meaning |
|------|---------|---------|
| `app.send` | `Sent(run)` | The send committed. `run` names the task run. |
| `app.send` | `NotSent(reason)` | Nothing was sent, and nothing will be. |
| `app.send` | `MaybeSent` | The send may have committed. `reason.retry` says the repair: the same call again when the send has a key, `app.repeat(maybe)` when it has none. |
| `app.wait` | `Completed(value)` | The task returned `Ok(value)`. |
| `app.wait` | `NotCompleted(reason)` | The run ended with no value and with no declared error: a system failure, a returned failed outcome (`FAILED_OUTCOME_RETURNED`), a cancel or a deadline. |
| `app.wait` | `StillOpen(state)` | `max_wait` passed and the run is still open. |
| `app.wait` | `NotRead(reason)` | The wait could not read. |

## Blocking Producer

`Horsies` is the blocking form of `AsyncHorsies`. It has the same calls without `await`. Use it in code that has no event loop.

```python title="blocking_producer.py"
import os
from datetime import timedelta

from horsies import Completed, Database, Err, Horsies, NotSent, Ok, Sent

from tasks import DEFINITIONS, GreetInput, greet

match Horsies.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
    case Ok(client):
        with client:
            match client.send(greet, GreetInput(name="sync")):
                case Sent(run):
                    match client.wait(run, max_wait=timedelta(seconds=30)):
                        case Completed(greeting):
                            print(greeting)
                        case other:
                            raise SystemExit(f"greet has no value: {other}")
                case NotSent(reason):
                    raise SystemExit(f"send refused ({reason.code}): {reason.detail}")
                case other:
                    raise SystemExit(f"send outcome unknown: {other}")
    case Err(error):
        raise SystemExit(f"invalid horsies config: {error.problems}")
```

## The Same Task in Other Clients

- TypeScript: [Getting Started (TypeScript)](/horsies/typescript/quick-start/getting-started/).
- Rust: [Getting Started (Rust)](/horsies/rust/quick-start/getting-started/).

## Next Steps

- [Running a Worker](/horsies/quick-start/running-a-worker/): the child processes of a worker and the command line.
- [First Graph](/horsies/quick-start/first-graph/): tasks wired into a graph.
- [First Durable Function](/horsies/quick-start/first-durable-function/): a function that waits for a signal and survives a restart.
- [Task Lifecycle](/horsies/concepts/task-lifecycle/): the states of a task run.
