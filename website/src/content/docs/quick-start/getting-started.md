---
title: Getting Started
section: python
summary: Install Perennial, define one task, run a worker, and send the task from a producer.
related: [running-a-worker, first-graph, first-durable-function, ../concepts/task-lifecycle]
tags: [quickstart, installation, tutorial, task, worker]
---

# Getting Started

This page builds a program with one task. The program has three files. `tasks.py` defines the task. `app.py` builds the app of the worker. `producer.py` sends the task and waits for its result.

## Prerequisites

- PostgreSQL 16 to 18. An empty database is enough. The first worker installs the schema. Older servers are refused with `DATABASE_SERVER_VERSION_UNSUPPORTED`.
- Python 3.13 or later.
- No libpq. The core of Perennial opens every connection of Perennial itself. See [psycopg and libpq](/perennial/configuration/broker-connections/#psycopg-and-libpq).

## Install

```bash
uv add "perennial-engine~=0.10.0"
```

The range takes each patch release of 0.10 and no other minor release. A minor release can break your code. See [Versions and Breaking Changes](/perennial/operations/versions-and-breaking-changes/).

Prebuilt wheels exist for Linux x86_64 and aarch64 (`manylinux_2_28`) and macOS arm64. On other platforms, pip and uv build Perennial from the source distribution. The build needs a Rust toolchain and a C compiler.

Importing `perennial` starts no thread and opens no database connection.

## 1. Define the Task

`tasks.py`:

```python title="tasks.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, TaskResult


@dataclass(frozen=True)
class GreetInput:
    name: str


@perennial.task("greet", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def greet(attempt: AsyncAttempt, input: GreetInput) -> TaskResult[str]:
    return Ok(f"hello, {input.name}")


DEFINITIONS = Definitions(tasks=(greet,))
```

- `@perennial.task` takes three required arguments: the name of the task, `execution` and `timeout`. The name `greet` is the name that the database stores.
- `Execution.SHARED` runs the task on a seat in a shared child process. An `async def` body gets an async seat. A `def` body gets a thread seat. `Execution.ISOLATED` runs the task in a child process that runs one task at a time. See [Choosing an Execution Mode](/perennial/workers/execution-modes/).
- `timeout` is from 1 second to 49.7 days.
- The body takes the attempt and one input value. The input is a dataclass. The type of the input and the type of the result are the contract of the task. Perennial holds every value to them.
- `attempt` holds facts of this attempt: `attempt.number`, `attempt.fencing_token` and `attempt.operation_key`.
- The body returns `Ok(value)`. A task with a declared error returns `Err(error)` as well. `TaskResult[str]` declares no error.
- `Definitions` is the registry of the program. Each definition that a process runs or sends belongs in it.

## 2. Build the App of the Worker

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(
        count=1,
        seats_per_process=8,
        max_drain_time=timedelta(seconds=30),
    ),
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

- `AsyncPerennial.create` returns `Ok(app)` or `Err(InvalidConfig)`. `error.problems` lists each problem with its code, its subject, its detail and its place in the code. It opens no connection.
- `Worker` describes the child processes of the worker. This worker starts one shared child process with 8 async seats. See [Running a Worker](/perennial/quick-start/running-a-worker/).
- An app without `worker=` can send and read but cannot serve.
- The module-level name `app` is what the command line loads: `app:app`.

## 3. Check the App

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
perennial check app:app
```

```text
check passed: 1 definitions, 0 builders
[DEFAULT] queue (task greet): default (priority 50)
[DEFAULT] retry (task greet): none (at most one attempt)
[DEFAULT] retention (task greet): 7 days
[DEFAULT] cancel_grace (task greet): 5 s
[DEFAULT] output_limit (task greet): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
```

`perennial check` validates the definitions without a database connection. It prints one `[DEFAULT]` line for each option that a definition does not set, and one `[WORKER]` line with the recovery times of the worker. The exit code is 0 for no finding, 7 for findings only, and 8 for a problem. `perennial check app:app --live` also reads the database and its server settings. A database with no schema gives the exit code 3 until a worker has installed the schema.

## 4. Run the Worker

```bash
perennial worker app:app
```

The worker installs the schema if the database has none, registers the definitions, starts its child processes and claims tasks. It runs until it gets `SIGINT` or `SIGTERM`. Then it drains and prints `worker stopped (STOP_SIGNAL)` with the time.

A new database refuses each send until a worker with the task has started: with `DATABASE_SCHEMA_OBJECT_MISSING` or `TASK_NOT_REGISTERED` before the start, and with `ID_RANGE_NOT_OPEN` during it. A refused send wrote nothing. So a program that starts its worker and sends at once can repeat the send until it answers `Sent`. A program that waits first reads `app.ops.health()`: the worker is ready for sends when its entry is a `WorkerFacts` and the check `FUTURE_ID_RANGES` passes. See [Health Reads](/perennial/monitoring/health-reads/).

## 5. Send the Task and Wait

`producer.py`:

```python title="producer.py"
import asyncio
from datetime import timedelta

from perennial import Completed, Sent

from app import app
from tasks import GreetInput, greet


async def main() -> None:
    async with app:
        match await app.send(greet, GreetInput(name="world")):
            case Sent(run):
                pass
            case other:
                raise SystemExit(f"greet was not sent: {other}")

        match await app.wait(run, max_wait=timedelta(seconds=30)):
            case Completed(greeting):
                print(greeting)
            case other:
                raise SystemExit(f"greet has no value: {other}")


asyncio.run(main())
```

The producer uses the app of `app.py`. An app with a `worker=` also sends and reads; only `perennial worker` starts its child processes.

In a second terminal, with the same `DATABASE_URL`:

```bash
python producer.py
```

```text
hello, world
```

Each call returns an outcome. It does not raise for an expected failure. The program stops at each outcome that is not the success. A program that repairs a failure matches the outcomes of this table:

| Call | Outcome | Meaning |
|------|---------|---------|
| `app.send` | `Sent(run)` | The send committed. `run` names the task run. |
| `app.send` | `NotSent(reason)` | Nothing was sent, and nothing will be. |
| `app.send` | `MaybeSent` | The send may have committed. Call `app.repeat(maybe)`. (`app.send_keyed` gives `MaybeKeyedSent`: make the same call again.) |
| `app.wait` | `Completed(value)` | The task returned `Ok(value)`. |
| `app.wait` | `NotCompleted(reason)` | The run ended with no value and with no declared error: a failure with a code of Perennial (`BuiltInFailure`), a returned failed outcome (`FAILED_OUTCOME_RETURNED`), a cancel or a deadline. |
| `app.wait` | `StillOpen(state)` | `max_wait` passed and the run is still open. |
| `app.wait` | `NotRead(reason)` | The wait could not read. |

## Blocking Producer

`Perennial` is the blocking form of `AsyncPerennial`. It has the same calls without `await`. Use it in code that has no event loop.

```python title="blocking_producer.py"
import os
from datetime import timedelta

from perennial import Completed, Database, Err, Perennial, Ok, Sent

from tasks import DEFINITIONS, GreetInput, greet

match Perennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
    case Ok(client):
        with client:
            match client.send(greet, GreetInput(name="sync")):
                case Sent(run):
                    match client.wait(run, max_wait=timedelta(seconds=30)):
                        case Completed(greeting):
                            print(greeting)
                        case other:
                            raise SystemExit(f"greet has no value: {other}")
                case other:
                    raise SystemExit(f"greet was not sent: {other}")
    case Err(error):
        raise SystemExit(f"invalid Perennial config: {error.problems}")
```

## The Same Task in Other Clients

- TypeScript: [Getting Started (TypeScript)](/perennial/typescript/quick-start/getting-started/).
- Rust: [Getting Started (Rust)](/perennial/rust/quick-start/getting-started/).

## Next Steps

- [Running a Worker](/perennial/quick-start/running-a-worker/): the child processes of a worker and the command line.
- [First Graph](/perennial/quick-start/first-graph/): tasks wired into a graph.
- [First Durable Function](/perennial/quick-start/first-durable-function/): a function that waits for a signal and survives a restart.
- [Task Lifecycle](/perennial/concepts/task-lifecycle/): the states of a task run.
