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

Start a PostgreSQL 18 server with a database `perennial` in Docker:

```bash
docker run -d --name perennial-pg -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=perennial postgres:18
```

On a PostgreSQL server that runs already, `createdb perennial` makes the database. An existing database works too: the role of the URL needs the right `CREATE` on it. See [Rights of the Database Role](/perennial/configuration/database-tls-and-rights/#rights-of-the-database-role).

## Install

```bash
uv init --python 3.13 perennial-start
cd perennial-start
uv add "perennial-engine~=0.10.0"
```

`uv add` installs Perennial into the `.venv` folder of the project. Run each command of this page with `uv run`, for example `uv run perennial worker app:build_app`. With pip, make and activate a virtual environment first (`python3.13 -m venv .venv`, then `source .venv/bin/activate`, then `pip install "perennial-engine~=0.10.0"`). The commands then run without `uv run`.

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
import logging
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, InvalidConfig, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(
        count=1,
        seats_per_process=8,
        max_drain_time=timedelta(seconds=30),
    ),
)


def build_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    return AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
    )
```

- `AsyncPerennial.create` returns `Ok(app)` or `Err(InvalidConfig)`. `error.problems` lists each problem with its code, its subject, its detail and its place in the code. It opens no connection.
- `Worker` describes the child processes of the worker. This worker starts one shared child process with 8 async seats. See [Running a Worker](/perennial/quick-start/running-a-worker/).
- An app without `worker=` can send and read but cannot serve.
- The command line loads the function `build_app`: `app:build_app`. It calls the function with no argument. When the configuration is refused, the command prints each problem with its place and its fix. Each child process of the worker calls the function too.
- `logging.basicConfig` shows the INFO records of Perennial. The worker and each of its child processes import `app.py`, so this line sets up the logs of every process. See [Log Setup](/perennial/observability/log-setup/).

## 3. Check the App

```bash
export DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial
uv run perennial check app:build_app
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

`perennial check` validates the definitions without a database connection. It prints one `[DEFAULT]` line for each option that a definition does not set, and one `[WORKER]` line with the recovery times of the worker. The exit code is 0 for no finding, 7 for findings only, and 8 for a problem. `uv run perennial check app:build_app --live` also reads the database and its server settings. A database with no schema gives the exit code 3 until a worker has installed the schema.

## 4. Run the Worker

```bash
uv run perennial worker app:build_app
```

The worker installs the schema if the database has none, registers the definitions, starts its child processes and claims tasks. When its child processes run, it logs this record:

```text
INFO perennial.worker: worker child processes ready: 1/1
```

Then send the task (step 5). Another record of the start names the stop time of the worker (`worker boot: a graceful stop takes at most ... s`): a process supervisor must give the worker at least that time. See [Deploy Checklist](/perennial/operations/deploy-checklist/).

The worker runs until it gets `SIGINT` (Ctrl+C) or `SIGTERM`. Then it drains and prints `worker stopped (STOP_SIGNAL)` with the time.

A send before the start of a worker is refused and writes nothing. [Health Reads](/perennial/monitoring/health-reads/) names the codes, and the read `app.ops.health()` that shows when a worker is ready for sends.

## 5. Send the Task and Wait

`producer.py`:

```python title="producer.py"
import asyncio
from datetime import timedelta

from perennial import AsyncPerennial, Completed, Err, Ok, Sent

from app import build_app
from tasks import GreetInput, greet


async def greet_world(app: AsyncPerennial) -> None:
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


async def main() -> None:
    match build_app():
        case Ok(app):
            async with app:
                await greet_world(app)
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


asyncio.run(main())
```

The producer calls `build_app` of `app.py` and matches on its result. An app with a `worker=` also sends and reads; only `perennial worker` starts its child processes.

In a second terminal, in the same folder and with the same `DATABASE_URL`:

```bash
uv run python producer.py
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

- [First Graph](/perennial/quick-start/first-graph/): tasks wired into a graph.
- [First Durable Function](/perennial/quick-start/first-durable-function/): a function that waits for a signal and survives a restart.
- [Running a Worker](/perennial/quick-start/running-a-worker/): the child processes of a worker and the command line.
- [Web UI Mount](/perennial/monitoring/web-ui-mount/): see your runs in a browser.
- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
- [Task Lifecycle](/perennial/concepts/task-lifecycle/): the states of a task run.
