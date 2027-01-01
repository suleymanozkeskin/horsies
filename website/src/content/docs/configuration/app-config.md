---
title: App Configuration
section: python
summary: The arguments of AsyncPerennial.create - definitions, database, worker, scheduler, app databases, telemetry, value codec, refuse_sends_and_starts and give_up_after - what create checks, and the commands perennial check and perennial check --live.
related: [broker-config, remote-postgres, ../workers/worker-architecture, ../quick-start/getting-started]
tags: [configuration, app, create, check, telemetry, codec]
---

# App Configuration

An app is one value of `AsyncPerennial`. `AsyncPerennial.create` builds it from plain configuration values. The blocking form `Perennial.create` takes the same arguments.

<!-- check: skip elided -- the call with every argument, not a program -->
```python
AsyncPerennial.create(
    definitions,
    database=Database(url=...),
    worker=Worker(...),
    scheduler=Scheduler(check_interval=timedelta(seconds=5)),
    app_databases=(AppDatabase(...),),
    telemetry=Telemetry(...),
    value_codec=MyCodec(),
    refuse_sends_and_starts=False,
    give_up_after=timedelta(seconds=5),
)
```

`create` returns `Ok(app)` or `Err(InvalidConfig)`. It starts no process. It reads the source files that declare the definitions, and no database. `error.problems` lists every problem at once, each with its code, its subject, its detail and its location in the source.

## Arguments

| Argument | Required | Meaning |
|----------|----------|---------|
| `definitions` | yes | The `Definitions` of the program: tasks, workflows, code schedules and the `Cluster` settings of the database. |
| `database` | yes | The Perennial database: `Database(url=...)`. See [Database Config](/perennial/configuration/broker-config/). |
| `worker` | no | The `Worker` that `app.serve()` and `perennial worker` run. An app without it sends, reads and operates, and it cannot serve. See [Worker Architecture](/perennial/workers/worker-architecture/), which lists the other settings of the `Worker` and the `WorkflowPolicy`. |
| `scheduler` | no | `Scheduler(check_interval=...)` runs the scheduler inside the worker: it fires the schedules of the code and of the database. With no `Scheduler` the worker fires none; when the definitions list a schedule, `perennial check` gives the finding `WORKER_HAS_NO_SCHEDULER`. `check_interval` is whole seconds, 1 to 60, default 1 s. A value outside that bound reports `VALUE_OUT_OF_BOUND` with the subject `scheduler`. A part of a second reports `DURATION_NOT_WHOLE_SECONDS`. |
| `app_databases` | no | Up to 64 `AppDatabase` values: separate application databases that hold an outbox. See [Send in Your Transaction](/perennial/operations/send-in-your-transaction/). |
| `telemetry` | no | `Telemetry(logs=, metrics=, otlp_trace_endpoint=)`. The default is text logs, no metrics and no traces. `metrics=MetricsEndpoint(port=9464)` serves the metrics and the health probes of the worker on `localhost`; `host="0.0.0.0"` serves them on every IPv4 address. `logs=LogFormat.JSON` writes one JSON object per line. |
| `value_codec` | no | A `ValueCodec` that encodes and decodes stored values (encryption, compression). Every process of the app must use the same codec. |
| `refuse_sends_and_starts` | no | `True` refuses every call that makes a run with `SENDS_AND_STARTS_TURNED_OFF`. It is for a rolling deploy. The default is `False`. |
| `give_up_after` | no | How long the library repeats a lost or failed write inside one call before it answers `Not...` or `Maybe...`. 0 or more: zero is one try. The default is 5 s. |

## What `create` Refuses

`create` refuses a configuration that cannot work. Each refusal is a `ConfigProblem` with a `CheckProblemCode`. Its `location` is a `SourceLocation(file, line, column)`, the place where you change the code, or a `NoSourceLocation(cause)`. `perennial check` prints the location and a suggested fix under each problem (see [CLI Reference](/perennial/cli/#perennial-check)). Examples:

| Code | Cause |
|------|-------|
| `DATABASE_URL_MALFORMED` | The URL does not start with `postgresql://` or `postgres://`. A driver suffix such as `postgresql+psycopg://` is refused. |
| `POOLER_SESSION_URL_EQUALS_DATABASE_URL` | `pooler_session_url` is the same as `url`. |
| `WORKER_HAS_NO_CHILD_PROCESSES` | The `Worker` has no child process group. |
| `WORKER_HAS_NO_SEAT_FOR_TASK_MODE` | A definition needs a mode that the `Worker` has no group for, and the `Worker` has no isolated group. |
| `WORKER_HAS_NO_DATABASE_STEP_CONNECTIONS` | A shared group has `database_step_connections=0`, and a workflow of the mode of the group runs a database step. |
| `WORKFLOW_POLICY_MISSING` | The definitions hold a workflow and the `Worker` has no `workflows=WorkflowPolicy(...)`. |
| `CLUSTER_CAP_WITH_PREFETCH` | `prefetch_buffer` and `Cluster.cluster_cap` are both set. |
| `VALUE_OUT_OF_BOUND` | A setting is outside its bound. The detail names the setting and the bound. |

## The Value Codec

`ValueCodec` has two methods, `encode(data: bytes, context: CodecContext) -> bytes` and `decode(data: bytes, context: CodecContext) -> bytes | None`. `context.role` is the kind of the value (`INPUT`, `OUTPUT`, `ERROR_DATA`, `SIGNAL_PAYLOAD`, `REPLY`, `PUBLISHED_VALUE`, `RECORDED_VALUE`, `OUTPUT_CHUNK`, `STORED_SCHEDULE_INPUT`, `KEY_TEXT`, `MATCH_KEY_TEXT`). `context.root` names the tree that owns the value (a task run, a workflow run, a schedule or a held call), so that one key per tree can protect it. `context.root.to_text()` is the same text in every client: a run id (`tr_...`, `wr_...`), `sc_` and the UUID of a schedule, or `hc_` and the UUID of a held call. A codec can store it as a key id.

When the codec raises, the call answers `VALUE_CODEC_REFUSED` with the type of the exception. The text of the exception can hold a part of the value, so it is only in the log (`perennial.codec`).

- A codec that raises gives `DeployError` with `VALUE_CODEC_REFUSED`.
- `decode` that returns `None` means that the key of the value was destroyed. The reader gets `ValueErased`.

## Check the Configuration

```bash
perennial check app:app
perennial check app:app --live
```

`perennial check` runs the checks of `create` and the static checks of the definitions: the graphs of the check inputs, retry policies, end hooks, run-limit keys and a scan of each body. It opens no database connection.

`perennial check app:app --live` also reads the database and the PostgreSQL server settings. It reports, for example, that no schema exists yet, that one worker needs more connections than the server allows, or that workers disagree on a task. See [Remote PostgreSQL](/perennial/configuration/remote-postgres/) for the server settings.

| Exit code | Meaning |
|-----------|---------|
| 0 | No problem and no finding. |
| 3 | The deployment refused the live check, for example a database with no schema. |
| 4 | A transient error. The same command may succeed later. |
| 6 | Importing the app failed. |
| 7 | Findings only. |
| 8 | At least one problem. |
| 9 | The deployment refused the live check for a cause that can pass: the disk of the server is full (`DATABASE_SERVER_DISK_FULL`). The same command may succeed later. |
| 64 | The command line is wrong. |
| 70 | A defect ended the check. |

A finding does not stop `create` or a worker. A static problem (a result of `perennial check` without `--live`) refuses `create`. A live problem is a result of `check --live`: it does not stop a worker, and it needs a decision.

## Example: Stop New Runs During a Deploy

`refuse_sends_and_starts=True` gives a producer that keeps running but makes no new runs. Reads, waits and operator calls still work.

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

`producer.py`:

```python title="producer.py"
import asyncio
import os

from perennial import AsyncPerennial, Database, Err, NotSent, Ok, Sent

from tasks import DEFINITIONS, ping


async def main() -> None:
    match AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        refuse_sends_and_starts=True,
    ):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.send(ping, "a"):
            case NotSent(reason):
                print(f"send refused: {reason.code.value}")
            case Sent():
                raise SystemExit("the send committed, but the app refuses sends")
            case other:
                raise SystemExit(f"unexpected outcome: {other}")


asyncio.run(main())
```

Output:

```text
send refused: SENDS_AND_STARTS_TURNED_OFF
```

## Next Steps

- [Database Config](/perennial/configuration/broker-config/)
- [Remote PostgreSQL](/perennial/configuration/remote-postgres/)
- [Retention](/perennial/configuration/retention-config/)
