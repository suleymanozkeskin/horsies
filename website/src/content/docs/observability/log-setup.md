---
title: Log Setup
section: python
summary: Write the records of the core and of your task bodies as JSON lines with Python logging, and put the task run and the attempt on the records of a task body.
related: [logs, tracing, overview]
tags: [observability, logging, json, setup]
---

# Log Setup

Configure Python `logging` in a module that the worker and its children import. The worker parent and each task child import the app, so a call at the top of `app.py` configures every process of the worker.

## Write JSON Lines

`logsetup.py` formats each record as one JSON object. It has the keys `ts`, `level`, `logger`, `message` and `process`, and one key for each correlation field of [Logs](/perennial/observability/logs/). A key that a record does not carry is `null`. With `LogFormat.TEXT` (the default) the records of the core reach Python `logging`, and this formatter writes them with the records of your task bodies. With `Telemetry(logs=LogFormat.JSON)` the core writes its own records as JSON lines with the same keys and `exc`, and only the records of your code reach Python `logging` and this formatter.

`logsetup.py`:

```python title="logsetup.py"
import json
import logging
import sys

CORRELATION_FIELDS = (
    "workflow_run_id",
    "step_seq",
    "wake_up_generation",
    "task_run_id",
    "attempt",
    "worker_id",
    "trace_id",
    "span_id",
)


class JsonLines(logging.Formatter):
    """One JSON object per record. A correlation field that a record does not carry is null."""

    def format(self, record: logging.LogRecord) -> str:
        line: dict[str, object] = {
            "ts": self.formatTime(record),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "process": record.process,
        }
        for name in CORRELATION_FIELDS:
            line[name] = getattr(record, name, None)
        return json.dumps(line)


def configure_json_logs() -> None:
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(JsonLines())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)
```

## Put the Task Run on Your Records

`tasks.py` logs with the task run and the attempt in `extra`:

`tasks.py`:

```python title="tasks.py"
import logging
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, TaskResult

LOG = logging.getLogger("billing")


@dataclass(frozen=True)
class Invoice:
    number: int


@perennial.task("charge", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def charge(attempt: AsyncAttempt, input: Invoice) -> TaskResult[int]:
    LOG.info(
        "charging invoice %s",
        input.number,
        extra={"task_run_id": attempt.run_id.to_text(), "attempt": attempt.number},
    )
    return Ok(input.number)


DEFINITIONS = Definitions(tasks=(charge,))
```

`app.py` calls `configure_json_logs()` before it builds the app:

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from logsetup import configure_json_logs
from tasks import DEFINITIONS

configure_json_logs()

WORKER = Worker(
    "log-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

`producer.py` sends one task and waits for it:

`producer.py`:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from perennial import AsyncPerennial, Completed, Database, Err, Ok, Sent

from tasks import DEFINITIONS, Invoice, charge


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.send(charge, Invoice(number=7)):
            case Sent(run):
                print(f"sent {run.id.to_text()}")
            case other:
                raise SystemExit(f"send did not commit: {other}")
        match await app.wait(run, max_wait=timedelta(seconds=30)):
            case Completed(value):
                print(f"completed with {value}")
            case other:
                raise SystemExit(f"charge did not complete: {other}")


asyncio.run(main())
```

Run the worker and the producer:

```bash
perennial worker app:app
python producer.py
```

```text
sent tr_AQEBoomLujVwAJySBpDMJO7haVe6yg
completed with 7
```

The worker writes its records to stderr. The start of the worker writes other records before these two lines. The first line is a record of the core. The second is the record of the task body, from the task child. The ids and the times differ in each run:

```text
{"ts": "2026-12-18 15:25:56,765", "level": "INFO", "logger": "perennial.worker", "message": "worker child processes ready: 1/1", "process": 54475, "workflow_run_id": null, "step_seq": null, "wake_up_generation": null, "task_run_id": null, "attempt": null, "worker_id": null, "trace_id": null, "span_id": null}
{"ts": "2026-12-18 15:26:05,529", "level": "INFO", "logger": "billing", "message": "charging invoice 7", "process": 54567, "workflow_run_id": null, "step_seq": null, "wake_up_generation": null, "task_run_id": "tr_AQEBoomLujVwAJySBpDMJO7haVe6yg", "attempt": 1, "worker_id": null, "trace_id": null, "span_id": null}
```

- `process` is the process id. It tells the worker parent from a task child.
- `attempt.run_id.to_text()` is the text form of the task run id, the same text that `run.id.to_text()` gives to the sender. The core writes `task_run_id` in the same form, so one log query finds the records of the core and of your task body.
- The `extra` keys `task_run_id` and `attempt` are two of the correlation fields that the core names. See [Logs](/perennial/observability/logs/).
- The level of the root logger decides which records of the core appear. `INFO` shows the records of the start of the worker.
