---
title: Send from an HTTP Route
section: python
summary: A FastAPI service that sends a task from a route and answers 202 with the run id, takes an idempotency key from the request, maps a refusal to an HTTP status by what must change before a retry can work, and reads the state of a run by its id.
related: [async-frameworks, ../quick-start/getting-started, ../tasks/sending-tasks, ../workers/worker-architecture]
tags: [guides, http, fastapi, send, idempotency, 202]
---

# Send from an HTTP Route

A route that starts work must not wait for the work. It sends the task, answers `202 Accepted` with the run id, and the caller asks for the result later. A failed send becomes an HTTP status. The route never hides it.

The example is a FastAPI service with three routes:

| Route | Does |
|-------|------|
| `POST /welcome/{address}` | Sends a task, answers 202 with the run id. |
| `POST /charge/{invoice_id}` | Sends a keyed task. The `Idempotency-Key` header is the key. A repeated request gives the same run. |
| `GET /runs/{run_id}` | Reads the state of a run by its id. |

## The Service

`tasks.py`:

```python title="tasks.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, TaskResult


@dataclass(frozen=True)
class WelcomeInput:
    address: str


@dataclass(frozen=True)
class ChargeInput:
    invoice_id: str
    cents: int


@perennial.task("send_welcome", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def send_welcome(attempt: AsyncAttempt, input: WelcomeInput) -> TaskResult[str]:
    return Ok(f"welcome sent to {input.address}")


@perennial.task("charge", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def charge(attempt: AsyncAttempt, input: ChargeInput) -> TaskResult[str]:
    return Ok(f"charged {input.cents} for {input.invoice_id}")


DEFINITIONS = Definitions(tasks=(send_welcome, charge))
```

`app.py` is the app of the worker (`perennial worker app:app`):

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "web-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=10)),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

`service.py`:

```python title="service.py"
import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse

from perennial import (
    AlreadySent,
    AsyncPerennial,
    Database,
    Err,
    Found,
    KeyConflict,
    MaybeKeyedSent,
    MaybeSent,
    NotRead,
    NotSent,
    Ok,
    Once,
    Reason,
    RetryCondition,
    Sent,
    TaskRunId,
    TaskRunRef,
)

from tasks import DEFINITIONS, ChargeInput, WelcomeInput, charge, send_welcome


def status_for(reason: Reason) -> int:
    """The HTTP status that follows what must change before a second try can work."""
    match reason.retry:
        case RetryCondition.AFTER_CALL_CHANGE:
            return 400
        case RetryCondition.NEVER:
            return 410
        case RetryCondition.AFTER_TARGET_STATE_CHANGE:
            return 409
        case RetryCondition.ONLY_AS_REPEAT | RetryCondition.RECONCILE_BY_IDS:
            return 202
        case (
            RetryCondition.LATER
            | RetryCondition.SAME_CALL_AGAIN
            | RetryCondition.SAME_CALL_READS_THE_STATE
            | RetryCondition.AFTER_DEPLOYMENT_CHANGE
            | RetryCondition.AFTER_CALLER_TRANSACTION_RESTART
        ):
            return 503


@asynccontextmanager
async def lifespan(api: FastAPI) -> AsyncGenerator[None]:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")
    async with app:
        api.state.perennial = app
        yield


api = FastAPI(lifespan=lifespan)


@api.post("/welcome/{address}", status_code=202)
async def welcome(address: str) -> dict[str, str]:
    app: AsyncPerennial = api.state.perennial
    match await app.send(send_welcome, WelcomeInput(address)):
        case Sent(run):
            return {"run_id": run.id.to_text()}
        case NotSent(reason):
            raise HTTPException(status_code=status_for(reason), detail=reason.code.value)
        case MaybeSent() as maybe:
            match await app.repeat(maybe):
                case Sent(run):
                    return {"run_id": run.id.to_text()}
                case NotSent(reason):
                    raise HTTPException(status_code=status_for(reason), detail=reason.code.value)
                case MaybeSent() as still:
                    return {"run_id": still.run.id.to_text(), "status": "not confirmed yet"}


@api.post("/charge/{invoice_id}")
async def charge_once(invoice_id: str, cents: int, idempotency_key: str = Header()) -> JSONResponse:
    app: AsyncPerennial = api.state.perennial
    key = Once(f"charge-{idempotency_key}", keep=timedelta(days=1))
    match await app.send_keyed(charge, ChargeInput(invoice_id, cents), key=key):
        case Sent(run):
            return JSONResponse({"run_id": run.id.to_text()}, status_code=202)
        case AlreadySent(run):
            return JSONResponse({"run_id": run.id.to_text()}, status_code=200)
        case KeyConflict(other):
            return JSONResponse({"error": "the key names a run with another input", "run_id": other.id.to_text()}, status_code=409)
        case NotSent(reason):
            raise HTTPException(status_code=status_for(reason), detail=reason.code.value)
        case MaybeKeyedSent() as maybe:
            return JSONResponse({"run_id": maybe.run.id.to_text(), "status": "not confirmed yet"}, status_code=202)


@api.get("/runs/{run_id}")
async def read_run(run_id: str) -> dict[str, str]:
    app: AsyncPerennial = api.state.perennial
    match TaskRunId.parse(run_id):
        case Ok(parsed):
            run = TaskRunRef.of_id(parsed)
        case Err(error):
            raise HTTPException(status_code=400, detail=error.detail)
    match await app.state(run):
        case Found(state):
            return {"state": str(state.state), "task": state.task_name}
        case NotRead(reason):
            raise HTTPException(status_code=status_for(reason), detail=reason.code.value)
```

## What Each Outcome Means for the Route

`app.send` gives one of three outcomes.

| Outcome | The route answers |
|---------|-------------------|
| `Sent(run)` | 202 with `run.id.to_text()`. The run exists. |
| `NotSent(reason)` | The status that `reason.retry` says (see the table below). Nothing was sent, and nothing will be. |
| `MaybeSent` | The send may have committed. The route calls `app.repeat(maybe)` before it answers: only a repeat repairs a send with no key, and the run id alone cannot, because no run has that id when the send did not commit. When the reply of the repeat is lost too, the route answers 202 with the run id and a note. |
| `MaybeKeyedSent` | 202 with the run id and a note. The send may have committed. The same call again or `app.repeat(maybe)` repairs it. `app.repeat(maybe)` keeps the ids of the first call. The same call again gives the run that the key names, and its id can differ from `maybe.run.id`. |

`reason.retry` says what must change before a second try can work. The route maps it to a status, so a new reason gets its answer without a change in the route:

| `RetryCondition` | Status | Meaning |
|------------------|--------|---------|
| `AFTER_CALL_CHANGE` | 400 | The call is wrong. |
| `NEVER` | 410 | The target is gone for good. |
| `AFTER_TARGET_STATE_CHANGE` | 409 | Not now: the target must change first (for example `RUN_LIMIT_FULL`). |
| `ONLY_AS_REPEAT`, `RECONCILE_BY_IDS` | 202 | The call may have happened, and the same request again is not safe. |
| `LATER`, `SAME_CALL_AGAIN`, `SAME_CALL_READS_THE_STATE`, `AFTER_DEPLOYMENT_CHANGE`, `AFTER_CALLER_TRANSACTION_RESTART` | 503 | The same request again is safe, and later it can work. |

## The Idempotency Key

`app.send_keyed(task, input, key=Once(key_text, keep=timedelta(days=1)))` makes one run for one key. The key is 1 to 255 bytes and has no NUL character (`TEXT_HAS_NUL`). While the run is open, and for `keep` after its end, the same key, the same input and the same options (`queue`, `priority`, `delay`, `start_by`, `retention`) give the existing run: `AlreadySent(run)`. Another input or another option gives `KeyConflict(run)`. Give `delay` as a `timedelta`, and `start_by` as `FirstAttempt(timedelta(...))` or `EveryAttempt(timedelta(...))`: a `datetime` from the clock differs in each call.

The route answers 202 for a new run, 200 for a repeated request and 409 for a key that names another input.

## Run the Service

With the worker running, `try_service.py` calls the service in process with the FastAPI test client:

<!-- check: skip partial -- no Perennial call; the types of the FastAPI test client need httpx2, which the project does not use -->
```python title="try_service.py"
from fastapi.testclient import TestClient

from service import api

with TestClient(api) as client:
    first = client.post("/welcome/ada@example.com")
    print(first.status_code, sorted(first.json()))
    paid = client.post("/charge/inv-7", params={"cents": 1200}, headers={"Idempotency-Key": "k-1"})
    print(paid.status_code)
    again = client.post("/charge/inv-7", params={"cents": 1200}, headers={"Idempotency-Key": "k-1"})
    print(again.status_code, again.json() == paid.json())
    clash = client.post("/charge/inv-7", params={"cents": 9999}, headers={"Idempotency-Key": "k-1"})
    print(clash.status_code)
    print(client.get(f"/runs/{paid.json()['run_id']}").json())
    print(client.get("/runs/not-a-run-id").status_code)
```

Output:

```text
202 ['run_id']
202
200 True
409
{'state': 'ENDED COMPLETED', 'task': 'charge'}
400
```

The service needs the `web` extra: `pip install "perennial-engine[web]"` installs FastAPI and uvicorn. Run it with `uvicorn service:api`. The test client of FastAPI also needs `httpx`.

## Next Steps

- [Async Frameworks](/perennial/guides/async-frameworks/)
- [Sending Tasks](/perennial/tasks/sending-tasks/)
