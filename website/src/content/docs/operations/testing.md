---
title: Testing
section: python
summary: TestRuntime runs the definitions of the app in the test process on a real PostgreSQL test database, with a clock that the test moves and calls that make a worker crash, so that retries, delays and recovery are tested without a worker process.
related: [../quick-start/getting-started, ../workers/heartbeats-recovery, ../tasks/retry-policy]
tags: [testing, test runtime, clock, crash, recovery]
---

# Testing

`TestRuntime` runs the definitions of an app inside the test process. It uses the same engine, the same schema and the same PostgreSQL as production. It starts no worker process. The test decides when work runs, and it owns the clock.

## What It Gives

| Member | Does |
|--------|------|
| `TestRuntime.create(definitions, url=, wake_up_crash_limit=3, give_up_after=)` | Makes a fresh schema in the test database at `url` and registers the definitions. `wake_up_crash_limit` is 1 to 1,000. `give_up_after` is how long the calls of the app repeat a lost or failed database call: 0 or more, 5 s by default. Zero is one try. |
| `runtime.app` | The `AsyncPerennial` app. Send, start, signal, wait and read through it. |
| `runtime.run_until_idle(max_items=)` | Runs every item that is due (an attempt, a wake-up, a timer, a schedule fire) until none is due, and gives the number of steps. `max_items` is 1 to 1,000,000. `Err(ItemLimitReached)` when the limit passes first. |
| `runtime.run_next()` | Runs one due item. `Ok(False)` means that nothing was due. |
| `runtime.clock.advance(by)` | Moves the database clock by `by` (above zero) and gives the new time. Due timers fire at the next step. |
| `runtime.clock.now()` | The clock of the runtime. |
| `runtime.crash_at(point)` | The next pass of the engine that reaches `point` dies as a process crash would. A fresh worker recovers. |
| `runtime.lose_worker()` | Loses the worker with its claims. The next step recovers as a new worker. |
| `runtime.lose_next_reply(call)` | The next call of that name commits and loses its reply. The library repeats the call inside itself, so the caller sees the committed answer. This holds for a call of the app of the runtime. A call of an attempt answers its lost reply form, and a call in your own transaction gives `CallerTransactionFailed`. |
| `runtime.lose_reply_until_give_up(call)` | The next call of that name commits and every reply is lost until `give_up_after` passes. The caller sees the `Maybe...` outcome of a write, and the transient error of a read. |
| `runtime.with_body(task, stand_in)` | Replaces the body of a task (or of a database step task) in this runtime. |
| `async with runtime:` | Drops the test schema and closes the connections at the end of the block. `runtime.close()` does the same. |

A fault that you arm must happen. When a crash point was never reached, when an armed call lost no reply, or when a second armed crash point took the place of one that had not happened, the end of the runtime raises a `PerennialDefect` that names the fault. Such a test would pass and prove nothing. Each armed lost reply stands for one call: arm `CallName.SEND` twice, and the next two calls lose a reply. Arm it again before each later call of the same name; then a call that lost no reply leaves an arm, and the end reports it. A test that failed before the armed work keeps its own exception, and the fault is one line on stderr.

`create` refuses a production schema (`TEST_DATABASE_IS_PRODUCTION`) and a test database that another live runtime holds (`TEST_DATABASE_IN_USE`). The other runtime frees the database when it ends: wait for it, or give each parallel test run a database of its own.

A jump over more than one due time is an outage of the fleet: nothing ran between, and the next step sees every time as passed. A jump of three hours over a wait of one hour and a run deadline of two hours ends the run by its deadline. To see each time answered in its turn, move the clock in parts and run the due items after each part.

`CrashPoint` names the points where a pass can die: `AFTER_SEND_COMMIT`, `AFTER_CLAIM_COMMIT`, `AFTER_BEGIN_COMMIT`, `CHILD_PROCESS_DIES_IN_BODY`, `BEFORE_END_COMMIT`, `AFTER_END_COMMIT`, `AFTER_WAKE_UP_CLAIM_COMMIT`, `AFTER_WAKE_UP_BEGIN_COMMIT`, `CHILD_PROCESS_DIES_IN_WAKE_UP`, `BEFORE_WAKE_UP_SLICE_COMMIT`, `AFTER_WAKE_UP_SLICE_COMMIT`, `AFTER_FRONTIER_COMMIT`, `AFTER_RECORDED_CALL_COMMIT` (a call of a durable body on another run), `BEFORE_DATABASE_STEP_COMMIT`, `AFTER_SEGMENT_COMMIT` (a durable run moved to its next segment), `AFTER_QUARANTINE_COMMIT`, `AFTER_RUN_END_BEFORE_NOTICE`.

## Test the Work of a Body With No Runtime

`TestRuntime` runs a body as a worker does, so it needs a test database. A test of the work of a body alone needs no runtime and no database:

1. Write the work as a plain function of the input. It returns `Ok(...)` or `Err(...)`, and its return type names only these two: `Ok[str] | Err[InvoiceNumberEmpty]`.
2. Write the body so that it calls this function.
3. Test the function.

A test cannot call the body itself with no runtime. The body takes an `AsyncAttempt` (or an `Attempt`), and these classes have no public constructor: only a worker and the test runtime make them. Test a body that reads its attempt (`attempt.number`, `attempt.operation_key`, `attempt.app`) with `TestRuntime`. In such a test, `runtime.with_body(task, stand_in)` replaces the body of another task, for example one that calls an outside system.

`invoices.py`:

```python title="invoices.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Err, Execution, Ok, TaskResult


@dataclass(frozen=True)
class Invoice:
    number: str


class InvoiceNumberEmpty(perennial.Error, code="INVOICE_NUMBER_EMPTY"):
    pass


def invoice_text(input: Invoice) -> Ok[str] | Err[InvoiceNumberEmpty]:
    if not input.number:
        return Err(InvoiceNumberEmpty())
    return Ok(f"invoice {input.number}")


@perennial.task("issue_invoice", execution=Execution.SHARED, timeout=timedelta(seconds=30))
async def issue_invoice(attempt: AsyncAttempt, input: Invoice) -> TaskResult[str, InvoiceNumberEmpty]:
    return invoice_text(input)


DEFINITIONS = Definitions(tasks=(issue_invoice,))
```

`test_invoices.py`:

```python title="test_invoices.py"
from perennial import Err, Ok

from invoices import Invoice, InvoiceNumberEmpty, invoice_text


def test_invoice_text() -> None:
    match invoice_text(Invoice("A-1")):
        case Ok(text):
            assert text == "invoice A-1", text
        case Err(error):
            raise AssertionError(f"expected Ok, got {error}")
    match invoice_text(Invoice("")):
        case Err(InvoiceNumberEmpty()):
            pass
        case other:
            raise AssertionError(f"expected InvoiceNumberEmpty, got {other}")
```

## A Schema for a Database That Lives Longer Than One Test

`TestRuntime.create` makes a fresh schema, and the end of `async with runtime:` (or `runtime.close()`) drops it. So the schema of a test runtime lives for one test block.

For a database that must keep its schema between tests, start a worker of the app once (`perennial worker app:app`), and stop it after it has started. Only a worker installs the schema and registers the definitions. No command installs the schema alone: [issue #3120](https://github.com/suleymanozkeskin/perennial/issues/3120) tracks one. `TestRuntime.create` refuses a database whose schema a worker installed (`TEST_DATABASE_IS_PRODUCTION`): give the test runtime a database of its own.

## Example

The task `issue_invoice` retries once after its child process crashed. A policy that retries a crash must also name `PROCESS_LOSS_CODES` (`CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES`). The three tests send the task and wait, send it with a delay and move the clock, and make the child process die in the body.

`tasks.py`:

```python title="tasks.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, BuiltInCode, Definitions, Execution, Ok, PROCESS_LOSS_CODES, Retry, TaskResult


@dataclass(frozen=True)
class Invoice:
    number: str


@perennial.task(
    "issue_invoice",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS, *PROCESS_LOSS_CODES)),
)
async def issue_invoice(attempt: AsyncAttempt, input: Invoice) -> TaskResult[str]:
    return Ok(f"invoice {input.number}, attempt {attempt.number}")


DEFINITIONS = Definitions(tasks=(issue_invoice,))
```

`run_tests.py`:

```python title="run_tests.py"
import asyncio
import os
from datetime import timedelta

from perennial import (
    Completed,
    CrashPoint,
    Err,
    Ok,
    Sent,
    StillOpen,
    TestRuntime,
)

from tasks import DEFINITIONS, Invoice, issue_invoice

TEST_DATABASE_URL = os.environ["PERENNIAL_TEST_DATABASE_URL"]


async def test_send_runs_to_completion() -> None:
    match await TestRuntime.create(DEFINITIONS, url=TEST_DATABASE_URL):
        case Ok(runtime):
            pass
        case Err(error):
            raise SystemExit(f"test runtime refused: {error.code}")

    async with runtime:
        match await runtime.app.send(issue_invoice, Invoice("A-1")):
            case Sent(run):
                pass
            case other:
                raise SystemExit(f"send failed: {other}")

        assert isinstance(await runtime.run_until_idle(max_items=100), Ok)
        match await runtime.app.wait(run, max_wait=timedelta(seconds=5)):
            case Completed(value):
                assert value == "invoice A-1, attempt 1", value
            case other:
                raise AssertionError(f"expected Completed, got {other}")


async def test_delayed_send_waits_for_the_clock() -> None:
    match await TestRuntime.create(DEFINITIONS, url=TEST_DATABASE_URL):
        case Ok(runtime):
            pass
        case Err(error):
            raise SystemExit(f"test runtime refused: {error.code}")

    async with runtime:
        match await runtime.app.send(issue_invoice, Invoice("A-2"), delay=timedelta(hours=1)):
            case Sent(run):
                pass
            case other:
                raise SystemExit(f"send failed: {other}")

        assert isinstance(await runtime.run_until_idle(max_items=100), Ok)
        assert isinstance(await runtime.app.wait(run, max_wait=timedelta(seconds=1)), StillOpen)

        assert isinstance(await runtime.clock.advance(timedelta(hours=1)), Ok)
        assert isinstance(await runtime.run_until_idle(max_items=100), Ok)
        match await runtime.app.wait(run, max_wait=timedelta(seconds=5)):
            case Completed(value):
                assert value == "invoice A-2, attempt 1", value
            case other:
                raise AssertionError(f"expected Completed, got {other}")


async def test_a_crash_in_the_body_is_retried() -> None:
    match await TestRuntime.create(DEFINITIONS, url=TEST_DATABASE_URL):
        case Ok(runtime):
            pass
        case Err(error):
            raise SystemExit(f"test runtime refused: {error.code}")

    async with runtime:
        runtime.crash_at(CrashPoint.CHILD_PROCESS_DIES_IN_BODY)
        match await runtime.app.send(issue_invoice, Invoice("A-3")):
            case Sent(run):
                pass
            case other:
                raise SystemExit(f"send failed: {other}")

        assert isinstance(await runtime.run_until_idle(max_items=100), Ok)
        assert isinstance(await runtime.clock.advance(timedelta(seconds=2)), Ok)
        assert isinstance(await runtime.run_until_idle(max_items=100), Ok)
        match await runtime.app.wait(run, max_wait=timedelta(seconds=5)):
            case Completed(value):
                assert value == "invoice A-3, attempt 2", value
            case other:
                raise AssertionError(f"expected Completed, got {other}")


async def main() -> None:
    await test_send_runs_to_completion()
    await test_delayed_send_waits_for_the_clock()
    await test_a_crash_in_the_body_is_retried()
    print("3 passed")


asyncio.run(main())
```

Run it with the URL of a test database that holds no production schema:

```bash
export PERENNIAL_TEST_DATABASE_URL=postgresql://postgres:postgres@localhost:5432/perennial_test
python run_tests.py
```

```text
3 passed
```

The same functions run under `pytest` with an async plugin. Each test creates its own runtime, so the tests do not share a schema.

## What the Test Runtime Does Not Do

- It starts no child process. The body of a task runs in the test process with the timeout, the stop request and the cancel grace that a worker gives it, and these times pass in real time, not on the test clock. A worker kills the child process of a body that does not stop. The runtime gives the attempt the same end, and a thread that the body holds runs on in the test process. `CrashPoint.CHILD_PROCESS_DIES_IN_BODY` lets the body run to its end, then ends the attempt as if its child process had died. The effects of the body stay, and a retry makes them again. `CrashPoint.CHILD_PROCESS_DIES_IN_WAKE_UP` lets the child process of a wake-up die before the wake-up commits its end. The wake-up runs again, and the run is quarantined at the wake-up crash limit of the runtime. A test that needs a real crash of a child process runs a worker (see [Running a Worker](/perennial/quick-start/running-a-worker/)).
- It needs PostgreSQL. There is no in-memory mode.

## Next Steps

- [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/)
- [Retry Policy](/perennial/tasks/retry-policy/)
