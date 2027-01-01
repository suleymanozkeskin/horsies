---
title: Error Handling
section: python
summary: The ways a task run ends without a value (declared error, Perennial failure, cancel, deadline), how a body handles the outcomes of its own calls and a stop request, and how to cancel or rerun a run.
related: [defining-tasks, retry-policy, retrieving-results, ../concepts/result-handling, errors]
tags: [tasks, errors, declared errors, cancel, rerun, outcomes, stop request]
---

# Error Handling

A task run ends in one of six ways. Each way has its own type, so a `match` over the answer of `app.wait` names each one.

| End | Answer of `app.wait` | Who decides |
|-----|----------------------|-------------|
| Completed | `Completed(value)` | The body returned `Ok(value)`. |
| Declared error | The error instance itself | The body returned `Err(error)`. |
| Failed | `NotCompleted(BuiltInFailure(code=...))` | perennial: an unhandled exception, a timeout, a lost process, an unlooked-at failed outcome. |
| Failed outcome returned | `NotCompleted(FailedOutcomeReturned(cause=...))` | The body returned a failed outcome of one of its calls. |
| Cancelled | `NotCompleted(Cancelled(code=...))` | An operator, another run, or the workflow run that owns the step. A delayed run, or a run of a caller transaction, that arrives at a full run limit with `WhenFull.REFUSE` also ends cancelled (`REFUSED_BY_RUN_LIMIT`). |
| Deadline passed | `NotCompleted(DeadlinePassed(code=...))` | The start bound (`start_by`) passed before an attempt could begin. |

The traceback of an unhandled exception is in the log of the worker. See [A Body That Raises](/perennial/observability/logs/#a-body-that-raises).

A declared error is part of the contract of the task. Every other end is a fact about the run, not a value that the body chose.

## A Complete Example

`tasks.py`:

```python title="tasks.py"
import asyncio
from datetime import timedelta

import perennial
from perennial import (
    AlreadySent,
    AsyncAttempt,
    Definitions,
    Execution,
    KeyConflict,
    NoStopRequest,
    Ok,
    Once,
    Sent,
    TaskResult,
    ignore,
)


@perennial.task("echo", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def echo(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    return Ok(input)


@perennial.task("careless", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def careless(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    # priority 0 is refused: the outcome is NotSent. The body never looks at it.
    await attempt.app.send(echo, input, priority=0)
    return Ok("not reached as completed")


@perennial.task("forwarding", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def forwarding(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    key = Once(f"echo-{attempt.operation_key}", keep=timedelta(hours=1))
    match await attempt.app.send_keyed(echo, input, key=key, priority=0):
        case Sent() | AlreadySent() | KeyConflict():
            return Ok("sent")
        case failed:
            return failed  # a Not... outcome may be returned: the attempt fails with FAILED_OUTCOME_RETURNED


@perennial.task("deliberate", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def deliberate(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    ignore(await attempt.app.send(echo, input, priority=0))  # the one written discard
    return Ok("completed")


@perennial.task("slow", execution=Execution.SHARED, timeout=timedelta(seconds=1))
async def slow(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    await asyncio.sleep(30)
    return Ok(input)


@perennial.task("until_stopped", execution=Execution.SHARED, timeout=timedelta(minutes=1))
async def until_stopped(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    while True:
        match attempt.stop_request():
            case NoStopRequest():
                await asyncio.sleep(0.1)
            case stop:
                return stop  # ends the run cleanly, with the cause of the request


DEFINITIONS = Definitions(tasks=(echo, careless, forwarding, deliberate, slow, until_stopped))
```

`app.py` is the app of the worker, as in [Defining Tasks](/perennial/tasks/defining-tasks/):

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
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

`producer.py`:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta
from typing import Never

from perennial import (
    Applied,
    AsyncPerennial,
    Cancelled,
    CancelScope,
    Completed,
    Database,
    DeadlinePassed,
    Err,
    FailedOutcomeReturned,
    NotCompleted,
    Ok,
    Sent,
    StillOpen,
    BuiltInFailure,
    TaskRunRef,
)

from tasks import DEFINITIONS, careless, deliberate, forwarding, slow, until_stopped

WAIT = timedelta(seconds=30)


async def describe(app: AsyncPerennial, label: str, run: TaskRunRef[str, str, Never]) -> None:
    match await app.wait(run, max_wait=WAIT):
        case Completed(value):
            print(f"{label}: completed {value!r}")
        case NotCompleted(FailedOutcomeReturned(code=code)):
            print(f"{label}: failed with {code.value}")
        case NotCompleted(BuiltInFailure(code=code)):
            print(f"{label}: failed with {code.value}")
        case NotCompleted(Cancelled(code=code)):
            print(f"{label}: cancelled with {code.value}")
        case NotCompleted(DeadlinePassed(code=code)):
            print(f"{label}: deadline passed with {code.value}")
        case StillOpen():
            raise SystemExit(f"{label}: still open")
        case other:
            raise SystemExit(f"{label}: {other}")


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        for task, label in ((careless, "careless"), (forwarding, "forwarding"), (deliberate, "deliberate"), (slow, "slow")):
            match await app.send(task, "x"):
                case Sent(run):
                    await describe(app, label, run)
                case other:
                    raise SystemExit(f"send refused: {other}")

        match await app.send(until_stopped, "x"):
            case Sent(run):
                await asyncio.sleep(1)
                match await app.cancel(run, scope=CancelScope.STOP_IF_RUNNING, reason="docs example"):
                    case Applied():
                        await describe(app, "until_stopped", run)
                    case other:
                        raise SystemExit(f"cancel: {other}")
            case other:
                raise SystemExit(f"send refused: {other}")


asyncio.run(main())
```

```bash
perennial check app:app
perennial worker app:app
python producer.py
```

```text
check passed: 6 definitions, 0 builders
[DEFAULT] queue (task echo): default (priority 50)
[DEFAULT] retry (task echo): none (at most one attempt)
[DEFAULT] retention (task echo): 7 days
[DEFAULT] cancel_grace (task echo): 5 s
[DEFAULT] output_limit (task echo): 1 GiB
[DEFAULT] queue (task careless): default (priority 50)
[DEFAULT] retry (task careless): none (at most one attempt)
[DEFAULT] retention (task careless): 7 days
[DEFAULT] cancel_grace (task careless): 5 s
[DEFAULT] output_limit (task careless): 1 GiB
[DEFAULT] queue (task forwarding): default (priority 50)
[DEFAULT] retry (task forwarding): none (at most one attempt)
[DEFAULT] retention (task forwarding): 7 days
[DEFAULT] cancel_grace (task forwarding): 5 s
[DEFAULT] output_limit (task forwarding): 1 GiB
[DEFAULT] queue (task deliberate): default (priority 50)
[DEFAULT] retry (task deliberate): none (at most one attempt)
[DEFAULT] retention (task deliberate): 7 days
[DEFAULT] cancel_grace (task deliberate): 5 s
[DEFAULT] output_limit (task deliberate): 1 GiB
[DEFAULT] queue (task slow): default (priority 50)
[DEFAULT] retry (task slow): none (at most one attempt)
[DEFAULT] retention (task slow): 7 days
[DEFAULT] cancel_grace (task slow): 5 s
[DEFAULT] output_limit (task slow): 1 GiB
[DEFAULT] queue (task until_stopped): default (priority 50)
[DEFAULT] retry (task until_stopped): none (at most one attempt)
[DEFAULT] retention (task until_stopped): 7 days
[DEFAULT] cancel_grace (task until_stopped): 5 s
[DEFAULT] output_limit (task until_stopped): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
careless: failed with UNHANDLED_FAILED_OUTCOME
forwarding: failed with FAILED_OUTCOME_RETURNED
deliberate: completed 'completed'
slow: failed with TASK_TIMEOUT
until_stopped: cancelled with TASK_RUN_CANCELLED_BY_OPERATOR
```

## Declared Errors

A declared error is a class that extends `perennial.Error` and names its code: `class OutOfStock(perennial.Error, code="OUT_OF_STOCK"): sku: str`. Its fields are a frozen dataclass. Two errors of one definition have two codes (`ERROR_CODE_REPEATED`); two definitions can each have an error with the same code.

- The task lists the class in its result type: `TaskResult[Reservation, OutOfStock]`. Several errors are a union: `TaskResult[T, A | B]`.
- The body returns `Err(OutOfStock(sku=...))`. The run ends, and `app.wait` gives the instance itself.
- `error.code` tells the code of the error: `OutOfStock(sku="a").code` is `"OUT_OF_STOCK"`. The fields of an error have other names: a field `code` or `passed_up` is refused with `ERROR_DATA_MEMBER_RESERVED` when the app is built.
- The code starts with `A-Z` and then uses `A-Z`, `0-9` and `_`, and has 1 to 64 bytes; another text gives `ERROR_CODE_TEXT_INVALID`. A code that equals a built-in code, `WORKFLOW_STOPPED`, another end code of a run (such as `CANCELLED_BY_RUN`), an outcome kind, or a reason name or code is refused with `ERROR_CODE_RESERVED` when the app is built.
- A declared error can start a retry when the task lists it in `Retry(on=...)`. See [Retry Policy](/perennial/tasks/retry-policy/).
- Declare an error for a result that the caller can act on. Do not declare an error for a defect. A defect is an exception: the run fails with `UNHANDLED_EXCEPTION`. An uncaught library defect that ends the process prints its subject and cause.

## Failures That Perennial Writes

A failed run carries `BuiltInFailure(code=...)`, or `FailedOutcomeReturned(cause=...)` when the body returned a failed outcome. The codes that a task run can end with:

| Code | Cause |
|------|-------|
| `UNHANDLED_EXCEPTION` | The body raised an exception that it did not catch. |
| `RESULT_ENCODE_RAISED` | The body returned, and the encode of its value raised. |
| `ATTEMPT_LOST_BEFORE_BODY_START`, `ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED`, `ATTEMPT_LOST_AFTER_BODY_RETURNED`, `ATTEMPT_LOST_CLIENT_DEFECT` | The client process ended the attempt, not the body: no body ran, the child process ended while the body ran, the result was lost after the return, or a defect of the client. |
| `RETURN_TYPE_MISMATCH`, `RETURN_NOT_A_TASK_RESULT` | The body returned a value that is not a `TaskResult` of the declared types. |
| `RESULT_DOES_NOT_READ_BACK` | The returned value reads back from its stored form as another value. |
| `RETURN_VALUE_NOT_STORABLE` | The body returned a value of the declared type that has no stored form, such as a float that is not finite. |
| `RESULT_TOO_LARGE`, `STORED_INPUT_UNREADABLE` | A stored value is over its size limit, or cannot be decoded. |
| `RETURN_TEXT_NOT_JSON` | The body ran, but the text that the client writer gave for the returned value is not valid JSON. |
| `RESULT_REFUSED_BY_VALUE_CODEC` | The body ran, but the app's value codec refused, raised, or panicked on its result. |
| `RESULT_REFUSED_BY_DATABASE` | The body ran, but PostgreSQL refused a field of the attempt end (SQLSTATE class 22 or 23). |
| `TASK_RUN_RECORD_UNREADABLE` | The stored record of the run could not be read or used (at claim/begin no attempt begins; for unusable stored options in the child, the attempt fails before task code runs). See [Task Lifecycle](/perennial/concepts/task-lifecycle/#a-run-whose-record-cannot-be-read). |
| `TASK_RUN_BEGIN_REFUSED` | The database refused each begin of the run for a value of its row, while other runs began. No attempt began. The message names the SQLSTATE and the text of the server. See [Task Lifecycle](/perennial/concepts/task-lifecycle/#a-run-whose-begin-the-database-refuses). |
| `TASK_TIMEOUT` | The attempt ran longer than `timeout`, counted from the begin of its body. On an async seat, the time that the body waits for the event loop does not count. |
| `TASK_STUCK_AFTER_RETURN` | The body returned, and the encode and the send of its result made no progress. |
| `INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT` | An inline step was stopped because its wake-up passed the wake-up time limit. |
| `ATTEMPT_LOST_*`, `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT`, `NEIGHBOUR_BLOCKED_LOOP`, `NEIGHBOUR_STUCK`, `TASK_BLOCKED_EVENT_LOOP`, `TASK_STUCK` | The child process or the worker was lost, or a body blocked its neighbours. `PROCESS_LOSS_CODES` lists the codes of a lost process that the attempt did not cause. |
| `ATTEMPT_LOST_NOT_HELD_BY_WORKER` | A failover of the database lost the record of the end, and the worker lives. The body has normally run to its end. `PROCESS_LOSS_CODES` does not hold this code. |
| `UNHANDLED_FAILED_OUTCOME`, `UNHANDLED_MAYBE_OUTCOME` | The body ignored the failed outcome of one of its own calls. See below. |
| `VALUE_TOO_LARGE_TO_RECORD` | The value of a durable step is over the size limit of a stored value. |
| `WORKER_RESOLUTION_ERROR` | The child process has no body for the task. |
| `INLINE_STEP_STOPPED_BY_DATABASE_FAILURE` | The end of an inline step was not written, because a database call of its wake-up failed. |
| `STEP_TRANSACTION_ABORTED` | The body of a database step went on after a refused call or a failed statement of its transaction. |

A step of a workflow run can also end with no task run: `RUN_LIMIT_FULL` for a full run limit with `WhenFull.REFUSE`, and `STEP_INPUT_REFUSED` for an input that cannot be stored.

[Errors Reference](/perennial/tasks/errors/) lists every code and its meaning.

## Outcomes of the Calls in a Body

A body can call `attempt.app.send`, `start`, `signal` and the reads. Each call gives an outcome value, as in a producer. The body must look at it:

- A failed outcome that the body never looks at ends the attempt with `UNHANDLED_FAILED_OUTCOME`. A `Maybe...` outcome that it never looks at ends it with `UNHANDLED_MAYBE_OUTCOME`.
- A look is a class pattern or an `isinstance` that matches the outcome, a read of one of its fields (`outcome.reason`, `maybe.run`, the data of a declared error), a return of it, or `ignore(outcome)`. So a body can ask for the good case first and use `end.reason` of the rest. `case _:` is no look, and neither is a log line, a text or a comparison of the outcome.
- A body may return a failed outcome that the next attempt can repeat safely: a `Not...` outcome, or the `Maybe...` of a keyed call. The attempt ends with `FAILED_OUTCOME_RETURNED` (the reason `FailedOutcomeReturned`), and the retry policy decides. The `Maybe...` of a call with no key is not in the return type: a repeat could write twice. Handle an unkeyed send, start, signal or rerun with `attempt.app.repeat(maybe)`, or use a key. For a command or a schedule call, make the same call again (see [The Same Call Again](/perennial/tasks/errors/#the-same-call-again)).
- `ignore(outcome)` is the one deliberate discard. `_ = await attempt.app.send(...)` is not a discard: `perennial check` reports it with `OUTCOME_DISCARDED_WITHOUT_IGNORE`.

## Stop Requests

`attempt.stop_request()` gives `StopRequested`, with its `cause` and `requested_at`, or `NoStopRequest`. A body that sees a request cleans up and returns the `StopRequested` value. The first request of an attempt stays, with one exception: a cancel, a timeout or a lost claim that comes after `WORKER_DRAINING` replaces it, and the next read gives the new cause. An inline step gets these requests too, on the seat of its wake-up. The cause decides the end:

| `StopCause` | Who asks | End |
|-------------|----------|-----|
| `TASK_RUN_CANCEL` | An operator cancelled the task run. | Cancelled, `TASK_RUN_CANCELLED_BY_OPERATOR` |
| `TASK_RUN_CANCEL_BY_RUN` | Another run cancelled the task run. | Cancelled, `CANCELLED_BY_RUN` |
| `WORKFLOW_RUN_ENDING` | The workflow run that owns the step is ending. | Cancelled, `CANCELLED_BY_WORKFLOW_ENDING` |
| `STOPPED_BY_WORKFLOW_CODE` | The durable body stopped the step with `ctx.stop_steps`. | Cancelled, `STOPPED_BY_WORKFLOW_CODE` |
| `TIMEOUT_PASSED` | The attempt passed its `timeout`. | Failed, `TASK_TIMEOUT` |
| `WAKE_UP_TIME_LIMIT` | The wake-up that runs the inline step passed its time limit. | Failed, `INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT` |
| `WORKER_DRAINING` | The worker drains. | No end: the attempt is released. An inline step runs again in the next wake-up of its run |
| `CLAIM_LOST` | The attempt lost its claim. | No end by this attempt: its writes are refused |

- After a cancel of the task run, a timeout or a lost claim, Perennial drops every value that the body returns.
- A step of a workflow run gets its stop request in the next wake-up after the run is `ENDING`. A body that returns before that keeps its value, and its step ends `COMPLETED`.
- At a drain, a body may finish its work and return its own result. A body that returns the `StopRequested` value releases its attempt: the run is no failure, starts no retry, and keeps its attempt number. A worker claims it again. `app.attempts(run)` shows the release as `AttemptReleasedAtDrain`.

After a cancel or a timeout, a body on an async seat, or in an isolated child with `KILL_AFTER_GRACE`, has `cancel_grace` to end, and then Perennial stops it. A body on a thread seat runs on: its child process is killed when only stuck runs remain, or at `max_drain_time`. At a drain no grace runs: the worker waits for the body up to `shutdown_wait_limit`. [Defining Tasks](/perennial/tasks/defining-tasks/#execution-and-the-kind-of-the-body) shows the rule for each seat.

### Wait for a Stop Request

`attempt.stop_request()` is a read, and a request does not interrupt an `await` or a `time.sleep`. An `async def` body waits for a request with `await attempt.wait_stop_request()`. The wait ends with `StopRequested` when a request reaches the attempt, and at once when one reached it before. Run the wait beside the work. A body that sleeps, for example for the time of a `Retry-After` header, then wakes at the request:

<!-- check: alone -->
```python
import asyncio
from datetime import timedelta

from perennial import AsyncAttempt, NoStopRequest, StopRequested


async def sleep_or_stop(attempt: AsyncAttempt, length: timedelta) -> StopRequested | NoStopRequest:
    try:
        return await asyncio.wait_for(attempt.wait_stop_request(), length.total_seconds())
    except TimeoutError:  # the full length passed with no stop request
        return NoStopRequest()
```

- The body returns the `StopRequested` value that it gets. Without the wait, a long sleep holds a draining worker until it ends, or until `shutdown_wait_limit`.
- With no stop request, the wait ends with the body: Perennial cancels a wait that is open when the body returns. So an asyncio task that only waits for the request costs no `cancel_grace`.
- A `def` body has no such wait. It sleeps in short parts, and it calls `attempt.stop_request()` between them.

## Cancel a Task Run

`app.cancel(run, scope=, reason=)` cancels a task run. `scope` says what happens to a run whose body runs:

| `scope` | A run that waits | A run whose body runs |
|---------|------------------|-----------------------|
| `CancelScope.ONLY_IF_NOT_RUNNING` | Ends cancelled: `Applied`. | `NotApplied(CancelRefusedTaskRunning)`. Nothing changes. |
| `CancelScope.STOP_IF_RUNNING` | Ends cancelled: `Applied`. | Gets a stop request: `Applied`. The run ends cancelled when the attempt stops. |

A cancel undoes no work of the body, and a cancelled attempt is not retried. The task run of a workflow step is refused with `TASK_RUN_IS_STEP_OF_WORKFLOW_RUN`: command the workflow run instead.

A cancel of an id that names no run gives the reason of the absence, as a read does. `RUN_NOT_FOUND_MAY_STILL_COMMIT`: the id window is still open, and a transaction of a caller can still commit the run, so cancel again later. `RUN_NOT_FOUND`: the window is closed, and the run never committed. `RUN_DROPPED_BY_RETENTION` and `RUN_DROPPED_OUTSIDE_RETENTION`: the run is gone.

## Rerun a Run

`app.rerun(run, reason=)` makes a new run from the input of a run that failed, was cancelled or passed its deadline. The source run does not change. The new run has the origin `RerunOf`.

<!-- check: alone -->
```python
from perennial import AnyTaskRunRef, AsyncPerennial, MaybeRerun, NotRerun, Rerun


async def rerun_task(app: AsyncPerennial, run: AnyTaskRunRef) -> str:
    match await app.rerun(run, reason="the source file arrived"):
        case Rerun(new_run):
            return f"new run {new_run.id.to_text()}"
        case NotRerun(reason):
            return f"no new run: {reason.code}"
        case MaybeRerun(reason):
            return f"the reply was lost, repair with app.repeat: {reason.code}"
```

- A run that completed is refused with `RERUN_REFUSED_SOURCE_COMPLETED`, and a run that has not ended with `RERUN_REFUSED_SOURCE_NOT_ENDED`.
- The attempts of the new task run have the operation key of the source, so an outside system sees the same operation. See [Fencing Token](/perennial/concepts/fencing-token/).
- A rerun of a workflow run starts the version of its source. A child workflow run is refused with `RERUN_SOURCE_IS_CHILD`: rerun its root, `reason.root`.
- `app.rerun_keyed(run, reason=, key=Once(...))` gives one new run for a key: `Rerun(run)`. `AlreadyRerun(run)` names the run that an earlier, equal rerun made.
- `tx.now.rerun(run, reason=)` writes the rerun in your own transaction. See [Send in Your Transaction](/perennial/operations/send-in-your-transaction/).

## Next Steps

- [Errors Reference](/perennial/tasks/errors/)
- [Outcomes](/perennial/concepts/result-handling/)
- [Retry Policy](/perennial/tasks/retry-policy/)
