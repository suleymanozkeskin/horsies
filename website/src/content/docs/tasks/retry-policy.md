---
title: Retry Policy
section: python
summary: Choose which failures start a new attempt of a task run, how long the delay is, and how to make a retried body safe.
related: [defining-tasks, error-handling, ../concepts/fencing-token, retrieving-results]
tags: [tasks, retry, attempts, process loss, idempotency]
---

# Retry Policy

A retry policy says which failures of an attempt start a new attempt of the same run. The default of every task is `Retry.none()`: the first failed attempt ends the run. A policy is part of the definition: `@perennial.task(..., retry=...)`.

## A Complete Example

`tasks.py`:

```python title="tasks.py"
from datetime import timedelta

import perennial
from perennial import (
    PROCESS_LOSS_CODES,
    AsyncAttempt,
    BuiltInCode,
    Definitions,
    Err,
    Execution,
    Ok,
    Retry,
    TaskResult,
)


class Unavailable(perennial.Error, code="UNAVAILABLE"):
    attempt_number: int


@perennial.task(
    "flaky",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=15),
    retry=Retry.fixed(max_attempts=3, delay=timedelta(seconds=1), on=(Unavailable,)),
)
async def flaky(attempt: AsyncAttempt, input: str) -> TaskResult[str, Unavailable]:
    if attempt.number < 3:
        return Err(Unavailable(attempt_number=attempt.number))
    return Ok(f"{input} on attempt {attempt.number}")


@perennial.task(
    "hopeless",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=15),
    retry=Retry.exponential(
        max_attempts=3,
        base=timedelta(seconds=1),
        max_delay=timedelta(seconds=4),
        jitter_pct=10,
        on=(Unavailable, *PROCESS_LOSS_CODES),
    ),
)
async def hopeless(attempt: AsyncAttempt, input: str) -> TaskResult[str, Unavailable]:
    return Err(Unavailable(attempt_number=attempt.number))


@perennial.task(
    "crashy",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=15),
    retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(BuiltInCode.UNHANDLED_EXCEPTION,)),
)
async def crashy(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    if attempt.number < 2:
        raise RuntimeError("first attempt fails")
    return Ok(f"{input} on attempt {attempt.number}")


@perennial.task("no_retry", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def no_retry(attempt: AsyncAttempt, input: str) -> TaskResult[str, Unavailable]:
    return Err(Unavailable(attempt_number=attempt.number))


DEFINITIONS = Definitions(tasks=(flaky, hopeless, crashy, no_retry))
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

from perennial import (
    AnyTaskRunRef,
    AsyncPerennial,
    Completed,
    Database,
    Err,
    Found,
    NotCompleted,
    Ok,
    Sent,
    BuiltInFailure,
)

from tasks import DEFINITIONS, Unavailable, crashy, flaky, hopeless, no_retry


async def attempts_of(app: AsyncPerennial, run: AnyTaskRunRef) -> int:
    match await app.attempts(run):
        case Found(attempts):
            return len(attempts)
        case other:
            raise SystemExit(f"attempts: {other}")


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    wait = timedelta(seconds=60)
    async with app:
        match await app.send(flaky, "job"):
            case Sent(run):
                match await app.wait(run, max_wait=wait):
                    case Completed(value):
                        print("flaky:", value, "| attempts:", await attempts_of(app, run))
                    case other:
                        raise SystemExit(f"flaky: {other}")
            case other:
                raise SystemExit(f"send refused: {other}")

        match await app.send(hopeless, "job"):
            case Sent(run):
                match await app.wait(run, max_wait=wait):
                    case Unavailable(attempt_number=number):
                        print("hopeless: UNAVAILABLE from attempt", number, "| attempts:", await attempts_of(app, run))
                    case other:
                        raise SystemExit(f"hopeless: {other}")
            case other:
                raise SystemExit(f"send refused: {other}")

        match await app.send(crashy, "job"):
            case Sent(run):
                match await app.wait(run, max_wait=wait):
                    case Completed(value):
                        print("crashy:", value, "| attempts:", await attempts_of(app, run))
                    case NotCompleted(BuiltInFailure(code=code)):
                        raise SystemExit(f"crashy failed: {code}")
                    case other:
                        raise SystemExit(f"crashy: {other}")
            case other:
                raise SystemExit(f"send refused: {other}")

        match await app.send(no_retry, "job"):
            case Sent(run):
                match await app.wait(run, max_wait=wait):
                    case Unavailable():
                        print("no_retry: ended on the first error | attempts:", await attempts_of(app, run))
                    case other:
                        raise SystemExit(f"no_retry: {other}")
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
check passed: 4 definitions, 0 builders
[DEFAULT] queue (task flaky): default (priority 50)
[DEFAULT] retention (task flaky): 7 days
[DEFAULT] cancel_grace (task flaky): 5 s
[DEFAULT] output_limit (task flaky): 1 GiB
[DEFAULT] queue (task hopeless): default (priority 50)
[DEFAULT] retention (task hopeless): 7 days
[DEFAULT] cancel_grace (task hopeless): 5 s
[DEFAULT] output_limit (task hopeless): 1 GiB
[DEFAULT] queue (task crashy): default (priority 50)
[DEFAULT] retention (task crashy): 7 days
[DEFAULT] cancel_grace (task crashy): 5 s
[DEFAULT] output_limit (task crashy): 1 GiB
[DEFAULT] queue (task no_retry): default (priority 50)
[DEFAULT] retry (task no_retry): none (at most one attempt)
[DEFAULT] retention (task no_retry): 7 days
[DEFAULT] cancel_grace (task no_retry): 5 s
[DEFAULT] output_limit (task no_retry): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
flaky: job on attempt 3 | attempts: 3
hopeless: UNAVAILABLE from attempt 3 | attempts: 3
crashy: job on attempt 2 | attempts: 2
no_retry: ended on the first error | attempts: 1
```

## The Policy

| Policy | Delay before attempt n |
|--------|------------------------|
| `Retry.none()` | No retry. This is the default. |
| `Retry.fixed(max_attempts=, delay=, on=, jitter_pct=0)` | `delay` each time. |
| `Retry.exponential(max_attempts=, base=, max_delay=, jitter_pct=, on=)` | `min(base * 2^(n-2), max_delay)`. |

- `max_attempts` counts every attempt, the first one too. It is from 2 to 32,767.
- A delay is at least 1 second. `jitter_pct` (0 to 100) moves each delay by up to that percentage in both directions. The delay never exceeds `max_delay`, with its jitter too.
- `on` is the closed list of failures that start a new attempt. A failure that is not in the list ends the run. `on` has no default: a policy always says what it retries.
- A start bound for every attempt (`start_by=EveryAttempt(...)`) bounds the retries too. When the delay would end at or after the bound, no new attempt follows: the run ends with the failure of its last attempt.
- A declared error in `on` must be declared by the task in its result type. Otherwise `AsyncPerennial.create` and `perennial check` refuse the definitions with `RETRY_CODE_NOT_DECLARED_BY_TASK`.

## What `on` Can Name

| Entry | Matches |
|-------|---------|
| a class that extends `perennial.Error` | The declared error that the body returns with `Err(...)`. The task must declare the class in its result type. |
| `BuiltInCode.UNHANDLED_EXCEPTION`, `BuiltInCode.TASK_TIMEOUT`, ... | An attempt that ends with that Perennial code. |
| `*PROCESS_LOSS_CODES` | An attempt that was lost with its process and that did not cause the loss. The [failure codes](/perennial/tasks/errors/#failure-codes-builtincode) name each code of the set. |
| `*TIMEOUT_CODES` | An attempt that ran longer than its `timeout`: `TASK_TIMEOUT` and `TASK_STUCK`. |

A body that does not stop after its timeout ends with `TASK_STUCK`, not with `TASK_TIMEOUT`. So a policy with `on=(BuiltInCode.TASK_TIMEOUT,)` alone does not retry it. Write `on=(*TIMEOUT_CODES,)` to retry after every timeout.

A body that returned does not run again after a timeout code. When the work of Perennial after the return stops, the attempt ends with `TASK_STUCK_AFTER_RETURN`. A policy retries it only when `on=` names `BuiltInCode.TASK_STUCK_AFTER_RETURN`. Name it only for a body that can run twice: its effects already happened once.

A retry after a code of a dead or stuck child process runs in an isolated child process: `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`, `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED`, `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, `TASK_BLOCKED_EVENT_LOOP`, `TASK_STUCK` and `TASK_STUCK_AFTER_RETURN`. A worker with shared groups only starts one isolated child process for such a retry, in the place of one shared seat. See [Where the Next Attempt Runs](/perennial/workers/execution-modes/#where-the-next-attempt-runs). After a crash of a shared child process, the attempts of other runs of the same task can run alone too: see [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes).

`UNHANDLED_FAILED_OUTCOME` and `FAILED_OUTCOME_RETURNED` retry only when listed. `UNHANDLED_MAYBE_OUTCOME` never retries: a body that left a `Maybe...` outcome unlooked-at may have written, and a retry could write twice. A policy that lists it is refused with `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`.

`AsyncPerennial.create` and `perennial check` also refuse these policies:

- A policy that names `STORED_INPUT_UNREADABLE`, `TASK_RUN_RECORD_UNREADABLE`, `TASK_RUN_BEGIN_REFUSED`, `RESULT_TOO_LARGE`, `STEP_INPUT_REFUSED`, `RUN_LIMIT_FULL`, `CHILD_DEPTH_LIMIT_REACHED` or `SIGNAL_WAIT_TIMED_OUT` (`RETRY_CODE_NOT_DECLARED_BY_TASK`). A task retry policy never retries these ends.
- A policy that names `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` without every code of `PROCESS_LOSS_CODES` (`CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES`).

## A Retried Body Must Be Safe to Run Again

A retry runs the body again, after a failure that may have happened in the middle of a side effect. Two facts make the repeat safe:

- `attempt.operation_key` is the same in every attempt of the run and in every rerun of it. Pass it to an outside system as its equality key: the system then does one effect for the run and all its reruns.
- `attempt.fencing_token` grows with every attempt. A store that refuses a write with a lower token stops an old attempt from overwriting the work of a newer one. See [Fencing Token](/perennial/concepts/fencing-token/).

A task with process-loss codes in `on` is only correct when its outside effects use these two facts.

## Reading the Attempts

`app.attempts(run)` gives `Found(tuple of AttemptFacts)` in attempt order. A run that ended after a retry has one entry per attempt. An attempt that a drain released (`AttemptReleasedAtDrain`) keeps its number, and the next claim shows the same number again. A retried run keeps one run id.

## Next Steps

- [Error Handling](/perennial/tasks/error-handling/)
- [Fencing Token](/perennial/concepts/fencing-token/)
- [Heartbeats and Recovery](/perennial/workers/heartbeats-recovery/)
