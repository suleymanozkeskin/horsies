---
title: Task Lifecycle
section: shared
summary: The states of a task run, how a run ends, what an attempt is, which failures start another attempt, and how a run reads back.
related: [architecture, guarantees, fencing-token, queue-modes, ../workers/heartbeats-recovery]
tags: [lifecycle, states, attempts, retry, task run]
---

# Task Lifecycle

A send makes a **task run**. A run has one state at a time. A run goes through one or more **attempts**. A run ends once, with one end kind.

## States of a Task Run

| State | Meaning |
|-------|---------|
| `WAITING` | The run is stored. No worker holds it. It waits for its due time, for a free place under a run limit, for its queue to resume, or for a worker. |
| `WAITS_FOR_WORKFLOW_RUN` | The run is a step, and its workflow run is paused. No worker claims it until the workflow run resumes. |
| `CLAIMED` | A worker claimed the run. Its body has not begun. |
| `RUNNING` | An attempt runs. |
| `CANCELLING` | A cancel was recorded while an attempt runs. The body is asked to stop. |
| `ENDED` | The run ended. The end kind is one of the four below. |

| End kind | Meaning |
|----------|---------|
| `COMPLETED` | An attempt returned `Ok(value)`. |
| `FAILED` | The last attempt ended with an error that no retry covers: a declared error that the task returned, or a built-in code (a timeout, an unhandled exception, the loss of the child process). A run whose stored record cannot be read also ends `FAILED`, with no attempt. |
| `CANCELLED` | A cancel ended the run. The cause names who cancelled it: an operator (`TASK_RUN_CANCELLED_BY_OPERATOR`), another run (`CANCELLED_BY_RUN`), the end of the workflow run that owns the step (`CANCELLED_BY_WORKFLOW_ENDING`) or its body (`STOPPED_BY_WORKFLOW_CODE`). A delayed run that arrived at a full run limit with `WhenFull.REFUSE` also ends `CANCELLED`, with `REFUSED_BY_RUN_LIMIT`. |
| `DEADLINE_PASSED` | The deadline passed before an attempt began. |

`ENDED` is final. A run never leaves it. A rerun makes a new run whose origin names the source run.

A claimed run whose body has not begun can go back:

- It goes back to `WAITING` when its worker stops, when the lease of the claim expires, or when its worker is declared dead. This is no end and no retry: the attempt leaves no record, and the attempt number does not grow.
- A step of a workflow run that was paused after the claim goes to `WAITS_FOR_WORKFLOW_RUN` in place of its begin, with the same attempt number.

### A Run Whose Record Cannot Be Read

A worker reads the stored record of a claimed run before its attempt begins: the row of the run, its options, its input, and the rows of its earlier attempts. When a part of the record is broken, for example after damage to the database, no attempt can begin.

- The run goes back to `WAITING` for 5 seconds, and Perennial counts the failed begin. A release for another cause does not count.
- When the count reaches the maximum of attempts of the run, the run ends `FAILED` with `TASK_RUN_RECORD_UNREADABLE`. The message names the broken part. The end names no attempt when the record fails at claim or begin; if the child process finds stored options unusable after an attempt begins, that attempt fails with `TASK_RUN_RECORD_UNREADABLE` before task code runs.
- A step of a workflow run ends the same way, and its workflow run goes on by its own rules.
- A value codec that fails is another case, because its key service can come back. The run goes back to `WAITING` with no count, until the codec works or the deadline passes.
- A database of a newer schema version is another case too, because a newer build can write a form that this worker does not know. The run goes back to `WAITING` with no count, for a worker of the newer build.

### A Run Whose Begin The Database Refuses

The database can refuse the begin of a claimed run with an SQLSTATE that a value of its row gives: class `22`, `23502` or `23514`. A trigger on a table of Perennial can refuse many runs with the same codes. So Perennial counts the refusal only when the same claim pass also began another run. That begin shows that the cause belongs to the refused run.

- A counted run goes back to `WAITING` for 5 seconds. When the count reaches the maximum of attempts of the run, the run ends `FAILED` with `TASK_RUN_BEGIN_REFUSED`. The message names the SQLSTATE and the text of the server. The end names no attempt.
- When the pass began no other run, nothing is counted, and the run goes back to `WAITING`. The metric `perennial.task.begins.refused` and one log line of the worker for each pass name the SQLSTATE.
- A refused run that is alone in each of its passes comes back until another run begins beside it.
- A cause that refuses every run of one task ends those runs while runs of other tasks begin in the same passes. Remove the cause first, then rerun them.
- Every other refusal, for example a missing permission or a lock, is never counted.

## Reads

| Call | Gives |
|------|-------|
| `app.state(run)` | `Found(TaskRunFacts)`: the state, the end kind of an ended run, the queue, the origin, `sent_at`, `due_at`, the start bound `start_by`, the keys, the priority and the place under a run limit. |
| `app.wait(run, max_wait=...)` | `Completed(value)`, the declared error itself, `NotCompleted(reason)` for a failure with a code of Perennial (`BuiltInFailure`), a returned failed outcome (`FailedOutcomeReturned`), a cancel or a passed deadline, or `StillOpen(state)`. |

## Attempts

An attempt is one execution of the body. `attempt.number` counts from 1. A run has at most `max_attempts` attempts, up to 32,767.

`app.attempts` gives one record for each attempt. A record that ended has one of four end types:

| End type | Cause |
|----------|-------|
| `AttemptCompleted` | The body returned `Ok(value)`. |
| `AttemptFailed` | The body returned a declared error. |
| `AttemptEndedByEngine` | Perennial ended the attempt with a built-in code (for example `TASK_TIMEOUT`, or the loss of the process that ran the body), or with the deadline cause of the run. |
| `AttemptCancelled` | A cancel stopped the running attempt. `cause` names who cancelled it. A cancel never retries. |

An attempt that its worker released at a drain (`AttemptReleasedAtDrain`) has not ended. Its number appears again when a worker claims it again.

The metrics label the outcome of an attempt with the values `COMPLETED`, `FAILED`, `WORKER_FAILURE` and `CANCELLED`.

After a failed attempt, the retry policy of the task decides. The default is `Retry.none()`: the first failed attempt ends the run.

| Policy | Rule |
|--------|------|
| `Retry.none()` | No retry. |
| `Retry.fixed(max_attempts=, delay=, on=, jitter_pct=0)` | A constant delay of at least 1 second. |
| `Retry.exponential(max_attempts=, base=, max_delay=, jitter_pct=, on=)` | The delay before attempt `n` is `min(base * 2^(n-2), max_delay)`, changed by up to `jitter_pct` percent in both directions and never above `max_delay`. |

`on` lists the failures that start another attempt: declared error classes and built-in codes. A failure that `on` does not list ends the run as `FAILED`. `perennial check` refuses a declared error that the task does not declare, and the built-in codes that a retry never names. See [What `on` Can Name](/perennial/tasks/retry-policy/#what-on-can-name).

The built-in codes of a failure that the library names include `UNHANDLED_EXCEPTION`, `RETURN_TYPE_MISMATCH`, `RESULT_TOO_LARGE`, `TASK_TIMEOUT` and `TASK_STUCK`. The codes of a lost process are `PROCESS_LOSS_CODES`:

```text
ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS, ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED,
ATTEMPT_LOST_WITH_WORKER, ATTEMPT_LOST_AT_WORKER_SHUTDOWN, ATTEMPT_LOST_SEAT_LEASE_EXPIRED,
ATTEMPT_LOST_SEAT_DEFECT, ATTEMPT_LOST_SEAT_START_TIMED_OUT, ATTEMPT_LOST_SEAT_START_FAILED,
NEIGHBOUR_BLOCKED_LOOP, NEIGHBOUR_STUCK
```

A process loss retries only when `on` lists the code. `ATTEMPT_LOST_NOT_HELD_BY_WORKER` is not in the set: the body has normally run to its end, and a failover lost the record of it. Name that code itself only when a second run of finished work is right. The fencing token of an attempt stops a lost attempt from writing after its replacement started. See [Fencing Token](/perennial/concepts/fencing-token/).

## Example: Retry Until the Third Attempt

`tasks.py`:

```python title="tasks.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Err, Execution, Ok, Retry, TaskResult


class FetchFailed(perennial.Error, code="FETCH_FAILED"):
    reason: str


@dataclass(frozen=True)
class Fetch:
    url: str
    succeed_on_attempt: int


RETRY_TWICE = Retry.fixed(max_attempts=3, delay=timedelta(seconds=1), on=(FetchFailed,))


@perennial.task("fetch", execution=Execution.SHARED, timeout=timedelta(seconds=15), retry=RETRY_TWICE)
async def fetch(attempt: AsyncAttempt, input: Fetch) -> TaskResult[str, FetchFailed]:
    if attempt.number < input.succeed_on_attempt:
        return Err(FetchFailed(reason=f"attempt {attempt.number} of {input.url} failed"))
    return Ok(f"{input.url} fetched on attempt {attempt.number}")


DEFINITIONS = Definitions(tasks=(fetch,))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "lifecycle-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=30)),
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

`producer.py` sends the task twice. The first run succeeds on attempt 3. The second run would succeed on attempt 4, and `max_attempts` is 3.

`producer.py`:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from perennial import AsyncPerennial, Completed, Database, Err, Found, NotCompleted, Ok, Sent

from tasks import DEFINITIONS, Fetch, FetchFailed, fetch


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        for succeed_on_attempt in (3, 4):
            match await app.send(fetch, Fetch(url="https://example.test/data", succeed_on_attempt=succeed_on_attempt)):
                case Sent(run):
                    pass
                case other:
                    raise SystemExit(f"send refused: {other}")

            match await app.wait(run, max_wait=timedelta(seconds=30)):
                case Completed(value):
                    print("completed:", value)
                case FetchFailed(reason=why):
                    print("failed with FETCH_FAILED:", why)
                case NotCompleted(reason):
                    print("not completed:", reason.code.value, "-", reason.detail)
                case other:
                    raise SystemExit(f"wait gave {other}")

            match await app.state(run):
                case Found(state):
                    print("state:", state.state)
                case other:
                    raise SystemExit(f"state not read: {other}")


asyncio.run(main())
```

With a worker running (`perennial worker app:app`):

```text
completed: https://example.test/data fetched on attempt 3
state: ENDED COMPLETED
failed with FETCH_FAILED: attempt 3 of https://example.test/data failed
state: ENDED FAILED
```

## Time Limits and Deadlines

- `timeout` is the time limit of one attempt, from 1 second to 49.7 days. An attempt that runs longer ends as `FAILED` with `TASK_TIMEOUT`, or with `TASK_STUCK` when its body did not stop on a shared seat and its child process was killed.
- A start bound (`start_by`) is the latest time at which an attempt may begin. A run that has not begun by then ends as `DEADLINE_PASSED`, with `DEADLINE_PASSED_BEFORE_ATTEMPT`, `DEADLINE_PASSED_WAITING_FOR_LIMIT_PLACE` or `DEADLINE_PASSED_WHILE_QUEUE_PAUSED` as its cause. A bound for every attempt also stops a retry whose delay would end at or after it: the run then ends as `FAILED`, with the failure of its last attempt.
- `cancel_grace` is the time that a body has to stop after a cancel, and on an isolated and a shared async seat after the timeout too. The default is 5 seconds. The body reads the request with `attempt.stop_request()` (TypeScript `attempt.stopRequest()`). After the grace, the seat decides:
  - An isolated child is killed. With `on_stop_request=OnStopRequest.LEAVE_TO_BODY` it is not killed after a cancel, and it is killed 5 seconds after its `timeout`. Only an isolated task takes `on_stop_request` (`ON_STOP_REQUEST_ON_SHARED_TASK`).
  - On a shared async seat, Python raises `asyncio.CancelledError` at the current `await`, and Rust drops the future. TypeScript abandons the body, because JavaScript cannot stop a running function: the body runs on, and Perennial refuses its later writes.
  - A shared thread seat has no grace (`CANCEL_GRACE_ON_BLOCKING_SHARED_TASK`). Its body runs on.

## Workflow Runs

A graph or a durable function is a workflow run. Its states are `ACTIVE`, `PAUSED`, `QUARANTINED`, `QUARANTINED_WHILE_PAUSED`, `ENDING`, `QUARANTINED_WHILE_ENDING` and `ENDED`. It ends with the same four end kinds. A task that runs as a step of a workflow run is a task run with its own states. See [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/).
