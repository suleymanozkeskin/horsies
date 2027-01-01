---
title: Retry Policy
section: python
summary: Choose which failures start a new attempt of a task run, how long the delay is, and how to make a retried body safe.
related: [defining-tasks, error-handling, ../concepts/fencing-token, retrieving-results]
tags: [tasks, retry, attempts, process loss, idempotency]
---

# Retry Policy

A retry policy says which failures of an attempt start a new attempt of the same run. The default of every task is `Retry.none()`: the first failed attempt ends the run, also when its worker was lost ([When a Worker Is Lost](#when-a-worker-is-lost)). A policy is part of the definition: `@perennial.task(..., retry=...)`.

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
| `*PROCESS_LOSS_CODES` | An attempt that was lost with its process and that did not cause the loss. See [When a Worker Is Lost](#when-a-worker-is-lost). |
| `*TIMEOUT_CODES` | An attempt that ran longer than its `timeout`: `TASK_TIMEOUT` and `TASK_STUCK`. |

A body that does not stop after its timeout ends with `TASK_STUCK`, not with `TASK_TIMEOUT`. So a policy with `on=(BuiltInCode.TASK_TIMEOUT,)` alone does not retry it. Write `on=(*TIMEOUT_CODES,)` to retry after every timeout.

A body that returned does not run again after a timeout code. When the work of Perennial after the return stops, the attempt ends with `TASK_STUCK_AFTER_RETURN`. A policy retries it only when `on=` names `BuiltInCode.TASK_STUCK_AFTER_RETURN`. Name it only for a body that can run twice: its effects already happened once.

A retry after a code of a dead or stuck child process runs in an isolated child process: `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`, `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED`, `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT`, `TASK_BLOCKED_EVENT_LOOP`, `TASK_STUCK` and `TASK_STUCK_AFTER_RETURN`. A worker with shared groups only starts one isolated child process for such a retry, in the place of one shared seat. See [Where the Next Attempt Runs](/perennial/workers/execution-modes/#where-the-next-attempt-runs). After a crash of a shared child process, the attempts of other runs of the same task can run alone too: see [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes).

`UNHANDLED_FAILED_OUTCOME` and `FAILED_OUTCOME_RETURNED` retry only when listed. `UNHANDLED_MAYBE_OUTCOME` never retries: a body that left a `Maybe...` outcome unlooked-at may have written, and a retry could write twice. A policy that lists it is refused with `RETRY_ON_UNHANDLED_MAYBE_OUTCOME`.

`AsyncPerennial.create` and `perennial check` also refuse these policies:

- A policy that names `STORED_INPUT_UNREADABLE`, `TASK_RUN_RECORD_UNREADABLE`, `TASK_RUN_BEGIN_REFUSED`, `RESULT_TOO_LARGE`, `STEP_INPUT_REFUSED`, `RUN_LIMIT_FULL`, `CHILD_DEPTH_LIMIT_REACHED` or `SIGNAL_WAIT_TIMED_OUT` (`RETRY_CODE_NOT_DECLARED_BY_TASK`). A task retry policy never retries these ends.
- A policy that names `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` or `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT` without every code of `PROCESS_LOSS_CODES` (`CERTAIN_CRASH_RETRY_WITHOUT_LOSS_CODES`).

## When a Worker Is Lost

**By default, Perennial does not run a body again when its process is lost.** The attempt fails, and with `Retry.none()` the run ends as failed. The body can have charged a card or sent a mail before its process died, and Perennial cannot know it. So it does not repeat a body whose outcome is unknown, unless the retry policy of the task says that a repeat is safe.

A run is never lost with its worker:

- A run that waits stays in the queue. A run that a worker claimed and did not begin goes back to the queue, with no failure.
- A workflow run, a durable function or a graph, goes on in its next wake-up, on any worker. Its steps are attempts of tasks: a step that ran in the lost process follows the retry policy of its task. A database step runs again without a policy, because nothing of it was recorded.

### What Ends an Attempt This Way

These events end the running attempts of a task with no retry by default:

- **A worker process dies or is killed:** a crash, an out-of-memory kill, a lost machine, a `SIGKILL` in a deploy.
- **A worker stops, and a body runs longer than the stop allows** (`shutdown_wait_limit`, 300 s by default).
- **A child process dies,** or the worker kills it because another run in it blocked or got stuck.
- **The database does not answer for a long time.** A worker whose beats do not commit for `self_stop_after` (120 s by default), counted from the send of its last committed beat, kills its child processes and stops. An outage of about 85 s can be enough: see [The Outage That a Worker Rides Through](/perennial/workers/heartbeats-recovery/#the-outage-that-a-worker-rides-through).

`PROCESS_LOSS_CODES` holds the code of each case that the attempt did not cause:

| Code | When it comes |
|------|---------------|
| `ATTEMPT_LOST_WITH_WORKER` | The worker process was lost, or it stopped itself in a long database outage. Another worker ends the attempt after the [death span and the settle span](/perennial/workers/heartbeats-recovery/#the-reaper), at most 310 s after the last beat with the default times. |
| `ATTEMPT_LOST_AT_WORKER_SHUTDOWN` | The body still ran at the end of the drain. |
| `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` | A shared child process died with several runs in it. |
| `ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED` | A child process that had run other work before died with this one run in it. |
| `ATTEMPT_LOST_SEAT_LEASE_EXPIRED` | The child process got no confirmed beat of its worker in time, and ended itself. |
| `ATTEMPT_LOST_SEAT_DEFECT` | A defect of Perennial ended the attempt where no code of a run can have caused it: of the seat, a frame of another protocol version, or a defect of the child process before any body began in it (exit 86). |
| `ATTEMPT_LOST_SEAT_START_TIMED_OUT` | TypeScript: the thread seat did not start within 30 seconds. No body ran. |
| `ATTEMPT_LOST_SEAT_START_FAILED` | TypeScript: the thread seat cannot start. No body ran. |
| `ATTEMPT_LOST_BEFORE_BODY_START` | The client process could not begin the body: its runtime was ending, or the run could not be handed to the body. No body ran. |
| `ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED` | The child process was ending while the body ran, and its runtime stopped under the body. The body may have run in part, so a retry repeats what it did: calls to other systems use the operation key. |
| `NEIGHBOUR_BLOCKED_LOOP` | Another run blocked the event loop of the shared child process, and the worker killed the child. |
| `NEIGHBOUR_STUCK` | Another run in the shared child process was stuck, and the worker killed the child at `max_drain_time`. |

These codes are not in the set, and a policy must name them itself:

- `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`: the attempt was alone in a fresh child process, and the child died. It can be the cause, for example with too much memory, and then the next attempt dies too. The body ran, so a retry runs its effects again. A policy that names it must also name `PROCESS_LOSS_CODES`.
- `ATTEMPT_PASSED_CHILD_MEMORY_LIMIT`: the attempt was alone in a fresh child process, and the child went above `recycle_above_memory_bytes` and ended itself. The body ran. The next attempt runs alone in an isolated child. A policy that names it must also name `PROCESS_LOSS_CODES`.
- `ATTEMPT_LOST_AFTER_BODY_RETURNED`: the body returned, and the runtime of the client process stopped before its result went out. A retry runs a body again that had returned.
- `ATTEMPT_LOST_NOT_HELD_BY_WORKER`: a failover of the database lost the record of the end. The body has normally run to its end. See [After a Failover to an Asynchronous Standby](/perennial/operations/deployment-topology/#after-a-failover-to-an-asynchronous-standby).
- `TASK_TIMEOUT`, `TASK_STUCK` and `TASK_BLOCKED_EVENT_LOOP`: the attempt itself ran too long or blocked its child process.

### Run Again after a Loss

Name `PROCESS_LOSS_CODES` in the policy, and give each outside effect the [operation key](/perennial/concepts/fencing-token/#the-operation-key) of the attempt. The key is the same in every attempt, so a system that keeps one effect for each key does the work one time:

```python title="charge_order.py"
import json
import os
import urllib.request
from datetime import timedelta

import perennial
from perennial import PROCESS_LOSS_CODES, Attempt, Execution, Ok, Retry, TaskResult


@perennial.task(
    "charge_order",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    retry=Retry.exponential(
        max_attempts=5,
        base=timedelta(seconds=2),
        max_delay=timedelta(minutes=1),
        jitter_pct=20,
        on=PROCESS_LOSS_CODES,
    ),
)
def charge_order(attempt: Attempt, order_id: str) -> TaskResult[str]:
    request = urllib.request.Request(
        os.environ["PAYMENT_URL"],
        data=json.dumps({"order_id": order_id}).encode(),
        headers={"Content-Type": "application/json", "Idempotency-Key": attempt.operation_key},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        return Ok(response.read().decode())
```

The same task in [TypeScript](/perennial/typescript/tasks/retry-policy/#when-a-worker-is-lost) and in [Rust](/perennial/rust/tasks/defining-tasks/#when-a-worker-is-lost).

- A system that takes no key can do the effect twice. Then leave the codes out, look at the failed run, and decide yourself.
- An effect in your own tables of the Perennial database needs no key: write it in a [database step](/perennial/concepts/workflows/durable-functions/#database-steps).
- `perennial check` does not report a task without these codes: the default is a valid choice.

### Deploy without Failed Attempts

**A deploy that kills a worker without a drain fails the attempts that run in it, unless their policy names `PROCESS_LOSS_CODES`.** Let the worker drain instead: send it `SIGTERM`, or call `app.ops.drain_worker(worker_id, reason=)`. It then claims nothing more, waits for its running bodies up to `shutdown_wait_limit`, and stops.

- Give the process supervisor a stop time of at least the one that the worker logs at its start, 562 s with the default times. A supervisor that ends the wait earlier kills the worker. On a platform with a shorter stop time (for example Kubernetes, 30 s by default), set `shutdown_wait_limit` so that it and the steps after the drain fit inside that time. The worker then ends each body that still runs with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN` before the kill. See [Restart Settings](/perennial/workers/worker-architecture/#restart-settings).
- Set `shutdown_wait_limit` (at most 1 hour) above the longest `timeout` of your tasks. A body that runs longer ends with `ATTEMPT_LOST_AT_WORKER_SHUTDOWN`.
- A long body can look for the stop request with the cause `WORKER_DRAINING` and return it. Its attempt is then released: it is no failure, and another worker runs the body again from its start.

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
