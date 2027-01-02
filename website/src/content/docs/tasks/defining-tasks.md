---
title: Defining Tasks
section: python
summary: Declare a task with the task decorator, choose where it runs, and give it declared errors, a queue and a time limit.
related: [sending-tasks, retrieving-results, retry-policy, error-handling, ../workers/execution-modes]
tags: [tasks, definitions, execution, queue, tutorial]
---

# Defining Tasks

A task is an `async def` or `def` function that Perennial runs on a worker. The decorator `@perennial.task` declares it. Every task goes into a `Definitions` value. A process that sends or runs the task builds its app from the same `Definitions`.

## A Complete Example

The program has three files: `tasks.py`, `app.py` and `producer.py`. It defines five tasks. Each task shows one decision of a definition.

`tasks.py`:

```python title="tasks.py"
import time
from datetime import timedelta

import perennial
from perennial import (
    AsyncAttempt,
    Attempt,
    Definitions,
    Err,
    Execution,
    Ok,
    Queue,
    Retention,
    TaskResult,
)

REPORTS = Queue("reports", priority=10)


class DivisionByZero(perennial.Error, code="DIVISION_BY_ZERO"):
    numerator: int


@perennial.task("add", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def add(attempt: AsyncAttempt, input: tuple[int, int]) -> TaskResult[int]:
    return Ok(input[0] + input[1])


@perennial.task("slugify", execution=Execution.SHARED, timeout=timedelta(seconds=15))
def slugify(attempt: Attempt, input: str) -> TaskResult[str]:
    time.sleep(0.05)
    return Ok(input.lower().replace(" ", "-"))


@perennial.task(
    "render_report",
    execution=Execution.ISOLATED,
    timeout=timedelta(minutes=1),
    queue=REPORTS,
    retention=Retention.days(30),
    cancel_grace=timedelta(seconds=10),
)
async def render_report(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    return Ok(f"report:{input}:attempt-{attempt.number}")


@perennial.task("divide", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def divide(attempt: AsyncAttempt, input: tuple[int, int]) -> TaskResult[int, DivisionByZero]:
    numerator, denominator = input
    if denominator == 0:
        return Err(DivisionByZero(numerator=numerator))
    return Ok(numerator // denominator)


@perennial.task("explode", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def explode(attempt: AsyncAttempt, input: str) -> TaskResult[str]:
    raise ValueError(f"cannot handle {input}")


DEFINITIONS = Definitions(tasks=(add, slugify, render_report, divide, explode))
```

`app.py` builds the app of the worker. The app of a sender is the same call without `worker=`.

```python title="app.py"
import os
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Database,
    Err,
    IsolatedProcesses,
    Ok,
    SharedAsyncProcesses,
    SharedThreadProcesses,
    Worker,
)

from tasks import DEFINITIONS

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
    shared_thread=SharedThreadProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=30)),
    isolated=IsolatedProcesses(count=1),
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

`producer.py` sends one run of each task and prints how each ended:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Cancelled,
    Completed,
    Database,
    Err,
    NotCompleted,
    Ok,
    Sent,
    StillOpen,
    BuiltInFailure,
)

from tasks import DEFINITIONS, DivisionByZero, add, divide, explode, render_report, slugify

WAIT = timedelta(seconds=30)


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.send(add, (2, 3)):
            case Sent(run):
                print("add:", await app.wait(run, max_wait=WAIT))
            case other:
                raise SystemExit(f"send refused: {other}")

        match await app.send(slugify, "Hello World"):
            case Sent(run):
                print("slugify:", await app.wait(run, max_wait=WAIT))
            case other:
                raise SystemExit(f"send refused: {other}")

        match await app.send(render_report, "q4"):
            case Sent(run):
                print("render_report:", await app.wait(run, max_wait=WAIT))
            case other:
                raise SystemExit(f"send refused: {other}")

        match await app.send(divide, (7, 0)):
            case Sent(run):
                match await app.wait(run, max_wait=WAIT):
                    case Completed(value):
                        print("divide:", value)
                    case DivisionByZero(numerator=numerator):
                        print("divide: declared error DIVISION_BY_ZERO for", numerator)
                    case other:
                        raise SystemExit(f"divide did not end as expected: {other}")
            case other:
                raise SystemExit(f"send refused: {other}")

        match await app.send(explode, "x"):
            case Sent(run):
                match await app.wait(run, max_wait=WAIT):
                    case NotCompleted(BuiltInFailure(code=code)):
                        print("explode: failed with", code.value)
                    case NotCompleted(Cancelled()) | StillOpen():
                        raise SystemExit("explode did not fail")
                    case other:
                        raise SystemExit(f"explode did not end as expected: {other}")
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
check passed: 5 definitions, 0 builders
[DEFAULT] queue (task add): default (priority 50)
[DEFAULT] retry (task add): none (at most one attempt)
[DEFAULT] retention (task add): 7 days
[DEFAULT] cancel_grace (task add): 5 s
[DEFAULT] output_limit (task add): 1 GiB
[DEFAULT] queue (task slugify): default (priority 50)
[DEFAULT] retry (task slugify): none (at most one attempt)
[DEFAULT] retention (task slugify): 7 days
[DEFAULT] retry (task render_report): none (at most one attempt)
[DEFAULT] queue (task divide): default (priority 50)
[DEFAULT] retry (task divide): none (at most one attempt)
[DEFAULT] retention (task divide): 7 days
[DEFAULT] cancel_grace (task divide): 5 s
[DEFAULT] output_limit (task divide): 1 GiB
[DEFAULT] queue (task explode): default (priority 50)
[DEFAULT] retry (task explode): none (at most one attempt)
[DEFAULT] retention (task explode): 7 days
[DEFAULT] cancel_grace (task explode): 5 s
[DEFAULT] output_limit (task explode): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
add: Completed(value=5)
slugify: Completed(value='hello-world')
render_report: Completed(value='report:q4:attempt-1')
divide: declared error DIVISION_BY_ZERO for 7
explode: failed with UNHANDLED_EXCEPTION
```

## The Decorator

`@perennial.task(name, *, execution, timeout, ...)` has three required arguments. Every other argument has a default.

| Argument | Required | Default | Meaning |
|----------|----------|---------|---------|
| `name` | yes | | The name that the database stores. Keep it stable: renaming a task orphans its stored runs. |
| `execution` | yes | | `Execution.SHARED` or `Execution.ISOLATED`. See below. |
| `timeout` | yes | | The time limit of one attempt, from 1 second to 49.7 days. An attempt over the limit ends with the code `TASK_TIMEOUT`, or `TASK_STUCK` when its body does not stop. The time counts from the begin of the body: on an async seat, the time that the body waits for the event loop does not count. |
| `queue` | no | `Queue.DEFAULT` | The queue where runs wait to be claimed. |
| `retry` | no | `Retry.none()` | Which failures start a new attempt. See [Retry Policy](/perennial/tasks/retry-policy/). |
| `retention` | no | `Definitions(default_retention=...)`, 7 days | How long the record of an ended run is kept. |
| `cancel_grace` | no | 5 seconds | The time that the body has to stop after a cancel, and on an async seat or in an isolated child after the timeout too. Then Perennial stops it. A shared `def` body takes none. An isolated task with `LEAVE_TO_BODY` takes no default grace. |
| `on_stop_request` | no | `OnStopRequest.KILL_AFTER_GRACE` | Isolated tasks only: what happens after `cancel_grace`. `LEAVE_TO_BODY` leaves the stop to the body: the body must call `attempt.stop_request()` or `attempt.wait_stop_request()`. `perennial check` lists a body that calls neither with the finding `STOP_REQUEST_NOT_READ`. |
| `output_limit` | no | 1 GiB | How much live output one attempt stores: `OutputLimit.at_most_bytes(bytes)` or `OutputLimit.UNLIMITED`. See [Live Output](/perennial/tasks/retrieving-results/#live-output). |
| `published` | no | none | The published values that the task writes. See [Retrieving Results](/perennial/tasks/retrieving-results/). |
| `run_limit` | no | none | A `RunLimit` or `KeyedRunLimit` that bounds the open runs of this kind. |

## Execution and the Kind of the Body

`execution` and the kind of the body together choose the seat of a run.

| Declaration | Seat | Attempt type |
|-------------|------|--------------|
| `Execution.SHARED`, `async def` | an async seat in a shared child process | `AsyncAttempt` |
| `Execution.SHARED`, `def` | a thread seat in a shared child process | `Attempt` |
| `Execution.ISOLATED`, `async def` or `def` | a child process that serves one run at a time | `AsyncAttempt` or `Attempt` |

By default, a shared task that had a run in a crashed shared child process runs its next attempts alone in an isolated child process, until its tests clear it or `app.tasks.share_again` is called. A worker with no `IsolatedProcesses` runs one such attempt at a time. `Cluster(suspected_tasks=SuspectedTasks.KEEP_SHARED)` turns this off. See [A Task That Crashes Shared Child Processes](/perennial/workers/execution-modes/#a-task-that-crashes-shared-child-processes).

A body reads a stop request with `attempt.stop_request()`. What stops the body depends on the seat:

| Seat | After a cancel | At the `timeout` | At a worker drain |
|------|----------------|------------------|-------------------|
| Async seat | Perennial cancels the coroutine when `cancel_grace` passes: `asyncio.CancelledError` is raised at its current `await`. | As after a cancel. | The worker waits for the body, up to `shutdown_wait_limit`. |
| Thread seat | The body runs on: a thread cannot be cancelled. Its `timeout` still applies. | The body runs on. The child process takes no new run. The worker kills it when only stuck runs remain in it, or `max_drain_time` later at the latest. | The worker waits for the body, up to `shutdown_wait_limit`. |
| Isolated child process | The child process is killed when `cancel_grace` passes. With `on_stop_request=OnStopRequest.LEAVE_TO_BODY` the body stops itself. | As after a cancel. With `on_stop_request=OnStopRequest.LEAVE_TO_BODY` the child process is killed 5 seconds after the timeout. | The worker waits for the body, up to `shutdown_wait_limit`. |

See [Stop Requests](/perennial/tasks/error-handling/#stop-requests).

The worker must have a child process group for the mode of each task. See [Running a Worker](/perennial/quick-start/running-a-worker/).

An `async def` body must await the asyncio tasks and the calls in a thread (`asyncio.to_thread`) that it starts. The attempt ends only after they have ended. An isolated run that leaves such work costs its child process. See [When a Seat Is Free Again](/perennial/workers/execution-modes/#when-a-seat-is-free-again).

## The Body

The body takes the attempt and one input value and returns a `TaskResult`.

- The input is one value. Its type and the result type are the contract of the task, and Perennial holds every stored value to them. Perennial encodes dataclasses, pydantic models, `TypedDict` types, `None`, `bool`, `int`, `float`, `str`, `bytes`, `UUID`, a `datetime` with a time zone, `date`, `time`, `Decimal`, `timedelta`, enums, `Literal`, lists, tuples, sets, `dict[str, ...]`, unions of these types, and run ids and run refs. Another type is refused by `AsyncPerennial.create` and `perennial check` with `TYPE_CANNOT_CROSS_WIRE`. A tuple has one type for each item, or `tuple[T, ...]`; a tuple with an unpacked part, such as `tuple[int, *tuple[bool, ...]]`, is refused.
- To change a type while runs hold values of it, add a field with a default and deploy the workers before the producers. A stored value that does not fit is refused when it is read. See [Change a Stored Type](/perennial/operations/deploying-code-changes/#change-a-stored-type).
- An `async def` body awaits the asyncio tasks that it starts. Perennial waits for a task that the body leaves, and then cancels it: see [Tasks That the Body Leaves](/perennial/workers/shared-async-tasks/#tasks-that-the-body-leaves).
- `Ok(value)` ends the run as completed with the value.
- A value that a body returned belongs to Perennial until the end of the run is stored. Other code must not change it: no asyncio task, thread or shared cache may write to a list, dict or object that the body returned. A large value is encoded in pieces, and other code of the process runs between them, so a change can be stored in part. When other code keeps the object, return a copy.
- `Err(error)` ends the run with a declared error. The error is an instance of a class that extends `perennial.Error` and names its code with `code=`. The result type lists it: `TaskResult[int, DivisionByZero]`. The code starts with `A-Z` and then uses `A-Z`, `0-9` and `_`, and has 1 to 64 bytes; another text gives `ERROR_CODE_TEXT_INVALID`. A code that equals a built-in code, `WORKFLOW_STOPPED`, another end code of a run (such as `CANCELLED_BY_RUN`), an outcome kind, or a reason name or code is refused with `ERROR_CODE_RESERVED`.
- An exception that the body does not catch ends the attempt with the code `UNHANDLED_EXCEPTION`. A returned value of the wrong type ends it with `RETURN_TYPE_MISMATCH`. Neither is a declared error.
- The stored end of an `UNHANDLED_EXCEPTION` holds the type and the text of the exception, as `ValueError: amount is negative`. The web UI shows it with the attempt (`error_message` in the JSON API). The traceback is not stored: the worker writes it to its log.

#### Any JSON Value

An input, a result or a field that holds any JSON value takes one of these types. Each one passes the wire check:

| Type | Holds |
|------|-------|
| `Any`, `object` | Any JSON value |
| `dict`, `dict[str, Any]`, `dict[str, object]` | A JSON object. The keys are text: `dict[int, Any]` is refused with `TYPE_CANNOT_CROSS_WIRE`. |
| `list[Any]` | A JSON array |
| A recursive type alias | Any JSON value, and the type checker knows the form of each part |

```python
from dataclasses import dataclass

type Json = None | bool | int | float | str | list[Json] | dict[str, Json]


@dataclass(frozen=True)
class Webhook:
    source: str
    payload: Json
```

A value under these types reads back as parsed JSON: `dict`, `list`, `str`, `int`, `float`, `bool` and `None`. A dataclass that a sender puts under `Any` reads back as a `dict`, not as the dataclass.

#### A Value Reads Back Equal

A reader gets a value that is equal to the one that was given. A class with code of its own can break this: the code runs again when a reader makes the value.

```python
from dataclasses import dataclass


@dataclass
class Parcel:
    weight: int

    def __post_init__(self) -> None:
        self.weight *= 2  # runs again at each read
```

`Parcel(3)` has the weight 6. Its stored form holds 6, and a reader would get 12. Perennial refuses such a value before it stores it:

- A task body that returns it ends with `RESULT_DOES_NOT_READ_BACK`.
- A send, a start or a signal with it is refused as an input that does not fit.
- A durable function that returns it does not end: its run is quarantined with the reason `RESULT_DOES_NOT_READ_BACK`. A corrected build and an unblock complete the run.
- `ctx.record`, `ctx.publish` and a step input raise a `PerennialDefect`.

The message names the class and the field. Perennial compares only values of a type that can differ: a dataclass with `__post_init__`, a field with `init=False` or its own `__init__`, and a pydantic model with a validator, `model_post_init` or its own `__init__`. A class whose code changes nothing the second time, such as one that strips a text, passes.

The attempt gives the facts of this try:

| Property | Meaning |
|----------|---------|
| `attempt.number` | The 1-based attempt number. |
| `attempt.operation_key` | The same text in every attempt of the run and in every rerun of it. Pass it to an outside system as its equality key. |
| `attempt.fencing_token` | Grows with every attempt. Pass it to a store that refuses a write with a lower token. See [Fencing Token](/perennial/concepts/fencing-token/). |
| `attempt.run_id` | The id of the task run. |
| `attempt.app` | The calls that a body may make without waiting: sends, starts, signals, `repeat`, the commands on a run, and the reads `state`, `published` and `workflow_run`. A call that writes commits only while the attempt holds its claim: after that it gives `AttemptLostClaim`, and nothing was written. |
| `attempt.origin` | What made this run, as an `Origin` value: `SentByCaller`, `ScheduledFire`, `SentByRun`, `RerunOf` or `EndHookOf`. |
| `attempt.root_origin` | The origin of the root run of the run tree of this attempt. A rerun starts a new tree, so every attempt in that tree reads `RerunOf` with the direct source of the rerun. |
| `attempt.worker` | The id of the worker, or `RanOnTestRuntime` on the test runtime. |
| `attempt.publish(declaration, value)`, `attempt.read_published(declaration)` | Write a published value, and read the latest one that this run wrote. See [Published Values](/perennial/tasks/retrieving-results/#published-values). |
| `attempt.output.write(chunk)` | Append a chunk to the live output. See [Live Output](/perennial/tasks/retrieving-results/#live-output). |
| `attempt.stop_request()` | The stop request that reached the attempt, or `NoStopRequest`. See [Stop Requests](/perennial/tasks/error-handling/#stop-requests). |
| `await attempt.wait_stop_request()` | Waits until a stop request reaches the attempt, and gives it (`async def` bodies only). See [Wait for a Stop Request](/perennial/tasks/error-handling/#wait-for-a-stop-request). |

## Definitions

`Definitions(tasks=(...), workflows=(...), schedules=ScheduleSet(name, (...)), default_retention=..., cluster=Cluster(...))` is the registry of the program. It is a pure value: `perennial check` reads it with no database. Each list holds up to 10,000 entries. A queue, a run limit, a signal or a published value comes from the definitions that name it, so it needs no list of its own. `cluster` holds the settings of the whole database.

### One Registry for One Database

The workers of one database share one registry, which is in the database. Each worker writes its definitions there when it starts. The newest registration wins.

| Definition | What the newest registration sets |
|------------|-----------------------------------|
| A task | Its queue, its options and its retention, for the next send. |
| The `Cluster` settings | The whole value. |
| The code schedules | The schedules of its own `ScheduleSet`. It never changes another set. See [One Schedule Set for Each Service](/perennial/scheduling/scheduler-overview/#one-schedule-set-for-each-service). |

Two services on one database can each list their own tasks. When both list one task, give it the same options in both, and give both the same `Cluster` settings. During a rolling deploy, the worker that started last decides. `perennial check --live` reports a live worker that registered another task mode, other task options, other cluster settings or other schedules of the same schedule set than this build: `WORKERS_DISAGREE_ON_TASK_MODE`, `WORKERS_DISAGREE_ON_TASK_QUEUE_OR_OPTIONS`, `WORKERS_DISAGREE_ON_CLUSTER_SETTINGS` and `WORKERS_DISAGREE_ON_SCHEDULES`.

## Queues

`Queue(name, priority=, cap=)` names a queue. `priority` 1 is the highest and 100 the lowest. `cap` is `Cap.UNLIMITED` or `Cap.at_most(limit)`: the most attempts and workflow wake-ups of the queue that are claimed or running at once. A definition with no `queue` uses `Queue.DEFAULT`: the name `default`, priority 50, no cap.

## Next Steps

- [Sending Tasks](/perennial/tasks/sending-tasks/)
- [Retrieving Results](/perennial/tasks/retrieving-results/)
- [Retry Policy](/perennial/tasks/retry-policy/)
- [Error Handling](/perennial/tasks/error-handling/)
