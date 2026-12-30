---
title: Retrieving Results
section: python
summary: Wait for the end of a task run, read its state and input, follow its published values and live output, and read its attempts.
related: [sending-tasks, defining-tasks, ../concepts/result-handling, error-handling]
tags: [tasks, wait, state, published, output, attempts]
---

# Retrieving Results

A send gives a run ref: `Sent(run)`. The ref is typed with the input, the output and the declared errors of the task. Every read and wait takes the ref and gives an outcome value. No read raises.

## A Complete Example

`tasks.py`:

```python title="tasks.py"
import asyncio
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, PublishedValue, TaskResult

PERCENT = PublishedValue("percent", int)


@perennial.task(
    "copy_files",
    execution=Execution.SHARED,
    timeout=timedelta(minutes=1),
    published=(PERCENT,),
)
async def copy_files(attempt: AsyncAttempt, input: int) -> TaskResult[int]:
    for step in range(1, input + 1):
        await attempt.output.write(f"copied {step}\n".encode())
        await attempt.publish(PERCENT, step * 100 // input)
        await asyncio.sleep(0.3)
    return Ok(input)


DEFINITIONS = Definitions(tasks=(copy_files,))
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
    AsyncPerennial,
    ChangeToken,
    Completed,
    Database,
    Err,
    Found,
    NoMoreValues,
    NoNewValueYet,
    NotCompleted,
    NotRead,
    OutputDone,
    OutputPosition,
    OutputRead,
    Ok,
    Published,
    Seen,
    Sent,
    StillOpen,
)

from tasks import DEFINITIONS, PERCENT, copy_files


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.send(copy_files, 4):
            case Sent(run):
                pass
            case other:
                raise SystemExit(f"send refused: {other}")

        # max_wait of zero reads the current answer once.
        match await app.wait(run, max_wait=timedelta(0)):
            case StillOpen():
                print("open")
            case Completed():
                print("already completed")
            case other:
                raise SystemExit(f"read: {other}")

        # Follow the published value: each wait returns the newest value after the token.
        token: ChangeToken | None = None
        latest = 0
        while True:
            match await app.wait_published(run, PERCENT, after=token, max_wait=timedelta(seconds=10)):
                case Seen(value, new_token):
                    latest, token = value, new_token
                case NoNewValueYet():
                    continue
                case NoMoreValues():
                    break
                case NotRead(reason):
                    raise SystemExit(f"published wait refused ({reason.code}): {reason.detail}")
        print("last published percent:", latest)

        # Read the live output of the newest attempt, chunk by chunk, until the run has ended.
        position: OutputPosition | None = None
        output = ""
        while True:
            match await app.wait_output(run, after=position, max_wait=timedelta(seconds=10)):
                case OutputRead(attempt, chunks):
                    output += b"".join(chunk.data for chunk in chunks).decode()
                    position = OutputPosition(attempt=attempt, number=chunks[-1].number)
                case OutputDone():
                    break
                case other:
                    raise SystemExit(f"output wait: {other}")
        print("output:", output.replace("\n", " ").strip())

        match await app.wait(run, max_wait=timedelta(seconds=30)):
            case Completed(value):
                print("completed with", value)
            case NotCompleted(reason):
                raise SystemExit(f"not completed ({reason.code}): {reason.detail}")
            case other:
                raise SystemExit(f"wait: {other}")

        # Reads of an ended run.
        match await app.state(run):
            case Found(state):
                print("state:", state.state)
            case other:
                raise SystemExit(f"state: {other}")
        match await app.published(run, PERCENT):
            case Published(value):
                print("published:", value)
            case other:
                raise SystemExit(f"published: {other}")
        match await app.input(run):
            case Found(value):
                print("input:", value)
            case other:
                raise SystemExit(f"input: {other}")
        match await app.attempts(run):
            case Found(attempts):
                print("attempts:", len(attempts))
            case other:
                raise SystemExit(f"attempts: {other}")


asyncio.run(main())
```

```bash
perennial check app:app
perennial worker app:app
python producer.py
```

```text
check passed: 1 definitions, 0 builders
[DEFAULT] queue (task copy_files): default (priority 50)
[DEFAULT] retry (task copy_files): none (at most one attempt)
[DEFAULT] retention (task copy_files): 7 days
[DEFAULT] cancel_grace (task copy_files): 5 s
[DEFAULT] output_limit (task copy_files): 1 GiB
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
open
last published percent: 100
output: copied 1 copied 2 copied 3 copied 4
completed with 4
state: ENDED COMPLETED
published: 100
input: 4
attempts: 1
```

## Waiting for the End

`app.wait(run, max_wait=)` waits for the end of the run for at most `max_wait`. `max_wait` is 0 or more with no maximum. Zero reads the current answer once. A pause of a workflow never ends a wait. When the database fails during a wait, the wait reads again inside `max_wait`. It answers `TransientError` when no read worked for `give_up_after`, counted from the first failed read.

The answer of a task run is one of these:

| Answer | Meaning |
|--------|---------|
| `Completed(value)` | The run completed. `value` has the output type of the task. |
| a declared error | The run ended with `Err(error)`. The instance of the declared error is the answer itself: `case DivisionByZero(numerator=n)`. |
| `NotCompleted(BuiltInFailure)` | The run failed with a Perennial code, such as `UNHANDLED_EXCEPTION` or `TASK_TIMEOUT`. |
| `NotCompleted(FailedOutcomeReturned)` | The body returned the failed outcome of one of its calls (`FAILED_OUTCOME_RETURNED`). `cause` holds the returned outcome. |
| `NotCompleted(Cancelled)` | The run was cancelled. |
| `NotCompleted(DeadlinePassed)` | The start bound (`start_by`) passed before an attempt began. |
| `StillOpen(state)` | `max_wait` passed and the run is open. `state` is a `TaskRunStateCode`. |
| `NotRead(reason)` | The wait could not read: the run does not exist or retention dropped it (`RunDroppedByRetention`), something else dropped its partition (`RunDroppedOutsideRetention`), its value was erased (`ValueErased`), the call is invalid, or the database failed. |

The type checker knows this list from the ref. A task with no declared error has no declared-error case. See [Error Handling](/perennial/tasks/error-handling/).

### The End Time of a Run

The end time stands in these places:

- The `ended_at` of each ended attempt in `app.attempts(run)`: `AttemptCompleted`, `AttemptFailed`, `AttemptEndedByEngine` and `AttemptCancelled`.
- The `ended_at` of the reason of a wait that ends `NotCompleted`: `BuiltInFailure`, `FailedOutcomeReturned`, `Cancelled` and `DeadlinePassed`.

`Completed(value)` and a declared error carry no end time: read the `ended_at` of the last attempt. `TaskRunFacts` of `app.state(run)` has no end time in 0.9.0: [issue #3121](https://github.com/suleymanozkeskin/perennial/issues/3121) tracks it.

## State

`app.state(run)` reads the state of a run once. `Found(TaskRunFacts)` carries `state` (open with a code, or ended with its end), the task name, the queue, the origin, the times `sent_at` and `due_at`, the start bound `start_by`, the `idempotency_key`, the `operation_key`, the `priority`, the `limit_place` and the `trace_id`. The task run codes are `WAITING`, `WAITS_FOR_WORKFLOW_RUN`, `CLAIMED`, `RUNNING`, `CANCELLING` and `ENDED`.

## Published Values

A task declares a `PublishedValue(name, type)` in `published=` and writes it with `await attempt.publish(value_declaration, value)`. A reader sees the latest value.

- `app.published(run, declaration)` gives `Published(value)`, or `NotPublishedYet` when the run has not written one.
- `app.wait_published(run, declaration, after=token, max_wait=)` waits for a value newer than `token`. `Seen(value, token)` carries the value and its token. `skipped` counts the values between `after` and `token`: the wait gives the latest value, not each value. `NoNewValueYet(state)` says that no newer value came within `max_wait` and that the run is open: wait again. `NoMoreValues(end)` says that the run ended and published no newer value: leave the loop. It comes at once after the end of the run. A value that the run published before its end and that you have not seen comes first, as `Seen`.
- A token belongs to one run. A token of another run gives `NotRead(TokenOfAnotherRun)`.
- A task body that fails to write gets no outcome: Perennial records the failure and the attempt goes on. A value over the protocol size is a defect (`PerennialDefect`).

## Live Output

`await attempt.output.write(chunk)` appends a chunk of 1 to 65,536 bytes to the output of the attempt. A chunk of another size is a defect (`PerennialDefect`). Chunk numbers start at 1 in every attempt. When a worker gives a running attempt back at its drain, the attempt runs again, and its new chunks follow the chunks that are there. Writes that a body starts at once are appended one after the other.

`app.wait_output(run, after=position, max_wait=)` reads the chunks after `position`. With no position it reads from chunk 1 of the newest attempt. `OutputRead` carries the attempt number and up to 1,000 chunks (4 MiB). `OutputDone` says that the run ended and every chunk was read. `NoOutputYet(state)` says that `max_wait` passed with no new chunk. Chunks send no notice: a waiting call reads again each second and at the end of the task, so it sees a chunk at most about 1 second after the write of the chunk.

An attempt stores at most the output limit of its task: 1 GiB when the task names none. The limit counts the bytes of each chunk and 112 bytes for its row and index entry, so many small chunks reach it as few large ones do. A task sets its own limit with `output_limit=OutputLimit.at_most(bytes)`, or none with `OutputLimit.UNLIMITED`.

- The chunk that would pass the limit is not stored, and no later chunk of this attempt is. The body goes on: `attempt.output.write` gives no outcome, and Perennial records the cut once with the code `OUTPUT_AFTER_LIMIT`.
- The limit is for each attempt. A retry starts its own output from chunk 1.
- `OutputCut(position)` says that the output of the attempt was cut and that every stored chunk was read. Read on with its `position`: the call then waits for the next attempt or the end of the run.
- With no limit the output of an attempt is cut only before chunk number 2,147,483,647.

## Input and Attempts

- `app.input(run)` gives `Found(input)`. A run that retention dropped gives `NotRead(RunDroppedByRetention)`. A value whose codec key was destroyed gives `NotRead(ValueErased)`.
- `app.attempts(run)` gives `Found(tuple of AttemptFacts)` in attempt order: one entry per attempt, up to 32,767.
  - A run that a worker claimed and did not begin shows `AttemptOpen` with `began_at` `None`. When the claim goes back to the queue before the body begins, the entry goes and the attempt number does not grow.
  - An attempt that a drain released (`AttemptReleasedAtDrain`) keeps its number, and the next claim shows the same number again.

## Run Refs Made From an Id

When your code has the definition of the run, make a typed ref from the id: `greet.ref(run_id)` for a task, a durable function or a graph. `app.wait` then gives the typed value and the declared errors. `TaskRunId.parse(text)` and `WorkflowRunId.parse(text)` read an id from its text.

When you only have a run id (for example from a log line or another service), build an id-only ref with `TaskRunRef.of_id`, `DurableRunRef.of_id`, or `GraphRunRef.of_id`. Because the definition was not supplied locally, the unknown metadata fields return the exported sentinel `NOT_KNOWN` (an instance of `NotKnown`), never `""` or `0`:

- `TaskRunRef.of_id(id).task_name` is `NOT_KNOWN`
- `DurableRunRef.of_id(id).workflow_name` and `workflow_version` are `NOT_KNOWN`
- `GraphRunRef.of_id(id).workflow_name` and `workflow_version` are `NOT_KNOWN`

Id-only refs are accepted by the calls that act on an existing run, and the core locates the run by id on the database:

- **Reads and waits:** `app.state`, `app.input`, `app.attempts`, `app.steps`, `app.history`, `app.published`, `app.wait`, `app.wait_change`, `app.wait_published`, `app.wait_output`, the context forms `ctx.state` and `ctx.published`, and the `ChangeOf` members of the durable waits
- **Signal and end request:** `app.signal`, `ctx.signal`, `app.request_end`, `ctx.request_end`
- **Commands and cancel:** `app.pause`, `app.resume`, `app.unblock`, `app.fail`, `app.cancel`, `app.move_to_version`, and their context forms
- **Rerun:** `app.rerun`, `app.rerun_keyed`, and in a caller transaction `tx.now.rerun` / `tx.after_commit.rerun_keyed` (in an app outbox both are in `tx.after_commit`, and the relay locates the run by id and keeps the workflow form from the ref's type)

A wait by `TaskRunRef.of_id(id)` leaves the stored values encoded, because no definition gives their types. `Completed` holds an `EncodedValue`: `text` is the JSON text of the value and `size_bytes` its size. A declared error comes as an `EncodedError`: `code` is its code, and `data` is an `EncodedValue`, `None` when the error has no data, or `ErrorDataErased` when its codec key was destroyed.

```python
import json
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Completed,
    EncodedError,
    EncodedValue,
    NotCompleted,
    NotRead,
    StillOpen,
    TaskRunId,
    TaskRunRef,
)


async def end_by_id(app: AsyncPerennial, task_id: TaskRunId) -> str:
    match await app.wait(TaskRunRef.of_id(task_id), max_wait=timedelta(seconds=10)):
        case Completed(EncodedValue(text=text)):
            return f"completed: {json.loads(text)}"
        case EncodedError(code=code, data=EncodedValue(text=text)):
            return f"declared error {code}: {json.loads(text)}"
        case EncodedError(code=code):
            return f"declared error {code} with no data"
        case NotCompleted(reason):
            return f"not completed: {reason.code}"
        case StillOpen(state):
            return f"still {state}"
        case NotRead(reason):
            return f"not read: {reason.code}"
```

When you do not know the form of a workflow run, `await app.workflow_run(id)` reads it: `Found` with a `DurableRunRef` or a `GraphRunRef`, or `NotRead(reason)`.

An id-only ref names no definition, so its calls check no name. A workflow ref names the form of the run, and a read, a wait, a rerun, a signal or a command by a ref of the other form answers `RunOfAnotherDefinition`: `found` names the workflow of the run, and nothing changes.

Inside a durable function, a replay takes the recorded answer of each read. So the replay stays valid after retention removed the target run. In a durable body, the core reads the definition of the run from its row when the ref names none. A recorded read, a wait member or a command through a ref of another definition or of the other workflow form answers `RunOfAnotherDefinition` and changes nothing.

```python
from perennial import AsyncPerennial, DurableRunRef, NOT_KNOWN, TaskRunId, TaskRunRef, WorkflowRunId


async def read_runs_by_id(app: AsyncPerennial, task_id: TaskRunId, workflow_id: WorkflowRunId) -> None:
    task_ref = TaskRunRef.of_id(task_id)
    assert task_ref.task_name is NOT_KNOWN

    workflow_ref = DurableRunRef.of_id(workflow_id)
    assert workflow_ref.workflow_name is NOT_KNOWN
    assert workflow_ref.workflow_version is NOT_KNOWN

    print(await app.state(workflow_ref))
    print(await app.rerun(workflow_ref, reason="retry after fix"))
```

## Next Steps

- [Retry Policy](/perennial/tasks/retry-policy/)
- [Error Handling](/perennial/tasks/error-handling/)
- [Outcomes](/perennial/concepts/result-handling/)
