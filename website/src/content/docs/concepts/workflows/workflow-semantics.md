---
title: Workflow Semantics
section: shared
summary: The states of a workflow run and of its steps, the commands that move a run between states, deadlines, quarantine, and the rules that hold for a graph and for a durable function alike.
related: [graphs, durable-functions, signals, subworkflows, ../../tasks/errors]
tags: [workflow, states, commands, pause, cancel, quarantine, deadline]
---

# Workflow Semantics

A graph and a durable function are two forms of one workflow. Both forms have the same run states, the same deadlines, the same child runs and the same end kinds. They take the same commands and signals, with the exceptions that the section Commands names. This page states the rules that hold for both.

## Run States

A workflow run is in one of seven states.

| State | Meaning |
|-------|---------|
| `ACTIVE` | The run is open. Nodes or steps start and run. |
| `PAUSED` | The run is open. Nothing new starts. Running steps finish. `pause_reason` is `OPERATOR`, `RUN` (another run paused it) or `PARENT`. |
| `QUARANTINED` | The engine cannot go on while the run is active. No wake-up runs until a command. |
| `QUARANTINED_WHILE_PAUSED` | The run was paused when it was quarantined. |
| `ENDING` | The run is ending. Running steps or children finish or cancel before the end record commits. |
| `QUARANTINED_WHILE_ENDING` | The run was ending when it was quarantined. |
| `ENDED` | The run ended with one of four end kinds. |

A run ends with one of four **end kinds**:

| End kind | Wait answer | Meaning |
|----------|-------------|---------|
| `COMPLETED` | `Completed(value)` | The run returned a value, or a graph met its end rule. |
| `FAILED` | The declared error itself (durable function), `NotCompleted(FailedOutcomeReturned)`, `NotCompleted(SystemFailure)`, or `NotCompleted(EndJoinNotMet)` (graph) | The declared error that a durable function returned, a returned failed outcome, a failed outcome that nobody looked at, a horsies cause (`FAILED_BY_OPERATOR`, `FAILED_BY_RUN`), or `END_JOIN_NOT_MET` for a graph. |
| `CANCELLED` | `NotCompleted(Cancelled)` | A command, a parent, an end request that the body accepted, a window that passed (`END_WINDOW_PASSED` and its two forms for a run that waited for a run limit place or for a paused queue), or a delayed run that arrived at a full run limit (`REFUSED_BY_RUN_LIMIT`). |
| `DEADLINE_PASSED` | `NotCompleted(DeadlinePassed)` | The deadline of the run passed while it was open. |

`app.state(run)` reads the state, the commands that the state allows (`allowed_commands`), the times, the deadline and the version.

## Commands

A command is a write on an open run. Each command takes a `reason` of 1 to 1,024 bytes, which the history of the run records.

| Command (Python) | Command (TypeScript) | Command (Rust) | Allowed in | Does |
|---------|---------|---------|-----------|------|
| `app.pause(run, reason=)` | `app.pause(run, { reason })` | `app.pause(&run, reason)` | `ACTIVE` | Nothing new starts. Running steps finish. A signal that arrives is buffered. |
| `app.resume(run, reason=)` | `app.resume(run, { reason })` | `app.resume(&run, reason)` | `PAUSED` and `QUARANTINED_WHILE_PAUSED` | The run goes on. |
| `app.cancel(run, running_steps=, reason=)` | `app.cancel(run, { runningSteps, reason })` | `app.cancel(&run, how, reason)` | `ACTIVE`, `PAUSED` and the states that a state read lists | Ends the run `CANCELLED`. Waiting and claimed steps are always cancelled. `RunningSteps.STOP_RUNNING_STEPS` stops running steps. `LET_RUNNING_STEPS_FINISH` lets them finish while the run is `ENDING`. |
| `app.fail(run, running_steps=, reason=)` | `app.fail(run, { runningSteps, reason })` | `app.fail(&run, running_steps, reason)` | `ACTIVE`, `PAUSED` and the states that a state read lists | Ends the run `FAILED` with `FAILED_BY_OPERATOR`. |
| `app.unblock(run, quarantine=, reason=)` | `app.unblock(run, { quarantine, reason })` | `app.unblock(&run, &quarantine, reason)` | a quarantined state | Returns the run to the state it had. `quarantine` must be the current id. |
| `app.request_end(run, window=, reason=)` | `app.requestEnd(run, { window, reason })` | `app.request_end(&run, window, reason)` | a durable function run | Delivers the end request. See [Signals](/horsies/concepts/workflows/signals/#the-end-request). |
| `app.move_to_version(run, version=, reason=)` | `app.moveToVersion(run, { version, reason })` | `app.move_to_version(&run, version, reason)` | a durable function run | The next wake-up replays on another version. |

A pause and a resume of a run reach its open child runs. The resume of the parent ends only a pause that came from the parent: a child that you paused yourself stays paused until you resume it. When a paused parent ends and a child keeps running (`KEEP_RUNNING`), the child goes on, unless you paused it yourself.

`state.allowed_commands` (TypeScript: `state.allowedCommands`, a `ReadonlySet`) lists the commands that the current state allows. An `ACTIVE` durable-function run allows `PAUSE`, `CANCEL`, `FAIL`, `REQUEST_END` and `MOVE_TO_VERSION`. An `ACTIVE` graph run allows `PAUSE`, `CANCEL` and `FAIL`. A `PAUSED` run allows `RESUME`, `CANCEL` and `FAIL`, and a durable-function run also allows `MOVE_TO_VERSION`. A graph takes no `request_end`, no `move_to_version`, and only signals with no reply. A command that the state does not allow gives `NotApplied(CommandNotAllowedInState)`. A command on a run that holds the state already gives `AlreadyInTargetState`. A body can command other runs with the same calls on `ctx`, but never its own run (`CommandOnOwnRun`). A lost reply gives `MaybeApplied` with `retry` `ONLY_AS_REPEAT`, and `app.repeat` does not take it. A command sets a state, so the same call again is safe, and its answer shows whether the first call was applied. See [The Same Call Again](/horsies/tasks/errors/#the-same-call-again).

A cancel of a run that is quarantined while ending lifts the quarantine and keeps the end of the run. The cancel of a parent does not do this for its child: a child that is `QUARANTINED_WHILE_ENDING` stays so, and the parent stays `ENDING`, until an operator unblocks or cancels the child.

The Rust client takes a reference to the run and the options as plain arguments. The TypeScript client spells every name in camel case and takes the options of a call as one object. `RunningSteps.STOP_RUNNING_STEPS` and `LET_RUNNING_STEPS_FINISH` are the strings `"STOP_RUNNING_STEPS"` and `"LET_RUNNING_STEPS_FINISH"`. `pause_reason` is `pauseReason`, `buffer_limit` is `bufferLimit`, `end_hooks` is `endHooks`, and `ChildAtParentEnd` is the option `whenParentEnds` (`"KEEP_RUNNING"`). The names of reasons (`CommandNotAllowedInState`, `RunAlreadyEnded`, `QuarantineNotCurrent`) and their codes are the same in all three clients.

## A Complete Example

`lifecycle.py` defines a durable function that waits for a signal, and a durable function that raises an exception.

```python title="lifecycle.py"
from dataclasses import dataclass
from datetime import timedelta

import horsies
from horsies import (
    AsyncWorkflowContext,
    Definitions,
    Execution,
    First,
    Ok,
    Signal,
    SignalReceived,
    TimeReached,
    WorkflowResult,
)


@horsies.signal("go", buffer_limit=5)
@dataclass(frozen=True)
class Go(Signal):
    by: str


@horsies.durable_function(
    "waiter",
    version=1,
    execution=Execution.SHARED,
    deadline=timedelta(hours=1),
    signals=(Go,),
)
async def waiter(ctx: AsyncWorkflowContext, input: str) -> WorkflowResult[str]:
    match await ctx.wait_first(Go.arrival(match_key=input), until=timedelta(minutes=30)):
        case First(SignalReceived(payload=Go(by=who))):
            return Ok(f"{input} released by {who}")
        case TimeReached():
            return Ok(f"{input} timed out")


@horsies.durable_function("buggy", version=1, execution=Execution.SHARED, deadline=timedelta(hours=1))
async def buggy(ctx: AsyncWorkflowContext, input: str) -> WorkflowResult[str]:
    raise ValueError(f"cannot handle {input}")


DEFINITIONS = Definitions(workflows=(waiter, buggy))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from horsies import AsyncHorsies, Database, Err, Ok, SharedAsyncProcesses, Worker, WorkflowPolicy

from lifecycle import DEFINITIONS

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
    workflows=WorkflowPolicy(wake_up_crash_limit=3),
)


def build_app() -> AsyncHorsies:
    match AsyncHorsies.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
    ):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid horsies config: {error.problems}")


app = build_app()
```

`producer.py` pauses and resumes a run, cancels another run, and ends a quarantined run:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from horsies import (
    Applied,
    AsyncHorsies,
    Cancelled,
    Completed,
    Database,
    Err,
    Found,
    NotCompleted,
    Ok,
    RunningSteps,
    Signaled,
    Started,
    SystemFailure,
    WorkflowRunQuarantined,
    WorkflowRunPaused,
)

from lifecycle import DEFINITIONS, Go, buggy, waiter

WAIT = timedelta(seconds=30)


async def main() -> None:
    match AsyncHorsies.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid horsies config: {error.problems}")

    async with app:
        # Pause, signal, resume.
        match await app.start(waiter, "w1"):
            case Started(run):
                pass
            case other:
                raise SystemExit(f"start refused: {other}")
        match await app.pause(run, reason="docs example"):
            case Applied():
                pass
            case other:
                raise SystemExit(f"pause: {other}")
        match await app.state(run):
            case Found(state):
                match state.state:
                    case WorkflowRunPaused():
                        print("state:", state.state)
                    case other:
                        raise SystemExit(f"state: {other}")
                print("commands allowed:", sorted(c.value for c in state.allowed_commands))
            case other:
                raise SystemExit(f"state: {other}")
        match await app.signal(run, Go(by="ada"), match_key="w1"):
            case Signaled(sent):
                print("signal while paused:", sent.delivery.value)
            case other:
                raise SystemExit(f"signal: {other}")
        match await app.resume(run, reason="docs example"):
            case Applied():
                pass
            case other:
                raise SystemExit(f"resume: {other}")
        match await app.wait(run, max_wait=WAIT):
            case Completed(text):
                print("after resume:", text)
            case other:
                raise SystemExit(f"wait: {other}")

        # Cancel an open run.
        match await app.start(waiter, "w2"):
            case Started(second):
                pass
            case other:
                raise SystemExit(f"start refused: {other}")
        match await app.cancel(second, running_steps=RunningSteps.STOP_RUNNING_STEPS, reason="docs example"):
            case Applied():
                pass
            case other:
                raise SystemExit(f"cancel: {other}")
        match await app.wait(second, max_wait=WAIT):
            case NotCompleted(Cancelled(code=code)):
                print("cancelled with", code.value)
            case other:
                raise SystemExit(f"wait: {other}")

        # A body that raises quarantines its run. An operator ends it.
        match await app.start(buggy, "b1"):
            case Started(third):
                pass
            case other:
                raise SystemExit(f"start refused: {other}")
        for _ in range(30):
            match await app.state(third):
                case Found(state) if isinstance(state.state, WorkflowRunQuarantined):
                    print("quarantine:", state.state.quarantine.reason.value)
                    break
                case _:
                    await asyncio.sleep(0.5)
        else:
            raise SystemExit("the run was not quarantined")
        match await app.fail(third, running_steps=RunningSteps.STOP_RUNNING_STEPS, reason="docs example"):
            case Applied():
                pass
            case other:
                raise SystemExit(f"fail: {other}")
        match await app.wait(third, max_wait=WAIT):
            case NotCompleted(SystemFailure(code=code)):
                print("failed with", code.value)
            case other:
                raise SystemExit(f"wait: {other}")


asyncio.run(main())
```

```bash
horsies check app:app
horsies worker app:app
python producer.py
```

```text
check passed: 2 definitions, 0 builders
[DEFAULT] queue (workflow waiter version 1): default (priority 50)
[DEFAULT] retention (workflow waiter version 1): 7 days
[DEFAULT] queue (workflow buggy version 1): default (priority 50)
[DEFAULT] retention (workflow buggy version 1): 7 days
state: PAUSED OPERATOR
commands allowed: ['CANCEL', 'FAIL', 'MOVE_TO_VERSION', 'RESUME']
signal while paused: BUFFERED
after resume: w1 released by ada
cancelled with CANCELLED_BY_OPERATOR
quarantine: WORKFLOW_CODE_RAISED
failed with FAILED_BY_OPERATOR
```

## Quarantine

The engine quarantines a run when it cannot go on while the run is active. The cause is one of the `QuarantineReason` values, such as `WORKFLOW_CODE_RAISED` (the body or the builder raised), `JOURNAL_MISMATCH` (a replay met another call than the record), `STEP_NOT_IN_DEFINITIONS` (a worker lacks a task), `SEGMENT_FULL`, and `WAKE_UP_CRASH_LIMIT_REACHED`. [Errors Reference](/horsies/tasks/errors/#quarantine-reasons-quarantinereason) lists them all.

- A quarantined run runs no wake-up. Signals that arrive are stored. The run never fails on its own: its deadline still counts, and so does the end window of an end request.
- Each quarantine has an id (`state.state.quarantine.id`). An id never becomes current again.
- `app.unblock(run, quarantine=id, reason=)` returns the run to the state that it had before, after the cause is fixed: a deployment of the missing task, or a fixed body. If the cause is still there, the next wake-up quarantines the run again with a new id.
- `app.fail` and `app.cancel` end a quarantined run.

The `detail` of a quarantine says what to look for. For a replay that differs from the record, it names the step and the difference:

| Reason | Example of the detail |
|--------|-----------------------|
| `JOURNAL_MISMATCH` | `step 2: the record has the task step "assess_claim", and the code now has the task step "review_claim"` |
| `STEP_INPUT_CHANGED` | `step 2: the task step "assess_claim" has another input than in the record. Changed: rules.` |

The detail of a changed input names the fields that changed, that are new and that are missing. It never holds a value. With a [value codec](/horsies/configuration/app-config/#the-value-codec) it names only the fields at the top of the input.

## Deadlines

A workflow definition has a `deadline`: a `timedelta` from the start of a run, or `None` as a written choice for no deadline. A run that is open at its deadline ends `DEADLINE_PASSED`. Its open steps and children are cancelled. A start can replace the deadline for one run: `app.start(workflow, input, deadline=timedelta(...))`.

A task step has its own `timeout` for each attempt and an optional `deadline` for the start of an attempt. A `WhenFull.WAIT` run limit needs a finite workflow deadline.

## Steps and Nodes

Each task, child, wait or sleep that a run makes is a **step**. A durable function numbers its steps from 1 in the order of its calls. A graph names its steps by node id.

| Step state | Meaning |
|------------|---------|
| `PENDING` | A graph node that waits for its join. |
| `READY` | The node can start. |
| `STARTED` | The task run or the child run exists and is open. |
| `SUCCEEDED`, `FAILED`, `CANCELLED` | The step ended. `app.steps` reads it as `StepEnded` with the end kind. |
| `SKIPPED` | The node never ran: its join could no longer hold. |
| `RELEASED` | A child run that its parent released when it ended (`ChildAtParentEnd.KEEP_RUNNING`). |

A task run that is a step has the state `WAITS_FOR_WORKFLOW_RUN` until the workflow run lets it become claimable. A task run that is a step cannot be cancelled on its own: `app.cancel(task_run)` gives `TASK_RUN_IS_STEP_OF_WORKFLOW_RUN`. Cancel the workflow run.

## Task Run States

| State | Meaning |
|-------|---------|
| `WAITING` | The run waits to be claimable: for its due time, a run limit place or a free queue. |
| `WAITS_FOR_WORKFLOW_RUN` | The run is a step that waits for a wake-up of its workflow run. |
| `CLAIMED` | A worker claimed the run. |
| `RUNNING` | An attempt runs. |
| `CANCELLING` | A cancel was recorded while an attempt runs. The run ends cancelled when the body has ended, or when its child process is gone. |
| `ENDED` | The run ended with one of the four end kinds. |

## Rules for Both Forms

- A signal is stored in the buffer of a run until a wait takes it. A signal to an ended run gives `NotSignaled(RunAlreadyEnded)`. A signal to an ending run gives `NotSignaled(SignalRefusedWorkflowRunEnding)`.
- A child run has its own deadline, its own end and its own retention. A parent that ends releases or cancels its children by `ChildAtParentEnd`.
- `end_hooks` start a task or a workflow when a run or a step ends. The hook gets a `RunEndHookInput` or a `StepEndHookInput` with the end.
- Retention removes the record of an ended run after its retention class. A read of a removed run gives `NotRead(RunDroppedByRetention)`.

## Next Steps

- [Durable Functions](/horsies/concepts/workflows/durable-functions/)
- [Graphs](/horsies/concepts/workflows/graphs/)
- [Errors Reference](/horsies/tasks/errors/)
