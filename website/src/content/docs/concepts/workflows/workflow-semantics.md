---
title: Workflow Semantics
section: shared
summary: The calls that start a workflow run, the states of a run and of its steps, the commands that move a run between states, deadlines, quarantine, end hooks, and the rules that hold for a graph and for a durable function alike.
related: [graphs, durable-functions, signals, subworkflows, ../../tasks/errors]
tags: [workflow, start, states, commands, pause, cancel, quarantine, deadline, end hooks]
---

# Workflow Semantics

A graph and a durable function are two forms of one workflow. Both forms have the same run states, the same deadlines, the same child runs and the same end kinds. They take the same commands and signals, with the exceptions that the section Commands names. This page states the rules that hold for both.

## Starts

The calls that start a run are the same for both forms:

| Call (Python) | Call (TypeScript) | Call (Rust) | Writes |
|---------------|-------------------|-------------|--------|
| `app.start(workflow, input, ...)` | `app.start(workflow, input, { ... })` | `app.start(call)` | One run. |
| `app.start_keyed(workflow, input, key=, ...)` | `app.startKeyed(workflow, input, { key, ... })` | `app.start_keyed(call, key)` | One run, or it names the run of the key. See [Start a Workflow Once](/perennial/guides/start-workflow-once/). |
| `app.start_batch(workflow, items)` | `app.startBatch(workflow, items)` | `app.start_batch(calls)` | 1 to 1,000 runs of one workflow in one transaction, or none. An item is `StartItem(input, ...)`, in TypeScript `{ input, ... }`. |
| `app.start_batch_keyed(workflow, items)` | `app.startBatchKeyed(workflow, items)` | `app.start_batch_keyed(items)` | The same, with a key for each item: `KeyedStartItem(input, key=, ...)`, in TypeScript `{ input, key, ... }`. |

Each start and each item take these options:

| Option | Meaning |
|--------|---------|
| `deadline` | A length of time above 0, counted from the due time of the run. It replaces the deadline of the definition. Omitted, the run has the deadline of the definition. A start cannot ask for no deadline: only a definition says that. |
| `delay` | A length of time from now, or a point in time. The run is not due before. |
| `priority` | 1 to 100. 1 is the highest. It orders the wake-ups of the run. The default is the priority of the queue. |
| `retention` | How long the records of the run, its steps and its child runs stay after the end. The default is the retention of the definition. |

A start takes no queue: the definition names it. The answer is `Started(run)`, `NotStarted(reason)` or `MaybeStarted(reason)`. A start with a key can also answer `AlreadyStarted(run)` and `KeyConflict(run)`, and its lost reply is `MaybeKeyedStarted(reason)`. A batch answers `BatchStarted`, `NotStarted` or `MaybeBatchStarted` (with keys `KeyedBatchStarted`, `NotStarted` or `MaybeKeyedBatchStarted`). When the reply is lost, call `app.repeat(maybe)`. For a start with a key, the same call again is safe too. See [Result Handling](/perennial/concepts/result-handling/).

## Run States

A workflow run is in one of seven states.

| State | Meaning |
|-------|---------|
| `ACTIVE` | The run is open. Nodes or steps start and run. |
| `PAUSED` | The run is open. Nothing new starts. Running steps finish. `pause_reason` is `OPERATOR`, `RUN` (another run paused it) or `PARENT`. |
| `QUARANTINED` | The engine cannot go on with the run. No wake-up runs until a command. |
| `QUARANTINED_WHILE_PAUSED` | The run was paused when it was quarantined. |
| `ENDING` | The run is ending. Running steps or children finish or cancel before the end record commits. |
| `QUARANTINED_WHILE_ENDING` | The run was ending when it was quarantined. |
| `ENDED` | The run ended with one of four end kinds. |

A run ends with one of four **end kinds**:

| End kind | Wait answer | Meaning |
|----------|-------------|---------|
| `COMPLETED` | `Completed(value)` | The run returned a value, or a graph met its end rule. |
| `FAILED` | The declared error itself (durable function), `NotCompleted(FailedOutcomeReturned)`, `NotCompleted(BuiltInFailure)`, or `NotCompleted(EndJoinNotMet)` (graph) | The declared error that a durable function returned, a returned failed outcome, a failed outcome that nobody looked at, a Perennial cause (`FAILED_BY_OPERATOR`, `FAILED_BY_RUN`), or `END_JOIN_NOT_MET` for a graph. |
| `CANCELLED` | `NotCompleted(Cancelled)` | A command, a parent, an end request that the body accepted, a window that passed (`END_WINDOW_PASSED` and its two forms for a run that waited for a run limit place or for a paused queue), or a delayed run that arrived at a full run limit (`REFUSED_BY_RUN_LIMIT`). |
| `DEADLINE_PASSED` | `NotCompleted(DeadlinePassed)` | The deadline of the run passed while it was open. |

`app.state(run)` reads the state, the commands that the state allows (`allowed_commands`), the times, the deadline and the version.

## Commands

A command is a write on an open run. Each command takes a `reason` of 1 to 1,024 bytes, which the history of the run records.

| Command (Python) | Command (TypeScript) | Command (Rust) | Allowed in | Does |
|---------|---------|---------|-----------|------|
| `app.pause(run, reason=)` | `app.pause(run, { reason })` | `app.pause(&run, reason)` | `ACTIVE` | Nothing new starts. Running steps finish. A signal that arrives is buffered. |
| `app.resume(run, reason=)` | `app.resume(run, { reason })` | `app.resume(&run, reason)` | `PAUSED` and `QUARANTINED_WHILE_PAUSED` | The run goes on. A run that was quarantined while paused goes to `QUARANTINED`. |
| `app.cancel(run, running_steps=, reason=)` | `app.cancel(run, { runningSteps, reason })` | `app.cancel(&run, how, reason)` | every open state | Ends the run `CANCELLED`. Waiting and claimed steps are always cancelled. `RunningSteps.STOP_RUNNING_STEPS` stops running steps. `LET_RUNNING_STEPS_FINISH` lets them finish while the run is `ENDING`. |
| `app.fail(run, running_steps=, reason=)` | `app.fail(run, { runningSteps, reason })` | `app.fail(&run, running_steps, reason)` | `ACTIVE`, `PAUSED`, `QUARANTINED` and `QUARANTINED_WHILE_PAUSED` | Ends the run `FAILED` with `FAILED_BY_OPERATOR`. |
| `app.unblock(run, quarantine=, reason=)` | `app.unblock(run, { quarantine, reason })` | `app.unblock(&run, &quarantine, reason)` | the three quarantined states | Returns the run to the state it had. `quarantine` must be the current id. |
| `app.request_end(run, window=, reason=)` | `app.requestEnd(run, { window, reason })` | `app.request_end(&run, window, reason)` | `ACTIVE`, a durable function run | Delivers the end request. See [Signals](/perennial/concepts/workflows/signals/#the-end-request). |
| `app.move_to_version(run, version=, reason=)` | `app.moveToVersion(run, { version, reason })` | `app.move_to_version(&run, version, reason)` | `ACTIVE`, `PAUSED`, `QUARANTINED` and `QUARANTINED_WHILE_PAUSED`, a durable function run | The next wake-up replays on another version. A paused run has no wake-up until you resume it, and a quarantined run has none until you unblock it: move the run first, then resume or unblock it. |

`state.allowed_commands` (TypeScript: `state.allowedCommands`, a `ReadonlySet`) lists the commands that the current state allows. A graph takes no `request_end`, no `move_to_version`, and only signals with no reply.

- A pause and a resume of a run reach its open child runs. The resume of the parent ends only a pause that came from the parent: a child that you paused yourself stays paused until you resume it. When a paused parent ends and a child keeps running (`KEEP_RUNNING`), the child goes on, unless you paused it yourself.
- A command that the state does not allow gives `NotApplied(CommandNotAllowedInState)`. A command on a run that holds the target state already gives `AlreadyInTargetState`. A command on an ended run gives `NotApplied(RunAlreadyEnded)`.
- An `ENDING` run takes only a cancel. The cancel keeps the end of the run, and it can only widen the policy: `STOP_RUNNING_STEPS` stops the steps that `LET_RUNNING_STEPS_FINISH` let run. A pause, a resume and a fail of an `ENDING` run give `NotApplied(CommandNotAllowedInState)`.
- A cancel of a run that is quarantined while ending lifts the quarantine and keeps the end of the run.
- A body can command other runs with the same calls on `ctx`, but never its own run (`CommandOnOwnRun`).
- A lost reply gives `MaybeApplied` with `retry` `SAME_CALL_READS_THE_STATE`: the same call again is safe, and its answer says which state it found. `app.repeat` does not take it. See [The Same Call Again](/perennial/tasks/errors/#the-same-call-again).

The cancel of a parent does not lift the quarantine of its child: a child that is `QUARANTINED_WHILE_ENDING` stays so, and the parent stays `ENDING`, until an operator unblocks or cancels the child.

During a pause, a signal that arrives is stored, and a timer that passes is recorded. A step that a worker claimed and did not begin before the pause waits as `WAITS_FOR_WORKFLOW_RUN` until the resume.

The Rust client takes a reference to the run and the options as plain arguments. The TypeScript client spells every name in camel case and takes the options of a call as one object. `RunningSteps.STOP_RUNNING_STEPS` and `LET_RUNNING_STEPS_FINISH` are the strings `"STOP_RUNNING_STEPS"` and `"LET_RUNNING_STEPS_FINISH"`. `pause_reason` is `pauseReason`, `buffer_limit` is `bufferLimit`, `end_hooks` is `endHooks`, and `ChildAtParentEnd` is the option `whenParentEnds` (`"KEEP_RUNNING"`). The names of reasons (`CommandNotAllowedInState`, `RunAlreadyEnded`, `QuarantineNotCurrent`) and their codes are the same in all three clients.

## A Complete Example

`lifecycle.py` defines a durable function that waits for a signal, and a durable function that raises an exception.

```python title="lifecycle.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AsyncWorkflowContext,
    Definitions,
    Execution,
    Ok,
    Signal,
    SignalReceived,
    TimeReached,
    WorkflowResult,
)


@perennial.signal("go", buffer_limit=5, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Go(Signal):
    by: str


@perennial.durable_function(
    "waiter",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    signals=(Go,),
)
async def waiter(ctx: AsyncWorkflowContext, input: str) -> WorkflowResult[str]:
    match await ctx.wait(Go.arrival(match_key=input), until=timedelta(minutes=30)):
        case SignalReceived(payload=Go(by=who)):
            return Ok(f"{input} released by {who}")
        case TimeReached():
            return Ok(f"{input} timed out")


@perennial.durable_function("buggy", version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)))
async def buggy(ctx: AsyncWorkflowContext, input: str) -> WorkflowResult[str]:
    raise ValueError(f"cannot handle {input}")


DEFINITIONS = Definitions(workflows=(waiter, buggy))
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker, WorkflowPolicy

from lifecycle import DEFINITIONS

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
    workflows=WorkflowPolicy(wake_up_crash_limit=3),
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

`producer.py` pauses and resumes a run, cancels another run, and ends a quarantined run:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from perennial import (
    Applied,
    AsyncPerennial,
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
    BuiltInFailure,
    WorkflowRunQuarantined,
    WorkflowRunPaused,
)

from lifecycle import DEFINITIONS, Go, buggy, waiter

WAIT = timedelta(seconds=30)


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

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
            case NotCompleted(BuiltInFailure(code=code)):
                print("failed with", code.value)
            case other:
                raise SystemExit(f"wait: {other}")


asyncio.run(main())
```

```bash
perennial check app:app
perennial worker app:app
python producer.py
```

```text
check passed: 2 definitions, 0 builders
[DEFAULT] queue (workflow waiter version 1): default (priority 50)
[DEFAULT] retention (workflow waiter version 1): 7 days
[DEFAULT] queue (workflow buggy version 1): default (priority 50)
[DEFAULT] retention (workflow buggy version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
state: PAUSED OPERATOR
commands allowed: ['CANCEL', 'FAIL', 'MOVE_TO_VERSION', 'RESUME']
signal while paused: BUFFERED
after resume: w1 released by ada
cancelled with CANCELLED_BY_OPERATOR
quarantine: WORKFLOW_CODE_RAISED
failed with FAILED_BY_OPERATOR
```

## Quarantine

The engine quarantines a run when a wake-up of the run cannot go on. The cause is one of the `QuarantineReason` values, such as `WORKFLOW_CODE_RAISED` (the body or the builder raised), `JOURNAL_MISMATCH` (a replay met another call than the record), `STEP_NOT_IN_DEFINITIONS` (a step names a target that is not registered or not listed), `RECORD_UNREADABLE` (a recorded value does not decode into its declared type), `SEGMENT_FULL`, and `WAKE_UP_CRASH_LIMIT_REACHED`. [Errors Reference](/perennial/tasks/errors/#quarantine-reasons-quarantinereason) lists them all.

- A quarantined run runs no wake-up. Signals that arrive are stored. The run never fails on its own: its deadline still counts, and so does the end window of an end request.
- A wake-up that raises after a command moved its run to paused or ending writes no quarantine. The run keeps its state, and an ending goes on by its policy.
- Each quarantine has an id (`state.state.quarantine.id`). Its text (`to_text()`) names the run and the quarantine. An id never becomes current again.
- `app.unblock(run, quarantine=id, reason=)` returns the run to the state that it had before, after the cause is fixed: a deployment of the missing task, or a fixed body. If the cause is still there, the next wake-up quarantines the run again with a new id.
- `app.fail` and `app.cancel` end a quarantined run.

The `detail` of a quarantine says what to look for. For a replay that differs from the record, it names the step and the difference:

| Reason | Example of the detail |
|--------|-----------------------|
| `JOURNAL_MISMATCH` | `step 2: the record has the task step "assess_claim", and the code now has the task step "review_claim"` |
| `STEP_INPUT_CHANGED` | `step 2: the task step "assess_claim" has another input than in the record. Changed: rules.` |

The detail of a changed input names the fields that changed, that are new and that are missing. It never holds a value. With a [value codec](/perennial/configuration/app-config/#the-value-codec) it names only the fields at the top of the input.

## Deadlines

A workflow definition has a `deadline`: `RunDeadline.after(timedelta)`, counted from the due time of a run, or `RunDeadline.NO_DEADLINE`. A run that is open at its deadline ends `DEADLINE_PASSED`. Its open steps are cancelled. A child that `start_child` started with `when_parent_ends=ChildAtParentEnd.KEEP_RUNNING` keeps running, and each other open child is cancelled. A start can replace the deadline for one run: `app.start(workflow, input, deadline=timedelta(...))`.

A task step has its own `timeout` for each attempt and an optional `start_by` for the start of an attempt. A `WhenFull.WAIT` run limit needs a finite workflow deadline.

## Steps and Nodes

Each task, child, wait or sleep that a run makes is a **step**. A durable function numbers its steps from 1 in the order of its calls. A graph names its steps by node id.

| Step state | Meaning |
|------------|---------|
| `PENDING` | A graph node that waits for its join. |
| `READY` | The node can start. |
| `STARTED` | The task run or the child run exists and is open. |
| `SUCCEEDED`, `FAILED`, `CANCELLED` | The step ended. `app.steps` reads it as `StepEnded` with the end kind. |
| `SKIPPED` | The node never ran: its join could no longer hold. |
| `KEPT_RUNNING` | A child run that its parent left running when it ended (`ChildAtParentEnd.KEEP_RUNNING`). |

A task run that is a step has the state `WAITS_FOR_WORKFLOW_RUN` while its workflow run is paused. A task run that is a step cannot be cancelled on its own: `app.cancel(task_run)` gives `TASK_RUN_IS_STEP_OF_WORKFLOW_RUN`. Cancel the workflow run.

## Task Run States

| State | Meaning |
|-------|---------|
| `WAITING` | The run waits to be claimable: for its due time, a run limit place or a free queue. |
| `WAITS_FOR_WORKFLOW_RUN` | The run is a step, and its workflow run is paused. |
| `CLAIMED` | A worker claimed the run. Its body has not begun. |
| `RUNNING` | An attempt runs. |
| `CANCELLING` | A cancel was recorded while an attempt runs. The run ends cancelled when the body has ended, or when its child process is gone. |
| `ENDED` | The run ended with one of the four end kinds. |

## Rules for Both Forms

- A signal is stored in the buffer of a run until a wait takes it. A signal to an ended run gives `NotSignaled(RunAlreadyEnded)`. A signal to an ending run gives `NotSignaled(SignalRefusedWorkflowRunEnding)`.
- A child run has its own deadline and its own end. When a parent ends, its children keep running or are cancelled, by `ChildAtParentEnd`.
- A workflow run, its steps, its child runs and the runs of its end hooks have the retention of the root workflow run. See [Retention Config](/perennial/configuration/retention-config/#where-it-is-set).
- A start runs the version that it names. A rerun runs the version of its source. A schedule fire runs the version that the schedule declares.
- A durable function that returns stops its open steps. See [Open Steps When the Body Returns](/perennial/concepts/workflows/durable-functions/#open-steps-when-the-body-returns).
- `end_hooks` start a task or a workflow when a run or a step ends. See [End Hooks](#end-hooks).
- A graph that an end hook starts needs a sample of the hook input in its `check_inputs`. `for_check` makes one: `RunEndHookInput[Order, int, Never].for_check(input=Order("o-1"), end=Completed(2))`, and `StepEndHookInput[...]` in the same way. The run of a sample has an id of zeros and no workflow name.
- A durable function that an end hook starts can go on in a new segment with its own input: `ctx.new_segment(workflow, input)`.
- Retention removes the record of an ended run after its retention class. A read of a removed run gives `NotRead(RunDroppedByRetention)`. Retention removes a large run in parts, so a run can be readable while the end of the task run of one of its steps is gone. This holds for a task step, an inline step and a database step, in each end state. `app.step` then gives the same reason, and its `detail` names the task run. In `app.steps`, a succeeded step of this kind is an item with no outcome, and a failed or cancelled one makes the page give the same reason. When something other than Perennial dropped the partition of a run, for example a person with `DROP TABLE`, the read gives `NotRead(RunDroppedOutsideRetention)`.

## End Hooks

An end hook starts a task or a workflow when a run or a step ends. It starts for every end: completed, failed, cancelled and deadline passed. Use it for the work that follows each end, such as a report or a cleanup.

<!-- check: alone -->
```python
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AsyncAttempt,
    AsyncWorkflowContext,
    Completed,
    EndHook,
    Err,
    Execution,
    NotCompleted,
    Ok,
    RunEndHookInput,
    TaskResult,
    WorkflowResult,
)


@dataclass(frozen=True)
class ImportInput:
    file: str


class EmptyFile(perennial.Error, code="EMPTY_FILE"):
    file: str


@perennial.task("report_import", execution=Execution.SHARED, timeout=timedelta(seconds=30))
async def report_import(
    attempt: AsyncAttempt,
    ended: RunEndHookInput[ImportInput, int, EmptyFile],
) -> TaskResult[str]:
    match ended.end:
        case Completed(rows):
            return Ok(f"{ended.input.file}: {rows} rows")
        case EmptyFile(file=file):
            return Ok(f"{file}: no rows")
        case NotCompleted():
            return Ok(f"{ended.input.file}: {ended.end_kind.value}")


@perennial.durable_function(
    "import_file",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    end_hooks=(EndHook.task(report_import, start_within=timedelta(minutes=10)),),
)
async def import_file(ctx: AsyncWorkflowContext, input: ImportInput) -> WorkflowResult[int, EmptyFile]:
    if input.file == "":
        return Err(EmptyFile(file=input.file))
    return Ok(3)
```

- `EndHook.task(task, start_within=)` starts a task run. `start_within` is a length above 0, from the end of the run or the step. Every attempt, retries too, must begin in that length. With no `start_within` the run has no start bound. `EndHook.workflow(workflow)` starts a run of a durable function or a graph.
- A definition takes 0 to 8 `end_hooks`. One step, child call or node takes up to 8: `ctx.run_step(task, input, end_hooks=[...])`, `g.task(id, task, input, end_hooks=[...])`.
- The input of the target is `RunEndHookInput[In, T, E]`, with `run`, `input`, `end` and `end_kind`. `In`, `T` and `E` are the input, the output and the declared errors of the definition. `end` is a `Completed`, a declared error or a `NotCompleted`.
- The input of the target of a step hook is `StepEndHookInput[In, T, E]`. Its `run_id` is the id of the workflow run, and `step` is the number of the step. `perennial check` refuses a target with another input with `END_HOOK_INPUT_TYPE_MISMATCH`.
- A step or a node whose start is refused (a full run limit, a passed deadline, the nesting depth) ends as failed with no run. Its end hooks run too: they get the input of the step and the code of the refusal. A step or a node whose input is above the stored value limit (`STEP_INPUT_REFUSED`) has no stored input, so the code of its hook does not run: a task run of the hook ends as failed with `STORED_INPUT_UNREADABLE`, and a workflow run of the hook is quarantined. A node that is skipped starts no hook.
- Perennial starts the hook in the transaction that writes the end, one time for each end. The hook has the retry policy of its own task, and its result does not change the run that ended.
- A hook that cannot start does not change the end of the run. The feed gets an `EndHookNotStartedEvent` with the code `DEPTH_LIMIT_REACHED`, `RUN_LIMIT_FULL` or `TARGET_IS_NOT_A_QUEUED_TASK`.
- `app.end_hooks(run)` lists the runs that the hooks of a run started. `app.end_hooks(run, step=...)` does the same for one step (its number) or one node (its id).

The TypeScript form and the Rust form are on the page Workflow API of each client: [TypeScript](/perennial/typescript/concepts/workflows/workflow-api/#end-hooks), [Rust](/perennial/rust/concepts/workflows/workflow-api/#end-hooks).

## Next Steps

- [Durable Functions](/perennial/concepts/workflows/durable-functions/)
- [Graphs](/perennial/concepts/workflows/graphs/)
- [Errors Reference](/perennial/tasks/errors/)
