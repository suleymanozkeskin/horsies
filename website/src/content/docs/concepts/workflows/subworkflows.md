---
title: Child Workflows
section: python
summary: Run a graph or a durable function as a child of a graph or of a durable function, in either direction and at any depth, and read how each child ended.
related: [durable-functions, graphs, signals, workflow-semantics]
tags: [child, subworkflow, composition, run_child, start_child, graph, durable function]
---

# Child Workflows

A workflow run can start another workflow run as its **child**. The two forms compose in every direction:

| Parent | Child | Parent call |
|--------|-------|-------------|
| durable function | durable function | `ctx.run_child(workflow, input)` or `ctx.start_child(...)` |
| durable function | graph | `ctx.run_child(workflow, input)` or `ctx.start_child(...)` |
| graph | durable function | `g.child(node_id, workflow, input)` |
| graph | graph | `g.child(node_id, workflow, input)` |

A child is a full run with its own id, its own record, its own deadline and its own end. It runs the version of the definition that the call names, and it has the retention of the root run of its tree. The parent holds a step or a node that names the child. A child can have children, to a nesting depth of 32 (`CHILD_DEPTH_LIMIT_REACHED`).

## An Example

`compose.py` defines one graph and three layers around it:

- `square_all` is a graph that squares a list of numbers and sums them.
- `audit` is a durable function. It runs a task, then runs `square_all` as a graph child. It declares the error `AuditRejected`.
- `onboard` is a durable function. It starts one `audit` child per name, all at once, waits for every child, and then runs `square_all` as a graph child.
- `pipeline` is a graph. It has a durable child (`audit`) and a graph child (`square_all`) as nodes, and a task that summarizes both outcomes. The durable child runs a graph child of its own.

```python title="compose.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AllOf,
    AsyncAttempt,
    AsyncWorkflowContext,
    ChildAtParentEnd,
    Completed,
    Definitions,
    Err,
    Execution,
    GraphBuilder,
    GraphEnd,
    NotCompleted,
    Ok,
    TaskResult,
    WorkflowResult,
    values_of,
)
from perennial.sets import GraphChildNodeOutcome, NodeOutcome


# --- Task inputs and declared errors


@dataclass(frozen=True)
class SquareInput:
    numbers: tuple[int, ...]


@dataclass(frozen=True)
class OneNumber:
    number: int


@dataclass(frozen=True)
class TotalInput:
    parts: tuple[int, ...]


@dataclass(frozen=True)
class AuditInput:
    name: str
    numbers: tuple[int, ...]


class AuditRejected(perennial.Error, code="AUDIT_REJECTED"):
    name: str


@dataclass(frozen=True)
class SummaryInput:
    audit: NodeOutcome[str, AuditRejected]
    squares: GraphChildNodeOutcome[int]


@dataclass(frozen=True)
class OnboardInput:
    names: tuple[str, ...]
    numbers: tuple[int, ...]


@dataclass(frozen=True)
class OnboardReport:
    approved: int
    rejected: int
    squares_total: int


# --- Tasks


@perennial.task("square", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def square(attempt: AsyncAttempt, input: OneNumber) -> TaskResult[int]:
    return Ok(input.number * input.number)


@perennial.task("total", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def total(attempt: AsyncAttempt, input: TotalInput) -> TaskResult[int]:
    return Ok(sum(input.parts))


@perennial.task("audit_check", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def audit_check(attempt: AsyncAttempt, input: str) -> TaskResult[str, AuditRejected]:
    if input.startswith("bad"):
        return Err(AuditRejected(name=input))
    return Ok(input)


@perennial.task("summarize_pipeline", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def summarize_pipeline(attempt: AsyncAttempt, input: SummaryInput) -> TaskResult[str]:
    match input.audit:
        case Completed(text):
            audit_text = text
        case AuditRejected(name=name):
            audit_text = f"rejected {name}"
        case _:
            audit_text = "audit did not end"
    match input.squares:
        case Completed(value):
            squares_text = f"squares {value}"
        case _:
            squares_text = "squares did not complete"
    return Ok(f"{audit_text}; {squares_text}")


# --- A graph that is a child of both parents


@perennial.graph(
    "square_all",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    check_inputs=(SquareInput(numbers=(1, 2, 3)),),
)
def square_all(g: GraphBuilder, input: SquareInput) -> GraphEnd[int]:
    squares = [g.task(f"square_{i}", square, OneNumber(number=n)) for i, n in enumerate(input.numbers)]
    summed = g.task("total", total, TotalInput(parts=values_of(squares)), waits_for=AllOf(*squares) if squares else None)
    return g.end(output=summed, completes_when=AllOf(summed))


# --- A durable function that runs a graph as a child


@perennial.durable_function("audit", version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=5)))
async def audit(ctx: AsyncWorkflowContext, input: AuditInput) -> WorkflowResult[str, AuditRejected]:
    match await ctx.run_step(audit_check, input.name):
        case Completed():
            pass
        case AuditRejected() as rejected:
            return Err(rejected)
        case NotCompleted() as failure:
            return failure
    match await ctx.run_child(square_all, SquareInput(numbers=input.numbers)):
        case Completed(squares_total):
            return Ok(f"{input.name} audited, squares {squares_total}")
        case NotCompleted() as failure:
            return failure


# --- A durable parent: durable children in parallel, then a graph child


@perennial.durable_function("onboard", version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(minutes=10)))
async def onboard(ctx: AsyncWorkflowContext, input: OnboardInput) -> WorkflowResult[OnboardReport]:
    pending = [
        await ctx.start_child(
            audit,
            AuditInput(name=name, numbers=input.numbers),
            when_parent_ends=ChildAtParentEnd.CANCEL,
        )
        for name in input.names
    ]
    approved = rejected = 0
    for outcome in await ctx.wait_all_list(pending):
        match outcome:
            case Completed():
                approved += 1
            case AuditRejected():
                rejected += 1
            case NotCompleted() as failure:
                return failure
    match await ctx.run_child(square_all, SquareInput(numbers=input.numbers)):
        case Completed(squares_total):
            return Ok(OnboardReport(approved=approved, rejected=rejected, squares_total=squares_total))
        case NotCompleted() as failure:
            return failure


# --- A graph parent: a durable child and a graph child as nodes


@perennial.graph(
    "pipeline",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=10)),
    check_inputs=(AuditInput(name="ok", numbers=(1, 2)),),
)
def pipeline(g: GraphBuilder, input: AuditInput) -> GraphEnd[str]:
    audited = g.child("audit", audit, input)
    squares = g.child("squares", square_all, SquareInput(numbers=input.numbers))
    summary = g.task(
        "summary",
        summarize_pipeline,
        SummaryInput(audit=audited.outcome(), squares=squares.outcome()),
        waits_for=AllOf(audited.ended(), squares.ended()),
    )
    return g.end(output=summary, completes_when=AllOf(summary))


DEFINITIONS = Definitions(
    tasks=(square, total, audit_check, summarize_pipeline),
    workflows=(square_all, audit, onboard, pipeline),
)
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker, WorkflowPolicy

from compose import DEFINITIONS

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

`producer.py`:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from perennial import AsyncPerennial, Completed, Database, Err, NotCompleted, Ok, Started

from compose import DEFINITIONS, AuditInput, OnboardInput, onboard, pipeline

WAIT = timedelta(seconds=60)


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        # A durable function runs durable children in parallel, then a graph child.
        match await app.start(onboard, OnboardInput(names=("ana", "bad-bob", "cy"), numbers=(1, 2, 3))):
            case Started(run):
                pass
            case other:
                raise SystemExit(f"start refused: {other}")
        match await app.wait(run, max_wait=WAIT):
            case Completed(report):
                print("onboard:", report)
            case NotCompleted(reason):
                raise SystemExit(f"onboard failed ({reason.code})")
            case other:
                raise SystemExit(f"onboard: {other}")

        # A graph runs a durable child and a graph child as nodes. The durable child runs a graph child of its own.
        for name in ("ok", "bad-x"):
            match await app.start(pipeline, AuditInput(name=name, numbers=(1, 2, 3))):
                case Started(run):
                    pass
                case other:
                    raise SystemExit(f"start refused: {other}")
            match await app.wait(run, max_wait=WAIT):
                case Completed(text):
                    print(f"pipeline {name}:", text)
                case other:
                    raise SystemExit(f"pipeline: {other}")


asyncio.run(main())
```

```bash
perennial check app:app
perennial worker app:app
python producer.py
```

```text
check passed: 8 definitions, 2 builders
[DEFAULT] queue (task square): default (priority 50)
[DEFAULT] retry (task square): none (at most one attempt)
[DEFAULT] retention (task square): 7 days
[DEFAULT] cancel_grace (task square): 5 s
[DEFAULT] output_limit (task square): 1 GiB
[DEFAULT] queue (task total): default (priority 50)
[DEFAULT] retry (task total): none (at most one attempt)
[DEFAULT] retention (task total): 7 days
[DEFAULT] cancel_grace (task total): 5 s
[DEFAULT] output_limit (task total): 1 GiB
[DEFAULT] queue (task audit_check): default (priority 50)
[DEFAULT] retry (task audit_check): none (at most one attempt)
[DEFAULT] retention (task audit_check): 7 days
[DEFAULT] cancel_grace (task audit_check): 5 s
[DEFAULT] output_limit (task audit_check): 1 GiB
[DEFAULT] queue (task summarize_pipeline): default (priority 50)
[DEFAULT] retry (task summarize_pipeline): none (at most one attempt)
[DEFAULT] retention (task summarize_pipeline): 7 days
[DEFAULT] cancel_grace (task summarize_pipeline): 5 s
[DEFAULT] output_limit (task summarize_pipeline): 1 GiB
[DEFAULT] queue (workflow square_all version 1): default (priority 50)
[DEFAULT] retention (workflow square_all version 1): 7 days
[DEFAULT] queue (workflow audit version 1): default (priority 50)
[DEFAULT] retention (workflow audit version 1): 7 days
[DEFAULT] queue (workflow onboard version 1): default (priority 50)
[DEFAULT] retention (workflow onboard version 1): 7 days
[DEFAULT] queue (workflow pipeline version 1): default (priority 50)
[DEFAULT] retention (workflow pipeline version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
onboard: OnboardReport(approved=2, rejected=1, squares_total=14)
pipeline ok: ok audited, squares 14; squares 14
pipeline bad-x: rejected bad-x; squares 14
```

## Children of a Durable Function

| Call | Does |
|------|------|
| `await ctx.run_child(workflow, input, deadline=, priority=, end_hooks=)` | Starts the child and waits for its end. |
| `await ctx.start_child(workflow, input, when_parent_ends=, deadline=, priority=, end_hooks=)` | Starts the child with no wait. It gives a `ChildPending`: a `Pending` for `wait_first`, `wait_all` and `wait_all_list`, with `run` as the child's typed run ref. |

`priority` is from 1 to 100, and a lower number is claimed first. With no `priority`, the child has the priority of its queue.

`when_parent_ends` is required for `start_child` and has no default:

- `ChildAtParentEnd.CANCEL`: the child is cancelled when the parent ends. Its end is `Cancelled(CANCELLED_BY_PARENT)`, and `app.steps` shows the step of the parent as `StepEnded` with the end `CANCELLED`.
- `ChildAtParentEnd.KEEP_RUNNING`: the child keeps running. `app.steps` shows the step of the parent as `StepKeptRunning` with the id of the child. `app.step(...)` and the end hook of the step read it as `NotCompleted(ChildStepKeptRunning)`, and the reason names the child.

`run_child` has no such argument: the parent waits, so the child ends before the parent can.

A full run limit with `WhenFull.REFUSE`, or the nesting depth, can refuse a child at its start. The child then has no run, and its outcome names the cause. `run_child` returns that outcome, and a wait on the `ChildPending` gives it. A parent that neither waits for a refused child nor passes it to `stop_steps` ends with `UNHANDLED_FAILED_OUTCOME`.

`deadline` is a `timedelta` for this child. Omitted, the child uses its own definition. `ctx.stop_steps(*pending)` asks open children to stop: each ends `Cancelled(CANCELLED_BY_PARENT)`.

A signal goes only to the run that it names. A parent forwards a signal to its own child with `await ctx.signal(pending.run, payload)`. A signal sent to the parent is never routed to the child.

## Children of a Graph

`g.child(node_id, workflow, input, waits_for=, deadline=, priority=, end_hooks=)` adds a node. The node has the same `waits_for` rules as a task node. Its `value()` and `outcome()` stand for the output and the outcome of the child: `audited.outcome()` has the type `NodeOutcome[str, AuditRejected]`.

A graph child adds one outcome to a node: `NotCompleted(EndJoinNotMet)`, for a child graph whose end rule did not hold.

A child node takes no key. To allow one open run per entity, give the child a run limit per key: `run_limit=RunLimit('per_basket', initial_max_open=1, when_full=WhenFull.WAIT).per_key(field='basket_id')`. The limit counts every open run of the definition: children of each graph, starts and schedule fires. With the wait form the node waits in line, and the child needs a finite deadline. With `WhenFull.REFUSE` the node ends failed with `RUN_LIMIT_FULL`, and a join that accepts an ended node (`node.ended()`) goes on. To join the run that is open and take its result, make the node a small durable function that starts the work with a key (`ctx.start_keyed`, then `ctx.wait(ChangeOf.end(run), until=...)`) and waits for its end.

## How a Child Ends

The type of the answer follows the form of the child:

| Child | Answer |
|-------|--------|
| durable function | `Completed(value)`, the declared error of the function as itself, `NotCompleted(BuiltInFailure \| FailedOutcomeReturned \| Cancelled \| DeadlinePassed)` |
| graph | `Completed(value)`, `NotCompleted(BuiltInFailure \| FailedOutcomeReturned \| Cancelled \| DeadlinePassed)`, `NotCompleted(EndJoinNotMet)` |

A parent decides what a child's end means for its own run. A failed child does not end its parent by itself. A body that returns the `NotCompleted` of a child ends its own run as failed, with that child as the cause.

A node of a graph that waits for a child through a join that needs it to complete is skipped when the child does not complete. A node that waits for `child.ended()` runs with the outcome while `completes_when` can still hold, as `summary` does in the example.

## Reading Children

- `app.steps(run, page_size=)` lists the steps and nodes of a run. A step of a child has the kind of a child run and the id of the child run.
- `app.step(run, step, workflow)` reads one step or node by its number or its node id. The third argument is the definition that the step runs, or the signal class that a signal wait node of a graph waits for. A step of another definition, or of none (a recorded value, a sleep), gives `NotRead(InvalidCall)` with the code `STEP_OF_ANOTHER_DEFINITION`. A send step and a start step run no definition: `app.steps` gives the run that they made (`StepHasRun`).
- `RunFilter.children_of(run)` lists the child runs of a run in `app.ops.list_runs`.
- `ChangeOf.end(child_ref)` is a wait member that observes the end of a run that the body holds a ref to. List the definition of that run in `other_targets`. See [Declare Wait Targets](/perennial/concepts/workflows/durable-functions/#declare-wait-targets). A step or a child that a run started is waited for with its `Pending`.

## Next Steps

- [Durable Functions](/perennial/concepts/workflows/durable-functions/)
- [Graphs](/perennial/concepts/workflows/graphs/)
- [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/)
