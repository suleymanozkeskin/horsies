---
title: First Graph
section: python
summary: Define a graph of two tasks and one task that waits for both, run it on a worker, and read its output.
related: [getting-started, first-durable-function, running-a-worker, ../concepts/workflows/workflow-semantics]
tags: [quickstart, graph, workflow, tutorial]
---

# First Graph

A graph is a workflow whose nodes are known when the run starts. A builder function reads the input and declares the nodes. Each node says what it waits for. This page builds a graph with three nodes. Two nodes double a number. The third node adds the two results.

The page assumes the setup of [Getting Started](/perennial/quick-start/getting-started/). Use a new folder with the setup of Getting Started, and stop the worker of the last page with Ctrl+C: this page writes its own `workflow.py`, `app.py` and `producer.py`.

## 1. Define the Tasks and the Graph

`workflow.py`:

```python title="workflow.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AllOf,
    AsyncAttempt,
    Definitions,
    Execution,
    GraphBuilder,
    GraphEnd,
    Ok,
    TaskResult,
)


@dataclass(frozen=True)
class PairInput:
    first: int
    second: int


@dataclass(frozen=True)
class DoubleInput:
    number: int


@dataclass(frozen=True)
class AddInput:
    left: int
    right: int


@perennial.task("double", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def double(attempt: AsyncAttempt, input: DoubleInput) -> TaskResult[int]:
    return Ok(input.number * 2)


@perennial.task("add", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def add(attempt: AsyncAttempt, input: AddInput) -> TaskResult[int]:
    return Ok(input.left + input.right)


@perennial.graph(
    "sum_of_doubles",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    check_inputs=(PairInput(first=1, second=2),),
)
def sum_of_doubles(g: GraphBuilder, input: PairInput) -> GraphEnd[int]:
    first = g.task("double_first", double, DoubleInput(number=input.first))
    second = g.task("double_second", double, DoubleInput(number=input.second))
    total = g.task(
        "add",
        add,
        AddInput(left=first.value(), right=second.value()),
        waits_for=AllOf(first, second),
    )
    return g.end(output=total, completes_when=AllOf(total))


DEFINITIONS = Definitions(tasks=(double, add), workflows=(sum_of_doubles,))
```

- `@perennial.graph` takes five required arguments: the name, `version`, `execution`, `deadline` and `check_inputs`. The deadline is `RunDeadline.after(timedelta)` or `RunDeadline.NO_DEADLINE`. `version` is from 1 to 32,767.
- The function takes a `GraphBuilder` and the input. It returns `GraphEnd[int]`: the output type of the graph is `int`.
- `g.task(node_id, task, input)` adds a node that runs a task. The node id is unique in the graph and has 1 to 255 bytes. A graph has up to 10,000 nodes.
- A node with no `waits_for` is ready at once. Both `double` nodes run at the same time.
- `first.value()` stands for the output of the node `double_first` inside the input of a later node. The type of `first.value()` is `int`, so the type checker holds the wiring to `AddInput`.
- `waits_for=AllOf(first, second)` makes the node `add` wait until both nodes completed.
- `g.end(output=total, completes_when=AllOf(total))` names the node whose output is the output of the graph, and the rule that ends the run as completed.
- `check_inputs` are example inputs, 1 to 100 of them. `perennial check` runs the builder on each one and validates the graph that it makes.

## 2. Build the App

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, InvalidConfig, Ok, SharedAsyncProcesses, Worker, WorkflowPolicy

from workflow import DEFINITIONS

WORKER = Worker(
    "docs-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=timedelta(seconds=30)),
    workflows=WorkflowPolicy(wake_up_crash_limit=3),
)


def build_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    return AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
    )
```

`WorkflowPolicy(wake_up_crash_limit=3)` sets the count of failed wake-ups that quarantines one run (1 to 1,000). A wake-up is one turn in which a worker moves a workflow run forward. A quarantined run runs no wake-up until `app.unblock` after a fix of the cause. See [What Counts Toward the Crash Limit](/perennial/workers/worker-architecture/#what-counts-toward-the-crash-limit). A worker that serves workflows sets a `WorkflowPolicy`.

Check the graph, then run the worker:

```bash
uv run perennial check app:build_app
uv run perennial worker app:build_app
```

```text
check passed: 3 definitions, 1 builders
[DEFAULT] queue (task double): default (priority 50)
[DEFAULT] retry (task double): none (at most one attempt)
[DEFAULT] retention (task double): 7 days
[DEFAULT] cancel_grace (task double): 5 s
[DEFAULT] output_limit (task double): 1 GiB
[DEFAULT] queue (task add): default (priority 50)
[DEFAULT] retry (task add): none (at most one attempt)
[DEFAULT] retention (task add): 7 days
[DEFAULT] cancel_grace (task add): 5 s
[DEFAULT] output_limit (task add): 1 GiB
[DEFAULT] queue (workflow sum_of_doubles version 1): default (priority 50)
[DEFAULT] retention (workflow sum_of_doubles version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
```

## 3. Start the Graph

`producer.py`:

```python title="producer.py"
import asyncio
import os
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Completed,
    Database,
    Err,
    MaybeStarted,
    NotCompleted,
    NotRead,
    NotStarted,
    Ok,
    Started,
    StillOpen,
)

from workflow import DEFINITIONS, PairInput, sum_of_doubles


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.start(sum_of_doubles, PairInput(first=3, second=4)):
            case Started(run):
                pass
            case NotStarted(reason):
                raise SystemExit(f"start refused ({reason.code}): {reason.detail}")
            case MaybeStarted() as maybe:
                raise SystemExit(f"start outcome unknown ({maybe.reason.code}): run {maybe.run.id.to_text()} may exist")

        match await app.wait(run, max_wait=timedelta(seconds=30)):
            case Completed(total):
                print(total)
            case NotCompleted(reason):
                raise SystemExit(f"the graph did not complete ({reason.code}): {reason.detail}")
            case StillOpen(state):
                raise SystemExit(f"the graph is still open: {state}")
            case NotRead(reason):
                raise SystemExit(f"wait refused ({reason.code}): {reason.detail}")


asyncio.run(main())
```

```bash
uv run python producer.py
```

```text
14
```

`app.start` takes a graph or a durable function. It returns `Started`, `NotStarted` or `MaybeStarted` like `app.send`. `app.wait` returns `Completed(output)` with the value that `g.end(output=...)` named.

## What the Graph Does When a Node Fails

A failed or skipped dependency skips the nodes that wait for it. Only a node that waits for `node.ended()` tolerates a failed dependency. A node that reads `node.outcome()` must have that node in its own `waits_for`. To read a failed outcome, wait for `node.ended()`: a wait for the node itself skips the reader when the node fails.

The other nodes run while `completes_when` can still hold. When a failure makes it impossible, Perennial skips the nodes that did not start, and the run ends when its running attempts finish. In this example every node must complete, so one failed node ends the run. See [The End of the Run](/perennial/concepts/workflows/graphs/#the-end-of-the-run).

`node.outcome()` gives a later node the outcome of a node: `Completed(value)`, a declared error, a failure with a code of Perennial (`BuiltInFailure`), a returned failed outcome (`NotCompleted(FailedOutcomeReturned)`), a cancel, a deadline, `NodeSkipped`, or `NodeNotEnded` when the node has not ended. `outcomes_of(nodes)` gives the outcomes of a list of nodes in order. See [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/).

## Next Steps

- [First Durable Function](/perennial/quick-start/first-durable-function/): the other form of workflow, written as a function.
- [Running a Worker](/perennial/quick-start/running-a-worker/): the child processes of a worker.
- [Web UI Mount](/perennial/monitoring/web-ui-mount/): see your runs in a browser.
- [Deploy Checklist](/perennial/operations/deploy-checklist/): the settings to check before production.
