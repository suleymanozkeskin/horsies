---
title: Graphs
section: python
summary: A workflow whose nodes are declared by a builder function. Nodes wait for joins, pass values and outcomes to later nodes, and the run ends by one rule.
related: [durable-functions, signals, subworkflows, workflow-semantics, ../../quick-start/first-graph]
tags: [graph, workflow, GraphBuilder, joins, nodes, fan-out]
---

# Graphs

A graph is one of the two forms of a workflow. The other form is a [durable function](/perennial/concepts/workflows/durable-functions/). A graph is a set of nodes. Each node runs a task, runs a child workflow, waits for a signal or waits for a time. A node says what it waits for. The graph ends by one rule.

A builder function declares the nodes. Perennial calls the builder with the input of the run, so the number of nodes can depend on the input: a fan-out over a list is a loop in the builder. The builder only declares. It runs no task and reads no outside state.

## An Example

`graph.py` defines two graphs. `batch_report` measures a list of files, summarizes the outcomes of every measure, and archives the summary. `release_gate` runs three checks, needs two of them, waits for a signal, sleeps, and releases.

```python title="graph.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AllOf,
    AnyOf,
    AsyncAttempt,
    Completed,
    Definitions,
    Err,
    Execution,
    GraphBuilder,
    GraphEnd,
    NodeNotEnded,
    NotCompleted,
    Ok,
    QuorumOf,
    Signal,
    TaskResult,
    outcomes_of,
    values_of,
)
from perennial.sets import NodeOutcome


@dataclass(frozen=True)
class BatchInput:
    names: tuple[str, ...]


@dataclass(frozen=True)
class MeasureInput:
    name: str


class Corrupt(perennial.Error, code="CORRUPT"):
    name: str


@dataclass(frozen=True)
class SummarizeInput:
    outcomes: tuple[NodeOutcome[int, Corrupt], ...]


@dataclass(frozen=True)
class Summary:
    good: int
    corrupt: int
    unfinished: int
    total_bytes: int


@dataclass(frozen=True)
class ArchiveInput:
    summary: Summary


@dataclass(frozen=True)
class StrictInput:
    sizes: tuple[int, ...]


@perennial.task("measure", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def measure(attempt: AsyncAttempt, input: MeasureInput) -> TaskResult[int, Corrupt]:
    if input.name.startswith("bad"):
        return Err(Corrupt(name=input.name))
    return Ok(len(input.name) * 10)


@perennial.task("summarize", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def summarize(attempt: AsyncAttempt, input: SummarizeInput) -> TaskResult[Summary]:
    good = corrupt = unfinished = total = 0
    for outcome in input.outcomes:
        match outcome:
            case Completed(size):
                good += 1
                total += size
            case Corrupt():
                corrupt += 1
            case NotCompleted() | NodeNotEnded():
                unfinished += 1
    return Ok(Summary(good=good, corrupt=corrupt, unfinished=unfinished, total_bytes=total))


@perennial.task("archive", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def archive(attempt: AsyncAttempt, input: ArchiveInput) -> TaskResult[str]:
    return Ok(f"archived {input.summary.good} files")


@perennial.task("strict_total", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def strict_total(attempt: AsyncAttempt, input: StrictInput) -> TaskResult[int]:
    return Ok(sum(input.sizes))


@perennial.graph(
    "batch_report",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    check_inputs=(BatchInput(names=("a", "bad")), BatchInput(names=())),
)
def batch_report(g: GraphBuilder, input: BatchInput) -> GraphEnd[str]:
    files = [g.task(f"measure_{i}", measure, MeasureInput(name=name)) for i, name in enumerate(input.names)]
    summary = g.task(
        "summarize",
        summarize,
        SummarizeInput(outcomes=outcomes_of(files)),
        waits_for=AllOf(*(file.ended() for file in files)) if files else None,
    )
    filed = g.task("archive", archive, ArchiveInput(summary=summary.value()), waits_for=AllOf(summary))
    strict = g.task(
        "strict_total",
        strict_total,
        StrictInput(sizes=values_of(files)),
        waits_for=AllOf(*files) if files else None,
    )
    return g.end(output=filed, completes_when=AllOf(filed, strict.ended()))


@dataclass(frozen=True)
class GateInput:
    release: str
    failing: tuple[str, ...]


@dataclass(frozen=True)
class CheckInput:
    name: str
    passes: bool


class CheckFailed(perennial.Error, code="CHECK_FAILED"):
    name: str


@perennial.signal("go", buffer_limit=2, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Go(Signal):
    by: str


@dataclass(frozen=True)
class ReleaseInput:
    release: str
    go: Go


@dataclass(frozen=True)
class AnnounceInput:
    release: str


@perennial.task("check", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def check(attempt: AsyncAttempt, input: CheckInput) -> TaskResult[str, CheckFailed]:
    if not input.passes:
        return Err(CheckFailed(name=input.name))
    return Ok(input.name)


@perennial.task("release", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def release(attempt: AsyncAttempt, input: ReleaseInput) -> TaskResult[str]:
    return Ok(f"released {input.release} by {input.go.by}")


@perennial.task("announce", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def announce(attempt: AsyncAttempt, input: AnnounceInput) -> TaskResult[str]:
    return Ok(f"checks started for {input.release}")


@perennial.graph(
    "release_gate",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    signals=(Go,),
    check_inputs=(GateInput(release="r1", failing=()),),
)
def release_gate(g: GraphBuilder, input: GateInput) -> GraphEnd[str]:
    checks = [
        g.task(f"check_{name}", check, CheckInput(name=name, passes=name not in input.failing))
        for name in ("unit", "lint", "e2e")
    ]
    announced = g.task("announce", announce, AnnounceInput(release=input.release), waits_for=AnyOf(*checks))
    enough = g.join("enough_checks", QuorumOf(2, *checks))
    go = g.signal_wait("go", Go, until=timedelta(minutes=1), match_key=input.release, waits_for=AllOf(enough))
    cool_off = g.sleep("cool_off", timedelta(seconds=1), waits_for=AllOf(go))
    released = g.task(
        "release",
        release,
        ReleaseInput(release=input.release, go=go.value()),
        waits_for=AllOf(cool_off, go),
    )
    return g.end(output=released, completes_when=AllOf(released, announced.ended()))


DEFINITIONS = Definitions(
    tasks=(measure, summarize, archive, strict_total, check, release, announce),
    workflows=(batch_report, release_gate),
)
```

`app.py` is the app of the worker, as in [First Graph](/perennial/quick-start/first-graph/):

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker, WorkflowPolicy

from graph import DEFINITIONS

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

from perennial import (
    AsyncPerennial,
    Completed,
    Database,
    Err,
    Found,
    NotCompleted,
    Ok,
    Signaled,
    Started,
    StepEnded,
    StepSkipped,
)

from graph import DEFINITIONS, BatchInput, GateInput, Go, batch_report, release_gate

WAIT = timedelta(seconds=30)


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        # Fan out over run-time data. One file is corrupt: its node ends with a declared error.
        match await app.start(batch_report, BatchInput(names=("a", "bad1", "c"))):
            case Started(run):
                pass
            case other:
                raise SystemExit(f"start refused: {other}")
        match await app.wait(run, max_wait=WAIT):
            case Completed(text):
                print("batch:", text)
            case other:
                raise SystemExit(f"batch: {other}")
        match await app.steps(run, page_size=20):
            case Found(page):
                for step in page.items:
                    match step:
                        case StepEnded(node=node, end=end):
                            print(f"  {node}: {end.value}")
                        case StepSkipped(node=node):
                            print(f"  {node}: SKIPPED")
                        case other:
                            raise SystemExit(f"unexpected step: {other}")
            case other:
                raise SystemExit(f"steps: {other}")

        # A quorum, a signal wait, a sleep. Two of three checks are enough.
        for failing in ((), ("e2e",), ("unit", "lint")):
            match await app.start(release_gate, GateInput(release="r1", failing=failing)):
                case Started(gate):
                    pass
                case other:
                    raise SystemExit(f"start refused: {other}")
            match await app.signal(gate, Go(by="grace"), match_key="r1"):
                case Signaled():
                    pass
                case other:
                    raise SystemExit(f"signal: {other}")
            match await app.wait(gate, max_wait=WAIT):
                case Completed(text):
                    print(f"failing {failing}: {text}")
                case NotCompleted(reason):
                    print(f"failing {failing}: {reason.code.value}")
                case other:
                    raise SystemExit(f"gate: {other}")


asyncio.run(main())
```

```bash
perennial check app:app
perennial worker app:app
python producer.py
```

```text
check passed: 9 definitions, 3 builders
[DEFAULT] queue (task measure): default (priority 50)
[DEFAULT] retry (task measure): none (at most one attempt)
[DEFAULT] retention (task measure): 7 days
[DEFAULT] cancel_grace (task measure): 5 s
[DEFAULT] output_limit (task measure): 1 GiB
[DEFAULT] queue (task summarize): default (priority 50)
[DEFAULT] retry (task summarize): none (at most one attempt)
[DEFAULT] retention (task summarize): 7 days
[DEFAULT] cancel_grace (task summarize): 5 s
[DEFAULT] output_limit (task summarize): 1 GiB
[DEFAULT] queue (task archive): default (priority 50)
[DEFAULT] retry (task archive): none (at most one attempt)
[DEFAULT] retention (task archive): 7 days
[DEFAULT] cancel_grace (task archive): 5 s
[DEFAULT] output_limit (task archive): 1 GiB
[DEFAULT] queue (task strict_total): default (priority 50)
[DEFAULT] retry (task strict_total): none (at most one attempt)
[DEFAULT] retention (task strict_total): 7 days
[DEFAULT] cancel_grace (task strict_total): 5 s
[DEFAULT] output_limit (task strict_total): 1 GiB
[DEFAULT] queue (task check): default (priority 50)
[DEFAULT] retry (task check): none (at most one attempt)
[DEFAULT] retention (task check): 7 days
[DEFAULT] cancel_grace (task check): 5 s
[DEFAULT] output_limit (task check): 1 GiB
[DEFAULT] queue (task release): default (priority 50)
[DEFAULT] retry (task release): none (at most one attempt)
[DEFAULT] retention (task release): 7 days
[DEFAULT] cancel_grace (task release): 5 s
[DEFAULT] output_limit (task release): 1 GiB
[DEFAULT] queue (task announce): default (priority 50)
[DEFAULT] retry (task announce): none (at most one attempt)
[DEFAULT] retention (task announce): 7 days
[DEFAULT] cancel_grace (task announce): 5 s
[DEFAULT] output_limit (task announce): 1 GiB
[DEFAULT] queue (workflow batch_report version 1): default (priority 50)
[DEFAULT] retention (workflow batch_report version 1): 7 days
[DEFAULT] queue (workflow release_gate version 1): default (priority 50)
[DEFAULT] retention (workflow release_gate version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
batch: archived 2 files
  measure_0: COMPLETED
  measure_1: FAILED
  measure_2: COMPLETED
  summarize: COMPLETED
  archive: COMPLETED
  strict_total: SKIPPED
failing (): released r1 by grace
failing ('e2e',): released r1 by grace
failing ('unit', 'lint'): END_JOIN_NOT_MET
```

## The Declaration

`@perennial.graph(name, *, version, execution, deadline, check_inputs, ...)` takes five required arguments.

| Argument | Meaning |
|----------|---------|
| `name`, `version` | The stored name and the version (1 to 32,767). |
| `execution` | `Execution.SHARED` or `Execution.ISOLATED`: the kind of seat that runs the wake-ups of the run, and the builder with them. `SHARED` is an async seat of a shared child process (`SharedAsyncProcesses`), also though the builder is a plain `def`, so a worker with thread seats only does not serve the graph. `ISOLATED` is an isolated child process. The tasks of the nodes have their own `execution`. |
| `deadline` | `RunDeadline.after(timedelta)` or `RunDeadline.NO_DEADLINE`. A run that is open at its deadline ends `DeadlinePassed`. |
| `check_inputs` | 1 to 100 example inputs. `perennial check` runs the builder on each one and validates the graph that it makes. Include the edge cases: an empty list, one item, the failing item. |
| `signals` | The signals that the graph receives. A graph takes only signals with no reply. |
| `queue`, `retention`, `published`, `end_hooks`, `run_limit`, `other_targets` | As for a durable function. For the targets of the nodes of a graph, see [Node Targets](#node-targets). |

The builder takes a `GraphBuilder` and the input and returns `GraphEnd[T]`: `T` is the output type of the run.

### What the Check Sees in a Builder

A builder must not read a database, a file, the network or other outside state. The builder can run again later for the same run, so such a read can give another graph.

`perennial check` runs the builder on each check input in its own process, with no Perennial database. It does not see a read of outside state:

- When the outside state is reachable from the process of the check, the read works and the check passes with no finding.
- When it is not reachable, the builder raises, and the check gives `GRAPH_BUILDER_RAISED_ON_CHECK_INPUT`.

The check finds only a call of one of these clock functions in the builder, with `GRAPH_BUILDER_READS_CLOCK`: `time.time`, `time.time_ns`, `time.monotonic`, `time.monotonic_ns`, `time.perf_counter`, `time.perf_counter_ns`, `datetime.datetime.now`, `datetime.datetime.utcnow`, `datetime.datetime.today` and `datetime.date.today`. It does not find randomness or a read of the environment. Give such values to the graph as fields of its input.

### Node Targets

A run of a graph starts only the tasks and workflows that its version lists. The list holds:

- the target of each `g.task` and `g.child` call of the builder, on each branch, and in each plain function that gets the builder object;
- the definitions in `among=` of each of these calls;
- the targets of the nodes that the check inputs build;
- the definitions in `other_targets`.

`perennial check` reads the source of the builder for this list. A call whose target a variable or an expression gives lists its candidates, by name: `g.task("work", TASKS[kind], input, among=(small, large))`. Without that list the call is refused with `WAIT_TARGETS_NOT_DECLARED`, also beside an `other_targets`. `other_targets` is for a builder object that goes to code that the check does not follow.

A run whose builder makes a node outside the list of the version, or outside the `among` of its call (`NODE_DEFINITION_NOT_IN_CANDIDATES`), is quarantined with `GRAPH_BUILD_REFUSED`. `perennial check` finds a wrong pick when one of the check inputs makes it. The rule is the rule of a durable function: see [Durable Functions](/perennial/concepts/workflows/durable-functions/#declare-wait-targets).

## Nodes

A graph has up to 10,000 nodes. A node id is unique in the graph and has 1 to 255 bytes. Every builder method returns a node object.

| Method | Node |
|--------|------|
| `g.task(id, task, input, waits_for=, start_by=, queue=, priority=, publish_as=, end_hooks=)` | Runs a task. With no `waits_for` the node is ready at once. `queue` takes the place of the task's queue, and `priority` (1 to 100, 1 first) the place of the queue's priority. A queue that no definition names is not registered, and the run is quarantined at the node. |
| `g.child(id, workflow, input, waits_for=, deadline=, priority=, end_hooks=)` | Runs a durable function or a graph as a child run. See [Child Workflows](/perennial/concepts/workflows/subworkflows/). |
| `g.signal_wait(id, SignalClass, until=, match_key=, waits_for=)` | Waits for a signal. If `until` passes first, the node fails with `SIGNAL_WAIT_TIMED_OUT`. |
| `g.sleep(id, until, waits_for=)` | Waits for a length of time from the moment it is ready, or for a time. A sleep that becomes ready while the run is paused starts at the resume, so its length counts from the resume. |
| `g.join(id, join)` | Holds a join as a node, so that several later nodes can wait for it. |

`end_hooks` start a task or a workflow at each end of the node. A step or a node whose start is refused (a full run limit with `WhenFull.REFUSE`, a passed deadline, the nesting depth, an input above the stored value limit) ends as failed with no run, and its end hooks run too. At a full limit with `WhenFull.WAIT`, it waits for a place. A node that is skipped starts no hook.

### Large Node Inputs

The input of a node holds the values that it takes from other nodes. The stored input has at most the stored value limit (8 MiB by default). A node with a larger input ends as failed with `STEP_INPUT_REFUSED`.

The worker makes the input in memory. It reads the values in parts of at most 8 MiB, or one larger value alone. One wake-up starts up to 64 nodes. It starts no further node when their finished inputs have more than 8 MiB together, and the next wake-up, due at once, goes on. So 64 nodes with inputs of 1 MiB take 8 wake-ups and not one.

- **Without a value codec**, the text of one input has at most the stored value limit. The stored sizes tell the worker that an input is too large, so it does not read the rest of the values.
- **With a value codec**, the size of the stored input is known only after the encoding. So the plain text of one input can have up to 1 GiB in memory, whatever the stored value limit is. A node with more plain text also ends as failed with `STEP_INPUT_REFUSED`.

For large data, put it in an object store and give its key to the next node.

## Joins

A join is a rule over nodes. It is the value of `waits_for` and of `completes_when`.

| Join | Holds when |
|------|------------|
| `AllOf(a, b, ...)` | Every member holds. |
| `AnyOf(a, b, ...)` | At least one member holds. |
| `QuorumOf(n, a, b, ...)` | At least `n` members hold. `n` above the number of members is refused with `QUORUM_ABOVE_DEPENDENCY_COUNT`. |

A member is a node, `node.ended()`, or another join, such as `AllOf(a, AnyOf(b, c))` (at most 16 levels and 16,384 items). A node as a member holds when the node **completed**. `node.ended()` holds when the node ended with any outcome: completed, a declared error, a failure, a cancel or a skip. Use `ended()` for a node that must run after a failure, such as a summary of mixed outcomes.

A join that can no longer hold **skips** the nodes that wait for it. A skipped node never runs and has the outcome `NotCompleted(NodeSkipped)`. In the example, the node `strict_total` waits for every `measure` node. One measure failed, so `strict_total` is skipped.

## Values and Outcomes

The input of a node can hold the result of an earlier node. The builder writes that result as a stand-in.

- `node.value()` stands for the output of a node. It has the output type of the task, so the type checker holds the wiring: `ArchiveInput(summary=summary.value())`. A node that reads `value()` must have a `waits_for` that requires the source to complete, such as an `AllOf` with the source. Otherwise the graph is refused with `NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR`: read `outcome()` instead.
- `node.outcome()` stands for the outcome of a node: `Completed(value)`, the declared error as itself, `NotCompleted(...)`, including `NotCompleted(NodeSkipped)`, or `NodeNotEnded(node)` when the join held before this member ended (`AnyOf`, `QuorumOf`). Each kind of node has it. The outcome of a sleep or a join that completes is `Completed(None)`.
- `values_of(nodes)` and `outcomes_of(nodes)` stand for the values or the outcomes of a list of nodes, in order. `outcomes_of` is the way to fan in a list whose members can fail.

A stand-in is the whole value of one top-level field of the input of a node. A `node.value()` can also be the whole input. One field can hold a stand-in in one node and a static value in another node, for example `ArchiveInput(summary=summary.value())` in one node and `ArchiveInput(summary="none")` in another. These uses of a stand-in are refused with `NODE_VALUE_USED_OUTSIDE_INPUT`:

- a stand-in inside a list, a mapping or a nested record, such as `ArchiveInput(parts=[summary.value()])`;
- a stand-in that the builder reads, such as `approval.value().by`, `bool(...)`, `len(...)` or an index;
- `node.outcome()`, `values_of` or `outcomes_of` as the whole input of a node.

A node that reads the value or the outcome of another node must wait for it. To read an outcome, the source must be a member of the `waits_for` of the node itself. To read a value, the source can also be behind a `g.join` node, and the joins must need it to complete. A binding to a node that is not a dependency is refused with `NODE_INPUT_NOT_A_DEPENDENCY`. In the example, `release` reads the signal `go`, so `go` is in its `waits_for`.

`perennial check` and `AsyncPerennial.create` hold each static node input to the declared input type of its task or child workflow. A value that does not fit is the problem `NODE_INPUT_TYPE_MISMATCH`. A stand-in is held to the same type when the node starts.

## The End of the Run

`g.end(output=node, completes_when=join)` names two things: the node whose output is the output of the run, and the join that says the run is complete. The output is a node with a value: a task, a child workflow or a signal wait. A sleep and a join have no value, and the type checker refuses them.

- The run ends when every node has ended. If `completes_when` holds then, it ends `COMPLETED` with the output of `output`. A join that holds early does not end the run: with `AnyOf(fast, slow)` the run waits for `slow` too.
- `completes_when` must need `output` to complete. Otherwise the graph is refused with `OUTPUT_NODE_NOT_REQUIRED_BY_END_JOIN`.
- When `completes_when` can no longer hold, the run enters its ending and then ends `NotCompleted(EndJoinNotMet)`. No new node starts. Each running attempt finishes and keeps its result. Perennial cancels each waiting step and each open child workflow, and skips every node that has not started. The reason lists up to 100 of the needed nodes that did not complete, and the total count. In the example the failing checks `unit` and `lint` leave the quorum short. The nodes after it are skipped, and the run ends `END_JOIN_NOT_MET`.
- Every sink node (a node that no other node waits for) must be in `completes_when`. A graph that leaves a sink out is refused with `SINK_NODE_NOT_IN_END_JOIN`. Use `node.ended()` for a sink whose failure the run tolerates, as the example does for `strict_total` and `announce`.

A graph has no declared errors: its wait outcome is `Completed(value)`, or a `NotCompleted` with a failure, a cancel, a deadline or `EndJoinNotMet`.

## What a Failing Node Does

A node that ends with a declared error, a failure, a cancel or a deadline does not end the run by itself. It ends. The nodes that wait for it through a join that needs it to complete are skipped. A node that waits for `node.ended()` runs only while `completes_when` can still hold.

So a node that must run after a failure of `x` needs a `completes_when` that holds without `x`. `perennial check` refuses a node that waits for `x.ended()` when `completes_when` needs `x` to complete, directly or through the nodes after `x`: `ENDED_NODE_REQUIRED_BY_END_JOIN`. After a failure of `x` that node never runs. Wait for `x` itself, or use an output and a `completes_when` that do not need `x`:

<!-- check: skip elided -- two ends of one graph -->
```python
work = g.task("work", do_work, input)
report = g.task("report", write_report, input, waits_for=AllOf(work))
cleanup = g.task("cleanup", clean_up, input, waits_for=AllOf(work.ended()))

# Refused: `report` needs `work`, so a failure of `work` ends the run before `cleanup`.
return g.end(output=report, completes_when=AllOf(report, cleanup))

# `cleanup` runs after each end of `work`.
return g.end(output=cleanup, completes_when=AllOf(cleanup, report.ended()))
```

The end rule decides the result of the run.

## Reading a Run

`app.steps(run, page_size=)` lists the nodes of a graph run with their states: `StepEnded(node, end)`, `StepSkipped(node)`, `StepOpen`, `StepKeptRunning`. `app.step(run, "node_id", task)` reads one node by its id. `app.step(run, "node_id", SignalClass)` reads a signal wait node: its outcome is `Completed(payload)`, `NotCompleted(BuiltInFailure)` with `SIGNAL_WAIT_TIMED_OUT`, `NotCompleted(Cancelled)` when the run ended first, or `NotCompleted(NodeSkipped)`. A node of another definition, or of none (a sleep, a join), gives `NotRead(InvalidCall)` with the code `STEP_OF_ANOTHER_DEFINITION`. A read before the first wake-up built the graph gives `NotRead(GraphNotBuiltYet)`.

## Next Steps

- [Child Workflows](/perennial/concepts/workflows/subworkflows/)
- [Signals](/perennial/concepts/workflows/signals/)
- [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/)
