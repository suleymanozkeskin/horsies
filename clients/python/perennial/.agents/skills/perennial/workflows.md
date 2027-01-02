# Workflows: graphs and durable functions

Perennial has two forms of workflow. Both run on one engine, share one run model, and compose in both directions.

| | Graph | Durable function |
|---|---|---|
| You write | A builder that makes nodes from the input. | A body that calls steps, waits and sleeps in code. |
| Shape | A DAG known when the run starts. | Any control flow. A replay rebuilds the state from recorded steps. |
| Joins and branches | `AllOf`, `AnyOf`, `QuorumOf` on nodes. | `if`, `match`, loops, `wait_first`, `wait_all`. |
| Decorator | `@perennial.graph` | `@perennial.durable_function` |
| Ref type | `GraphRunRef` | `DurableRunRef` |

Use a graph when the structure is data: fan-out over a list, a fixed pipeline, joins.
Use a durable function when the next step depends on a result, a signal or a time.
Tasks are the steps of both. See `tasks.md` for tasks, sends and waits.

All names import from the top level (`from perennial import ...`), except the names of the outcome sets (`SendOutcome`, `StepOutcome`, `NodeOutcome`), which are in `perennial.sets`.

## Graphs

```python
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AllOf,
    AsyncAttempt,
    Completed,
    Err,
    Execution,
    GraphBuilder,
    GraphEnd,
    NodeNotEnded,
    NotCompleted,
    Ok,
    TaskResult,
    outcomes_of,
)
from perennial.sets import NodeOutcome


@dataclass(frozen=True)
class Item:
    sku: str


@dataclass(frozen=True)
class Basket:
    skus: tuple[str, ...]


class OutOfStock(perennial.Error, code='OUT_OF_STOCK'):
    sku: str


class SizeNotKnown(perennial.Error, code='SIZE_NOT_KNOWN'):
    pass


@dataclass(frozen=True)
class SizesInput:
    sizes: tuple[NodeOutcome[int, OutOfStock], ...]


@perennial.task('check_stock', execution=Execution.SHARED, timeout=timedelta(seconds=30))
async def check_stock(attempt: AsyncAttempt, input: Item) -> TaskResult[int, OutOfStock]:
    if input.sku.startswith('x'):
        return Err(OutOfStock(sku=input.sku))
    return Ok(len(input.sku))


@perennial.task('sum_sizes', execution=Execution.SHARED, timeout=timedelta(seconds=30))
async def sum_sizes(attempt: AsyncAttempt, input: SizesInput) -> TaskResult[int, SizeNotKnown]:
    total = 0
    for outcome in input.sizes:
        match outcome:
            case Completed(size):
                total += size
            case OutOfStock():
                pass  # an out-of-stock item adds nothing
            case NotCompleted() | NodeNotEnded():
                return Err(SizeNotKnown())  # a total without this size would look complete
    return Ok(total)


@perennial.graph(
    'basket_totals',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    check_inputs=(Basket(('a', 'bb')), Basket(())),
)
def basket_totals(g: GraphBuilder, input: Basket) -> GraphEnd[int]:
    stock_nodes = [g.task(f'stock_{index}', check_stock, Item(sku)) for index, sku in enumerate(input.skus)]
    all_ended = AllOf(*(node.ended() for node in stock_nodes)) if stock_nodes else None
    total = g.task('total', sum_sizes, SizesInput(sizes=outcomes_of(stock_nodes)), waits_for=all_ended)
    return g.end(output=total, completes_when=AllOf(total))
```

Rules of a graph:

- Required: `name`, `version`, `execution`, `deadline` (`RunDeadline.after(timedelta)` or `RunDeadline.NO_DEADLINE`) and `check_inputs` (1 to 100 sample inputs).
  `Execution.SHARED` is an async seat here, although the builder is a `def`: the worker needs `SharedAsyncProcesses` or isolated children.
  `perennial check` runs the builder on each sample and validates the graph, with no database.
- The builder is pure. It reads no clock, randomness, environment, database or other outside state: it can run again later for the same run, so such a read can give another graph. Put such values in the input. It returns `g.end(...)`.
  `perennial check` runs the builder with no database and finds only a call of a clock function (`GRAPH_BUILDER_READS_CLOCK`): `time.time`, `time.time_ns`, `time.monotonic`, `time.monotonic_ns`, `time.perf_counter`, `time.perf_counter_ns`, `datetime.datetime.now`, `datetime.datetime.utcnow`, `datetime.datetime.today`, `datetime.date.today`. It does not find randomness, the environment or a database read: when the database is reachable from the check, the read passes with no finding.
- A node id is unique in the graph (1 to 255 bytes). A graph has at most 10,000 nodes.
- Nodes: `g.task(id, task, input, waits_for=, start_by=, queue=, priority=, publish_as=, end_hooks=)`, `g.child(id, workflow, input, ..., priority=)`,
  `g.signal_wait(id, SignalClass, until=, match_key=, waits_for=)`, `g.sleep(id, until, waits_for=)`, `g.join(id, join)`.
  When `until` of a signal wait passes first, the node fails with `SIGNAL_WAIT_TIMED_OUT`. A node that needs its value is skipped, and a join with `node.ended()` goes on.
- A node with no `waits_for` runs at once. A node whose join can never hold is skipped.
- Data flows through inputs: `node.value()` stands for the output of a node that completes; `node.outcome()` stands for its outcome.
  `values_of(nodes)` and `outcomes_of(nodes)` stand for a tuple in order. Use them only inside the input of a later node.
  A stand-in is the whole value of one top-level field of the input; `node.value()` can also be the whole input. One field can hold a stand-in in one node and a static value in another. A stand-in inside a list, a mapping or a nested record, or one that the builder reads (`.field`, `bool()`, `len()`, an index), is refused (`NODE_VALUE_USED_OUTSIDE_INPUT`).
  A node that reads `value()` of another node needs a `waits_for` that requires that node to complete (`NODE_VALUE_NOT_REQUIRED_BY_WAITS_FOR`). A node that reads `outcome()` must wait for that node (`NODE_INPUT_NOT_A_DEPENDENCY`): use `node.ended()`, or a failure skips the reader.
  A static input that does not fit the input type of its task is refused at `check` (`NODE_INPUT_TYPE_MISMATCH`).
- Joins: `AllOf(*members)`, `AnyOf(*members)`, `QuorumOf(min, *members)`. A member is a node (needs it to complete), `node.ended()` (any end) or a join.
- `NodeOutcome[T, E]` is `Completed`, a declared error `E`, `NotCompleted(BuiltInFailure | FailedOutcomeReturned | Cancelled | DeadlinePassed | NodeSkipped)`, or `NodeNotEnded`.
- `g.end(output=node, completes_when=join)`: the output is a task, a child or a signal wait (a sleep and a join have no value). Every sink node must be in `completes_when`. If the join cannot hold, Perennial skips the nodes that did not start, the running attempts finish, and then the run ends `NotCompleted(EndJoinNotMet)`.
  A node behind `x.ended()` is refused when `completes_when` needs `x` to complete, directly or through a later node (`ENDED_NODE_REQUIRED_BY_END_JOIN`): it never runs after a failure of `x`. For a cleanup node, use `output=cleanup, completes_when=AllOf(cleanup, report.ended())`.
- A graph signal takes no reply. A graph cannot wait for the end request.

## Durable functions

A durable function is a normal `async def` or `def` body. Every call on `ctx` is recorded. A replay returns the recorded answer.
The body must be deterministic: read no clock, randomness, environment, file, network or database directly.
**This holds for every helper that the body calls, at every depth.** The check reads the body, and a plain function that gets `ctx`. It reads no other helper.
Give a helper the value from `ctx`: `make_invoice(order, await ctx.now())`, not `datetime.now()` inside `make_invoice`. A helper does no I/O.
A helper that breaks this rule makes another value on each replay. The run is then quarantined: `STEP_INPUT_CHANGED` for another step input, `JOURNAL_MISMATCH` for another call. I/O in a helper happens again on each replay, and nothing reports it.
`app.ops.replay_test(max_runs=...)` finds such open runs before a deploy.
`perennial check` scans bodies for these (`DURABLE_BODY_READS_CLOCK`, `DURABLE_BODY_CALLS_NETWORK`, and others). Put side effects in tasks.

Three more rules of the body. A catch in the body changes none of these quarantines:

- Make one `ctx` call at a time: no `asyncio.gather`, no asyncio task, no thread. A second call beside a running one quarantines the run. For parallel work use `ctx.start_step` and `ctx.wait_all`.
- Do not catch `BaseException` around a `ctx` call: a wait suspends the body with an exception. A body that goes on after it is quarantined (`DURABLE_SUSPEND_SWALLOWED`).
- A `ctx` call with a wrong argument raises `PerennialDefect` and quarantines the run with `WORKFLOW_CODE_RAISED`: an `until` with no time zone, a `ctx.cancel` with no scope, an argument of another type, a step input that does not fit. A call whose answer has `InvalidCall` (`ctx.send`, `ctx.start`, `ctx.signal`, `ctx.record`, ...) gives a refused value, such as an input that does not fit, as its outcome. An argument of a wrong type (a number for `run`, for `key=` or for a time) quarantines the run there too.

```python
from perennial import AsyncWorkflowContext, NotCompleted, Signal, SignalReceived, TimeReached, WorkflowResult
from dataclasses import dataclass


class Rejected(perennial.Error, code='REJECTED'):
    why: str


@perennial.signal('approval', buffer_limit=5)
@dataclass(frozen=True)
class Approval(Signal[str]):
    by: str


@perennial.durable_function(
    'order_flow',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(days=2)),
    signals=(Approval,),
)
async def order_flow(ctx: AsyncWorkflowContext, input: Basket) -> WorkflowResult[int, Rejected]:
    match await ctx.run_child(basket_totals, input):
        case Completed(total):
            pass
        case NotCompleted() as failure:
            return failure
    match await ctx.wait(Approval.arrival(), until=timedelta(hours=4)):
        case SignalReceived(payload=Approval(by=approver)) as received:
            await ctx.reply(received, f'approved by {approver}')
        case TimeReached():
            return Err(Rejected(why='no approval in 4 hours'))
    await ctx.sleep(timedelta(minutes=10))
    return Ok(total)
```

Rules of a durable function:

- Required: `name`, `version` (1 to 32,767), `execution`, `deadline` (`RunDeadline.after(timedelta)` or `RunDeadline.NO_DEADLINE`). A workflow with a `WhenFull.WAIT` run limit needs a deadline: `NO_DEADLINE` is refused (`LIMITED_WORKFLOW_WITHOUT_DEADLINE`).
  Options: `queue`, `retention`, `signals`, `published`, `end_hooks`, `run_limit`, `patches`, `max_steps_per_segment` (1,000), `other_targets`.
- A body returns `Ok(value)`, `Err(declared error)`, a failed outcome of a `ctx` call (`NotCompleted`, `NotSent`, `NotRead`, ...), `EndRunCancelled` or the `NewSegment` that `ctx.new_segment` gives.
  Returning a failed outcome ends the run as failed, with that call as the cause. A declared error of a step is yours to map: say what it means for the run.
  The answer of `EndRequest.arrival()` is `EndRequested`. Return `request.end_run_cancelled()` to end the run cancelled. A run that is still open at the end of the window ends cancelled (`END_WINDOW_PASSED`).
- To end the run with the failure of a step or a child, return `outcome.passed_up()`: `Completed` and `NotCompleted` stay as they are, and a declared error becomes `Err(error)`.
  Write `match (await ctx.run_step(task, input)).passed_up():` with `case Completed(value): ...` and `case failure: return failure`. The type checker refuses the return when the errors of the run do not include the error of the step.
  To handle a failure, match the outcome itself. A `case Err(...)` after `passed_up()` is not a look at the outcome, so the run ends with `UNHANDLED_FAILED_OUTCOME` when the body returns something else.
- A failed outcome that the body never looks at ends the run as failed (`UNHANDLED_FAILED_OUTCOME`). A body looks at an outcome with a class pattern or `isinstance` that matches it, by a read of one of its fields (`outcome.reason`), by returning it, or with `perennial.ignore(outcome)`.
  `case _:` and `case other:` do not count. `perennial.ignore(outcome)` is the one deliberate discard.
- A durable function has no cancel grace. Cleanup time belongs on the tasks that do the work.
- When the body returns, Perennial stops every step that is still open (a member that lost a `wait_first` too): waiting steps are cancelled, running steps get a stop request, and a child follows its `when_parent_ends`. For work that goes on after the run, use `ctx.send` or `ctx.start`.
  This holds for a cancel and a deadline too. A running step gets its stop request in the next wake-up after the run is `ENDING`. A body that returns before that keeps its value, and its step ends `COMPLETED`.

### Steps, children and waits

| Call | Meaning |
|---|---|
| `await ctx.run_step(task, input)` | Run a queued task, wait for its end. Returns `StepOutcome`: `Completed`, a declared error, or `NotCompleted(...)`. |
| `await ctx.start_step(task, input)` | Start a step with no wait. Returns `Pending`. |
| `await ctx.start_steps(task, [StepItem(input, ...), ...])` | Start one step for each item (1 to 10,000). Returns their `Pending` in item order: pass them to `wait_all_list`. A refused item is a failed step; the others start. Above 1,000 steps in a segment, raise `max_steps_per_segment`. `ctx.segment_steps_left()` gives the steps that are left before `SEGMENT_FULL`. |
| `await ctx.run_inline_step(task, input)` | Run a short task in the seat of the wake-up. No queue, no deadline. It follows the retry policy of the task. `check` refuses a task with a run limit (`INLINE_STEP_OF_LIMITED_TASK`), a task that publishes a value (`INLINE_STEP_TASK_PUBLISHES_VALUE`), a task whose mode the seat of the wake-up cannot run (`INLINE_STEP_ISOLATION_REFUSED`), and, for an app with a `Worker`, a task whose timeout is not below `wake_up_time_limit` (`INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`). |
| `await ctx.run_database_step(db_task, input)` | Run a `@perennial.database_step_task` inside the step transaction. Its writes commit once, together with the record of the step. It follows the retry policy of the task. A shared group with `database_step_connections=0` runs none; with no setting the group has the connections that it needs. |
| `await ctx.run_child(workflow, input)` | Start a child workflow (graph or durable) and wait. Nesting depth is at most 32. `priority=` (1 to 100) sets the priority of the child run, here and in `start_child`; with none it has the priority of its queue. |
| `await ctx.start_child(workflow, input, when_parent_ends=ChildAtParentEnd.CANCEL)` | Start a child with no wait. Gives a `ChildPending` (a `Pending` with `run`, the child's typed run ref). `KEEP_RUNNING` lets it outlive the parent. A signal to the parent is never routed to the child; forward with `ctx.signal(pending.run, payload)`. |
| `await ctx.wait(member, until=...)` | One member: a signal, the end request, a pending step or child, or a `ChangeOf`. The answer is the answer of the member itself, or `TimeReached`. |
| `await ctx.wait_first(Named('a', m1), Named('b', m2), until=...)` | The first of 2 to 8 members, or `until`. The answer is `First('a', answer)` or `TimeReached`. Match the name first, then the answer in a second `match`: a type checker does not see a nested pattern as complete. A name is written text, an identifier of ASCII letters, digits and `_` (not `_` alone), and unique in the call (`WAIT_MEMBER_NAME_NOT_LITERAL`, `WAIT_MEMBER_NAME_EMPTY`, `WAIT_MEMBER_NAME_NOT_IDENTIFIER`, `WAIT_MEMBER_NAME_REPEATED`). The record holds positions: do not reorder the members of an open wait without a new version or a patch. |
| `await ctx.wait_first_list(members, until=...)` | The first of a list of 1 to 10,000 members of one answer type. The answer is `FirstOfList(index, answer)` or `TimeReached`. |
| `unfinished=perennial.Unfinished.STOP` | An option of these three waits. The open steps and children that have not finished are stopped, and the answer comes when they have ended. The default `LET_RUN` lets them go on. |
| `await ctx.wait_all(p1, p2, ...)` | Every member, 1 to 8 (`Pending`, `ChangeOf.end(...)`). For more, use `wait_all_list`. Optional `on_signal=` and `until=`. `until=` is required when `on_signal=` is given or a member is a `ChangeOf` member (`WAIT_NEEDS_UNTIL`). Without it the body raises a defect and the run is quarantined. |
| `await ctx.wait_all_list(pendings)` | A list of 1 to 10,000 members. |
| `await ctx.sleep(until)` | Suspend with no worker seat. `until` is a `timedelta` or a `datetime`. |
| `await ctx.stop_steps(*pendings)` | Stops 1 to 1,000 open steps or children, and waits until each one has ended. An empty or a longer list quarantines the run: stop a longer list in parts. |
| `await ctx.now()`, `await ctx.new_id()`, `await ctx.record(fn)` | Recorded time, UUID and value. `record` gives `Ok(value)`, or `Err` with `VALUE_TOO_LARGE` for a value above 1 MiB. `fn` does no I/O and calls no Perennial. Name its return type: a `lambda` gives plain JSON (a dataclass comes back as a `dict`). |
| `await ctx.patch_applies(PATCH)` | True in a run that first asks for the patch on a build that has it. False in a run whose record already goes past that first call. Each later call gives the same answer, until a new segment. |
| `ctx.new_segment(workflow, input)` | Gives `Ok(NewSegment)` or `Err(...)`. With open steps or children it is refused (`NEW_SEGMENT_WITH_OPEN_STEPS`): wait for them or stop them first. Return the segment right after the call, with no other `ctx` call between the two: the run continues in a fresh record with the same run id (long-lived loops). Called alone it does nothing, and the segment fills (`SEGMENT_FULL`). |

Wait members: `Signal.arrival(match_key=...)`, `EndRequest.arrival()`, `ChangeOf.end(run)`, `ChangeOf.state(run)`,
`ChangeOf.published(run, value)`, `ChangeOf.reply(sent)`, and a `Pending` of a started step or a `ChildPending` of a child.
List in `other_targets` the definition of each run that the body reads (`ctx.state`, `ctx.published`) or watches with `ChangeOf`. `check` refuses a body that does so with an empty `other_targets` (`WAIT_TARGETS_NOT_DECLARED`). It also refuses a call that writes a definition that the list does not have (`ctx.state(charge_card.ref(run_id))`). A ref whose definition the call does not write is checked at run time: the run is quarantined with `OBSERVED_RUN_NOT_IN_DEFINITIONS`.
Every `ctx` call that makes a run or sends a signal (`ctx.send`, `ctx.start`, `ctx.signal`, ...) is recorded. It returns the outcome types of the app without `Maybe...`, `DeployError` and `TransientError`. A refused argument of `ctx.send`, `ctx.start` or `ctx.signal_or_start` is recorded as `InvalidCall` with its code and `field` (for example `DEADLINE_NOT_AFTER_DUE_TIME` at `start_by`); the replay gives the same refusal.

```python
@perennial.task('double', execution=Execution.SHARED, timeout=timedelta(seconds=30))
async def double(attempt: AsyncAttempt, input: Item) -> TaskResult[int]:
    return Ok(len(input.sku) * 2)


@perennial.durable_function('parallel_sizes', version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)))
async def parallel_sizes(ctx: AsyncWorkflowContext, input: Basket) -> WorkflowResult[int, Rejected]:
    first = await ctx.start_step(double, Item(input.skus[0]))
    second = await ctx.start_step(double, Item(input.skus[1]))
    match await ctx.wait_all(first, second, until=timedelta(minutes=5)):
        case TimeReached():
            return Err(Rejected(why='the steps took longer than 5 minutes'))
        case (Completed(left), Completed(right)):
            return Ok(left + right)
        case (NotCompleted() as failure, NotCompleted() as other):
            perennial.ignore(other)
            return failure
        case (NotCompleted() as failure, _):
            return failure
        case (_, NotCompleted() as failure):
            return failure
```

A database step task writes your tables and the record of the step in one transaction:

```python
from perennial import AsyncCallerTransaction, DatabaseStepResult


@perennial.database_step_task('record_sale', timeout=timedelta(seconds=10))
async def record_sale(tx: AsyncCallerTransaction, input: Item) -> DatabaseStepResult[str]:
    await tx.connection.execute('INSERT INTO sales (sku) VALUES ($1)', (input.sku,))
    return Ok(input.sku)
```

- List it in `Definitions(tasks=(...))`. A durable body runs it with `await ctx.run_database_step(record_sale, item)`. The tables are in the Perennial database. Set the timeout below the wake-up time limit (60 s by default). `check` does not compare the two.
- `tx.connection.execute(sql, params)` takes `$1` placeholders and gives a `StatementAnswer`: `rows` (a tuple for each row, with untyped columns) and `row_count` (`None` for a command with no count). It is not psycopg: `%s` and a cursor belong to the connection of your own transaction. A parameter is `None`, `bool`, `int`, `float`, `str`, `bytes`, `UUID`, an aware `datetime`, a `dict` or a `list` (`jsonb`). Cast a value or a column of another type in the SQL (`$1::numeric`, `amount::text`). One statement answers at most 10,000 rows.
- A failed statement raises `DatabaseStatementFailed`. Its `cause` is `StatementRefusedByDatabase(sqlstate)`, `StatementConnectionLost()` (the next wake-up runs the body again) or `StatementRefusedByEngine(code)`.
- A returned error, an exception or the timeout rolls the writes back. After a failed statement, let the exception leave the body or return an error, never a value: nothing of the transaction can commit. A deadlock, a serialization failure (SQLSTATE class 40) and a lost connection need no retry policy: they use no attempt, and the next wake-up runs the body again, whatever the body returned.
- The step runs at READ COMMITTED, and the body cannot raise the level (PostgreSQL refuses it with `25001`). When a write depends on rows that the body read, lock them with `SELECT ... FOR UPDATE`. For rows that do not exist yet, use a unique constraint or `pg_advisory_xact_lock`.
- The body can run again after a lost connection, so it does nothing but SQL and the calls of `tx.now` and `tx.after_commit`. A send or a start of `tx.now` exists if and only if the step commits.
- The commit of the step takes the `synchronous_commit` of the server, also after `SET LOCAL synchronous_commit = off` in the body.

### Signals

- Declare a signal class: a frozen dataclass that extends `Signal` (no reply) or `Signal[R]` (reply type `R`), under `@perennial.signal(name, buffer_limit=1..10000, match_key=MatchKey.NOT_TAKEN)`.
  List it in `signals=(...)` of each workflow that waits for it.
- Send: `await app.signal(run, Approval(by='ann'), dedup_key=None)`. A buffered signal waits until a wait takes it.
  `dedup_key` makes a repeat of the same signal write nothing (`DUPLICATE`). The same key with another payload gives `NotSignaled(SignalDedupKeyConflict)`. A signal to an ended run gives `NotSignaled(RunAlreadyEnded)`. A signal to a run whose buffer for that name is full gives `NotSignaled` with `SIGNAL_BUFFER_FULL`. Nothing is written; send it again after a wait took one. A run that is ending gives `SIGNAL_REFUSED_WORKFLOW_RUN_ENDING`. A payload that does not fit the fields of the signal gives `InvalidCall` with `PAYLOAD_REFUSED`.
- `app.signal_or_start(workflow, input, payload, key=Once(...))` signals the open run of the key, or starts a run with the key and the signal when the key names no run. It gives `SignaledOpenRun` or `StartedWithSignal`.
  It does neither, and gives `NotSignaledOrStarted`, when the run of the key is ending (`KEY_RUN_ENDING`), when it ended and its `keep` has not passed (`KEY_RUN_ENDED_INSIDE_WINDOW`), or when it ended and the key is kept for ever (`KEY_RUN_ENDED_KEY_KEPT_FOREVER`). A refused call stores nothing, so its payload is lost. The window also counts after a failed run. When the next signal after an end must start a new run, give `Once(key, keep=timedelta(0))`. Of these three codes, only `KEY_RUN_ENDING` is then left: it is short, so make the call again. With `keep=timedelta(0)`, send the signal with no `dedup_key=`. Then `app.repeat(maybe)` repairs a lost reply. With a dedup key the repair is the same call again, and after the end of the run that call starts a new run with the signal once more.

  The repair of a lost reply:

  | Call | Outcome | Repair |
  |---|---|---|
  | `app.signal(run, payload)` | `MaybeSignaled` | `app.repeat(maybe)` only |
  | `app.signal(run, payload, dedup_key=k)` | `MaybeKeyedSignaled` | The same call again, or `app.repeat(maybe)` |
  | `app.signal_or_start(workflow, input, payload, key=...)` | `MaybeSignaledOrStarted` | `app.repeat(maybe)` only |
  | `app.signal_or_start(workflow, input, payload, key=..., dedup_key=k)` | `MaybeSignaledOrStarted` | The same call again only. After an applied first call it answers `SignaledOpenRun` with the delivery `DUPLICATE`. |

- A reply: the body calls `ctx.reply(received, value)` once. The sender calls `app.wait_reply(signaled.sent, max_wait=...)`. A signal with a reply goes only to a durable function.
  The answer is `Replied(value)`, `ReplyNotComing(cause)` (the run ended and will not reply), `StillOpen` or `NotRead(reason)`. A receiving run that is not in the database gives `NotRead` with `RunNotFound`, `RunNotFoundMayStillCommit`, `RunDroppedByRetention` or `RunDroppedOutsideRetention`.
- A match key routes a signal to the wait with the same key. Declare it: `@perennial.signal('paid', buffer_limit=5, match_key=perennial.MatchKey.REQUIRED)`. Each send and each wait then gives the key: `app.signal(run, Paid(...), match_key='order-1')`, `Paid.arrival(match_key='order-1')`. A signal with `MatchKey.NOT_TAKEN` (the default) takes none. A send of the other form gives `InvalidCall` (`SIGNAL_MATCH_KEY_MISSING`, `SIGNAL_MATCH_KEY_NOT_TAKEN`). A wait of the other form quarantines the run; in a graph, `perennial check` reports it.

### Published values

`PublishedValue('stage', str)` declares a named value. A workflow lists it in `published=(...)`; the body calls `await ctx.publish(STAGE, 'packing')`.
A reader calls `app.published(run, STAGE)` (latest value) or `app.wait_published(...)`. A graph node can publish its output with `publish_as=`.

### Versions and patches

A start runs the version that it names, and the run keeps it. A rerun runs the version of its source. Deploy a new version beside the old one: list both in `Definitions(workflows=(...))`.
Do not remove a version that has open runs (`VERSION_WITH_OPEN_RUNS_REMOVED`).
Declare a `Patch('name')` in `patches=(...)` for a small change of an existing body, and branch on `ctx.patch_applies(patch)`. The first call decides the answer for the run, until a new segment: each later call gives the same answer and records nothing. For a second change, declare a second patch.
A replay that finds a different step than the record quarantines the run (see `monitoring.md`). A run input or a recorded value that does not decode into the type of this build quarantines it with `RECORD_UNREADABLE`.
`app.ops.replay_test(max_runs=...)` finds such runs before a deploy, and `perennial check --live` reports a changed output type of a task, a step or a workflow version (`STORED_OUTCOME_TYPE_CHANGED`).
`app.move_to_version(run, version=2, reason=...)` moves an open run to another version. The next wake-up replays on that version. A quarantined run has no wake-up until you unblock it, so move it first and then unblock it.
A move to a version that no worker registered gives `NotApplied(DeployError)` with `WORKFLOW_VERSION_NOT_REGISTERED`, also from `ctx.move_to_version`. A later call works after a worker registered it.

### End hooks

`end_hooks=(EndHook.task(audit),)` starts a task when the run ends. The task input is `RunEndHookInput[In, T, E]`
(`.run`, `.input`, `.end`, `.end_kind`). `ctx.run_step(..., end_hooks=[...])` and `g.task(..., end_hooks=[...])` hook one step or node (`StepEndHookInput`).
`EndHook.task(target, start_within=)` bounds the time in which every attempt of the hook must begin.
A hook target is a queued task or a workflow (`EndHook.workflow(target)`). At most 8 hooks per definition. Read them with `app.end_hooks(run)`, and those of one step or node with `app.end_hooks(run, step=1)` or `app.end_hooks(graph_run, step='node_id')`.

A plain task has no end hook. Three ways to follow its end:

- For each end, also a timeout, a cancel and used-up retries: make it the one step (`ctx.run_step(...)`) of a durable function with an end hook. Retry, timeout and queue stay on the task. Start it with `app.start`, not with `app.send`. Perennial stores the run of the hook in the transaction that ends the run. A quarantined run has not ended, so its hook has not started.
- For many tasks with the same follow-up, which can come a little later: read `TaskRunEndedEvent` from the event feed (see `monitoring.md`). It has the run id and not the input, so store the run id in your row. The feed can give an event again.
- For a state that you only show: store the run id in your row and read `app.state(run)`.

## Compose graphs and durable functions

A durable function can run a graph as a child (`ctx.run_child(graph, input)`), as the body above does.
A graph can run a durable function as a node (`g.child(id, durable_function, input)`). Nesting goes both ways, to depth 32.

```python
@perennial.graph(
    'wrapped_order',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(days=3)),
    check_inputs=(Basket(('a',)),),
)
def wrapped_order(g: GraphBuilder, input: Basket) -> GraphEnd[int]:
    order = g.child('order', order_flow, input)
    return g.end(output=order, completes_when=AllOf(order))
```

### One run per entity in a graph

A child node takes no key. Choose by what each graph needs:

| Need | Pattern |
|---|---|
| At most one open run per entity, and each graph gets its own run | A run limit per key on the child: `run_limit=RunLimit('per_basket', initial_max_open=1, when_full=WhenFull.WAIT).per_key(field='basket_id')`. The node waits in line. The child needs a finite deadline. |
| At most one open run, and skip when one is open | The same with `WhenFull.REFUSE`. The node then ends failed with `RUN_LIMIT_FULL`: the join must accept an ended node (`node.ended()`). |
| Join the run that is open, and take its result | A small durable function as the child node: it starts the work with a key and waits for its end. |

The limit counts every open run of the definition: children of each graph, starts and schedule fires. The key is an input field that the builder knows, not the output of another node (`RUN_LIMIT_KEY_IS_NODE_REFERENCE`).

```python
from perennial import AlreadyStarted, ChangeOf, KeyConflict, NotStarted, Once


class SharedTotalsFailed(perennial.Error, code='SHARED_TOTALS_FAILED'):
    cause: str


@perennial.durable_function(
    'shared_totals',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=2)),
    other_targets=(basket_totals,),
)
async def shared_totals(ctx: AsyncWorkflowContext, input: Basket) -> WorkflowResult[int, SharedTotalsFailed]:
    # Zero: the key is free again when the shared run ends.
    key = Once(','.join(input.skus), keep=timedelta(0))
    match await ctx.start_keyed(basket_totals, input, key=key):
        case Started(run) | AlreadyStarted(run):
            totals = run
        case KeyConflict() | NotStarted() as refused:
            return Err(SharedTotalsFailed(cause=f'{refused}'))
    match await ctx.wait(ChangeOf.end(totals), until=timedelta(hours=1)):
        case Completed(total):
            return Ok(total)
        case other:
            return Err(SharedTotalsFailed(cause=f'{other}'))
```

In each graph: `g.child('totals', shared_totals, input)`.

- The shared run is no child: a cancel or the end of a graph does not stop it.
- The same key needs the same input, else the answer is a key conflict. So the input holds the entity, and nothing of the graph that asks.

A child outcome adds `NotCompleted(EndJoinNotMet)` when the child is a graph whose end join was not met. A child runs the version that the call names, and it has the retention of the root run of its tree.
`check` refuses four things that never end. `GRAPH_NESTS_ITSELF_WITHOUT_WAITS_FOR`: a graph node starts the same graph with the same input and waits for nothing. `CHILD_NESTING_CANNOT_END`: child graphs that wait for nothing start each other in a chain that comes back to the same graph and input, or that is deeper than 32. `RUN_LIMIT_WAIT_CYCLE`: definitions that hold run limits wait for each other in a cycle. `END_HOOK_CYCLE`: an end hook of a run or of a graph node starts a workflow that leads back to its own workflow, also through a child node of a graph.
A step, child or node call that picks its target at run time lists the candidates at the call, by name: `ctx.run_step(picked, x, among=(task_a, task_b))`, `g.task("n", picked, x, among=(task_a, task_b))`. Without that list `check` refuses the call (`WAIT_TARGETS_NOT_DECLARED`), also beside an `other_targets`. A pick outside the list quarantines the run (`STEP_NOT_IN_DEFINITIONS`; a graph: `GRAPH_BUILD_REFUSED`). `other_targets=(...)` is for calls that the check cannot see: an unreadable body, or a context that goes to code other than a plain function. The wait edges are the named targets, `among` and `other_targets`. A body that reads another run or waits on it (`ctx.state`, `ctx.published`, each `ChangeOf`) also lists the definition of that run in `other_targets`. `check` refuses a body with no `other_targets` at all, and one that writes an unlisted definition at the call (`ChangeOf.end(charge.ref(run_id))`); another missing entry quarantines the run (`OBSERVED_RUN_NOT_IN_DEFINITIONS`).

## Start, command and wait

```python
from perennial import AsyncPerennial, Started, Signaled


async def start_and_approve(app: AsyncPerennial) -> int:
    started = await app.start(order_flow, Basket(('aa', 'b')))
    if not isinstance(started, Started):
        raise RuntimeError(f'start did not commit: {started}')
    signaled = await app.signal(started.run, Approval(by='ann'))
    if not isinstance(signaled, Signaled):
        raise RuntimeError(f'signal did not commit: {signaled}')
    done = await app.wait(started.run, max_wait=timedelta(seconds=30))
    if not isinstance(done, Completed):
        raise RuntimeError(f'no total: {done}')
    return done.value
```

- `app.start(workflow, input, deadline=, delay=, priority=, retention=)`, `start_keyed`, `start_batch`, `start_batch_keyed`: the same outcomes as `send` (`Started`, `NotStarted`, `MaybeStarted`; a keyed start also `AlreadyStarted` and `KeyConflict`, and `MaybeKeyedStarted` for a lost reply; `start_batch_keyed` gives `KeyedBatchStarted`). For a lost reply, `start_batch` gives `MaybeBatchStarted` and `start_batch_keyed` gives `MaybeKeyedBatchStarted`. The window of a key also counts after a failed run: see "Keyed send" in `tasks.md`.
  `deadline=` is a `timedelta`, here and in `ctx.run_child`, `ctx.start_child`, `ctx.start` and `g.child`. Leave it out for the deadline of the version. `None` is refused: only a definition can say `RunDeadline.NO_DEADLINE`.
  `retention=` must be one that a registered definition uses. Another one gives `NotStarted` with the deploy error `RETENTION_CLASS_NOT_REGISTERED`.
- `app.wait(run, max_wait=...)` gives `Completed`, a declared error, `NotCompleted(...)` or `StillOpen`. A graph adds `NotCompleted(EndJoinNotMet)`.
- Commands: `app.pause(run, reason=)`, `app.resume`, `app.cancel(run, running_steps=RunningSteps.STOP_RUNNING_STEPS, reason=)`,
  `app.fail(run, running_steps=, reason=)`, `app.request_end(run, window=, reason=)`, `app.unblock(run, quarantine=, reason=)`, `app.move_to_version`.
  `running_steps=RunningSteps.LET_RUNNING_STEPS_FINISH` lets the running steps end first.
  `request_end` gives `EndRequestRecorded` or `EarlierEndRequestKept`, and `move_to_version` gives `VersionMoveRecorded`, in place of `Applied` and `AlreadyInTargetState`.
  A pause lets running steps finish. Allowed commands depend on the state: match `await app.state(run)` with `Found(state)` and read `state.allowed_commands`. A run that is ending takes only a cancel.
- A run whose body raises an exception, or whose replay differs, is quarantined, not failed. Fix the cause and `unblock` it.

## Run it on the test runtime

<!-- check: run run_workflow_example -->
```python
from perennial import Definitions, Replied, Signaled, TestRuntime


async def run_workflow_example(url: str) -> None:
    definitions = Definitions(
        tasks=(check_stock, sum_sizes, double),
        workflows=(basket_totals, order_flow, wrapped_order, parallel_sizes, shared_totals),
    )
    created = await TestRuntime.create(definitions, url=url)
    match created:
        case Ok(runtime):
            pass
        case Err(error):
            raise SystemExit(f'test runtime refused: {error.code}')
    async with runtime:
        app = runtime.app
        graph_start = await app.start(basket_totals, Basket(('a', 'bbb', 'xx')))
        assert isinstance(graph_start, Started)
        perennial.ignore(await runtime.run_until_idle(max_items=500))
        totals = await app.wait(graph_start.run, max_wait=timedelta(0))
        assert isinstance(totals, Completed) and totals.value == 4  # 'xx' is out of stock and adds nothing

        flow_start = await app.start(order_flow, Basket(('aa', 'b')))
        assert isinstance(flow_start, Started)
        perennial.ignore(await runtime.run_until_idle(max_items=500))
        signaled = await app.signal(flow_start.run, Approval(by='ann'))
        assert isinstance(signaled, Signaled)
        perennial.ignore(await runtime.run_until_idle(max_items=500))
        reply = await app.wait_reply(signaled.sent, max_wait=timedelta(0))
        assert isinstance(reply, Replied) and reply.value == 'approved by ann'
        perennial.ignore(await runtime.clock.advance(timedelta(minutes=11)))  # the ten-minute sleep ends
        perennial.ignore(await runtime.run_until_idle(max_items=500))
        flow_done = await app.wait(flow_start.run, max_wait=timedelta(0))
        assert isinstance(flow_done, Completed) and flow_done.value == 3

        pair_start = await app.start(parallel_sizes, Basket(('aa', 'bbb')))
        assert isinstance(pair_start, Started)
        perennial.ignore(await runtime.run_until_idle(max_items=500))
        pair_done = await app.wait(pair_start.run, max_wait=timedelta(0))
        assert isinstance(pair_done, Completed) and pair_done.value == 10

        # two runs of `shared_totals` share one run of `basket_totals`
        shared = [await app.start(shared_totals, Basket(('a', 'bbb'))) for _ in range(2)]
        perennial.ignore(await runtime.run_until_idle(max_items=500))
        for start in shared:
            assert isinstance(start, Started)
            total = await app.wait(start.run, max_wait=timedelta(0))
            assert isinstance(total, Completed) and total.value == 4
```
