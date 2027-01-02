---
title: Durable Functions
section: python
summary: A workflow that you write as an async function. The body runs tasks, waits for signals and time, and branches with ordinary code. The run survives crashes and deployments because every call is recorded and replayed.
related: [signals, graphs, subworkflows, workflow-semantics, ../../quick-start/first-durable-function]
tags: [durable function, workflow, replay, steps, signals, versions]
---

# Durable Functions

A durable function is one of the two forms of a workflow. The other form is a [graph](/perennial/concepts/workflows/graphs/). Both forms run on the same engine: they have the same run states, the same deadlines and the same child runs. They take the same commands and signals, except that a graph takes no `request_end`, no `move_to_version`, and only signals with no reply.

A durable function is an `async def` or `def` function. The body runs steps (tasks), waits for signals and time, and decides with `if` and `match`. The run can wait for days. While it waits, after a short linger, it holds no worker seat and no process.

## An Example

The program has three files and a second producer step. `workflow.py` defines a checkout. The function prices an item and checks the stock at the same time, waits for an approval signal, sleeps, and returns a receipt.

`workflow.py`:

```python title="workflow.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AsyncAttempt,
    AsyncWorkflowContext,
    Completed,
    Definitions,
    Err,
    Execution,
    NotCompleted,
    Ok,
    PublishedValue,
    Signal,
    SignalReceived,
    TaskResult,
    TimeReached,
    WorkflowResult,
)


@dataclass(frozen=True)
class CheckoutInput:
    order_id: str
    sku: str


@dataclass(frozen=True)
class Receipt:
    receipt_id: str
    total_cents: int
    started_at: str
    approved_by: str


class OutOfStock(perennial.Error, code="OUT_OF_STOCK"):
    sku: str


class NotApproved(perennial.Error, code="NOT_APPROVED"):
    order_id: str


class PricingTimedOut(perennial.Error, code="PRICING_TIMED_OUT"):
    order_id: str


type CheckoutError = OutOfStock | NotApproved | PricingTimedOut

STAGE = PublishedValue("stage", str)


@perennial.signal("approved", buffer_limit=5, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Approved(Signal):
    by: str


@perennial.task("price_item", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def price_item(attempt: AsyncAttempt, input: str) -> TaskResult[int]:
    return Ok(len(input) * 100)


@perennial.task("check_stock", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def check_stock(attempt: AsyncAttempt, input: str) -> TaskResult[bool]:
    return Ok(not input.startswith("x"))


@perennial.durable_function(
    "checkout",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    signals=(Approved,),
    published=(STAGE,),
)
async def checkout(ctx: AsyncWorkflowContext, input: CheckoutInput) -> WorkflowResult[Receipt, CheckoutError]:
    started_at = await ctx.now()
    receipt_id = await ctx.new_id()
    await ctx.publish(STAGE, "pricing")

    price = await ctx.start_step(price_item, input.sku)
    stock = await ctx.start_step(check_stock, input.sku)
    match await ctx.wait_all(price, stock, until=timedelta(minutes=1)):
        case (Completed(total_cents), Completed(in_stock)):
            pass
        case (NotCompleted() as failure, _) | (_, NotCompleted() as failure):
            return failure
        case TimeReached():
            return Err(PricingTimedOut(order_id=input.order_id))
    if not in_stock:
        return Err(OutOfStock(sku=input.sku))

    await ctx.publish(STAGE, "waiting for approval")
    match await ctx.wait(Approved.arrival(match_key=input.order_id), until=timedelta(minutes=10)):
        case SignalReceived(payload=Approved(by=approver)):
            pass
        case TimeReached():
            return Err(NotApproved(order_id=input.order_id))

    await ctx.sleep(timedelta(seconds=1))
    await ctx.publish(STAGE, "done")
    return Ok(Receipt(str(receipt_id), total_cents, started_at.isoformat(), approver))


DEFINITIONS = Definitions(tasks=(price_item, check_stock), workflows=(checkout,))
```

`app.py` is the app of the worker, as in [First Durable Function](/perennial/quick-start/first-durable-function/):

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker, WorkflowPolicy

from workflow import DEFINITIONS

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

`producer.py` starts two runs. The first is approved. The second asks for an item that is out of stock.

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
    NoMoreValues,
    NoNewValueYet,
    NotCompleted,
    NotRead,
    NotSignaled,
    Ok,
    Seen,
    Signaled,
    Started,
)

from workflow import STAGE, Approved, CheckoutInput, OutOfStock, checkout, DEFINITIONS


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        match await app.start(checkout, CheckoutInput(order_id="o-1", sku="widget")):
            case Started(run):
                pass
            case other:
                raise SystemExit(f"start refused: {other}")

        # Wait until the run publishes that it waits for the approval.
        token: ChangeToken | None = None
        while True:
            match await app.wait_published(run, STAGE, after=token, max_wait=timedelta(seconds=10)):
                case Seen("waiting for approval"):
                    break
                case Seen(_, new_token):
                    token = new_token
                case NoMoreValues() | NoNewValueYet() | NotRead():
                    raise SystemExit("the run did not reach the approval")

        match await app.signal(run, Approved(by="ada"), match_key="o-1"):
            case Signaled():
                pass
            case NotSignaled(reason):
                raise SystemExit(f"signal refused ({reason.code}): {reason.detail}")
            case other:
                raise SystemExit(f"signal outcome unknown: {other}")

        match await app.wait(run, max_wait=timedelta(seconds=30)):
            case Completed(receipt):
                print("receipt total:", receipt.total_cents, "approved by:", receipt.approved_by)
            case other:
                raise SystemExit(f"checkout: {other}")

        match await app.start(checkout, CheckoutInput(order_id="o-2", sku="xylophone")):
            case Started(second):
                pass
            case other:
                raise SystemExit(f"start refused: {other}")
        match await app.wait(second, max_wait=timedelta(seconds=30)):
            case OutOfStock(sku=sku):
                print("declared error OUT_OF_STOCK for", sku)
            case NotCompleted(reason):
                raise SystemExit(f"failed: {reason.code}")
            case other:
                raise SystemExit(f"checkout: {other}")


asyncio.run(main())
```

```bash
perennial check app:app
perennial worker app:app
python producer.py
```

```text
check passed: 3 definitions, 0 builders
[DEFAULT] queue (task price_item): default (priority 50)
[DEFAULT] retry (task price_item): none (at most one attempt)
[DEFAULT] retention (task price_item): 7 days
[DEFAULT] cancel_grace (task price_item): 5 s
[DEFAULT] output_limit (task price_item): 1 GiB
[DEFAULT] queue (task check_stock): default (priority 50)
[DEFAULT] retry (task check_stock): none (at most one attempt)
[DEFAULT] retention (task check_stock): 7 days
[DEFAULT] cancel_grace (task check_stock): 5 s
[DEFAULT] output_limit (task check_stock): 1 GiB
[DEFAULT] queue (workflow checkout version 1): default (priority 50)
[DEFAULT] retention (workflow checkout version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
receipt total: 600 approved by: ada
declared error OUT_OF_STOCK for xylophone
```

## How a Run Executes

A run of a durable function is a record of calls. The worker runs the body in a **wake-up**:

1. The wake-up starts the body from its first line, with the recorded input.
2. A call on the context that the record already holds is not run again. It returns the recorded answer. This is the **replay**.
3. The first call that the record does not hold runs for real, and its answer is recorded.
4. A call that has to wait (a step that has not ended, a signal that has not come, a sleep) suspends the body. For a queued step, a child run or a signal, the wake-up first keeps its seat for a short time (`WorkflowPolicy(linger=)`, default 2 s), because the answer can come soon. Due work that finds no free seat takes the seat at once. Then the wake-up ends, and the run holds no seat.
5. When the wait is over (a step ended, a signal arrived, the time passed), a new wake-up replays the record up to the wait and goes on.

A wake-up holds its seat until its body has ended, and the work that the body started: its asyncio tasks, and its calls in the default executor of the loop (`asyncio.to_thread`). So the next wake-up of the run never starts beside them.

- When the body suspends, its asyncio tasks are cancelled at once. When it returns or raises, they have 5 s to end, and are cancelled then.
- When the body returns and no step of the run is open, the end of the run is recorded at once. The result does not wait for work that the body left.
- When the body returns with open steps, the run stops them and ends in a later wake-up. The worker that still holds the seat starts that wake-up when the seat is free.
- Three things can hold the seat after that: a body that cleans up for a long time after the suspend, an asyncio task that goes on after its cancel, and a call in a thread.
- They hold it up to the time limit of the wake-up (`WorkflowPolicy(wake_up_time_limit=)`, default 60 s) and 5 s more. Then the worker replaces the child process, also a shared one. It kills a shared child when the other runs in it have ended, and after `max_drain_time` at the latest.

A stop or a crash of a worker ends its wake-up. The next wake-up replays the record, so a run goes on from where it was. The run holds no state in the process: a run that waits for a signal goes on after every worker stopped, and a signal that is sent while no worker runs is stored until a worker starts. After a crash of a shared child process, the next wake-up of the run runs in an isolated child. A worker with shared groups only starts one for it, in the place of one shared seat (see [Where the Next Attempt Runs](/perennial/workers/execution-modes/#where-the-next-attempt-runs)). A run is quarantined when its count of failed wake-ups reaches `wake_up_crash_limit` (`WorkflowPolicy`), so that a bug does not loop for ever. These count: a crash of the child process alone, a blocked event loop, the wake-up time limit in the code of the run and a body that does not stop (reason `WAKE_UP_CRASH_LIMIT_REACHED`), a statement that the database refuses for a cause that stays (`DATABASE_STATEMENT_REFUSED`), a stored row or an answer of the database that breaks its contract (`RECORD_UNREADABLE`), and a value codec that fails on the value that ends the run (`RESULT_REFUSED_BY_VALUE_CODEC`). A stored value that does not decode into its declared type gives `RECORD_UNREADABLE` at once, at every limit. A stop, a lost worker and a database failure that can clear (such as 40P01 or 40001) do not count. A wake-up that ran well sets the count to 0. See [What Counts Toward the Crash Limit](/perennial/workers/worker-architecture/#what-counts-toward-the-crash-limit).

A step that the record holds is not run again. A step that was started before a crash, and has not ended, is claimed by a worker as any task run: the retry policy of the task applies.

## The Rules of the Body

Replay needs a body that makes the same calls in the same order, given the same recorded answers. The body therefore:

- reads no clock, no randomness, no file, no network and no database directly. It reads time with `await ctx.now()`, makes an id with `await ctx.new_id()`, and puts every other effect in a task. `await ctx.record(compute)` runs a pure function once and records its value. The first run and each replay give `Ok(value)`, with the value as the record holds it, read back as the return type of `compute`. A value above 1 MiB, or above the stored value limit of the cluster when that is lower, gives `Err(InvalidCall)` with `VALUE_TOO_LARGE`. A function that names no return type (a `lambda`) gives plain JSON: a dataclass comes back as a `dict`.
- does not catch the suspend. A body that catches the exception of a suspend and goes on is quarantined with `DURABLE_SUSPEND_SWALLOWED`.
- does not catch the `PerennialDefect` of a `ctx` call that quarantined the run, and go on. A recorded value that does not fit its declared type quarantines the run with `RECORD_UNREADABLE`. When the value codec raises on a value of a `ctx` call or on a stored value, the wake-up ends, and the run is due again after 5 seconds. When it raises on the returned value, the wake-up ends with `RESULT_REFUSED_BY_VALUE_CODEC`: the run is due again after 30 seconds, and the end counts toward `wake_up_crash_limit`. A call that has no `InvalidCall` outcome quarantines the run with `WORKFLOW_CODE_RAISED` when Perennial refuses it: a step input, a published value or a reply that does not fit its declared type, an `until` with no time zone, an argument of another type, a step deadline of zero length, a sleep of zero, a second reply to one signal. The detail of the quarantine names the call and the code of the refusal. An `except` around the `ctx` call does not change that, and each later `ctx` call raises the same error. A call that has an `InvalidCall` outcome, for example `ctx.signal`, gives the refusal to the body, and the body goes on. A step or a child whose input is above the stored value limit does not quarantine the run: it ends at its start with `NotCompleted` and the code `STEP_INPUT_REFUSED`, and the body gets that outcome. This end is recorded, so a replay gives the same end, also after you raise the limit.
- makes the calls of a replay in the same order. A replay that meets another kind of call, another name or another order quarantines the run with `JOURNAL_MISMATCH`, and so does a body that returns before it made every recorded call. A replay that meets another input for a recorded step quarantines it with `STEP_INPUT_CHANGED`.
- makes one `ctx` call at a time. A call that comes while another one runs is refused, and the run is quarantined with `WORKFLOW_CODE_RAISED`, also when the body catches the refusal. To run steps beside each other, start each one with `await ctx.start_step(...)` and wait with `ctx.wait_all`.

`perennial check` scans the body for direct reads of a clock, randomness, the environment and files, for network and database calls, for iteration over a set, for threads, asyncio tasks and the asyncio forms that cancel or shield the body (`asyncio.timeout`, `asyncio.wait_for`, `asyncio.shield`, `asyncio.to_thread`), and for a handler that catches `BaseException` (the `DURABLE_BODY_*` codes). See [Versions and Patches](#versions-and-patches) for a code change that keeps open runs valid.

The body scan reads the source of the body, and of each plain function that the body gives its context. It finds a call by the function that the name means, so renamed imports of the module do not hide it. It cannot see a call through other helpers, through type aliases or through a name that the body binds itself (an import inside the body too), and it cannot see a body whose source it cannot read. The scan runs no code of the app, so it does not see an object that a property or the `__getattr__` of a module gives. A side effect in a helper that reaches no recorded context call can repeat on every replay.

### The Rules Hold for Every Helper

The rules hold for the body **and for every function that the body calls**, at every depth. A helper gets the time, an id or a random value as an argument, from `await ctx.now()`, `await ctx.new_id()` or `await ctx.record(compute)`. A helper does no I/O: a task does it.

<!-- check: skip partial -- shows one helper in the wrong and in the right form -->
```python
# Wrong: the helper reads the clock. Each replay makes another invoice.
def make_invoice(order: Order) -> Invoice:
    return Invoice(order_id=order.order_id, issued_at=datetime.now(UTC))

# Right: the helper gets the time, and the record of the run holds it.
def make_invoice(order: Order, issued_at: datetime) -> Invoice:
    return Invoice(order_id=order.order_id, issued_at=issued_at)

# In the body:
invoice = make_invoice(order, await ctx.now())
sent = await ctx.run_step(send_invoice, invoice)
```

**What the check reads.** `perennial check` reads the body, and each plain function that the body gives its `ctx`. It reads a body under a decorator with `functools.wraps` like a plain one. It reads no other helper: `make_invoice` with the clock read passes the check. So this rule is yours to keep.

**What happens when a helper breaks the rule:**

- The value goes into the input of a step: the next replay finds another input, and the run is quarantined with `STEP_INPUT_CHANGED`.
- The value decides which `ctx` call comes next: the run is quarantined with `JOURNAL_MISMATCH` at the first call that differs.
- In both cases the run does not fail, and a step that the record holds does not run again. The run waits until you repair the code and unblock it.
- A request, a file or a row that the helper itself writes is in no record. It happens again on each replay, and nothing reports it.
- A value that reaches no `ctx` call is not compared either.

**How to find it before a deploy.** `app.ops.replay_test(max_runs=1_000)` replays the open runs on this build and gives `ReplayFoundProblems` with the runs that would be quarantined. It needs open runs with a recorded call after the helper. A repair that adds a `ctx` call changes the order of the calls of open runs: put it behind a patch, see [Versions and Patches](#versions-and-patches).

## Declare Wait Targets

A version of a durable function lists the tasks and child workflows that its runs can start. These are its wait edges. The list holds:

- the target that each step and child call of the body names;
- the definitions in `among=` of each call;
- the definitions in `other_targets=` of `@perennial.durable_function`.

`perennial check` and `AsyncPerennial.create` read the source of the body for this list.

**A call that picks its target at run time lists its candidates in `among=`.** Each step and child call takes it: `ctx.run_step(picked, order, among=(charge_card, refund_card))`. Write the list at the call, by name. The check cannot read a list that a variable holds.

- With no `among`, the call is refused with `WAIT_TARGETS_NOT_DECLARED`. An `other_targets` does not replace the list of the call.
- When the code picks a definition outside the list, the run is quarantined with `STEP_NOT_IN_DEFINITIONS`, before the step is written. A step that is already recorded is not checked again, so a deploy can change the list.

**`other_targets=(task_or_workflow, ...)` is for calls that the check cannot see:** a body whose source it cannot read, or a context that goes to code that it does not follow. The check follows a plain function that the body gives its context, so the calls in it need no `other_targets`. A body with calls that the check cannot see, and with no `other_targets`, is refused with `WAIT_TARGETS_NOT_DECLARED`. With an `other_targets`, `perennial check` lists each place where the context goes to other code as the finding `WAIT_TARGET_NOT_NAMED`: make sure that the list holds every target of that code. A finding does not refuse the app, and `perennial check` ends with the exit code 7.

The wait edges stay the same when the build adds an unrelated task or workflow, so the next deploy does not refuse the version with `VERSION_DEFINITION_CONFLICT`.

A body that reads another run (`ctx.state`, `ctx.published`) or waits on it (`ChangeOf.end`, `ChangeOf.state`, `ChangeOf.published`, `ChangeOf.reply`) lists the definition of that run in `other_targets`. A child of the run is another run too. `perennial check` refuses such a body with `WAIT_TARGETS_NOT_DECLARED` when `other_targets` is empty, and when the call writes a definition that `other_targets` does not list (`ChangeOf.end(charge_card.ref(run_id))`). A ref whose definition the call does not write is checked at run time: a read or a wait of a run whose definition is not listed quarantines the run with `OBSERVED_RUN_NOT_IN_DEFINITIONS`. A read of a published value, or a wait on one, whose name the definition of the run does not register answers `NotRead(InvalidCall)` with the code `PUBLISHED_VALUE_NOT_DECLARED`, and the run goes on. The record keeps that answer, also after a deploy that registers the name. A token of another run, of another value or of the other kind of wait answers `TokenOfAnotherRun` at once.

<!-- check: skip partial -- shows a step chosen by a helper and its candidates -->
```python
@perennial.durable_function(
    "settle_order",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
)
async def settle_order(ctx: AsyncWorkflowContext, order: Order) -> WorkflowResult[Receipt, OrderError]:
    picked = pick_card_task(order)
    match await ctx.run_step(picked, order, among=(charge_card, refund_card)):
        case Completed():
            return Ok(Receipt(order.order_id))
        case failed:
            ignore(failed)  # every failure of the step gives the one error of this function
            return Err(OrderRefused(order_id=order.order_id))
```

## The Calls of the Context

| Call | What it does |
|------|--------------|
| `run_step(task, input)` | Sends a task run as a step and waits for its end. The answer is `Completed(value)`, a declared error of the task as itself, or a `NotCompleted`. A step whose `start_by` names a time that passed before the start of the step sends no task run: it ends `NotCompleted` with `DEADLINE_PASSED_BEFORE_ATTEMPT`. |
| `start_step(task, input)` | Sends a step with no wait. It gives a `Pending`. Pass it to `wait`, `wait_first`, `wait_all` or `stop_steps`. |
| `start_steps(task, items)` | Sends one step of `task` for each `StepItem(input, start_by=, priority=, end_hooks=)`, 1 to 10,000, and gives their `Pending` in item order for `wait_all_list`. An item that a full run limit or a passed start bound refuses is a step that failed; the other items start. A list that does not fit into the segment starts nothing: raise `max_steps_per_segment` (default 1,000). A wait takes one place of the segment too, so with a wait the largest list is 9,999. |
| `run_inline_step(task, input)` | Runs a short task in the seat of the wake-up, with no queue. It takes no deadline and no priority. The retry policy of the task applies. A step that passes its timeout gets a stop request, and is cancelled when the `cancel_grace` of its task passed, or just before the time limit of its wake-up when that comes first. The step ends when its code has stopped, so a retry never starts beside it. It also gets a stop request when the run is cancelled or failed with its running steps, and when the deadline of the run or the window of an end request passes (`WORKFLOW_RUN_ENDING`): it has the same grace, its result is dropped, it ends cancelled, and then the run ends. When its worker stops (`WORKER_DRAINING`), it gets a stop request and can run on up to the drain deadline of the worker. `check` refuses `INLINE_STEP_OF_LIMITED_TASK`, `INLINE_STEP_TASK_PUBLISHES_VALUE` and `INLINE_STEP_ISOLATION_REFUSED`, and, for an app with a `Worker`, `INLINE_STEP_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`. |
| `run_database_step(task, input)` | Runs a `@perennial.database_step_task`. Its body writes your tables in the transaction that records the step. A body that returns after a refused call or a failed statement of its transaction stores nothing: the attempt ends with `STEP_TRANSACTION_ABORTED`, and a retry policy can name this code. A deadlock or a serialization failure (SQLSTATE class 40) uses no attempt: the next wake-up runs the step again. The body holds no lock of the run: a signal, a cancel and a pause of the run do not wait for it. When another worker took the run during the body, nothing of the step is written. See [Database Steps](#database-steps). |
| `run_child(workflow, input)` / `start_child(...)` | Starts a durable function or a graph as a child run. See [Child Workflows](/perennial/concepts/workflows/subworkflows/). |
| `send`, `send_keyed`, `start`, `start_keyed`, `signal`, `signal_or_start` | The writes of an app, recorded. The body does not wait for the run that it made. A target that is not registered quarantines the run with `SENT_RUN_NOT_IN_DEFINITIONS`. An argument that Perennial refuses is recorded too: `send`, `start` and `signal_or_start` give `InvalidCall` with the code and the `field` of the refusal, for example `DEADLINE_NOT_AFTER_DUE_TIME` at `start_by`, and the replay gives the same refusal. When the worker cannot make the id of the new run (its clock is outside the time range of an id), nothing is recorded: the wake-up ends, and the run is due again after 5 seconds. |
| `state(run)`, `published(run, value)` | Reads, recorded. List the definition of the other run in `other_targets`. |
| `publish(value, v)` | Writes a published value of this run. It gives no outcome. When the database fails during the write, the wake-up ends, and the next wake-up makes the call again. A value over the registered limit, or a name that `published=` does not list, quarantines the run. No step records such a call: after a deploy that corrects the cause, an unblock publishes the value. |
| `reply(received, value)` | Answers a received signal that has a reply type. A second reply to one signal is a defect: it writes nothing and quarantines the run. |
| `wait(member, until=, unfinished=)` | Waits for one member (a signal, the end request, a `Pending`, a `ChangeOf` member), or for `until`. The answer is the answer of the member itself, or `TimeReached`. List the definition of the run of a `ChangeOf` member in `other_targets`. |
| `wait_first(Named("a", m1), Named("b", m2), ..., until=, unfinished=)` | Waits for the first of 2 to 8 members, or for `until`. The answer is `First(member, answer)` with the name of the member, or `TimeReached`: see [Wait for the First of Several Members](#wait-for-the-first-of-several-members). |
| `wait_first_list(members, until=, unfinished=)` | The same for a list of 1 to 10,000 members of one answer type that the run makes. The answer is `FirstOfList(index, answer)` with the index in the list, or `TimeReached`. |
| `wait_all(m1, ..., until=, on_signal=)` | Waits for 1 to 8 members. `wait_all_list(list)` takes 1 to 10,000. A signal in `on_signal` ends the wait early. `until` is needed with `on_signal` and with a `ChangeOf` member. Without `until` every member is a `Pending`, and the answer is the tuple of their ends: no `TimeReached` can come. |
| `stop_steps(*pending)` | Stops 1 to 1,000 open steps or children, and waits until each one has ended. A running step has its cancel grace. A step that ended keeps its outcome. |
| `sleep(until)` | Suspends for a `timedelta` or until a `datetime`. The length has no maximum. A sleep that ends after the deadline of the run is not refused: the run ends at its deadline. |
| `now()`, `new_id()` | A recorded time and a recorded id. |
| `record(f)` | Runs `f` once and records its value. It gives `Ok(value)`, or `Err(InvalidCall)`. |
| `patch_applies(patch)` | Recorded: true in a run that first asks for the patch on a build that has it. False in a run whose record already goes past that first call. Each later call gives the same answer, until a new segment. |
| `new_segment(workflow, input)` | Goes on in a fresh record with the same run id. See below. |
| `cancel`, `pause`, `resume`, `unblock`, `fail`, `request_end`, `move_to_version` | The commands of an app, recorded. A body cannot command its own run (`CommandOnOwnRun`). |
| `segment_steps_left()` | The calls left in the segment. |
| `origin()`, `root_origin()` | What made this run, and the origin of the root run of its tree. A rerun starts a new tree, so its `root_origin()` is `RerunOf` with its direct source. |

## The Kinds of a Step

| Call | Where the body runs | Use it for |
|------|---------------------|------------|
| `run_step`, `start_step` | In a task run of its own. It waits in the queue of the task, and each worker that serves the queue can run it. | Most work. |
| `run_inline_step` | In the seat of the wake-up, with no queue. | Short work. The `timeout` of the task is below `WorkflowPolicy(wake_up_time_limit=)`, 60 s by default. |
| `run_database_step` | In the seat of the wake-up, in the transaction that records the step. | Writes to your own tables in the Perennial database. See [Database Steps](#database-steps). |

- Each kind keeps its result in the record of the run. A replay does not run the body again.
- A worker that dies during a `run_step` or a `run_inline_step` ends the attempt with a code of `PROCESS_LOSS_CODES`. The step is tried again only when the `retry=` policy of the task lists the code (see [When a Worker Is Lost](/perennial/tasks/retry-policy/#when-a-worker-is-lost)). A database step runs again without a policy: nothing of it was recorded. After a failover that lost the commit of an end, an attempt can end with `ATTEMPT_LOST_NOT_HELD_BY_WORKER`, because its worker lives and does not hold it. `PROCESS_LOSS_CODES` does not hold this code: add it to the policy to retry such an attempt.
- An inline step has no live output. Perennial records a call of `attempt.output.write` as a failure, and the body goes on.

## Steps and Their Failure

A step that ends with a declared error of its task comes back as that error: `case OutOfStock(sku=sku)`. The author decides what the error means for the run: return an error of the function, compensate, or go on.

A step that fails, is cancelled or misses its deadline comes back as `NotCompleted(...)`. A body that returns that `NotCompleted` ends the run as failed, with the step as the cause (`FAILED_OUTCOME_RETURNED`). A body that never looks at a failed step ends the run with `UNHANDLED_FAILED_OUTCOME`. `ignore(outcome)` is the written discard.

### Pass a Failure Up

When a failure of a step or a child is also the failure of the run, return `passed_up()` of the outcome:

<!-- check: skip partial -- the end of a durable body; the page shows no body around it -->
```python
match (await ctx.run_step(reserve_stock, order)).passed_up():
    case Completed(receipt):
        return Ok(receipt)
    case failure:
        return failure
```

- `Completed(value)` and `NotCompleted(...)` stay as they are. The run then ends as in the paragraph above.
- A declared error becomes `Err(error)`: the run ends with that error.
- The type checker refuses `return failure` when the errors of the function do not include a declared error of the step. Add the error to the function, or say with a `case` what it means for the run.
- Handle a failure on the outcome itself, and use `passed_up()` only to return it. A `case Err(...)` on the result is not a look at the outcome: a body that handles the error there and returns something else ends the run with `UNHANDLED_FAILED_OUTCOME`.

Each outcome of `run_step`, `run_inline_step`, `run_database_step` and `run_child` has the method, and so has each outcome that `wait_all` gives for a `Pending`.

## Database Steps

A database step writes your own tables and the record of the step in one transaction. Both commit, or neither does. Declare the task with `@perennial.database_step_task`, list it in `Definitions(tasks=(...))`, and call it with `ctx.run_database_step(task, input)`:

<!-- check: alone -->
```python
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import (
    AsyncAttempt,
    AsyncCallerTransaction,
    AsyncWorkflowContext,
    Completed,
    DatabaseStepResult,
    Execution,
    NotCompleted,
    NotSent,
    Ok,
    SentOnCommit,
    TaskResult,
    WorkflowResult,
)


@dataclass(frozen=True)
class Payment:
    order_id: str
    cents: int


@perennial.task("send_receipt", execution=Execution.SHARED, timeout=timedelta(seconds=30))
async def send_receipt(attempt: AsyncAttempt, input: Payment) -> TaskResult[str]:
    return Ok(f"receipt for {input.order_id}")


@perennial.database_step_task("record_payment", timeout=timedelta(seconds=10))
async def record_payment(tx: AsyncCallerTransaction, input: Payment) -> DatabaseStepResult[str]:
    await tx.connection.execute(
        "UPDATE orders SET paid_cents = paid_cents + $1 WHERE order_id = $2",
        (input.cents, input.order_id),
    )
    match await tx.now.send(send_receipt, input):
        case SentOnCommit() as sent:
            return Ok(sent.run.id.to_text())
        case NotSent() as refused:
            return refused


@perennial.durable_function(
    "take_payment",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
)
async def take_payment(ctx: AsyncWorkflowContext, input: Payment) -> WorkflowResult[str]:
    match await ctx.run_database_step(record_payment, input):
        case Completed(receipt_run):
            return Ok(receipt_run)
        case NotCompleted() as failure:
            return failure
```

The tables of a database step are in the Perennial database, and the database role of the worker has the rights to write them. For another database, use a task whose write is safe to repeat.

`tx` is a [caller transaction](/perennial/operations/send-in-your-transaction/). A call of `tx.now` makes a new run with no key (a send, a start, a batch of each, a rerun), and it is written with the step: the run exists if and only if the step commits. Every other call is in `tx.after_commit` (a keyed call, a signal), and it is held: Perennial applies it after the commit.

### How a Database Step Ends

| The body | Your writes | The step |
|----------|-------------|----------|
| Returns `Ok(value)` | Commit | Ends `Completed(value)`. |
| Returns a declared error, raises, or runs past its `timeout` | Roll back | Ends with that error. When the `retry=` policy of the task lists the code, the body runs again in a new transaction. |
| Returns after a refused call or a failed statement of its transaction | Roll back | Ends with `STEP_TRANSACTION_ABORTED`. A `retry` policy can list the code. |
| Loses its connection, meets a deadlock or a serialization failure, or meets the time limit of the wake-up | Roll back | Is not recorded. The next wake-up runs the body again. This uses no attempt of the policy. |
| Runs when its run is told to stop: a cancel or a fail that includes the running steps, the deadline of the run, or the end of the window of an end request | Roll back | Perennial cancels the statement that runs. This attempt is not recorded, and the run ends. An end hook of the step runs only when an earlier attempt of the step is recorded. |

So the body can run more than one time, and its writes commit one time. Do nothing else in the body: a call to another system belongs in a task.

A deadlock and a serialization failure (SQLSTATE class 40) raise in the body as each failed statement does. The step uses no attempt for them, whatever the body does next: the next wake-up runs the body again. You need no retry policy for them.

The step runs in the seat of the wake-up and holds one database connection until it ends. Keep it short. At its `timeout` (1 second or more) Perennial cancels the statement that runs. It does not interrupt other code: the step ends when the body returns. When another body holds the event loop of the child, the step waits with its transaction open. If the `idle_in_transaction_session_timeout` of the server is shorter than that wait, the server ends the transaction, and the step runs again. Set the `timeout` below `WorkflowPolicy(wake_up_time_limit=)`, 60 s by default: `perennial check` does not compare the two for a database step.

### The SQL of a Database Step

`tx.connection` is a connection of Perennial, not of your driver. It has one method, `execute(sql, params)`, with the placeholders `$1`, `$2` and so on. It gives a `StatementAnswer`: `rows` is a tuple with one tuple for each row, and `row_count` is the number of rows that the command read or wrote. `row_count` is `None` for a command that has no count, such as `SET`. A `def` body takes a `CallerTransaction` and calls the method with no `await`.

This is not the connection of your own transaction. In [Send in Your Transaction](/perennial/operations/send-in-your-transaction/) you write SQL on your driver: psycopg takes `%s` and gives a cursor. Here the placeholders are `$1` and `$2`, `%s` is a syntax error, and there is no cursor. The columns have no static types: check or convert a value before you use it.

| Subject | Rule |
|---------|------|
| Parameters | `None`, `bool`, `int`, `float`, `str`, `bytes`, `uuid.UUID`, a `datetime` with a time zone, and a `dict` or a `list` (as `jsonb`). Pass a value of another type as text and cast it: `$1::numeric`. `None` goes as `text`: cast it for a column of another type (`$1::integer`). |
| Columns of an answer | `boolean`, the integer types, `real`, `double precision`, the text types, `bytea`, `uuid`, `timestamptz`, `json` and `jsonb`. Cast a column of another type: `amount::text`. A function that returns nothing (the type `void`, as `pg_notify`) answers `None`. |
| Rows of an answer | At most 10,000 for each statement. |
| Transaction control | A statement that starts with `BEGIN`, `COMMIT`, `ROLLBACK`, `SAVEPOINT` or a similar word is refused. |
| Isolation level | The transaction of the step runs at READ COMMITTED, also when the server has another default. The body cannot change the level: Perennial has run statements before it, so PostgreSQL refuses `SET TRANSACTION ISOLATION LEVEL SERIALIZABLE` (SQLSTATE `25001`), and nothing of the transaction can commit. Two steps at once can each read rows that the other one changes. When a write depends on rows that the body read, lock them with `SELECT ... FOR UPDATE`. When it depends on rows that do not exist yet, use a unique or exclusion constraint, or `pg_advisory_xact_lock` with one key for the rule. |
| Settings | `statement_timeout` and `lock_timeout` are the time that the step has left. `search_path` and the planner settings (`jit`, `plan_cache_mode`, `enable_seqscan`, `enable_bitmapscan`) are those of your server, your database and your role, so a table name without a schema is your table. A `SET LOCAL` of the body holds for the body only. So does a `SET`, a `RESET ALL` or a `set_config`: the session gets the settings of Perennial back with the end of the step. Behind a transaction pooler use `SET LOCAL` only, because the server session is shared and keeps a `SET`. There the step resets only the settings that a later statement of Perennial relies on: the user and the role, `synchronous_commit`, `client_min_messages`, `default_transaction_isolation`, `default_transaction_read_only`, `statement_timeout`, `lock_timeout` and `session_replication_role`. |
| Advisory locks | An advisory lock of the session (`pg_advisory_lock`) ends with the body, before the commit. Use `pg_advisory_xact_lock`, which holds up to the commit. Behind a transaction pooler `pg_advisory_lock` stays on the shared session. |
| A failed statement | `execute` raises `DatabaseStatementFailed`. After a refusal of the database, nothing of the transaction can commit. Let the exception leave the body, or return an error. **Do not catch it and return a value.** |

The `cause` of `DatabaseStatementFailed` is one of three:

| `cause` | Meaning |
|---------|---------|
| `StatementRefusedByDatabase(sqlstate)` | PostgreSQL refused the statement. `sqlstate` is its SQLSTATE, for example `23505`. |
| `StatementConnectionLost()` | The connection was lost. Nothing of the step commits, whatever the body does next. The next wake-up runs the body again, and this uses no attempt of the policy. |
| `StatementRefusedByEngine(code)` | Perennial refused the statement or its answer: `TRANSACTION_CONTROL`, `TRANSACTION_ABORTED` (an earlier statement or call failed), `STEP_TIMEOUT_PASSED` (the `timeout` of the step passed before the statement; the attempt ends with `TASK_TIMEOUT`), `WAKE_UP_STOPPED` (the next wake-up runs the body again), `WORKFLOW_RUN_ENDING`, `ANSWER_TOO_LARGE`, `COLUMN_TYPE_NOT_SUPPORTED`, `PARAMETER_REFUSED`, `TIME_ZONE_MISSING` or `NO_OPEN_STEP` (the body has ended). |

## Wait for the First of Several Members

Give each member of `ctx.wait_first` a name with `Named`. The answer carries the name of the member that came first.

<!-- check: skip partial -- one wait of a durable body; the page shows no body around it -->
```python
primary = await ctx.start_step(charge_primary, order)
backup = await ctx.start_step(charge_backup, order)
match await ctx.wait_first(
    Named("primary", primary),
    Named("backup", backup),
    Named("override", ManualOverride.arrival()),
    until=timedelta(minutes=10),
):
    case First("primary" | "backup", outcome):
        match outcome:
            case Completed(receipt):
                return Ok(receipt)
            case NotCompleted() as failure:
                return failure
    case First("override", received):
        return Ok(received.payload.receipt)
    case TimeReached():
        return Err(NoAnswer(order_id=order.order_id))
```

- Match the name first, and then the answer in a second `match`. A type checker does not see `First("primary", Completed(receipt))` beside `First("primary", NotCompleted())` as complete.
- A name is a text that is written in the call, and it is an identifier: an ASCII letter or `_` first, then ASCII letters, digits or `_`, and not `_` alone. `perennial check` refuses a computed name (`WAIT_MEMBER_NAME_NOT_LITERAL`), an empty name (`WAIT_MEMBER_NAME_EMPTY`), another text (`WAIT_MEMBER_NAME_NOT_IDENTIFIER`) and a name that two members have (`WAIT_MEMBER_NAME_REPEATED`).
- The check reads each member that the body writes, in the call or in a variable. A member that a helper function builds is not read: the call itself refuses its bad name when the body runs, and the run is quarantined.
- A call with more than 8 members is refused (`WAIT_MEMBER_COUNT_ABOVE_MAXIMUM`), and so is a call that takes its members from a list (`WAIT_MEMBER_LIST_NOT_LITERAL`). For one member, use `ctx.wait`. For members that the run makes in a loop, use `ctx.wait_first_list`.
- The record of the run holds the position of the member, not its name. A deploy that changes the order of the members of an open wait is a change of the body: use a new version or a patch.

## Members That Have Not Finished

`unfinished` of `ctx.wait`, `ctx.wait_first` and `ctx.wait_first_list` says what happens to the members that have not finished when the answer comes. When `until` passed, that is each member.

| `unfinished` | Meaning |
|--------------|---------|
| `Unfinished.LET_RUN` (the default) | A step or a child goes on while the body runs. Wait for it later, or stop it with `ctx.stop_steps(pending)`. |
| `Unfinished.STOP` | The open steps and children among them are stopped, as `ctx.stop_steps` does. |

<!-- check: skip partial -- one wait of a durable body; the page shows no body around it -->
```python
charge = await ctx.start_step(charge_card, order)
match await ctx.wait(charge, until=timedelta(minutes=2), unfinished=perennial.Unfinished.STOP):
    case perennial.TimeReached():
        ...  # `charge_card` does not run any more
    case outcome:
        ...
```

With `STOP`, the answer comes when the stopped steps have ended. A step that waits is cancelled at once. An attempt that runs gets a stop request (`STOPPED_BY_WORKFLOW_CODE`) and ends inside its cancel grace, so a wait whose `until` passed can answer that much later. The effect of an attempt before its stop is not undone. A signal and a `ChangeOf` member have nothing to stop.

The history of the run shows the stop as a step of its own after the wait. The option is a part of the call: a body that changes it for an open run differs from the record of the run.

## Open Steps When the Body Returns

When the body returns, Perennial stops every step that is still open. A waiting step is cancelled, and a running step gets a stop request (`WORKFLOW_RUN_ENDING`). The request comes in the next wake-up after the run is `ENDING`. A body that returns before that keeps its value, and its step ends `COMPLETED`. A child of `start_child` follows its `when_parent_ends`. The run ends with the result of the body after the last open step ended.

For work that must go on after the run, use `ctx.send` or `ctx.start`. The run that they make is not a part of this run, and its end does not stop it.

## Segments

A run record holds up to `max_steps_per_segment` calls (1 to 10,000, default 1,000). A body that loops without end, such as a polling loop or a subscription, must end its segment before the record is full. `ctx.new_segment(workflow, input)` is not awaited. It returns `Ok(NewSegment)`, `Err(NewSegmentWithOpenSteps)` or `Err(InvalidCall)`. Return the `NewSegment` value from the body: the run goes on from line 1 of the function with the new input, a fresh record and the same run id. It needs every step of the old segment to be ended (`NEW_SEGMENT_WITH_OPEN_STEPS`). An input over the size limit of a stored value gives `VALUE_TOO_LARGE`: the size is known when the body has returned, so Perennial records the refusal and runs the body again at once. Return the segment right after the call: a body that makes another `ctx` call between the two is held (`WORKFLOW_CODE_RAISED`) when the input is over the limit. A full record quarantines the run with `SEGMENT_FULL`. A deploy with a lower limit holds from the next segment: an open segment keeps the limit that your code declared when it began. A deploy with a higher limit holds at once. After it, you can unblock a run that was quarantined with `SEGMENT_FULL`. A new segment can name another version of the workflow. That version must be registered, must have the same run limit and must accept each signal that waits in the buffer of the run. Otherwise the run is quarantined with `NEW_SEGMENT_VERSION_NOT_REGISTERED`, `NEW_SEGMENT_CHANGES_RUN_LIMIT` or `NEW_SEGMENT_DROPS_BUFFERED_SIGNAL`.

## Versions and Patches

A durable function has a `version` from 1 to 32,767. Several versions of one name can be registered in one `Definitions`. `app.start(definition, input)` starts the version of the definition object that the call names. A rerun runs the version of its source. A run that is open stays on its version, so the `Definitions` of a worker must hold every version that has open runs.

A wake-up decodes the input of the run and each recorded value (a step outcome, a child outcome, a signal payload, a reply) with the type that the build declares. A value that does not decode quarantines the run with `RECORD_UNREADABLE` at its first wake-up on that build. Deploy a build that reads the value, then unblock the run. `perennial check --live` reads the newest stored outcomes of each step before the deploy and reports `STORED_OUTCOME_TYPE_CHANGED`. The subject names the function, the version and the step.

A **patch** is a named change inside a version. `await ctx.patch_applies(PATCH)` is true in a run that first asks for the patch on a build that has it, and false in a run whose record already goes past that first call. So one body serves both. An open run that has not reached the call takes the new branch. The first call decides the answer for the run, until a new segment: each later call gives the same answer and records nothing. For a second change, declare a second patch. `app.move_to_version(run, version=2, reason=...)` makes the next wake-up of an open run replay on another version.

`workflow_v2.py` declares a second version with a patch. It is checked with the type checker:

```python title="workflow_v2.py"
from datetime import timedelta

import perennial
from perennial import AsyncWorkflowContext, Err, Execution, Patch, WorkflowResult

from workflow import STAGE, Approved, CheckoutError, CheckoutInput, NotApproved, Receipt

FASTER_PRICING = Patch("faster-pricing")


@perennial.durable_function(
    "checkout",
    version=2,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    signals=(Approved,),
    published=(STAGE,),
    patches=(FASTER_PRICING,),
)
async def checkout_v2(ctx: AsyncWorkflowContext, input: CheckoutInput) -> WorkflowResult[Receipt, CheckoutError]:
    if await ctx.patch_applies(FASTER_PRICING):
        await ctx.publish(STAGE, "priced with the new rule")
    return Err(NotApproved(order_id=input.order_id))
```

## Limits

| Limit | Value |
|-------|-------|
| Nesting depth of child runs | 32 (`CHILD_DEPTH_LIMIT_REACHED`) |
| Members of one `wait_first` | 2 to 8 |
| Members of one `wait_all` | 1 to 8 |
| Members of `wait_first_list` or `wait_all_list` | 1 to 10,000 |
| Items of `start_steps` | 1 to 10,000 |
| Calls in one segment | `max_steps_per_segment`, 1 to 10,000, default 1,000 |
| `end_hooks` of a definition | 0 to 8 |
| `deadline` | `RunDeadline.after(timedelta)` or `RunDeadline.NO_DEADLINE`. A definition with a `WhenFull.WAIT` run limit needs a finite deadline. |

## Next Steps

- [Signals](/perennial/concepts/workflows/signals/)
- [Child Workflows](/perennial/concepts/workflows/subworkflows/)
- [Workflow Semantics](/perennial/concepts/workflows/workflow-semantics/)
