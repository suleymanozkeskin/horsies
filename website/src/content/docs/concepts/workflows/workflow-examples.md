---
title: Workflow Examples
section: python
summary: Three patterns of durable functions with complete code, a compensating saga, an approval that escalates, and a polling loop that rolls into new segments.
related: [durable-functions, signals, graphs, subworkflows]
tags: [examples, saga, compensation, escalation, polling, new_segment]
---

# Workflow Examples

Each pattern is a durable function. The graph patterns (fan-out and fan-in, quorum, tolerant joins) are in [Graphs](/perennial/concepts/workflows/graphs/), and the composition of both forms is in [Child Workflows](/perennial/concepts/workflows/subworkflows/).

## The Program

`patterns.py` has three durable functions and the tasks that they run.

- `order_saga` reserves stock, charges a card and ships. A declined card releases the stock before the run ends with the declared error. This is a **saga**: every step that has an effect has a compensating step, and the body runs the compensation in code.
- `expense_approval` notifies the manager and waits for a decision for two seconds, then notifies the director and waits again. The wait of a real approval is hours or days. The run holds no seat while it waits, after the linger of the worker (`WorkflowPolicy(linger=)`, 2 s by default).
- `poll_job` checks a job, sleeps, and checks again. After two rounds it starts a **new segment**, so that the record of the run never grows without end.

```python title="patterns.py"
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
    InvalidCall,
    NewSegmentWithOpenSteps,
    NotCompleted,
    Ok,
    PublishedValue,
    Signal,
    SignalReceived,
    TaskResult,
    TimeReached,
    WorkflowResult,
)

STAGE = PublishedValue("stage", str)


# --- Saga: reserve, charge, ship. A declined card releases the reservation.


@dataclass(frozen=True)
class OrderInput:
    order_id: str
    cents: int


@dataclass(frozen=True)
class ReservationInput:
    order_id: str


@dataclass(frozen=True)
class ChargeInput:
    order_id: str
    cents: int


@dataclass(frozen=True)
class ShipInput:
    order_id: str
    reservation_id: str


@dataclass(frozen=True)
class ReleaseInput:
    reservation_id: str


class CardDeclined(perennial.Error, code="CARD_DECLINED"):
    order_id: str


@perennial.task("reserve_stock", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def reserve_stock(attempt: AsyncAttempt, input: ReservationInput) -> TaskResult[str]:
    return Ok(f"res-{input.order_id}")


@perennial.task("charge_card", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def charge_card(attempt: AsyncAttempt, input: ChargeInput) -> TaskResult[str, CardDeclined]:
    if input.cents > 10_000:
        return Err(CardDeclined(order_id=input.order_id))
    return Ok(f"pay-{input.order_id}")


@perennial.task("ship_order", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def ship_order(attempt: AsyncAttempt, input: ShipInput) -> TaskResult[str]:
    return Ok(f"shipped {input.order_id} from {input.reservation_id}")


@perennial.task("release_stock", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def release_stock(attempt: AsyncAttempt, input: ReleaseInput) -> TaskResult[str]:
    return Ok(f"released {input.reservation_id}")


@perennial.durable_function(
    "order_saga",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    published=(STAGE,),
)
async def order_saga(ctx: AsyncWorkflowContext, input: OrderInput) -> WorkflowResult[str, CardDeclined]:
    match await ctx.run_step(reserve_stock, ReservationInput(order_id=input.order_id)):
        case Completed(reservation_id):
            pass
        case NotCompleted() as failure:
            return failure

    match await ctx.run_step(charge_card, ChargeInput(order_id=input.order_id, cents=input.cents)):
        case Completed():
            pass
        case CardDeclined() as declined:
            match await ctx.run_step(release_stock, ReleaseInput(reservation_id=reservation_id)):
                case Completed():
                    await ctx.publish(STAGE, "compensated")
                    return Err(declined)
                case NotCompleted() as failure:
                    return failure
        case NotCompleted() as failure:
            return failure

    match await ctx.run_step(ship_order, ShipInput(order_id=input.order_id, reservation_id=reservation_id)):
        case Completed(text):
            return Ok(text)
        case NotCompleted() as failure:
            return failure


# --- Escalation: ask the manager, then the director, then give up.


@dataclass(frozen=True)
class ExpenseInput:
    request_id: str


@dataclass(frozen=True)
class NotifyInput:
    request_id: str
    recipient: str


class Rejected(perennial.Error, code="REJECTED"):
    by: str


@perennial.signal("decision", buffer_limit=3, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Decision(Signal):
    approved: bool
    by: str


@perennial.task("notify", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def notify(attempt: AsyncAttempt, input: NotifyInput) -> TaskResult[str]:
    return Ok(f"{input.recipient} notified of {input.request_id}")


APPROVERS = (("manager", timedelta(seconds=2)), ("director", timedelta(seconds=2)))


@perennial.durable_function(
    "expense_approval",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(days=3)),
    signals=(Decision,),
    published=(STAGE,),
)
async def expense_approval(ctx: AsyncWorkflowContext, input: ExpenseInput) -> WorkflowResult[str, Rejected]:
    for approver, window in APPROVERS:
        match await ctx.run_step(notify, NotifyInput(request_id=input.request_id, recipient=approver)):
            case Completed():
                pass
            case NotCompleted() as failure:
                return failure
        match await ctx.wait(Decision.arrival(match_key=input.request_id), until=window):
            case SignalReceived(payload=Decision(approved=True, by=by)):
                return Ok(f"approved by {by}")
            case SignalReceived(payload=Decision(by=by)):
                return Err(Rejected(by=by))
            case TimeReached():
                await ctx.publish(STAGE, f"escalated past {approver}")
    return Err(Rejected(by="nobody"))


# --- Polling: check a job, sleep, and start a fresh segment before the record fills.


@dataclass(frozen=True)
class PollInput:
    job: str
    ready_after: int
    rounds_done: int


@dataclass(frozen=True)
class CheckInput:
    job: str
    round_number: int
    ready_after: int


@perennial.task("check_job", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def check_job(attempt: AsyncAttempt, input: CheckInput) -> TaskResult[bool]:
    return Ok(input.round_number >= input.ready_after)


ROUNDS_PER_SEGMENT = 2


@perennial.durable_function("poll_job", version=1, execution=Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)))
async def poll_job(ctx: AsyncWorkflowContext, input: PollInput) -> WorkflowResult[str]:
    round_number = input.rounds_done
    for _ in range(ROUNDS_PER_SEGMENT):
        round_number += 1
        match await ctx.run_step(check_job, CheckInput(input.job, round_number, input.ready_after)):
            case Completed(True):
                return Ok(f"{input.job} ready after {round_number} polls")
            case Completed():
                await ctx.sleep(timedelta(seconds=1))
            case NotCompleted() as failure:
                return failure
    match ctx.new_segment(poll_job, PollInput(input.job, input.ready_after, round_number)):
        case Ok(next_segment):
            return next_segment
        case Err(NewSegmentWithOpenSteps()):
            raise AssertionError("every step of this segment ended before new_segment")
        case Err(InvalidCall()):
            raise AssertionError("the input is far below the size limit of a stored value")


DEFINITIONS = Definitions(
    tasks=(reserve_stock, charge_card, ship_order, release_stock, notify, check_job),
    workflows=(order_saga, expense_approval, poll_job),
)
```

`app.py`:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker, WorkflowPolicy

from patterns import DEFINITIONS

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
    ChangeToken,
    Completed,
    Database,
    Err,
    NoMoreValues,
    NoNewValueYet,
    NotCompleted,
    NotRead,
    Ok,
    Published,
    Seen,
    Signaled,
    Started,
)

from patterns import (
    DEFINITIONS,
    STAGE,
    CardDeclined,
    Decision,
    ExpenseInput,
    OrderInput,
    PollInput,
    expense_approval,
    order_saga,
    poll_job,
)

WAIT = timedelta(seconds=60)


async def main() -> None:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"])):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app:
        for order_id, cents in (("o-1", 5_000), ("o-2", 50_000)):
            match await app.start(order_saga, OrderInput(order_id=order_id, cents=cents)):
                case Started(run):
                    pass
                case other:
                    raise SystemExit(f"start refused: {other}")
            match await app.wait(run, max_wait=WAIT):
                case Completed(text):
                    print(f"{order_id}: {text}")
                case CardDeclined():
                    stage = await app.published(run, STAGE)
                    print(f"{order_id}: card declined, stage {stage.value if isinstance(stage, Published) else stage}")
                case other:
                    raise SystemExit(f"{order_id}: {other}")

        # The run escalates past the manager, then the director answers.
        match await app.start(expense_approval, ExpenseInput(request_id="e-1")):
            case Started(run):
                pass
            case other:
                raise SystemExit(f"start refused: {other}")
        token: ChangeToken | None = None
        while True:
            match await app.wait_published(run, STAGE, after=token, max_wait=timedelta(seconds=10)):
                case Seen("escalated past manager"):
                    print("escalated past the manager")
                    break
                case Seen(_, new_token):
                    token = new_token
                case NoMoreValues() | NoNewValueYet() | NotRead():
                    raise SystemExit("the run did not escalate")
        match await app.signal(run, Decision(approved=True, by="dana"), match_key="e-1"):
            case Signaled():
                pass
            case other:
                raise SystemExit(f"signal: {other}")
        match await app.wait(run, max_wait=WAIT):
            case Completed(text):
                print("expense:", text)
            case other:
                raise SystemExit(f"expense: {other}")

        # The job is ready at poll 5: the run uses three segments.
        match await app.start(poll_job, PollInput(job="job-1", ready_after=5, rounds_done=0)):
            case Started(run):
                pass
            case other:
                raise SystemExit(f"start refused: {other}")
        match await app.wait(run, max_wait=WAIT):
            case Completed(text):
                print("poll:", text)
            case NotCompleted(reason):
                raise SystemExit(f"poll failed ({reason.code})")
            case other:
                raise SystemExit(f"poll: {other}")


asyncio.run(main())
```

```bash
perennial check app:app
perennial worker app:app
python producer.py
```

```text
check passed: 9 definitions, 0 builders
[DEFAULT] queue (task reserve_stock): default (priority 50)
[DEFAULT] retry (task reserve_stock): none (at most one attempt)
[DEFAULT] retention (task reserve_stock): 7 days
[DEFAULT] cancel_grace (task reserve_stock): 5 s
[DEFAULT] output_limit (task reserve_stock): 1 GiB
[DEFAULT] queue (task charge_card): default (priority 50)
[DEFAULT] retry (task charge_card): none (at most one attempt)
[DEFAULT] retention (task charge_card): 7 days
[DEFAULT] cancel_grace (task charge_card): 5 s
[DEFAULT] output_limit (task charge_card): 1 GiB
[DEFAULT] queue (task ship_order): default (priority 50)
[DEFAULT] retry (task ship_order): none (at most one attempt)
[DEFAULT] retention (task ship_order): 7 days
[DEFAULT] cancel_grace (task ship_order): 5 s
[DEFAULT] output_limit (task ship_order): 1 GiB
[DEFAULT] queue (task release_stock): default (priority 50)
[DEFAULT] retry (task release_stock): none (at most one attempt)
[DEFAULT] retention (task release_stock): 7 days
[DEFAULT] cancel_grace (task release_stock): 5 s
[DEFAULT] output_limit (task release_stock): 1 GiB
[DEFAULT] queue (task notify): default (priority 50)
[DEFAULT] retry (task notify): none (at most one attempt)
[DEFAULT] retention (task notify): 7 days
[DEFAULT] cancel_grace (task notify): 5 s
[DEFAULT] output_limit (task notify): 1 GiB
[DEFAULT] queue (task check_job): default (priority 50)
[DEFAULT] retry (task check_job): none (at most one attempt)
[DEFAULT] retention (task check_job): 7 days
[DEFAULT] cancel_grace (task check_job): 5 s
[DEFAULT] output_limit (task check_job): 1 GiB
[DEFAULT] queue (workflow order_saga version 1): default (priority 50)
[DEFAULT] retention (workflow order_saga version 1): 7 days
[DEFAULT] queue (workflow expense_approval version 1): default (priority 50)
[DEFAULT] retention (workflow expense_approval version 1): 7 days
[DEFAULT] queue (workflow poll_job version 1): default (priority 50)
[DEFAULT] retention (workflow poll_job version 1): 7 days
[WORKER] a lost worker is declared dead after 185 s (self_stop_after 120 s + beat_interval 30 s + kill of the children 5 s + liveness_margin 30 s); its running work is recovered within 310 s (+ beat_interval 30 s + kill of the children 5 s + 3 recovery turns of 30 s)
o-1: shipped o-1 from res-o-1
o-2: card declined, stage compensated
escalated past the manager
expense: approved by dana
poll: job-1 ready after 5 polls
```

## Pattern: Compensation

A durable function has no automatic rollback. The body decides what each failure means.

- A step that ends with a declared error comes back as that error: `case CardDeclined() as declined`. The body runs `release_stock` and then returns `Err(declined)`.
- A compensating step is a task with the same care as any other task: it uses `attempt.operation_key` as the key at the outside system, and a retry policy for process loss. See [Retry Policy](/perennial/tasks/retry-policy/).
- A compensating step that fails returns its `NotCompleted`: the run ends failed, and the failed step is the cause. An operator can then act on the run.
- `ctx.publish(STAGE, "compensated")` records progress that a reader sees with `app.published(run, STAGE)`.

## Pattern: Escalation by Time

`ctx.wait(Decision.arrival(match_key=...), until=window)` waits for the decision or for the window. The answer names which came first.

- `SignalReceived(payload=Decision(approved=True, by=by))` is a decision. The match reads the payload in the pattern.
- `TimeReached()` is the window. The body goes on with the next approver.
- A loop over a fixed tuple makes the same calls in the same order in every replay. A loop over a value that changes between replays does not: read such a value with `await ctx.now()` or in a task, so that it is recorded.

## Pattern: Segments for Long Loops

A run record holds up to `max_steps_per_segment` calls (default 1,000). A loop that polls for days would fill it. `ctx.new_segment(workflow, input)` returns `Ok(NewSegment)`. The body returns it, and the run goes on from line 1 of the function with the new input, a fresh record and the same run id.

- Carry the state of the loop in the new input: `rounds_done` here.
- Every step of the old segment must be ended. `Err(NewSegmentWithOpenSteps)` is the refusal. A body that cannot reach it treats it as a defect, as the example does.
- `ctx.segment_steps_left()` gives the calls that remain in the segment.
- The workflow named in `new_segment` has the same name as the running one: this version or another registered version.

## Next Steps

- [Durable Functions](/perennial/concepts/workflows/durable-functions/)
- [Signals](/perennial/concepts/workflows/signals/)
- [Crash-Safe Multi-Step Work](/perennial/guides/crash-safe-multi-step-work/)
