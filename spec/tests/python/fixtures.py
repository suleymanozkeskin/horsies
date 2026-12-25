"""Shared definitions of the Python negative tests. Type-checked, never run."""

from dataclasses import dataclass
from datetime import timedelta
from zoneinfo import ZoneInfo

import horsies
from horsies import (
    AllOf,
    AnyOf,
    AsyncAttempt,
    AsyncCallerTransaction,
    AsyncWorkflowContext,
    Attempt,
    BuiltInCode,
    Cap,
    Completed,
    DatabaseStepResult,
    Definitions,
    EndHook,
    Err,
    Execution,
    GraphBuilder,
    GraphEnd,
    NotCompleted,
    Ok,
    OnStopRequest,
    Once,
    PROCESS_LOSS_CODES,
    Patch,
    PublishedValue,
    Queue,
    QuorumOf,
    Retention,
    Retry,
    RunEndHookInput,
    PlaceReuseDelay,
    RunLimit,
    Schedule,
    ScheduleSet,
    SchedulePattern,
    Signal,
    TaskResult,
    WhenFull,
    WorkflowContext,
    WorkflowResult,
    ignore,
    outcomes_of,
)

UTC = ZoneInfo("UTC")
QUEUE = Queue("main", priority=1)
CAPPED = Queue("capped", priority=2, cap=Cap.at_most(10))
DAYS_7 = Retention.days(7)
LIMIT_WAIT = RunLimit("per_customer", initial_max_open=2, when_full=WhenFull.WAIT)
LIMIT_REFUSE = RunLimit("global", initial_max_open=5, when_full=WhenFull.REFUSE, place_reuse_delay=PlaceReuseDelay.from_take(timedelta(seconds=1)))
PROGRESS = PublishedValue("progress", int)
PATCH = Patch("use_new_rounding")
KEY = Once("charge-1", keep=timedelta(days=1))


@dataclass(frozen=True)
class In:
    customer: str
    amount: int


@dataclass(frozen=True)
class Out:
    id: str


class Declined(horsies.Error, code="DECLINED"):
    reason: str


class Unavailable(horsies.Error, code="UNAVAILABLE"):
    provider: str


class MailRejected(horsies.Error, code="MAIL_REJECTED"):
    address: str


type PayError = Declined | Unavailable


@dataclass(frozen=True)
class Ack:
    ok: bool


@horsies.signal("approval", buffer_limit=10)
@dataclass(frozen=True)
class Approval(Signal[Ack]):
    approved: bool


@horsies.signal("ping", buffer_limit=5)
@dataclass(frozen=True)
class Ping(Signal):
    note: str


def customer_of(input: In) -> str:
    return input.customer


@horsies.task(
    "pay",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=QUEUE,
    retry=Retry.exponential(
        max_attempts=3, base=timedelta(seconds=1), max_delay=timedelta(minutes=1), jitter_pct=20,
        on=(Unavailable, *PROCESS_LOSS_CODES),
    ),
    retention=DAYS_7,
    published=(PROGRESS,),
    run_limit=LIMIT_WAIT.per_key(customer_of, field="customer"),
)
async def pay(attempt: AsyncAttempt, input: In) -> TaskResult[Out, PayError]:
    if input.amount < 0:
        return Err(Declined(reason="negative"))
    await attempt.publish(PROGRESS, 100)
    return Ok(Out(id=attempt.operation_key))


@horsies.task(
    "report",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=10),
    retry=Retry.fixed(max_attempts=2, delay=timedelta(seconds=5), on=(BuiltInCode.TASK_TIMEOUT,)),
    retention=Retention.forever(),
    run_limit=LIMIT_REFUSE,
)
def report(attempt: Attempt, input: In) -> TaskResult[Out]:
    return Ok(Out(id=str(attempt.number)))


@horsies.task(
    "convert",
    execution=Execution.ISOLATED,
    timeout=timedelta(minutes=5),
    cancel_grace=timedelta(seconds=20),
    on_stop_request=OnStopRequest.LEAVE_TO_BODY,
)
def convert(attempt: Attempt, input: In) -> TaskResult[Out]:
    return Ok(Out(id="x"))


@horsies.task("notify", execution=Execution.SHARED, timeout=timedelta(seconds=5))
async def notify(attempt: AsyncAttempt, to: str) -> TaskResult[None]:
    return Ok(None)


@horsies.task("notify_with_error", execution=Execution.SHARED, timeout=timedelta(seconds=5))
async def notify_with_error(attempt: AsyncAttempt, to: str) -> TaskResult[None, MailRejected]:
    return Ok(None)


@horsies.task("on_order_end", execution=Execution.SHARED, timeout=timedelta(seconds=5))
async def on_order_end(attempt: AsyncAttempt, hook: RunEndHookInput[In, Out, PayError]) -> TaskResult[None]:
    return Ok(None)


@horsies.database_step_task("record_payment", timeout=timedelta(seconds=5))
async def record_payment(tx: AsyncCallerTransaction, input: In) -> DatabaseStepResult[Out]:
    ignore(await tx.now.send(notify, input.customer))
    return Ok(Out(id=input.customer))


@horsies.durable_function(
    "order",
    version=1,
    execution=Execution.SHARED,
    deadline=timedelta(days=7),
    signals=(Approval, Ping),
    published=(PROGRESS,),
    end_hooks=(EndHook.task(on_order_end, deadline_after=timedelta(hours=1)),),
    patches=(PATCH,),
    max_steps_per_segment=500,
)
async def order(ctx: AsyncWorkflowContext, input: In) -> WorkflowResult[Out, PayError]:
    match await ctx.run_step(pay, input):
        case Completed(out):
            return Ok(out)
        case Declined() | Unavailable() as error:
            return Err(error)
        case NotCompleted() as failure:
            return failure


@horsies.durable_function("order_sync", version=1, execution=Execution.SHARED, deadline=None)
def order_sync(ctx: WorkflowContext, input: In) -> WorkflowResult[Out]:
    return Ok(Out(id="sync"))


@horsies.graph(
    "batch",
    version=2,
    execution=Execution.SHARED,
    deadline=timedelta(hours=1),
    check_inputs=(In(customer="c", amount=1),),
    end_hooks=(EndHook.workflow(order),),
    waits_on=(pay,),
)
def batch(g: GraphBuilder, input: In) -> GraphEnd[Out]:
    first = g.task("first", pay, input)
    child = g.child("child", order, input, waits_for=AllOf(first.ended()))
    wait = g.signal_wait("ping", Ping, until=timedelta(minutes=5), waits_for=AnyOf(first, child))
    nap = g.sleep("nap", timedelta(seconds=30))
    join = g.join("enough", QuorumOf(2, first, child, wait, nap))
    last = g.task("last", pay, In(customer=input.customer, amount=len(outcomes_of([first]))), waits_for=AllOf(join))
    return g.end(output=last, completes_when=AllOf(last, child))


SCHEDULE = Schedule(
    "nightly", batch, In(customer="all", amount=0), pattern=SchedulePattern.daily(hour=2, minute=0), timezone=UTC,
    catch_up=1, retention=DAYS_7,
)
TASK_SCHEDULE = Schedule(
    "hourly_pay", pay, In(customer="all", amount=0), pattern=SchedulePattern.hourly(minute=0), timezone=UTC,
    catch_up=1, priority=1, deadline_after=timedelta(minutes=30),
)

DEFINITIONS = Definitions(
    tasks=(pay, report, convert, notify, notify_with_error, on_order_end, record_payment),
    workflows=(order, order_sync, batch),
    schedules=ScheduleSet("fixtures", (SCHEDULE, TASK_SCHEDULE)),
    default_retention=Retention.days(14),
)
