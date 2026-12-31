# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-04: quote negotiation, replies to signals.

Durable `seller(SellerIn)` has the plan of its input:
- NORMAL: waits for a `Quote`, runs the step `price` (it stands at the gate `price:<item>`; a loss of its attempt is
  retried), replies with the `Offer`, waits for a second `Quote` and returns without a reply to it;
- HELD: first runs the step `hold` (the gate `hold:<item>`), then behaves as NORMAL;
- ENDS_UNASKED: runs the step `hold`, then returns without ever waiting for a `Quote`.
Durable `buyer(Label)` starts a NORMAL seller, signals it a `Quote` through a recorded call, waits for the reply
with `ChangeOf.reply` and returns the `Offer`. Durable `buyer_or_start(Label)` starts a seller with its `Quote` through
one recorded `signal_or_start` call and waits for the reply the same way.

`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app (isolated or shared async). The
worker registers a small stored value limit, so that a payload over it is refused.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import Any, Final

import perennial
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    LOSS_CODES,
    MAX_DRAIN_TIME,
    RETRY_DELAY,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    Mode,
    worker_app,
)
from tests.e2e.scenarios.programs.gated import Done, Label, gated_task

WORKFLOW_DEADLINE: Final = timedelta(minutes=30)
QUOTE_WINDOW: Final = timedelta(minutes=10)
"""The until bound of each wait of a seller or a buyer: above the recovery of a killed worker."""
QUOTE_BUFFER: Final = 2
STORED_VALUE_LIMIT_BYTES: Final = 64 * 1024
"""The stored value limit of the worker (the registered limit): a payload above it is refused. 64 KiB is a size that the
scenario needs only to be above any payload that it sends on purpose and below the oversized one."""
CENTS_PER_LETTER: Final = 100


class Plan(Enum):
    NORMAL = 'normal'
    HELD = 'held'
    ENDS_UNASKED = 'ends_unasked'


@dataclass(frozen=True)
class SellerIn:
    item: str
    plan: Plan


@dataclass(frozen=True)
class Offer:
    item: str
    cents: int


@dataclass(frozen=True)
class Sold:
    item: str


@perennial.signal('sig04_quote', buffer_limit=QUOTE_BUFFER)
@dataclass(frozen=True)
class Quote(perennial.Signal[Offer]):
    item: str


class NoOffer(perennial.Error, code='NO_OFFER'):
    item: str


def offer_for(item: str) -> Offer:
    """The offer that the seller makes for an item: the specification of the price."""
    return Offer(item=item, cents=CENTS_PER_LETTER * len(item))


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    seller: perennial.DurableFunction[SellerIn, Sold, Any]
    buyer: perennial.DurableFunction[Label, Offer, NoOffer]
    buyer_or_start: perennial.DurableFunction[Label, Offer, NoOffer]
    price: perennial.Task[Label, Done, Any]
    hold: perennial.Task[Label, Done, Any]


@functools.cache
def program(mode: Mode) -> Program:
    execution = mode.execution
    price = gated_task(
        'sig04_price', 'price', mode, retry=perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    )
    hold = gated_task('sig04_hold', 'hold', mode)

    @perennial.durable_function(
        'sig04_seller', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Quote,)
    )
    async def seller(ctx: perennial.AsyncWorkflowContext, value: SellerIn) -> perennial.WorkflowResult[Sold, Any]:
        item = Label(label=value.item)
        if value.plan is not Plan.NORMAL:
            match await ctx.run_step(hold, item):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
        if value.plan is Plan.ENDS_UNASKED:
            return perennial.Ok(Sold(item=value.item))
        match await ctx.wait(Quote.arrival(), until=QUOTE_WINDOW):
            case perennial.SignalReceived() as received:
                match await ctx.run_step(price, item):
                    case perennial.Completed():
                        await ctx.reply(received, offer_for(value.item))
                    case perennial.NotCompleted() as failure:
                        return failure
            case perennial.TimeReached():
                return perennial.Ok(Sold(item=value.item))
        match await ctx.wait(Quote.arrival(), until=QUOTE_WINDOW):
            case perennial.SignalReceived():
                return perennial.Ok(Sold(item=value.item))
            case perennial.TimeReached():
                return perennial.Ok(Sold(item=value.item))

    @perennial.durable_function(
        'sig04_buyer', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(seller,)
    )
    async def buyer(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Offer, NoOffer]:
        match await ctx.start(seller, SellerIn(item=value.label, plan=Plan.NORMAL)):
            case perennial.Started(run=seller_run):
                pass
            case perennial.NotStarted() as failure:
                return failure
        match await ctx.signal(seller_run, Quote(item=value.label)):
            case perennial.Signaled(sent=sent):
                pass
            case perennial.NotSignaled() as failure:
                return failure
        match await ctx.wait(perennial.ChangeOf.reply(sent), until=QUOTE_WINDOW):
            case perennial.Replied(value=offer):
                return perennial.Ok(offer)
            case _:
                return perennial.Err(NoOffer(item=value.label))

    @perennial.durable_function(
        'sig04_buyer_or_start', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), other_targets=(seller,)
    )
    async def buyer_or_start(ctx: perennial.AsyncWorkflowContext, value: Label) -> perennial.WorkflowResult[Offer, NoOffer]:
        match await ctx.signal_or_start(
            seller,
            SellerIn(item=value.label, plan=Plan.NORMAL),
            Quote(item=value.label),
            key=perennial.Once.forever(f'sig04-{value.label}'),
        ):
            case perennial.StartedWithSignal(sent=sent) | perennial.SignaledOpenRun(sent=sent):
                pass
            case _:
                return perennial.Err(NoOffer(item=value.label))
        match await ctx.wait(perennial.ChangeOf.reply(sent), until=QUOTE_WINDOW):
            case perennial.Replied(value=offer):
                return perennial.Ok(offer)
            case _:
                return perennial.Err(NoOffer(item=value.label))

    definitions = perennial.Definitions(
        tasks=(price, hold),
        workflows=(seller, buyer, buyer_or_start),
        cluster=perennial.Cluster(stored_value_limit=perennial.StoredValueLimit.at_most_bytes(STORED_VALUE_LIMIT_BYTES)),
    )
    return Program(
        mode=mode,
        definitions=definitions,
        seller=seller,
        buyer=buyer,
        buyer_or_start=buyer_or_start,
        price=price,
        hold=hold,
    )


def _worker(mode: Mode) -> perennial.Worker:
    return perennial.Worker(
        f'sig04-{mode.value}',
        isolated=perennial.IsolatedProcesses(count=6),
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=8, max_drain_time=MAX_DRAIN_TIME),
        shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=8, max_drain_time=MAX_DRAIN_TIME),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def __getattr__(name: str) -> perennial.AsyncPerennial:
    for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC):
        if name == f'app_{mode.value}':
            return worker_app(program(mode).definitions, _worker(mode))
    raise AttributeError(name)


