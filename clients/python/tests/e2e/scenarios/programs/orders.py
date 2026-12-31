# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-01: order fulfilment.

Durable function process_order reserves stock (a retry on the declared error InventoryBusy), waits for the signal
PaymentConfirmed of its order or 20 s, replies to the signal with PaymentAck, sleeps a cool-off of 6 s, and ships. A
carrier that rejects the shipment makes the order release the stock and refund the payment and return the declared
error ShippingFailed; a lost ship attempt makes it do the same and return the lost outcome; a payment that never comes
releases the stock and returns PaymentExpired.

`program(mode)` builds the definitions on one seat mode; `app_<mode>` is the worker app (locator
`tests.e2e.scenarios.programs.orders:app_<mode>`). The task bodies are one sync core each: a thread seat runs it
directly, an async seat runs it on a worker thread of the body so that the ledger never blocks the loop of the seat.
Each step names its task at its own call site: a version registers its step definitions by a scan of the body, and a
call through a variable is not listed (the run is quarantined with STEP_NOT_IN_DEFINITIONS).
"""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    RETRY_DELAY,
    Mode,
    facts_of,
    mixed_worker,
    worker_app,
)

PAYMENT_WINDOW: Final = timedelta(seconds=20)
"""The until bound of the payment wait of an order that never gets a payment (order C): it expires after it."""
PAID_ORDER_WINDOW: Final = timedelta(minutes=5)
"""The until bound of the payment wait of an order that is paid: far above the run time of the scenario, so that only
the payment ends its wait."""
COOL_OFF: Final = timedelta(seconds=6)
"""The sleep between the payment and the shipment."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SEATS_PER_SHARED_PROCESS: Final = 8
ISOLATED_PROCESSES: Final = 2


def ship_gate(order_id: str) -> str:
    """The gate that the ship body of an order waits at."""
    return f'ship_{order_id}'


@dataclass(frozen=True)
class OrderInput:
    order_id: str
    inventory_busy_once: bool
    carrier_rejects: bool
    payment_window: timedelta


@dataclass(frozen=True)
class ReserveIn:
    order_id: str
    busy_once: bool


@dataclass(frozen=True)
class Reservation:
    order_id: str


@dataclass(frozen=True)
class OrderRef:
    order_id: str


@dataclass(frozen=True)
class Released:
    order_id: str


@dataclass(frozen=True)
class Refunded:
    order_id: str


@dataclass(frozen=True)
class ShipIn:
    order_id: str
    carrier_rejects: bool


@dataclass(frozen=True)
class Shipment:
    order_id: str


@dataclass(frozen=True)
class PaymentAck:
    recorded_at: datetime


class InventoryBusy(perennial.Error, code='INVENTORY_BUSY'):
    order_id: str


class CarrierRejected(perennial.Error, code='CARRIER_REJECTED'):
    order_id: str


PAYMENT_EXPIRED: Final = 'PAYMENT_EXPIRED'
SHIPPING_FAILED: Final = 'SHIPPING_FAILED'


class PaymentExpired(perennial.Error, code=PAYMENT_EXPIRED):
    order_id: str


class ShippingFailed(perennial.Error, code=SHIPPING_FAILED):
    order_id: str


type OrderError = PaymentExpired | ShippingFailed


@perennial.signal('dur01_payment_confirmed', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class PaymentConfirmed(perennial.Signal[PaymentAck]):
    payment_id: str


# --- The bodies: one sync core each.


def _reserve(facts: ledger.AttemptFacts, value: ReserveIn) -> perennial.TaskResult[Reservation, InventoryBusy]:
    ledger.record_start('reserve', value.order_id, facts)
    if value.busy_once and facts.attempt == 1:
        return perennial.Err(InventoryBusy(order_id=value.order_id))
    ledger.apply_effect('reserve', value.order_id, facts)
    return perennial.Ok(Reservation(order_id=value.order_id))


def _release(facts: ledger.AttemptFacts, value: OrderRef) -> perennial.TaskResult[Released]:
    ledger.record_start('release', value.order_id, facts)
    ledger.apply_effect('release', value.order_id, facts)
    return perennial.Ok(Released(order_id=value.order_id))


def _refund(facts: ledger.AttemptFacts, value: OrderRef) -> perennial.TaskResult[Refunded]:
    ledger.record_start('refund', value.order_id, facts)
    ledger.apply_effect('refund', value.order_id, facts)
    return perennial.Ok(Refunded(order_id=value.order_id))


def _ship(facts: ledger.AttemptFacts, value: ShipIn) -> perennial.TaskResult[Shipment, CarrierRejected]:
    ledger.record_start('ship', value.order_id, facts)
    closed = ledger.wait_gate(ship_gate(value.order_id))
    if closed is not None:
        raise RuntimeError(f'ship {value.order_id}: the gate {closed.gate} was never opened')
    if value.carrier_rejects:
        return perennial.Err(CarrierRejected(order_id=value.order_id))
    ledger.apply_effect('ship', value.order_id, facts)
    return perennial.Ok(Shipment(order_id=value.order_id))


@dataclass(frozen=True)
class Program:
    """The definitions of one mode and the handles that the scenario test reads."""

    mode: Mode
    definitions: perennial.Definitions
    process_order: perennial.DurableFunction[OrderInput, Shipment, OrderError]
    reserve_stock: perennial.Task[ReserveIn, Reservation, InventoryBusy]
    release_stock: perennial.Task[OrderRef, Released, Any]
    refund_payment: perennial.Task[OrderRef, Refunded, Any]
    ship_order: perennial.Task[ShipIn, Shipment, CarrierRejected]
    open_step: perennial.Task[OrderRef, Released, Any]
    err_after_start: perennial.DurableFunction[OrderRef, Shipment, ShippingFailed]


def _tasks(mode: Mode) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    execution = mode.execution
    reserve_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(InventoryBusy,))
    if mode.blocking:

        @perennial.task('dur01_reserve_stock', execution=execution, timeout=BODY_TIMEOUT, retry=reserve_retry)
        def reserve_stock(attempt: perennial.Attempt, value: ReserveIn) -> perennial.TaskResult[Reservation, InventoryBusy]:
            return _reserve(facts_of(attempt), value)

        @perennial.task('dur01_release_stock', execution=execution, timeout=BODY_TIMEOUT)
        def release_stock(attempt: perennial.Attempt, value: OrderRef) -> perennial.TaskResult[Released]:
            return _release(facts_of(attempt), value)

        @perennial.task('dur01_refund_payment', execution=execution, timeout=BODY_TIMEOUT)
        def refund_payment(attempt: perennial.Attempt, value: OrderRef) -> perennial.TaskResult[Refunded]:
            return _refund(facts_of(attempt), value)

        @perennial.task('dur01_ship_order', execution=execution, timeout=GATED_BODY_TIMEOUT)
        def ship_order(attempt: perennial.Attempt, value: ShipIn) -> perennial.TaskResult[Shipment, CarrierRejected]:
            return _ship(facts_of(attempt), value)

    else:

        @perennial.task('dur01_reserve_stock', execution=execution, timeout=BODY_TIMEOUT, retry=reserve_retry)
        async def reserve_stock(
            attempt: perennial.AsyncAttempt, value: ReserveIn
        ) -> perennial.TaskResult[Reservation, InventoryBusy]:
            return await asyncio.to_thread(_reserve, facts_of(attempt), value)

        @perennial.task('dur01_release_stock', execution=execution, timeout=BODY_TIMEOUT)
        async def release_stock(attempt: perennial.AsyncAttempt, value: OrderRef) -> perennial.TaskResult[Released]:
            return await asyncio.to_thread(_release, facts_of(attempt), value)

        @perennial.task('dur01_refund_payment', execution=execution, timeout=BODY_TIMEOUT)
        async def refund_payment(attempt: perennial.AsyncAttempt, value: OrderRef) -> perennial.TaskResult[Refunded]:
            return await asyncio.to_thread(_refund, facts_of(attempt), value)

        @perennial.task('dur01_ship_order', execution=execution, timeout=GATED_BODY_TIMEOUT)
        async def ship_order(
            attempt: perennial.AsyncAttempt, value: ShipIn
        ) -> perennial.TaskResult[Shipment, CarrierRejected]:
            return await asyncio.to_thread(_ship, facts_of(attempt), value)

    return {
        'reserve_stock': reserve_stock, 'release_stock': release_stock, 'refund_payment': refund_payment,
        'ship_order': ship_order,
    }


@functools.cache
def program(mode: Mode) -> Program:
    tasks = _tasks(mode)
    reserve_stock = tasks['reserve_stock']
    release_stock = tasks['release_stock']
    refund_payment = tasks['refund_payment']
    ship_order = tasks['ship_order']

    if mode.blocking:

        @perennial.durable_function(
            'dur01_process_order', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            signals=(PaymentConfirmed,),
        )
        def process_order(ctx: perennial.WorkflowContext, value: OrderInput) -> perennial.WorkflowResult[Shipment, OrderError]:
            order = OrderRef(order_id=value.order_id)
            match ctx.run_step(reserve_stock, ReserveIn(order_id=value.order_id, busy_once=value.inventory_busy_once)):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            match ctx.wait(PaymentConfirmed.arrival(match_key=value.order_id), until=value.payment_window):
                case perennial.SignalReceived() as received:
                    ctx.reply(received, PaymentAck(recorded_at=ctx.now()))
                case perennial.TimeReached():
                    match ctx.run_step(release_stock, order):
                        case perennial.Completed():
                            return perennial.Err(PaymentExpired(order_id=value.order_id))
                        case perennial.NotCompleted() as failure:
                            return failure
                        case other:
                            raise AssertionError(f'unexpected match value: {other!r}')
            ctx.sleep(COOL_OFF)
            match ctx.run_step(ship_order, ShipIn(order_id=value.order_id, carrier_rejects=value.carrier_rejects)):
                case perennial.Completed(shipment):
                    return perennial.Ok(shipment)
                case CarrierRejected():
                    outcome: perennial.WorkflowResult[Shipment, OrderError] = perennial.Err(ShippingFailed(order_id=value.order_id))
                case perennial.NotCompleted() as lost:
                    outcome = lost
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            match ctx.run_step(release_stock, order):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            match ctx.run_step(refund_payment, order):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            return outcome

    else:

        @perennial.durable_function(
            'dur01_process_order', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            signals=(PaymentConfirmed,),
        )
        async def process_order(
            ctx: perennial.AsyncWorkflowContext, value: OrderInput
        ) -> perennial.WorkflowResult[Shipment, OrderError]:
            order = OrderRef(order_id=value.order_id)
            match await ctx.run_step(reserve_stock, ReserveIn(order_id=value.order_id, busy_once=value.inventory_busy_once)):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            match await ctx.wait(PaymentConfirmed.arrival(match_key=value.order_id), until=value.payment_window):
                case perennial.SignalReceived() as received:
                    await ctx.reply(received, PaymentAck(recorded_at=await ctx.now()))
                case perennial.TimeReached():
                    match await ctx.run_step(release_stock, order):
                        case perennial.Completed():
                            return perennial.Err(PaymentExpired(order_id=value.order_id))
                        case perennial.NotCompleted() as failure:
                            return failure
                        case other:
                            raise AssertionError(f'unexpected match value: {other!r}')
            await ctx.sleep(COOL_OFF)
            match await ctx.run_step(ship_order, ShipIn(order_id=value.order_id, carrier_rejects=value.carrier_rejects)):
                case perennial.Completed(shipment):
                    return perennial.Ok(shipment)
                case CarrierRejected():
                    outcome: perennial.WorkflowResult[Shipment, OrderError] = perennial.Err(ShippingFailed(order_id=value.order_id))
                case perennial.NotCompleted() as lost:
                    outcome = lost
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            match await ctx.run_step(release_stock, order):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            match await ctx.run_step(refund_payment, order):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            return outcome

    if mode.blocking:

        @perennial.task('dur01_open_step', execution=mode.execution, timeout=GATED_BODY_TIMEOUT)
        def open_step(attempt: perennial.Attempt, value: OrderRef) -> perennial.TaskResult[Released]:
            facts = facts_of(attempt)
            ledger.record_start('open_step', value.order_id, facts)
            closed = ledger.wait_gate_or_stop(
                f'open_step:{value.order_id}',
                lambda: isinstance(attempt.stop_request(), perennial.StopRequested),
            )
            match closed:
                case ledger.GateStopped():
                    req = attempt.stop_request()
                    cause = req.cause.value if isinstance(req, perennial.StopRequested) else 'NONE'
                    ledger.apply_effect('open_step_stop', f'{value.order_id}:{cause}', facts)
                    return perennial.Ok(Released(order_id=value.order_id))
                case ledger.GateTimedOut():
                    raise RuntimeError(f'open_step {value.order_id}: the gate {closed.gate} was never opened')
                case None:
                    ledger.apply_effect('open_step', value.order_id, facts)
                    return perennial.Ok(Released(order_id=value.order_id))

        @perennial.durable_function(
            'dur01_err_after_start',
            version=1,
            execution=mode.execution,
            deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            signals=(PaymentConfirmed,),
            other_targets=(open_step,),
        )
        def err_after_start(
            ctx: perennial.WorkflowContext, value: OrderRef
        ) -> perennial.WorkflowResult[Shipment, ShippingFailed]:
            ctx.start_step(open_step, value)
            match ctx.wait(PaymentConfirmed.arrival(match_key=value.order_id), until=PAID_ORDER_WINDOW):
                case perennial.SignalReceived():
                    return perennial.Err(ShippingFailed(order_id=value.order_id))
                case perennial.TimeReached():
                    raise RuntimeError(f'err_after_start {value.order_id}: signal never arrived')

    else:

        @perennial.task('dur01_open_step', execution=mode.execution, timeout=GATED_BODY_TIMEOUT)
        async def open_step(attempt: perennial.AsyncAttempt, value: OrderRef) -> perennial.TaskResult[Released]:
            facts = facts_of(attempt)
            await ledger.record_start_async('open_step', value.order_id, facts)
            closed = await ledger.wait_gate_or_stop_async(
                f'open_step:{value.order_id}',
                lambda: isinstance(attempt.stop_request(), perennial.StopRequested),
            )
            match closed:
                case ledger.GateStopped():
                    req = attempt.stop_request()
                    cause = req.cause.value if isinstance(req, perennial.StopRequested) else 'NONE'
                    await ledger.apply_effect_async('open_step_stop', f'{value.order_id}:{cause}', facts)
                    return perennial.Ok(Released(order_id=value.order_id))
                case ledger.GateTimedOut():
                    raise RuntimeError(f'open_step {value.order_id}: the gate {closed.gate} was never opened')
                case None:
                    await ledger.apply_effect_async('open_step', value.order_id, facts)
                    return perennial.Ok(Released(order_id=value.order_id))

        @perennial.durable_function(
            'dur01_err_after_start',
            version=1,
            execution=mode.execution,
            deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
            signals=(PaymentConfirmed,),
            other_targets=(open_step,),
        )
        async def err_after_start(
            ctx: perennial.AsyncWorkflowContext, value: OrderRef
        ) -> perennial.WorkflowResult[Shipment, ShippingFailed]:
            await ctx.start_step(open_step, value)
            match await ctx.wait(PaymentConfirmed.arrival(match_key=value.order_id), until=PAID_ORDER_WINDOW):
                case perennial.SignalReceived():
                    return perennial.Err(ShippingFailed(order_id=value.order_id))
                case perennial.TimeReached():
                    raise RuntimeError(f'err_after_start {value.order_id}: signal never arrived')

    definitions = perennial.Definitions(
        tasks=(reserve_stock, release_stock, refund_payment, ship_order, open_step),
        workflows=(process_order, err_after_start),
    )
    return Program(
        mode=mode, definitions=definitions, process_order=process_order, reserve_stock=reserve_stock,
        release_stock=release_stock, refund_payment=refund_payment, ship_order=ship_order,
        open_step=open_step, err_after_start=err_after_start,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'dur01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
