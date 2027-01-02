# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-01: batch fulfilment.

Graph fulfil_batch prices the batch (a retry on a declared error), then runs one durable fulfil_order per order. Each
order reserves stock, packs through a child graph pack_order (built from the order's items, one node per item; a
damaged item is packed after the sound ones), waits
for an Approved signal of its order, and ships. A damaged item makes its child graph end EndJoinNotMet; the order then
fails with the declared error PackFailed. The report node reads every order's outcome.

`program(plan)` builds the definitions for one plan: every part on one seat mode, or the mixed plan (an isolated graph,
a durable child on a thread seat, async child graphs and steps, isolated pack tasks); `app_<plan>` is the worker app of
that plan (locator `tests.e2e.scenarios.programs.fulfilment:app_<plan>`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial

import perennial.sets
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    GATED_BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    Mode,
    facts_of,
    blocking_worker_app,
    mixed_worker,
    worker_app,
)

PACK_GATE: Final = 'pack'
APPROVAL_WINDOW: Final = timedelta(minutes=5)
"""The until bound of the approval wait: far above the scenario's run time, so only a signal ends the wait."""
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
UNIT_PRICE_CENTS: Final = 500


@dataclass(frozen=True)
class Order:
    order_id: str
    items: tuple[str, ...]
    damaged_item: str | None


@dataclass(frozen=True)
class Batch:
    batch_id: str
    orders: tuple[Order, ...]


@dataclass(frozen=True)
class PriceIn:
    batch_id: str


@dataclass(frozen=True)
class Prices:
    batch_id: str
    unit_cents: int


@dataclass(frozen=True)
class OrderIn:
    order: Order
    prices: Prices


@dataclass(frozen=True)
class ReserveIn:
    order_id: str


@dataclass(frozen=True)
class Reservation:
    order_id: str


@dataclass(frozen=True)
class PackIn:
    order_id: str
    items: tuple[str, ...]
    damaged_item: str | None


@dataclass(frozen=True)
class PackItemIn:
    order_id: str
    item: str
    damaged: bool


@dataclass(frozen=True)
class PackedItem:
    order_id: str
    item: str


@dataclass(frozen=True)
class SealIn:
    order_id: str
    packed: tuple[PackedItem, ...]


@dataclass(frozen=True)
class Packed:
    order_id: str
    items: tuple[str, ...]


@dataclass(frozen=True)
class ShipIn:
    order_id: str
    approver: str


@dataclass(frozen=True)
class Shipment:
    order_id: str
    approver: str


class PricingBusy(perennial.Error, code='PRICING_BUSY'):
    batch_id: str


class ItemDamaged(perennial.Error, code='ITEM_DAMAGED'):
    item: str


PACK_FAILED: Final = 'PACK_FAILED'
APPROVAL_EXPIRED: Final = 'APPROVAL_EXPIRED'


class PackFailed(perennial.Error, code=PACK_FAILED):
    order_id: str


class ApprovalExpired(perennial.Error, code=APPROVAL_EXPIRED):
    order_id: str


type OrderError = PackFailed | ApprovalExpired


@dataclass(frozen=True)
class SummaryIn:
    batch_id: str
    order_ids: tuple[str, ...]
    outcomes: tuple[perennial.sets.NodeOutcome[Shipment, OrderError], ...]


@dataclass(frozen=True)
class BatchReport:
    batch_id: str
    shipped: tuple[str, ...]
    failed: tuple[tuple[str, str], ...]


@perennial.signal('approved', buffer_limit=4, match_key=perennial.MatchKey.REQUIRED)
@dataclass(frozen=True)
class Approved(perennial.Signal):
    approver: str


def report_of(summary: SummaryIn) -> BatchReport:
    """The report of the outcomes, in order: a Shipment ships; a declared error or a NotCompleted fails with its code."""
    shipped: list[str] = []
    failed: list[tuple[str, str]] = []
    for order_id, outcome in zip(summary.order_ids, summary.outcomes, strict=True):
        match outcome:
            case perennial.Completed():
                shipped.append(order_id)
            case PackFailed():
                failed.append((order_id, PACK_FAILED))
            case ApprovalExpired():
                failed.append((order_id, APPROVAL_EXPIRED))
            case perennial.NotCompleted(reason=reason):
                failed.append((order_id, str(reason.code)))
            case perennial.NodeNotEnded():
                failed.append((order_id, 'NOT_ENDED'))
    return BatchReport(batch_id=summary.batch_id, shipped=tuple(shipped), failed=tuple(failed))


@dataclass(frozen=True)
class Plan:
    """The seat mode of each part of the program: one mode for every part, or a mix (catalog dimension mode_mix)."""

    label: str
    graph: Mode
    durable: Mode
    child_graph: Mode
    steps: Mode
    packs: Mode


def uniform(mode: Mode) -> Plan:
    return Plan(label=mode.value, graph=mode, durable=mode, child_graph=mode, steps=mode, packs=mode)


MIXED: Final = Plan(
    label='mixed', graph=Mode.ISOLATED, durable=Mode.SHARED_THREAD, child_graph=Mode.SHARED_ASYNC,
    steps=Mode.SHARED_ASYNC, packs=Mode.ISOLATED,
)
"""The mixed run of CMP-01: an isolated graph, a durable child on a thread seat (a def body), a child graph and the
steps on shared async seats, the pack tasks isolated (mode_mix isolated_node_thread_durable_async_steps)."""

PLANS: Final = (uniform(Mode.ISOLATED), uniform(Mode.SHARED_ASYNC), uniform(Mode.SHARED_THREAD), MIXED)


@dataclass(frozen=True)
class Program:
    """The definitions of one plan and the handles that the scenario test reads."""

    plan: Plan
    definitions: perennial.Definitions
    fulfil_batch: perennial.Graph[Batch, BatchReport]
    fulfil_order: perennial.DurableFunction[OrderIn, Shipment, OrderError]
    pack_order: perennial.Graph[PackIn, Packed]
    price_batch: perennial.Task[PriceIn, Prices, PricingBusy]
    pack_item: perennial.Task[PackItemIn, PackedItem, ItemDamaged]
    seal_box: perennial.Task[SealIn, Packed, Any]
    reserve_stock: perennial.Task[ReserveIn, Reservation, Any]
    ship_order: perennial.Task[ShipIn, Shipment, Any]
    summarize: perennial.Task[SummaryIn, BatchReport, Any]


def _tasks(mode: Mode) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    execution = mode.execution
    price_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(PricingBusy,))
    pack_retry = perennial.Retry.fixed(max_attempts=3, delay=RETRY_DELAY, on=LOSS_CODES)
    tasks: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    if mode.blocking:

        @perennial.task('cmp01_price_batch', execution=execution, timeout=BODY_TIMEOUT, retry=price_retry)
        def price_batch(attempt: perennial.Attempt, value: PriceIn) -> perennial.TaskResult[Prices, PricingBusy]:
            ledger.record_start('price', value.batch_id, facts_of(attempt))
            if attempt.number == 1:
                return perennial.Err(PricingBusy(batch_id=value.batch_id))
            ledger.apply_effect('price', value.batch_id, facts_of(attempt))
            return perennial.Ok(Prices(batch_id=value.batch_id, unit_cents=UNIT_PRICE_CENTS))

        @perennial.task('cmp01_reserve_stock', execution=execution, timeout=BODY_TIMEOUT)
        def reserve_stock(attempt: perennial.Attempt, value: ReserveIn) -> perennial.TaskResult[Reservation]:
            ledger.record_start('reserve', value.order_id, facts_of(attempt))
            ledger.apply_effect('reserve', value.order_id, facts_of(attempt))
            return perennial.Ok(Reservation(order_id=value.order_id))

        @perennial.task('cmp01_pack_item', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=pack_retry)
        def pack_item(attempt: perennial.Attempt, value: PackItemIn) -> perennial.TaskResult[PackedItem, ItemDamaged]:
            key = f'{value.order_id}:{value.item}'
            ledger.record_start('pack', key, facts_of(attempt))
            closed = ledger.wait_gate(PACK_GATE)
            if closed is not None:
                raise RuntimeError(f'pack {key}: the gate {closed.gate} was never opened')
            if value.damaged:
                return perennial.Err(ItemDamaged(item=value.item))
            ledger.apply_effect('pack', key, facts_of(attempt))
            return perennial.Ok(PackedItem(order_id=value.order_id, item=value.item))

        @perennial.task('cmp01_seal_box', execution=execution, timeout=BODY_TIMEOUT)
        def seal_box(attempt: perennial.Attempt, value: SealIn) -> perennial.TaskResult[Packed]:
            ledger.record_start('seal', value.order_id, facts_of(attempt))
            ledger.apply_effect('seal', value.order_id, facts_of(attempt))
            return perennial.Ok(Packed(order_id=value.order_id, items=tuple(p.item for p in value.packed)))

        @perennial.task('cmp01_ship_order', execution=execution, timeout=BODY_TIMEOUT)
        def ship_order(attempt: perennial.Attempt, value: ShipIn) -> perennial.TaskResult[Shipment]:
            ledger.record_start('ship', value.order_id, facts_of(attempt))
            ledger.apply_effect('ship', value.order_id, facts_of(attempt))
            return perennial.Ok(Shipment(order_id=value.order_id, approver=value.approver))

        @perennial.task('cmp01_summarize', execution=execution, timeout=BODY_TIMEOUT)
        def summarize(attempt: perennial.Attempt, value: SummaryIn) -> perennial.TaskResult[BatchReport]:
            ledger.record_start('summary', value.batch_id, facts_of(attempt))
            ledger.apply_effect('summary', value.batch_id, facts_of(attempt))
            return perennial.Ok(report_of(value))

    else:

        @perennial.task('cmp01_price_batch', execution=execution, timeout=BODY_TIMEOUT, retry=price_retry)
        async def price_batch(attempt: perennial.AsyncAttempt, value: PriceIn) -> perennial.TaskResult[Prices, PricingBusy]:
            await ledger.record_start_async('price', value.batch_id, facts_of(attempt))
            if attempt.number == 1:
                return perennial.Err(PricingBusy(batch_id=value.batch_id))
            await ledger.apply_effect_async('price', value.batch_id, facts_of(attempt))
            return perennial.Ok(Prices(batch_id=value.batch_id, unit_cents=UNIT_PRICE_CENTS))

        @perennial.task('cmp01_reserve_stock', execution=execution, timeout=BODY_TIMEOUT)
        async def reserve_stock(attempt: perennial.AsyncAttempt, value: ReserveIn) -> perennial.TaskResult[Reservation]:
            await ledger.record_start_async('reserve', value.order_id, facts_of(attempt))
            await ledger.apply_effect_async('reserve', value.order_id, facts_of(attempt))
            return perennial.Ok(Reservation(order_id=value.order_id))

        @perennial.task('cmp01_pack_item', execution=execution, timeout=GATED_BODY_TIMEOUT, retry=pack_retry)
        async def pack_item(attempt: perennial.AsyncAttempt, value: PackItemIn) -> perennial.TaskResult[PackedItem, ItemDamaged]:
            key = f'{value.order_id}:{value.item}'
            await ledger.record_start_async('pack', key, facts_of(attempt))
            closed = await ledger.wait_gate_async(PACK_GATE)
            if closed is not None:
                raise RuntimeError(f'pack {key}: the gate {closed.gate} was never opened')
            if value.damaged:
                return perennial.Err(ItemDamaged(item=value.item))
            await ledger.apply_effect_async('pack', key, facts_of(attempt))
            return perennial.Ok(PackedItem(order_id=value.order_id, item=value.item))

        @perennial.task('cmp01_seal_box', execution=execution, timeout=BODY_TIMEOUT)
        async def seal_box(attempt: perennial.AsyncAttempt, value: SealIn) -> perennial.TaskResult[Packed]:
            await ledger.record_start_async('seal', value.order_id, facts_of(attempt))
            await ledger.apply_effect_async('seal', value.order_id, facts_of(attempt))
            return perennial.Ok(Packed(order_id=value.order_id, items=tuple(p.item for p in value.packed)))

        @perennial.task('cmp01_ship_order', execution=execution, timeout=BODY_TIMEOUT)
        async def ship_order(attempt: perennial.AsyncAttempt, value: ShipIn) -> perennial.TaskResult[Shipment]:
            await ledger.record_start_async('ship', value.order_id, facts_of(attempt))
            await ledger.apply_effect_async('ship', value.order_id, facts_of(attempt))
            return perennial.Ok(Shipment(order_id=value.order_id, approver=value.approver))

        @perennial.task('cmp01_summarize', execution=execution, timeout=BODY_TIMEOUT)
        async def summarize(attempt: perennial.AsyncAttempt, value: SummaryIn) -> perennial.TaskResult[BatchReport]:
            await ledger.record_start_async('summary', value.batch_id, facts_of(attempt))
            await ledger.apply_effect_async('summary', value.batch_id, facts_of(attempt))
            return perennial.Ok(report_of(value))

    tasks.update(
        price_batch=price_batch, reserve_stock=reserve_stock, pack_item=pack_item, seal_box=seal_box,
        ship_order=ship_order, summarize=summarize,
    )
    return tasks


@functools.cache
def program(plan: Plan) -> Program:
    steps = _tasks(plan.steps)
    price_batch = steps['price_batch']
    reserve_stock = steps['reserve_stock']
    seal_box = steps['seal_box']
    ship_order = steps['ship_order']
    summarize = steps['summarize']
    pack_item = _tasks(plan.packs)['pack_item']

    @perennial.graph(
        'cmp01_pack_order', version=1, execution=plan.child_graph.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(
            PackIn(order_id='check', items=('a', 'b'), damaged_item=None),
            PackIn(order_id='check', items=('a', 'b'), damaged_item='b'),
        ),
    )
    def pack_order(g: perennial.GraphBuilder, value: PackIn) -> perennial.GraphEnd[Packed]:
        sound = [
            g.task(f'pack_{item}', pack_item, PackItemIn(order_id=value.order_id, item=item, damaged=False))
            for item in value.items
            if item != value.damaged_item
        ]
        # A damaged item is packed after the sound ones: they complete first, then its failure ends the graph.
        damaged = [
            g.task(
                f'pack_{item}', pack_item, PackItemIn(order_id=value.order_id, item=item, damaged=True),
                waits_for=perennial.AllOf(*sound),
            )
            for item in value.items
            if item == value.damaged_item
        ]
        packs = sound + damaged
        seal = g.task(
            'seal', seal_box, SealIn(order_id=value.order_id, packed=perennial.values_of(packs)),
            waits_for=perennial.AllOf(*packs),
        )
        return g.end(output=seal, completes_when=perennial.AllOf(seal))

    if plan.durable.blocking:

        @perennial.durable_function(
            'cmp01_fulfil_order', version=1, execution=plan.durable.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Approved,),
        )
        def fulfil_order(ctx: perennial.WorkflowContext, value: OrderIn) -> perennial.WorkflowResult[Shipment, OrderError]:
            order_id = value.order.order_id
            match ctx.run_step(reserve_stock, ReserveIn(order_id=order_id)):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            pack_in = PackIn(order_id=order_id, items=value.order.items, damaged_item=value.order.damaged_item)
            match ctx.run_child(pack_order, pack_in):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted(perennial.EndJoinNotMet()):
                    return perennial.Err(PackFailed(order_id=order_id))
                case perennial.NotCompleted() as failure:
                    return failure
            match ctx.wait(Approved.arrival(match_key=order_id), until=APPROVAL_WINDOW):
                case perennial.SignalReceived(payload=Approved(approver=approver)):
                    pass
                case perennial.TimeReached():
                    return perennial.Err(ApprovalExpired(order_id=order_id))
            match ctx.run_step(ship_order, ShipIn(order_id=order_id, approver=approver)):
                case perennial.Completed(shipment):
                    return perennial.Ok(shipment)
                case perennial.NotCompleted() as failure:
                    return failure

                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
    else:

        @perennial.durable_function(
            'cmp01_fulfil_order', version=1, execution=plan.durable.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Approved,),
        )
        async def fulfil_order(ctx: perennial.AsyncWorkflowContext, value: OrderIn) -> perennial.WorkflowResult[Shipment, OrderError]:
            order_id = value.order.order_id
            match await ctx.run_step(reserve_stock, ReserveIn(order_id=order_id)):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted() as failure:
                    return failure
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            pack_in = PackIn(order_id=order_id, items=value.order.items, damaged_item=value.order.damaged_item)
            match await ctx.run_child(pack_order, pack_in):
                case perennial.Completed():
                    pass
                case perennial.NotCompleted(perennial.EndJoinNotMet()):
                    return perennial.Err(PackFailed(order_id=order_id))
                case perennial.NotCompleted() as failure:
                    return failure
            match await ctx.wait(Approved.arrival(match_key=order_id), until=APPROVAL_WINDOW):
                case perennial.SignalReceived(payload=Approved(approver=approver)):
                    pass
                case perennial.TimeReached():
                    return perennial.Err(ApprovalExpired(order_id=order_id))
            match await ctx.run_step(ship_order, ShipIn(order_id=order_id, approver=approver)):
                case perennial.Completed(shipment):
                    return perennial.Ok(shipment)
                case perennial.NotCompleted() as failure:
                    return failure

                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
    check_batch = Batch(batch_id='check', orders=(Order(order_id='check', items=('a',), damaged_item=None),))

    @perennial.graph(
        'cmp01_fulfil_batch', version=1, execution=plan.graph.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(check_batch,),
    )
    def fulfil_batch(g: perennial.GraphBuilder, batch: Batch) -> perennial.GraphEnd[BatchReport]:
        price = g.task('price', price_batch, PriceIn(batch_id=batch.batch_id))
        orders = [
            g.child(
                f'order_{order.order_id}', fulfil_order, OrderIn(order=order, prices=price.value()),
                waits_for=perennial.AllOf(price),
            )
            for order in batch.orders
        ]
        report = g.task(
            'report', summarize,
            SummaryIn(
                batch_id=batch.batch_id, order_ids=tuple(o.order_id for o in batch.orders),
                outcomes=perennial.outcomes_of(orders),
            ),
            waits_for=perennial.AllOf(*[node.ended() for node in orders]),
        )
        return g.end(output=report, completes_when=perennial.AllOf(report))

    definitions = perennial.Definitions(
        tasks=(price_batch, reserve_stock, pack_item, seal_box, ship_order, summarize),
        workflows=(fulfil_batch, fulfil_order, pack_order),
    )
    return Program(
        plan=plan, definitions=definitions, fulfil_batch=fulfil_batch, fulfil_order=fulfil_order,
        pack_order=pack_order, price_batch=price_batch, pack_item=pack_item, seal_box=seal_box,
        reserve_stock=reserve_stock, ship_order=ship_order, summarize=summarize,
    )


SEATS_PER_SHARED_PROCESS: Final = 8
"""Seats of each shared child: room for every pack body of the batch (8) at once."""
ISOLATED_PROCESSES: Final = 4


def _app(plan: Plan) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'cmp01-{plan.label}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(plan).definitions, worker)


def _blocking_app(plan: Plan) -> perennial.Perennial:
    worker = mixed_worker(f'cmp01-{plan.label}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return blocking_worker_app(program(plan).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial | perennial.Perennial:
    """`app_<plan>`: the async worker app (the command and serve_async entries); `blocking_app_<plan>`: the blocking
    worker app (the serve_blocking entry). Plans: isolated, shared_async, shared_thread, mixed."""
    for plan in PLANS:
        if name == f'app_{plan.label}':
            return _app(plan)
        if name == f'blocking_app_{plan.label}':
            return _blocking_app(plan)
    raise AttributeError(name)
