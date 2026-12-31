# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario WRK-01: the CMP-01 batch program without its pack gate, served by every worker entry.

The program has the same shapes and ledger effects as CMP-01: price the batch (one retry on PricingBusy), one durable
order per order (reserve, pack child graph, approval wait, ship), and summarize. A damaged item makes its child graph
end EndJoinNotMet and its order end with PackFailed. Every task body also records its process facts (pid, parent pid,
interpreter dev mode and warning options) in the process-fact table.

`app_<mode>` is the async worker app (the command and `app.serve()` entries); `blocking_app_<mode>` is the blocking
worker app (`Perennial.serve()`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from typing import Any

import perennial
from tests.e2e.scenarios import helpers_k, ledger
from tests.e2e.scenarios.programs.common import (
    BODY_TIMEOUT,
    LOSS_CODES,
    RETRY_DELAY,
    Mode,
    blocking_worker_app,
    facts_of,
    mixed_worker,
    worker_app,
)
from tests.e2e.scenarios.programs.fulfilment import (
    APPROVAL_WINDOW,
    UNIT_PRICE_CENTS,
    WORKFLOW_DEADLINE,
    ApprovalExpired,
    Approved,
    Batch,
    BatchReport,
    ItemDamaged,
    Order,
    OrderError,
    OrderIn,
    PackFailed,
    PackIn,
    PackItemIn,
    Packed,
    PackedItem,
    PriceIn,
    Prices,
    PricingBusy,
    ReserveIn,
    Reservation,
    SealIn,
    ShipIn,
    Shipment,
    SummaryIn,
    report_of,
)

ISOLATED_PROCESSES = 4
SEATS_PER_SHARED_PROCESS = 8


@dataclass(frozen=True)
class Program:
    mode: Mode
    definitions: perennial.Definitions
    fulfil_batch: perennial.Graph[Batch, BatchReport]
    fulfil_order: perennial.DurableFunction[OrderIn, Shipment, OrderError]
    pack_order: perennial.Graph[PackIn, Packed]
    price_batch: perennial.Task[PriceIn, Prices, PricingBusy]
    pack_item: perennial.Task[PackItemIn, PackedItem, ItemDamaged]
    reserve_stock: perennial.Task[ReserveIn, Reservation, Any]
    seal_box: perennial.Task[SealIn, Packed, Any]
    ship_order: perennial.Task[ShipIn, Shipment, Any]
    summarize: perennial.Task[SummaryIn, BatchReport, Any]


def _tasks(mode: Mode) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    execution = mode.execution
    price_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(PricingBusy,))
    pack_retry = perennial.Retry.fixed(max_attempts=3, delay=RETRY_DELAY, on=LOSS_CODES)
    tasks: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    if mode.blocking:

        @perennial.task('wrk01_price_batch', execution=execution, timeout=BODY_TIMEOUT, retry=price_retry)
        def price_batch(attempt: perennial.Attempt, value: PriceIn) -> perennial.TaskResult[Prices, PricingBusy]:
            facts = facts_of(attempt)
            ledger.record_start('price', value.batch_id, facts)
            helpers_k.record_process('price', value.batch_id)
            if attempt.number == 1:
                return perennial.Err(PricingBusy(batch_id=value.batch_id))
            ledger.apply_effect('price', value.batch_id, facts)
            return perennial.Ok(Prices(batch_id=value.batch_id, unit_cents=UNIT_PRICE_CENTS))

        @perennial.task('wrk01_reserve_stock', execution=execution, timeout=BODY_TIMEOUT)
        def reserve_stock(attempt: perennial.Attempt, value: ReserveIn) -> perennial.TaskResult[Reservation]:
            facts = facts_of(attempt)
            ledger.record_start('reserve', value.order_id, facts)
            helpers_k.record_process('reserve', value.order_id)
            ledger.apply_effect('reserve', value.order_id, facts)
            return perennial.Ok(Reservation(order_id=value.order_id))

        @perennial.task('wrk01_pack_item', execution=execution, timeout=BODY_TIMEOUT, retry=pack_retry)
        def pack_item(attempt: perennial.Attempt, value: PackItemIn) -> perennial.TaskResult[PackedItem, ItemDamaged]:
            key = f'{value.order_id}:{value.item}'
            facts = facts_of(attempt)
            ledger.record_start('pack', key, facts)
            helpers_k.record_process('pack', key)
            if value.damaged:
                return perennial.Err(ItemDamaged(item=value.item))
            ledger.apply_effect('pack', key, facts)
            return perennial.Ok(PackedItem(order_id=value.order_id, item=value.item))

        @perennial.task('wrk01_seal_box', execution=execution, timeout=BODY_TIMEOUT)
        def seal_box(attempt: perennial.Attempt, value: SealIn) -> perennial.TaskResult[Packed]:
            facts = facts_of(attempt)
            ledger.record_start('seal', value.order_id, facts)
            helpers_k.record_process('seal', value.order_id)
            ledger.apply_effect('seal', value.order_id, facts)
            return perennial.Ok(Packed(order_id=value.order_id, items=tuple(p.item for p in value.packed)))

        @perennial.task('wrk01_ship_order', execution=execution, timeout=BODY_TIMEOUT)
        def ship_order(attempt: perennial.Attempt, value: ShipIn) -> perennial.TaskResult[Shipment]:
            facts = facts_of(attempt)
            ledger.record_start('ship', value.order_id, facts)
            helpers_k.record_process('ship', value.order_id)
            ledger.apply_effect('ship', value.order_id, facts)
            return perennial.Ok(Shipment(order_id=value.order_id, approver=value.approver))

        @perennial.task('wrk01_summarize', execution=execution, timeout=BODY_TIMEOUT)
        def summarize(attempt: perennial.Attempt, value: SummaryIn) -> perennial.TaskResult[BatchReport]:
            facts = facts_of(attempt)
            ledger.record_start('summary', value.batch_id, facts)
            helpers_k.record_process('summary', value.batch_id)
            ledger.apply_effect('summary', value.batch_id, facts)
            return perennial.Ok(report_of(value))

    else:

        @perennial.task('wrk01_price_batch', execution=execution, timeout=BODY_TIMEOUT, retry=price_retry)
        async def price_batch(attempt: perennial.AsyncAttempt, value: PriceIn) -> perennial.TaskResult[Prices, PricingBusy]:
            facts = facts_of(attempt)
            await ledger.record_start_async('price', value.batch_id, facts)
            await helpers_k.record_process_async('price', value.batch_id)
            if attempt.number == 1:
                return perennial.Err(PricingBusy(batch_id=value.batch_id))
            await ledger.apply_effect_async('price', value.batch_id, facts)
            return perennial.Ok(Prices(batch_id=value.batch_id, unit_cents=UNIT_PRICE_CENTS))

        @perennial.task('wrk01_reserve_stock', execution=execution, timeout=BODY_TIMEOUT)
        async def reserve_stock(attempt: perennial.AsyncAttempt, value: ReserveIn) -> perennial.TaskResult[Reservation]:
            facts = facts_of(attempt)
            await ledger.record_start_async('reserve', value.order_id, facts)
            await helpers_k.record_process_async('reserve', value.order_id)
            await ledger.apply_effect_async('reserve', value.order_id, facts)
            return perennial.Ok(Reservation(order_id=value.order_id))

        @perennial.task('wrk01_pack_item', execution=execution, timeout=BODY_TIMEOUT, retry=pack_retry)
        async def pack_item(attempt: perennial.AsyncAttempt, value: PackItemIn) -> perennial.TaskResult[PackedItem, ItemDamaged]:
            key = f'{value.order_id}:{value.item}'
            facts = facts_of(attempt)
            await ledger.record_start_async('pack', key, facts)
            await helpers_k.record_process_async('pack', key)
            if value.damaged:
                return perennial.Err(ItemDamaged(item=value.item))
            await ledger.apply_effect_async('pack', key, facts)
            return perennial.Ok(PackedItem(order_id=value.order_id, item=value.item))

        @perennial.task('wrk01_seal_box', execution=execution, timeout=BODY_TIMEOUT)
        async def seal_box(attempt: perennial.AsyncAttempt, value: SealIn) -> perennial.TaskResult[Packed]:
            facts = facts_of(attempt)
            await ledger.record_start_async('seal', value.order_id, facts)
            await helpers_k.record_process_async('seal', value.order_id)
            await ledger.apply_effect_async('seal', value.order_id, facts)
            return perennial.Ok(Packed(order_id=value.order_id, items=tuple(p.item for p in value.packed)))

        @perennial.task('wrk01_ship_order', execution=execution, timeout=BODY_TIMEOUT)
        async def ship_order(attempt: perennial.AsyncAttempt, value: ShipIn) -> perennial.TaskResult[Shipment]:
            facts = facts_of(attempt)
            await ledger.record_start_async('ship', value.order_id, facts)
            await helpers_k.record_process_async('ship', value.order_id)
            await ledger.apply_effect_async('ship', value.order_id, facts)
            return perennial.Ok(Shipment(order_id=value.order_id, approver=value.approver))

        @perennial.task('wrk01_summarize', execution=execution, timeout=BODY_TIMEOUT)
        async def summarize(attempt: perennial.AsyncAttempt, value: SummaryIn) -> perennial.TaskResult[BatchReport]:
            facts = facts_of(attempt)
            await ledger.record_start_async('summary', value.batch_id, facts)
            await helpers_k.record_process_async('summary', value.batch_id)
            await ledger.apply_effect_async('summary', value.batch_id, facts)
            return perennial.Ok(report_of(value))

    tasks.update(
        price_batch=price_batch,
        reserve_stock=reserve_stock,
        pack_item=pack_item,
        seal_box=seal_box,
        ship_order=ship_order,
        summarize=summarize,
    )
    return tasks


@functools.cache
def program(mode: Mode) -> Program:
    steps = _tasks(mode)
    price_batch = steps['price_batch']
    reserve_stock = steps['reserve_stock']
    seal_box = steps['seal_box']
    ship_order = steps['ship_order']
    summarize = steps['summarize']
    pack_item = steps['pack_item']
    execution = mode.execution

    @perennial.graph(
        'wrk01_pack_order', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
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

    if mode.blocking:

        @perennial.durable_function(
            'wrk01_fulfil_order', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Approved,),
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
            'wrk01_fulfil_order', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Approved,),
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
        'wrk01_fulfil_batch', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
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
        mode=mode, definitions=definitions, fulfil_batch=fulfil_batch, fulfil_order=fulfil_order,
        pack_order=pack_order, price_batch=price_batch, pack_item=pack_item, reserve_stock=reserve_stock,
        seal_box=seal_box, ship_order=ship_order, summarize=summarize,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    worker = mixed_worker(f'wrk01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def _blocking_app(mode: Mode) -> perennial.Perennial:
    worker = mixed_worker(f'wrk01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return blocking_worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> perennial.AsyncPerennial | perennial.Perennial:
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
        if name == f'blocking_app_{mode.value}':
            return _blocking_app(mode)
    raise AttributeError(name)
