# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario WRK-01: the CMP-01 batch program without its pack gate, served by every worker entry.

The program has the same shapes and ledger effects as CMP-01: price the batch (one retry on PricingBusy), one durable
order per order (reserve, pack child graph, approval wait, ship), and summarize. A damaged item makes its child graph
end EndJoinNotMet and its order end with PackFailed. Every task body also records its process facts (pid, parent pid,
interpreter dev mode and warning options) in the process-fact table.

`app_<mode>` is the async worker app (the command and `app.serve()` entries); `blocking_app_<mode>` is the blocking
worker app (`Horsies.serve()`).
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from typing import Any

import horsies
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
    definitions: horsies.Definitions
    fulfil_batch: horsies.Graph[Batch, BatchReport]
    fulfil_order: horsies.DurableFunction[OrderIn, Shipment, OrderError]
    pack_order: horsies.Graph[PackIn, Packed]
    price_batch: horsies.Task[PriceIn, Prices, PricingBusy]
    pack_item: horsies.Task[PackItemIn, PackedItem, ItemDamaged]
    reserve_stock: horsies.Task[ReserveIn, Reservation, Any]
    seal_box: horsies.Task[SealIn, Packed, Any]
    ship_order: horsies.Task[ShipIn, Shipment, Any]
    summarize: horsies.Task[SummaryIn, BatchReport, Any]


def _tasks(mode: Mode) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    execution = mode.execution
    price_retry = horsies.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(PricingBusy,))
    pack_retry = horsies.Retry.fixed(max_attempts=3, delay=RETRY_DELAY, on=LOSS_CODES)
    tasks: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    if mode.blocking:

        @horsies.task('wrk01_price_batch', execution=execution, timeout=BODY_TIMEOUT, retry=price_retry)
        def price_batch(attempt: horsies.Attempt, value: PriceIn) -> horsies.TaskResult[Prices, PricingBusy]:
            facts = facts_of(attempt)
            ledger.record_start('price', value.batch_id, facts)
            helpers_k.record_process('price', value.batch_id)
            if attempt.number == 1:
                return horsies.Err(PricingBusy(batch_id=value.batch_id))
            ledger.apply_effect('price', value.batch_id, facts)
            return horsies.Ok(Prices(batch_id=value.batch_id, unit_cents=UNIT_PRICE_CENTS))

        @horsies.task('wrk01_reserve_stock', execution=execution, timeout=BODY_TIMEOUT)
        def reserve_stock(attempt: horsies.Attempt, value: ReserveIn) -> horsies.TaskResult[Reservation]:
            facts = facts_of(attempt)
            ledger.record_start('reserve', value.order_id, facts)
            helpers_k.record_process('reserve', value.order_id)
            ledger.apply_effect('reserve', value.order_id, facts)
            return horsies.Ok(Reservation(order_id=value.order_id))

        @horsies.task('wrk01_pack_item', execution=execution, timeout=BODY_TIMEOUT, retry=pack_retry)
        def pack_item(attempt: horsies.Attempt, value: PackItemIn) -> horsies.TaskResult[PackedItem, ItemDamaged]:
            key = f'{value.order_id}:{value.item}'
            facts = facts_of(attempt)
            ledger.record_start('pack', key, facts)
            helpers_k.record_process('pack', key)
            if value.damaged:
                return horsies.Err(ItemDamaged(item=value.item))
            ledger.apply_effect('pack', key, facts)
            return horsies.Ok(PackedItem(order_id=value.order_id, item=value.item))

        @horsies.task('wrk01_seal_box', execution=execution, timeout=BODY_TIMEOUT)
        def seal_box(attempt: horsies.Attempt, value: SealIn) -> horsies.TaskResult[Packed]:
            facts = facts_of(attempt)
            ledger.record_start('seal', value.order_id, facts)
            helpers_k.record_process('seal', value.order_id)
            ledger.apply_effect('seal', value.order_id, facts)
            return horsies.Ok(Packed(order_id=value.order_id, items=tuple(p.item for p in value.packed)))

        @horsies.task('wrk01_ship_order', execution=execution, timeout=BODY_TIMEOUT)
        def ship_order(attempt: horsies.Attempt, value: ShipIn) -> horsies.TaskResult[Shipment]:
            facts = facts_of(attempt)
            ledger.record_start('ship', value.order_id, facts)
            helpers_k.record_process('ship', value.order_id)
            ledger.apply_effect('ship', value.order_id, facts)
            return horsies.Ok(Shipment(order_id=value.order_id, approver=value.approver))

        @horsies.task('wrk01_summarize', execution=execution, timeout=BODY_TIMEOUT)
        def summarize(attempt: horsies.Attempt, value: SummaryIn) -> horsies.TaskResult[BatchReport]:
            facts = facts_of(attempt)
            ledger.record_start('summary', value.batch_id, facts)
            helpers_k.record_process('summary', value.batch_id)
            ledger.apply_effect('summary', value.batch_id, facts)
            return horsies.Ok(report_of(value))

    else:

        @horsies.task('wrk01_price_batch', execution=execution, timeout=BODY_TIMEOUT, retry=price_retry)
        async def price_batch(attempt: horsies.AsyncAttempt, value: PriceIn) -> horsies.TaskResult[Prices, PricingBusy]:
            facts = facts_of(attempt)
            await ledger.record_start_async('price', value.batch_id, facts)
            await helpers_k.record_process_async('price', value.batch_id)
            if attempt.number == 1:
                return horsies.Err(PricingBusy(batch_id=value.batch_id))
            await ledger.apply_effect_async('price', value.batch_id, facts)
            return horsies.Ok(Prices(batch_id=value.batch_id, unit_cents=UNIT_PRICE_CENTS))

        @horsies.task('wrk01_reserve_stock', execution=execution, timeout=BODY_TIMEOUT)
        async def reserve_stock(attempt: horsies.AsyncAttempt, value: ReserveIn) -> horsies.TaskResult[Reservation]:
            facts = facts_of(attempt)
            await ledger.record_start_async('reserve', value.order_id, facts)
            await helpers_k.record_process_async('reserve', value.order_id)
            await ledger.apply_effect_async('reserve', value.order_id, facts)
            return horsies.Ok(Reservation(order_id=value.order_id))

        @horsies.task('wrk01_pack_item', execution=execution, timeout=BODY_TIMEOUT, retry=pack_retry)
        async def pack_item(attempt: horsies.AsyncAttempt, value: PackItemIn) -> horsies.TaskResult[PackedItem, ItemDamaged]:
            key = f'{value.order_id}:{value.item}'
            facts = facts_of(attempt)
            await ledger.record_start_async('pack', key, facts)
            await helpers_k.record_process_async('pack', key)
            if value.damaged:
                return horsies.Err(ItemDamaged(item=value.item))
            await ledger.apply_effect_async('pack', key, facts)
            return horsies.Ok(PackedItem(order_id=value.order_id, item=value.item))

        @horsies.task('wrk01_seal_box', execution=execution, timeout=BODY_TIMEOUT)
        async def seal_box(attempt: horsies.AsyncAttempt, value: SealIn) -> horsies.TaskResult[Packed]:
            facts = facts_of(attempt)
            await ledger.record_start_async('seal', value.order_id, facts)
            await helpers_k.record_process_async('seal', value.order_id)
            await ledger.apply_effect_async('seal', value.order_id, facts)
            return horsies.Ok(Packed(order_id=value.order_id, items=tuple(p.item for p in value.packed)))

        @horsies.task('wrk01_ship_order', execution=execution, timeout=BODY_TIMEOUT)
        async def ship_order(attempt: horsies.AsyncAttempt, value: ShipIn) -> horsies.TaskResult[Shipment]:
            facts = facts_of(attempt)
            await ledger.record_start_async('ship', value.order_id, facts)
            await helpers_k.record_process_async('ship', value.order_id)
            await ledger.apply_effect_async('ship', value.order_id, facts)
            return horsies.Ok(Shipment(order_id=value.order_id, approver=value.approver))

        @horsies.task('wrk01_summarize', execution=execution, timeout=BODY_TIMEOUT)
        async def summarize(attempt: horsies.AsyncAttempt, value: SummaryIn) -> horsies.TaskResult[BatchReport]:
            facts = facts_of(attempt)
            await ledger.record_start_async('summary', value.batch_id, facts)
            await helpers_k.record_process_async('summary', value.batch_id)
            await ledger.apply_effect_async('summary', value.batch_id, facts)
            return horsies.Ok(report_of(value))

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

    @horsies.graph(
        'wrk01_pack_order', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(
            PackIn(order_id='check', items=('a', 'b'), damaged_item=None),
            PackIn(order_id='check', items=('a', 'b'), damaged_item='b'),
        ),
    )
    def pack_order(g: horsies.GraphBuilder, value: PackIn) -> horsies.GraphEnd[Packed]:
        sound = [
            g.task(f'pack_{item}', pack_item, PackItemIn(order_id=value.order_id, item=item, damaged=False))
            for item in value.items
            if item != value.damaged_item
        ]
        damaged = [
            g.task(
                f'pack_{item}', pack_item, PackItemIn(order_id=value.order_id, item=item, damaged=True),
                waits_for=horsies.AllOf(*sound),
            )
            for item in value.items
            if item == value.damaged_item
        ]
        packs = sound + damaged
        seal = g.task(
            'seal', seal_box, SealIn(order_id=value.order_id, packed=horsies.values_of(packs)),
            waits_for=horsies.AllOf(*packs),
        )
        return g.end(output=seal, completes_when=horsies.AllOf(seal))

    if mode.blocking:

        @horsies.durable_function(
            'wrk01_fulfil_order', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Approved,),
        )
        def fulfil_order(ctx: horsies.WorkflowContext, value: OrderIn) -> horsies.WorkflowResult[Shipment, OrderError]:
            order_id = value.order.order_id
            match ctx.run_step(reserve_stock, ReserveIn(order_id=order_id)):
                case horsies.Completed():
                    pass
                case horsies.NotCompleted() as failure:
                    return failure
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            pack_in = PackIn(order_id=order_id, items=value.order.items, damaged_item=value.order.damaged_item)
            match ctx.run_child(pack_order, pack_in):
                case horsies.Completed():
                    pass
                case horsies.NotCompleted(horsies.EndJoinNotMet()):
                    return horsies.Err(PackFailed(order_id=order_id))
                case horsies.NotCompleted() as failure:
                    return failure
            match ctx.wait_first(Approved.arrival(match_key=order_id), until=APPROVAL_WINDOW):
                case horsies.First(horsies.SignalReceived(payload=Approved(approver=approver))):
                    pass
                case horsies.TimeReached():
                    return horsies.Err(ApprovalExpired(order_id=order_id))
            match ctx.run_step(ship_order, ShipIn(order_id=order_id, approver=approver)):
                case horsies.Completed(shipment):
                    return horsies.Ok(shipment)
                case horsies.NotCompleted() as failure:
                    return failure

                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
    else:

        @horsies.durable_function(
            'wrk01_fulfil_order', version=1, execution=execution, deadline=WORKFLOW_DEADLINE, signals=(Approved,),
        )
        async def fulfil_order(ctx: horsies.AsyncWorkflowContext, value: OrderIn) -> horsies.WorkflowResult[Shipment, OrderError]:
            order_id = value.order.order_id
            match await ctx.run_step(reserve_stock, ReserveIn(order_id=order_id)):
                case horsies.Completed():
                    pass
                case horsies.NotCompleted() as failure:
                    return failure
                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
            pack_in = PackIn(order_id=order_id, items=value.order.items, damaged_item=value.order.damaged_item)
            match await ctx.run_child(pack_order, pack_in):
                case horsies.Completed():
                    pass
                case horsies.NotCompleted(horsies.EndJoinNotMet()):
                    return horsies.Err(PackFailed(order_id=order_id))
                case horsies.NotCompleted() as failure:
                    return failure
            match await ctx.wait_first(Approved.arrival(match_key=order_id), until=APPROVAL_WINDOW):
                case horsies.First(horsies.SignalReceived(payload=Approved(approver=approver))):
                    pass
                case horsies.TimeReached():
                    return horsies.Err(ApprovalExpired(order_id=order_id))
            match await ctx.run_step(ship_order, ShipIn(order_id=order_id, approver=approver)):
                case horsies.Completed(shipment):
                    return horsies.Ok(shipment)
                case horsies.NotCompleted() as failure:
                    return failure

                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
    check_batch = Batch(batch_id='check', orders=(Order(order_id='check', items=('a',), damaged_item=None),))

    @horsies.graph(
        'wrk01_fulfil_batch', version=1, execution=execution, deadline=WORKFLOW_DEADLINE,
        check_inputs=(check_batch,),
    )
    def fulfil_batch(g: horsies.GraphBuilder, batch: Batch) -> horsies.GraphEnd[BatchReport]:
        price = g.task('price', price_batch, PriceIn(batch_id=batch.batch_id))
        orders = [
            g.child(
                f'order_{order.order_id}', fulfil_order, OrderIn(order=order, prices=price.value()),
                waits_for=horsies.AllOf(price),
            )
            for order in batch.orders
        ]
        report = g.task(
            'report', summarize,
            SummaryIn(
                batch_id=batch.batch_id, order_ids=tuple(o.order_id for o in batch.orders),
                outcomes=horsies.outcomes_of(orders),
            ),
            waits_for=horsies.AllOf(*[node.ended() for node in orders]),
        )
        return g.end(output=report, completes_when=horsies.AllOf(report))

    definitions = horsies.Definitions(
        tasks=(price_batch, reserve_stock, pack_item, seal_box, ship_order, summarize),
        workflows=(fulfil_batch, fulfil_order, pack_order),
    )
    return Program(
        mode=mode, definitions=definitions, fulfil_batch=fulfil_batch, fulfil_order=fulfil_order,
        pack_order=pack_order, price_batch=price_batch, pack_item=pack_item, reserve_stock=reserve_stock,
        seal_box=seal_box, ship_order=ship_order, summarize=summarize,
    )


def _app(mode: Mode) -> horsies.AsyncHorsies:
    worker = mixed_worker(f'wrk01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return worker_app(program(mode).definitions, worker)


def _blocking_app(mode: Mode) -> horsies.Horsies:
    worker = mixed_worker(f'wrk01-{mode.value}', isolated=ISOLATED_PROCESSES, shared_seats=SEATS_PER_SHARED_PROCESS)
    return blocking_worker_app(program(mode).definitions, worker)


def __getattr__(name: str) -> horsies.AsyncHorsies | horsies.Horsies:
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
        if name == f'blocking_app_{mode.value}':
            return _blocking_app(mode)
    raise AttributeError(name)
