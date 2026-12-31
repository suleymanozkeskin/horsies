# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-07: the flagship program on the test runtime.

The program of CMP-01 (a graph of durable orders; each order reserves stock, packs through a child graph, waits for a
signal and ships) with one addition: each order writes a row in a database step right after its reservation. Every task
retries a process loss (`LOSS_CODES`), so a crash of the engine ends in the same report whatever the crash point is.
The bodies take no gate: the test runtime runs them in the test process and the test drives the time.

It reuses the value types, the report function and the signal of `programs.fulfilment`; every definition here has its
own name (`flt07_...`). The test process records bodies in the ledger: it sets DATABASE_URL to the scenario database.
"""

from __future__ import annotations

import functools
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, facts_of
from tests.e2e.scenarios.programs.fulfilment import (
    ApprovalExpired,
    Approved,
    Batch,
    BatchReport,
    ItemDamaged,
    Order,
    OrderError,
    OrderIn,
    Packed,
    PackedItem,
    PackFailed,
    PackIn,
    PackItemIn,
    Prices,
    PriceIn,
    PricingBusy,
    Reservation,
    ReserveIn,
    SealIn,
    Shipment,
    ShipIn,
    SummaryIn,
    report_of,
)

DB_ROWS_TABLE: Final = 'public.e2e_db_rows'
"""The table of the database step. It is in the public schema: the test runtime puts the engine in a schema of its own."""
DB_ROWS_SCHEMA: Final = 'CREATE TABLE IF NOT EXISTS public.e2e_db_rows (id bigserial PRIMARY KEY, key text NOT NULL)'
DB_STEP_FACTS: Final = ledger.AttemptFacts(operation_key='dbstep', attempt=0, fencing_token=0)
"""A database step has no attempt facts in its body; the ledger row of its start carries these fixed ones."""
APPROVAL_WINDOW: Final = timedelta(hours=1)
"""The until bound of the approval wait. The test advances the clock in steps of a minute to recover from a crash, so
the window must be far above the sum of the steps."""
WORKFLOW_DEADLINE: Final = timedelta(hours=3)
LOSS_ATTEMPTS: Final = 2
"""Attempts of every task: the first attempt and one retry of a loss. The catalog entry allows one extra attempt per crash."""
PRICE_ATTEMPTS: Final = 3
"""Attempts of the price task: a declared error on attempt 1, a loss, and the attempt that prices."""


@dataclass(frozen=True)
class RowIn:
    order_id: str


@dataclass(frozen=True)
class RowOut:
    order_id: str


@dataclass(frozen=True)
class Program:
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


@functools.cache
def program() -> Program:
    execution = perennial.Execution.SHARED
    price_retry = perennial.Retry.fixed(max_attempts=PRICE_ATTEMPTS, delay=RETRY_DELAY, on=(PricingBusy, *LOSS_CODES))
    loss_retry = perennial.Retry.fixed(max_attempts=LOSS_ATTEMPTS, delay=RETRY_DELAY, on=LOSS_CODES)

    @perennial.task('flt07_price_batch', execution=execution, timeout=BODY_TIMEOUT, retry=price_retry)
    async def price_batch(attempt: perennial.AsyncAttempt, value: PriceIn) -> perennial.TaskResult[Prices, PricingBusy]:
        await ledger.record_start_async('price', value.batch_id, facts_of(attempt))
        if attempt.number == 1:
            return perennial.Err(PricingBusy(batch_id=value.batch_id))
        await ledger.apply_effect_async('price', value.batch_id, facts_of(attempt))
        return perennial.Ok(Prices(batch_id=value.batch_id, unit_cents=500))

    @perennial.task('flt07_reserve_stock', execution=execution, timeout=BODY_TIMEOUT, retry=loss_retry)
    async def reserve_stock(attempt: perennial.AsyncAttempt, value: ReserveIn) -> perennial.TaskResult[Reservation]:
        await ledger.record_start_async('reserve', value.order_id, facts_of(attempt))
        await ledger.apply_effect_async('reserve', value.order_id, facts_of(attempt))
        return perennial.Ok(Reservation(order_id=value.order_id))

    @perennial.task('flt07_pack_item', execution=execution, timeout=BODY_TIMEOUT, retry=loss_retry)
    async def pack_item(attempt: perennial.AsyncAttempt, value: PackItemIn) -> perennial.TaskResult[PackedItem, ItemDamaged]:
        key = f'{value.order_id}:{value.item}'
        await ledger.record_start_async('pack', key, facts_of(attempt))
        if value.damaged:
            return perennial.Err(ItemDamaged(item=value.item))
        await ledger.apply_effect_async('pack', key, facts_of(attempt))
        return perennial.Ok(PackedItem(order_id=value.order_id, item=value.item))

    @perennial.task('flt07_seal_box', execution=execution, timeout=BODY_TIMEOUT, retry=loss_retry)
    async def seal_box(attempt: perennial.AsyncAttempt, value: SealIn) -> perennial.TaskResult[Packed]:
        await ledger.record_start_async('seal', value.order_id, facts_of(attempt))
        await ledger.apply_effect_async('seal', value.order_id, facts_of(attempt))
        return perennial.Ok(Packed(order_id=value.order_id, items=tuple(p.item for p in value.packed)))

    @perennial.task('flt07_ship_order', execution=execution, timeout=BODY_TIMEOUT, retry=loss_retry)
    async def ship_order(attempt: perennial.AsyncAttempt, value: ShipIn) -> perennial.TaskResult[Shipment]:
        await ledger.record_start_async('ship', value.order_id, facts_of(attempt))
        await ledger.apply_effect_async('ship', value.order_id, facts_of(attempt))
        return perennial.Ok(Shipment(order_id=value.order_id, approver=value.approver))

    @perennial.task('flt07_summarize', execution=execution, timeout=BODY_TIMEOUT, retry=loss_retry)
    async def summarize(attempt: perennial.AsyncAttempt, value: SummaryIn) -> perennial.TaskResult[BatchReport]:
        await ledger.record_start_async('summary', value.batch_id, facts_of(attempt))
        await ledger.apply_effect_async('summary', value.batch_id, facts_of(attempt))
        return perennial.Ok(report_of(value))

    @perennial.database_step_task('flt07_record_order_row', timeout=BODY_TIMEOUT, retry=perennial.Retry.none())
    async def record_order_row(tx: perennial.AsyncCallerTransaction, value: RowIn) -> perennial.DatabaseStepResult[RowOut]:
        await ledger.record_start_async('dbstep', value.order_id, DB_STEP_FACTS)
        await tx.connection.execute(f'INSERT INTO {DB_ROWS_TABLE} (key) VALUES ($1)', (value.order_id,))
        return perennial.Ok(RowOut(order_id=value.order_id))

    @perennial.graph(
        'flt07_pack_order', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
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

    @perennial.durable_function(
        'flt07_fulfil_order', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE), signals=(Approved,),
        other_targets=(reserve_stock, ship_order, record_order_row, pack_order),
    )
    async def fulfil_order(ctx: perennial.AsyncWorkflowContext, value: OrderIn) -> perennial.WorkflowResult[Shipment, OrderError]:
        order_id = value.order.order_id
        match await ctx.run_step(reserve_stock, ReserveIn(order_id=order_id)):
            case perennial.Completed():
                pass
            case perennial.NotCompleted() as failure:
                return failure
        match await ctx.run_database_step(record_order_row, RowIn(order_id=order_id)):
            case perennial.Completed():
                pass
            case perennial.NotCompleted() as failure:
                return failure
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

    @perennial.graph(
        'flt07_fulfil_batch', version=1, execution=execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
        check_inputs=(Batch(batch_id='check', orders=(Order(order_id='check', items=('a',), damaged_item=None),)),),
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
        tasks=(price_batch, reserve_stock, pack_item, seal_box, ship_order, summarize, record_order_row),
        workflows=(fulfil_batch, fulfil_order, pack_order),
    )
    return Program(
        definitions=definitions, fulfil_batch=fulfil_batch, fulfil_order=fulfil_order, pack_order=pack_order,
        price_batch=price_batch, pack_item=pack_item, seal_box=seal_box, reserve_stock=reserve_stock,
        ship_order=ship_order, summarize=summarize,
    )
