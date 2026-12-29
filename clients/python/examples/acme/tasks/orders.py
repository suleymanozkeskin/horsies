# clients/python/examples/acme/tasks/orders.py
"""Order validation, warehouse work, and invoice rendering.

`generate_invoice` has a short `timeout`. A render that hangs runs past it,
and Perennial stops the isolated child of that task only. Each task that writes
is safe to run again.
"""

from __future__ import annotations

from dataclasses import dataclass

import perennial
from perennial import (
    Attempt,
    Err,
    Execution,
    Ok,
    SentByRun,
    TaskResult,
    WorkflowRunId,
)

from .. import simulate, store, tuning
from ..domain import (
    Invoice,
    OrderNotFound,
    OrderValidation,
    PickPack,
    StoreUnavailable,
    UnknownSku,
    WarehouseAllocation,
)
from ..queues import QUEUE_FULFILLMENT
from . import (
    CRASH_RETRY,
    ISOLATED_TASK_TIMEOUT,
    SHARED_TASK_TIMEOUT,
    store_failure,
)


@dataclass(frozen=True)
class OrderInput:
    order_id: str


@perennial.task(
    'validate_order',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def validate_order(
    attempt: Attempt,
    input: OrderInput,
) -> TaskResult[OrderValidation, OrderNotFound | StoreUnavailable]:
    """Confirm that the stored order is complete before anything is reserved."""
    simulate.perform(tuning.VALIDATE_ORDER_WORK, input.order_id, 'validate')

    match store.get_order(input.order_id):
        case Err(error):
            return store_failure(error)
        case Ok(order):
            if order is None or not order.lines:
                return Err(OrderNotFound(order_id=input.order_id))
            validated = order

    match store.set_order_status(input.order_id, 'validated'):
        case Err(error):
            return store_failure(error)
        case Ok(_):
            return Ok(
                OrderValidation(
                    order_id=input.order_id,
                    line_count=len(validated.lines),
                    total_cents=validated.total_cents,
                ),
            )


def _step_of(attempt: Attempt) -> tuple[str | None, int | None]:
    """The workflow run and step that made this task run, when one did."""
    match attempt.origin:
        case SentByRun(run_id=WorkflowRunId() as run, step=step):
            return run.to_text(), step
        case _:
            return None, None


@perennial.task(
    'pick_pack',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def pick_pack(
    attempt: Attempt,
    input: OrderInput,
) -> TaskResult[PickPack, OrderNotFound | StoreUnavailable]:
    """Pick and pack the order.

    Packing consumes the reservation of each line: the units leave the shelf,
    so `on_hand` and `reserved` both drop. A `consumed` flag per line makes a
    second run safe.
    """
    simulate.perform(tuning.PICK_PACK_WORK, input.order_id, 'pick')

    match store.get_order(input.order_id):
        case Err(error):
            return store_failure(error)
        case Ok(order):
            if order is None:
                return Err(OrderNotFound(order_id=input.order_id))
            units = sum(line.quantity for line in order.lines)

    for line in order.lines:
        match store.consume_line(input.order_id, line.line_no, line.sku, line.quantity):
            case Err(error):
                return store_failure(error)
            case Ok(_):
                pass

    workflow_id, step = _step_of(attempt)
    match store.set_order_status(input.order_id, 'packed'):
        case Err(error):
            return store_failure(error)
        case Ok(_):
            return Ok(
                PickPack(
                    order_id=input.order_id,
                    station=simulate.choice(
                        tuning.PICK_STATIONS, input.order_id, 'station',
                    ),
                    units_picked=units,
                    workflow_id=workflow_id,
                    task_index=step,
                ),
            )


@dataclass(frozen=True)
class AllocateWarehouseInput:
    sku: str
    quantity: int


@perennial.task(
    'allocate_warehouse',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def allocate_warehouse(
    attempt: Attempt,
    input: AllocateWarehouseInput,
) -> TaskResult[WarehouseAllocation, UnknownSku | StoreUnavailable]:
    """Pick the warehouse that a stock transfer draws from."""
    simulate.perform(tuning.ALLOCATE_WAREHOUSE_WORK, input.sku, 'allocate')

    match store.list_catalog():
        case Err(error):
            return store_failure(error)
        case Ok(catalog):
            known = any(entry.product.sku == input.sku for entry in catalog)

    if not known:
        return Err(UnknownSku(sku=input.sku))
    return Ok(
        WarehouseAllocation(
            order_id=f'transfer:{input.sku}',
            warehouse_code=simulate.choice(tuning.WAREHOUSES, input.sku, 'warehouse'),
            distance_km=simulate.integer(20, 1_400, input.sku, 'distance'),
        ),
    )


@perennial.task(
    'generate_invoice',
    execution=Execution.ISOLATED,
    timeout=tuning.INVOICE_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def generate_invoice(
    attempt: Attempt,
    input: OrderInput,
) -> TaskResult[Invoice, OrderNotFound | StoreUnavailable]:
    """Render the invoice.

    A small share of orders reach a render that hangs. The timeout is not in
    the retry policy: the hang belongs to the order, so it would hang again.
    """
    if simulate.draw(tuning.INVOICE_HANG_RATE, input.order_id, 'invoice'):
        simulate.stall(tuning.INVOICE_HANG_MS)

    render_ms = simulate.perform(
        tuning.GENERATE_INVOICE_WORK, input.order_id, 'render',
    )

    match store.get_order(input.order_id):
        case Err(error):
            return store_failure(error)
        case Ok(order):
            if order is None:
                return Err(OrderNotFound(order_id=input.order_id))
            return Ok(
                Invoice(
                    order_id=input.order_id,
                    invoice_number=f'INV-{input.order_id}',
                    total_cents=order.total_cents,
                    render_ms=render_ms,
                ),
            )
