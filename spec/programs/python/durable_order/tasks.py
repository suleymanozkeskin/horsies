"""Tasks used as steps of process_order: reserve_stock, release_stock, ship_order, refund_payment."""

from datetime import timedelta

import perennial
from perennial import (
    PROCESS_LOSS_CODES,
    AsyncAttempt,
    Err,
    Execution,
    Ok,
    Retention,
    Retry,
    TaskResult,
)

from .clients import inventory_client, payment_client, shipping_client
from .domain import (
    RefundPaymentInput,
    RefundRecord,
    ReleaseStockInput,
    ReserveStockInput,
    ShipmentRecord,
    ShipOrderInput,
    StockReservation,
)
from .shared import ORDERS, CarrierRejected, OutOfStock

# The outside services deduplicate by the operation key, and the key is the same in every attempt.
PROCESS_LOSS_RETRY = Retry.exponential(
    max_attempts=3,
    base=timedelta(seconds=1),
    max_delay=timedelta(seconds=30),
    jitter_pct=20,
    on=PROCESS_LOSS_CODES,
)


@perennial.task(
    "reserve_stock",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=ORDERS,
    retry=PROCESS_LOSS_RETRY,
    retention=Retention.days(30),
    cancel_grace=timedelta(seconds=2),
)
async def reserve_stock(attempt: AsyncAttempt, input: ReserveStockInput) -> TaskResult[StockReservation, OutOfStock]:
    outcome = await inventory_client.reserve(
        order_id=input.order_id,
        sku=input.sku,
        quantity=input.quantity,
        idempotency_key=attempt.operation_key,
    )
    if outcome.out_of_stock:
        return Err(OutOfStock(sku=input.sku, available=outcome.available))
    return Ok(StockReservation(reservation_id=outcome.reservation_id))


@perennial.task(
    "release_stock",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=ORDERS,
    retry=PROCESS_LOSS_RETRY,
    retention=Retention.days(30),
    cancel_grace=timedelta(seconds=2),
)
async def release_stock(attempt: AsyncAttempt, input: ReleaseStockInput) -> TaskResult[None]:
    await inventory_client.release(
        reservation_id=input.reservation_id,
        reason=input.reason,
        idempotency_key=attempt.operation_key,
    )
    return Ok(None)


@perennial.task(
    "ship_order",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=ORDERS,
    retry=PROCESS_LOSS_RETRY,
    retention=Retention.days(30),
    cancel_grace=timedelta(seconds=2),
)
async def ship_order(attempt: AsyncAttempt, input: ShipOrderInput) -> TaskResult[ShipmentRecord, CarrierRejected]:
    outcome = await shipping_client.create_shipment(
        order_id=input.order_id,
        reservation_id=input.reservation_id,
        address=input.shipping_address,
        idempotency_key=attempt.operation_key,
    )
    if outcome.rejected:
        return Err(CarrierRejected(reason=outcome.reason))
    return Ok(ShipmentRecord(order_id=input.order_id, tracking_number=outcome.tracking_number))


@perennial.task(
    "refund_payment",
    execution=Execution.SHARED,
    timeout=timedelta(seconds=30),
    queue=ORDERS,
    retry=PROCESS_LOSS_RETRY,
    retention=Retention.days(30),
    cancel_grace=timedelta(seconds=2),
)
async def refund_payment(attempt: AsyncAttempt, input: RefundPaymentInput) -> TaskResult[RefundRecord]:
    refund_id = await payment_client.refund(
        payment_id=input.payment_id,
        amount_cents=input.amount_cents,
        reason=input.reason,
        idempotency_key=attempt.operation_key,
    )
    return Ok(RefundRecord(refund_id=refund_id))
