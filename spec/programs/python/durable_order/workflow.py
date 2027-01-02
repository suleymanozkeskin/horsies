"""The process_order durable function: reserve, await payment with reply, cool-off sleep, ship or compensate."""

from datetime import timedelta

import perennial
from perennial import (
    AsyncWorkflowContext,
    Completed,
    Err,
    Execution,
    NotCompleted,
    Ok,
    Retention,
    SignalReceived,
    TimeReached,
    WorkflowResult,
)

from .domain import (
    OrderInput,
    PaymentAck,
    RefundPaymentInput,
    ReleaseStockInput,
    ReserveStockInput,
    ShipmentRecord,
    ShipOrderInput,
)
from .shared import (
    WORKFLOWS,
    CarrierRejected,
    OrderError,
    OrderOutOfStock,
    OutOfStock,
    PaymentConfirmed,
    PaymentExpired,
    ShippingFailed,
)
from .tasks import refund_payment, release_stock, reserve_stock, ship_order

PAYMENT_WINDOW = timedelta(days=3)
COOL_OFF = timedelta(hours=1)


@perennial.durable_function(
    "process_order",
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(days=7)),
    queue=WORKFLOWS,
    retention=Retention.days(90),
    signals=(PaymentConfirmed,),
)
async def process_order(ctx: AsyncWorkflowContext, input: OrderInput) -> WorkflowResult[ShipmentRecord, OrderError]:
    reserve_input = ReserveStockInput(order_id=input.order_id, sku=input.sku, quantity=input.quantity)
    match await ctx.run_step(reserve_stock, reserve_input):
        case Completed(reservation):
            pass
        case OutOfStock(sku=sku, available=available):
            return Err(OrderOutOfStock(sku=sku, available=available))
        case NotCompleted() as failure:
            return failure  # the run ends as failed, and its cause names this step

    match await ctx.wait(PaymentConfirmed.arrival(match_key=input.order_id), until=PAYMENT_WINDOW):
        case SignalReceived(payload=PaymentConfirmed(payment_id=payment_id)) as received:
            ack = PaymentAck(order_id=input.order_id, recorded_at=await ctx.now())
            await ctx.reply(received, ack)
        case TimeReached():
            release_input = ReleaseStockInput(
                reservation_id=reservation.reservation_id,
                reason="payment confirmation timed out",
            )
            released = await ctx.run_step(release_stock, release_input)
            if not isinstance(released, Completed):
                return released
            return Err(PaymentExpired(order_id=input.order_id))

    await ctx.sleep(COOL_OFF)

    ship_input = ShipOrderInput(
        order_id=input.order_id,
        reservation_id=reservation.reservation_id,
        shipping_address=input.shipping_address,
    )
    match await ctx.run_step(ship_order, ship_input):
        case Completed(shipment):
            return Ok(shipment)
        case CarrierRejected(reason=reason):
            return await compensate_shipping(ctx, input, reservation.reservation_id, payment_id, reason)
        case NotCompleted() as failure:
            return failure


async def compensate_shipping(
    ctx: AsyncWorkflowContext, input: OrderInput, reservation_id: str, payment_id: str, reason: str
) -> Err[ShippingFailed] | NotCompleted:
    """The carrier rejected the shipment: release the stock, refund the payment, then end with the shipping error."""
    release_input = ReleaseStockInput(reservation_id=reservation_id, reason=f"carrier rejected: {reason}")
    released = await ctx.run_step(release_stock, release_input)
    if not isinstance(released, Completed):
        return released

    refund_input = RefundPaymentInput(
        payment_id=payment_id,
        amount_cents=input.amount_cents,
        reason=f"carrier rejected: {reason}",
    )
    refunded = await ctx.run_step(refund_payment, refund_input)
    if not isinstance(refunded, Completed):
        return refunded
    return Err(ShippingFailed(reason=reason))
