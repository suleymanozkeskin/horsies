"""Caller for durable_order: keyed start, payment signal, bounded reply wait and order result wait."""

import asyncio
from datetime import timedelta

from perennial import (
    AlreadyStarted,
    AsyncPerennial,
    Cancelled,
    Completed,
    DeadlinePassed,
    DurableRunRef,
    Err,
    FailedOutcomeReturned,
    KeyConflict,
    MaybeKeyedSignaled,
    MaybeKeyedStarted,
    NotCompleted,
    NotRead,
    NotSignaled,
    NotStarted,
    Ok,
    Once,
    Reason,
    Replied,
    ReplyNotComing,
    RunNotFound,
    SignalAwaitingReply,
    Signaled,
    Started,
    StillOpen,
    BuiltInFailure,
)
from perennial.sets import DedupSignalOutcome, KeyedStartOutcome

from .app import build_caller_app
from .domain import OrderInput, PaymentAck, ShipmentRecord
from .shared import OrderOutOfStock, PaymentConfirmed, PaymentExpired, ShippingFailed
from .workflow import process_order

REPLY_WAIT = timedelta(seconds=5)
ORDER_WAIT = timedelta(seconds=10)

type OrderRun = DurableRunRef[OrderInput, ShipmentRecord, OrderOutOfStock | PaymentExpired | ShippingFailed]


def reason_text(reason: Reason) -> str:
    return f"{reason.code}, retry {reason.retry}: {reason.detail}"


def run_of_start(outcome: KeyedStartOutcome[OrderRun]) -> OrderRun:
    """The run that a keyed start names, or the exit that says why it names none."""
    match outcome:
        case Started(run) | AlreadyStarted(run):
            return run
        case KeyConflict(first_run):
            raise SystemExit(f"order key conflict: already used by run {first_run.id.to_text()}")
        case NotStarted(reason):
            raise SystemExit(f"start refused ({reason_text(reason)})")
        case MaybeKeyedStarted() as maybe:
            raise SystemExit(f"start reply lost again ({maybe.reason.code}): run {maybe.run.id.to_text()} may exist")


async def start_order(app: AsyncPerennial, order: OrderInput) -> OrderRun:
    """Starts the order with the key `order-<id>`. A lost reply is repaired once: a keyed start is repaired by the
    same call."""
    key = Once(f"order-{order.order_id}", keep=timedelta(days=7))
    first = await app.start_keyed(process_order, order, key=key)
    match first:
        case MaybeKeyedStarted():
            return run_of_start(await app.start_keyed(process_order, order, key=key))
        case _:
            return run_of_start(first)


def sent_of_signal(
    outcome: DedupSignalOutcome[SignalAwaitingReply[PaymentAck]], run: OrderRun
) -> SignalAwaitingReply[PaymentAck]:
    """The signal that was sent, or the exit that says why none was."""
    match outcome:
        case Signaled(sent):
            return sent
        case NotSignaled(RunNotFound()):
            raise SystemExit(f"order run not found: {run.id.to_text()}")
        case NotSignaled(reason):
            raise SystemExit(f"signal refused ({reason_text(reason)})")
        case MaybeKeyedSignaled(reason):
            raise SystemExit(f"signal reply lost again ({reason.code})")


async def confirm_payment(
    app: AsyncPerennial, order: OrderInput, run: OrderRun, payment_id: str
) -> SignalAwaitingReply[PaymentAck]:
    """Sends the payment signal with a dedup key. A lost reply is repaired once: the same call again."""
    signal = PaymentConfirmed(payment_id=payment_id)
    dedup_key = f"payment-{order.order_id}-{payment_id}"
    first = await app.signal(run, signal, match_key=order.order_id, dedup_key=dedup_key)
    match first:
        case MaybeKeyedSignaled():
            repair = await app.signal(run, signal, match_key=order.order_id, dedup_key=dedup_key)
            return sent_of_signal(repair, run)
        case _:
            return sent_of_signal(first, run)


async def wait_for_reply(app: AsyncPerennial, sent: SignalAwaitingReply[PaymentAck]) -> None:
    match await app.wait_reply(sent, max_wait=REPLY_WAIT):
        case Replied(ack):
            print(f"payment acknowledged for {ack.order_id} at {ack.recorded_at.isoformat()}")
        case StillOpen(state):
            raise SystemExit(f"payment reply timed out; state={state}")
        case ReplyNotComing(cause=cause, receiver_end=receiver_end):
            raise SystemExit(f"no payment reply will come ({cause}, run {receiver_end})")
        case NotRead(reason):
            raise SystemExit(f"wait_reply refused ({reason_text(reason)})")


async def wait_for_order(app: AsyncPerennial, run: OrderRun) -> None:
    match await app.wait(run, max_wait=ORDER_WAIT):
        case Completed(shipment):
            print(f"order {shipment.order_id} shipped: tracking {shipment.tracking_number}")
        case OrderOutOfStock(sku=sku, available=available):
            raise SystemExit(f"order failed: out of stock for {sku} (available={available})")
        case PaymentExpired(order_id=order_id):
            raise SystemExit(f"order {order_id} failed: payment expired")
        case ShippingFailed(reason=reason):
            raise SystemExit(f"order failed: shipping failed ({reason})")
        case NotCompleted(BuiltInFailure(code=code, detail=detail)):
            raise SystemExit(f"order failed ({code}): {detail}")
        case NotCompleted(Cancelled(code=code)):
            raise SystemExit(f"order cancelled: {code}")
        case NotCompleted(DeadlinePassed(code=code)):
            raise SystemExit(f"order deadline passed: {code}")
        case NotCompleted(FailedOutcomeReturned(code=code)):
            raise SystemExit(f"order failed: the body returned a failed outcome ({code})")
        case StillOpen(state):
            raise SystemExit(f"order wait timed out for {run.id.to_text()}; state={state}")
        case NotRead(reason):
            raise SystemExit(f"order wait refused ({reason_text(reason)})")


async def place_and_pay_order(app: AsyncPerennial, order: OrderInput, payment_id: str) -> None:
    run = await start_order(app, order)
    sent = await confirm_payment(app, order, run, payment_id)
    await wait_for_reply(app, sent)
    await wait_for_order(app, run)


async def main() -> None:
    order = OrderInput(
        order_id="ord-1001",
        sku="WIDGET-9",
        quantity=2,
        shipping_address="42 Market St, San Francisco, CA",
        amount_cents=5_900,
    )
    match build_caller_app():
        case Ok(app):
            async with app:
                await place_and_pay_order(app, order, payment_id="pay-7788")
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


if __name__ == "__main__":
    asyncio.run(main())
