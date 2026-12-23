# clients/python/examples/acme/tasks/notify.py
"""Customer notifications.

`send_order_email` waits for the capture to end, not to complete. It runs after
a completed, failed or skipped capture and picks the template from the outcome.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import horsies
from horsies import (
    Attempt,
    Completed,
    Err,
    Error,
    Execution,
    NodeNotEnded,
    NodeOutcome,
    NotCompleted,
    Ok,
    TaskResult,
)

from .. import simulate, store, tuning
from ..domain import (
    AbandonedCartSweep,
    CaptureError,
    DependencyNotCompleted,
    EmailReceipt,
    MarketingBlast,
    OrderNotFound,
    PaymentCapture,
    ShippingNotice,
    StoreUnavailable,
)
from ..queues import QUEUE_NOTIFICATIONS
from . import CRASH_RETRY, SHARED_TASK_TIMEOUT, store_failure

CONFIRMATION_TEMPLATE: Final[str] = 'order-confirmed'
APOLOGY_TEMPLATE: Final[str] = 'order-problem'


@dataclass(frozen=True)
class OrderEmailInput:
    order_id: str
    capture: NodeOutcome[PaymentCapture, CaptureError]


@horsies.task(
    'send_order_email',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_NOTIFICATIONS,
    retry=CRASH_RETRY,
)
def send_order_email(
    attempt: Attempt,
    input: OrderEmailInput,
) -> TaskResult[EmailReceipt, OrderNotFound | StoreUnavailable]:
    """Tell the customer how the order went, in both cases."""
    match store.get_order(input.order_id):
        case Err(error):
            return store_failure(error)
        case Ok(order):
            if order is None:
                return Err(OrderNotFound(order_id=input.order_id))
            recipient = f'{order.customer_id}@customers.acme.invalid'

    simulate.perform(tuning.SEND_ORDER_EMAIL_WORK, input.order_id, 'email')

    # A failed capture is not a failure of this task: the apology went out.
    match input.capture:
        case Completed(_):
            template = CONFIRMATION_TEMPLATE
        case Error() | NotCompleted() | NodeNotEnded():
            template = APOLOGY_TEMPLATE
    return Ok(
        EmailReceipt(
            order_id=input.order_id,
            template=template,
            recipient=recipient,
        ),
    )


@dataclass(frozen=True)
class ShippingSmsInput:
    order_id: str
    tracking_code: str


@horsies.task(
    'send_shipping_sms',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_NOTIFICATIONS,
    retry=CRASH_RETRY,
)
def send_shipping_sms(
    attempt: Attempt,
    input: ShippingSmsInput,
) -> TaskResult[ShippingNotice, OrderNotFound | StoreUnavailable]:
    """Text the customer the tracking code."""
    match store.get_order(input.order_id):
        case Err(error):
            return store_failure(error)
        case Ok(order):
            if order is None:
                return Err(OrderNotFound(order_id=input.order_id))
            number = simulate.integer(1_000_000, 9_999_999, order.customer_id, 'phone')
            recipient = f'+00{number}'

    simulate.perform(tuning.SEND_SHIPPING_SMS_WORK, input.order_id, 'sms')

    return Ok(
        ShippingNotice(
            order_id=input.order_id,
            recipient=recipient,
            tracking_code=input.tracking_code,
        ),
    )


@dataclass(frozen=True)
class MarketingBlastInput:
    segment: str


@horsies.task(
    'marketing_blast',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_NOTIFICATIONS,
    retry=CRASH_RETRY,
)
def marketing_blast(
    attempt: Attempt,
    input: MarketingBlastInput,
) -> TaskResult[MarketingBlast]:
    """Send one segment of a campaign."""
    simulate.perform(tuning.MARKETING_BLAST_WORK, input.segment, 'blast')

    return Ok(
        MarketingBlast(
            segment=input.segment,
            recipients=tuning.MARKETING_SEGMENT_SIZE,
        ),
    )


@dataclass(frozen=True)
class WinbackBlastInput:
    segment: str
    sweep: NodeOutcome[AbandonedCartSweep, StoreUnavailable]


@horsies.task(
    'winback_blast',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_NOTIFICATIONS,
    retry=CRASH_RETRY,
)
def winback_blast(
    attempt: Attempt,
    input: WinbackBlastInput,
) -> TaskResult[MarketingBlast, StoreUnavailable | DependencyNotCompleted]:
    """Mail the carts that a sweep found.

    A failed sweep fails the blast with the error of the sweep. A send with no
    sweep before it uses `marketing_blast`.
    """
    simulate.perform(tuning.MARKETING_BLAST_WORK, input.segment, 'winback')

    match input.sweep:
        case Completed(found):
            return Ok(MarketingBlast(segment=input.segment, recipients=found.swept))
        case NotCompleted() | NodeNotEnded():
            return Err(DependencyNotCompleted(node='abandoned_cart_sweep'))
        case Error() as declared:
            return Err(declared)
