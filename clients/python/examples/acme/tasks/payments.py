# clients/python/examples/acme/tasks/payments.py
"""Card authorization, capture, refund and reconciliation.

`PspUnavailable` is operational: the provider is unreachable, and the retry
policy waits longer before each new attempt. `CardDeclined` is domain: no
retry. The draw is a stable hash of the order id, so a declined payment
declines again.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass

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
    AuthorizeError,
    CaptureError,
    CardDeclined,
    DependencyNotCompleted,
    OrderNotFound,
    PaymentAlreadyCaptured,
    PaymentAuthorization,
    PaymentCapture,
    PaymentIntent,
    PaymentRefund,
    PspUnavailable,
    ReconciliationReport,
    StoreUnavailable,
)
from ..queues import QUEUE_PAYMENTS
from . import (
    CRASH_RETRY,
    ISOLATED_TASK_TIMEOUT,
    SHARED_TASK_TIMEOUT,
    compensate_failed_order,
    doubling_retry_on,
    store_failure,
)


def _stored_authorization(
    order_id: str,
    attempt_number: int,
) -> TaskResult[PaymentAuthorization, AuthorizeError] | None:
    """The hold that this order already has, as a replay. None when absent.

    A task can run twice: a child can die after its work and before its
    result. The recorded hold keeps the second run from a second charge.
    """
    match store.find_payment(order_id, 'authorization'):
        case Err(error):
            return store_failure(error)
        case Ok(payment):
            if payment is None:
                return None
            return Ok(
                PaymentAuthorization(
                    order_id=payment.order_id,
                    authorization_id=payment.payment_id,
                    amount_cents=payment.amount_cents,
                    psp_reference=payment.psp_reference,
                    attempt=attempt_number,
                    replayed=True,
                ),
            )


@dataclass(frozen=True)
class PaymentInput:
    order_id: str
    amount_cents: int


@horsies.task(
    'authorize_payment',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_PAYMENTS,
    retry=doubling_retry_on(
        tuning.PSP_RETRY_BASE_SECONDS,
        tuning.PSP_MAX_RETRIES,
        PspUnavailable,
    ),
)
def authorize_payment(
    attempt: Attempt,
    input: PaymentInput,
) -> TaskResult[PaymentAuthorization, AuthorizeError]:
    """Place a hold on the customer's card."""
    order_id = input.order_id
    match store.count_authorization_attempt(order_id):
        case Err(error):
            return store_failure(error)
        case Ok(counted):
            if counted is None:
                return Err(OrderNotFound(order_id=order_id))
            number = counted

    replay = _stored_authorization(order_id, number)
    if replay is not None:
        return replay

    simulate.perform(tuning.AUTHORIZE_PAYMENT_WORK, order_id, 'authorize')

    if simulate.draw(tuning.CARD_DECLINE_RATE, order_id, 'card'):
        compensate_failed_order(order_id)
        return Err(
            CardDeclined(
                order_id=order_id,
                amount_cents=input.amount_cents,
                attempt=number,
            ),
        )

    provider_down = simulate.draw(tuning.PSP_UNAVAILABLE_RATE, order_id, 'psp')
    if provider_down and number <= tuning.PSP_FAILING_ATTEMPTS:
        return Err(PspUnavailable(order_id=order_id, attempt=number))

    psp_reference = f'psp_{uuid.uuid4().hex[:12]}'
    match store.record_payment(
        order_id, 'authorization', input.amount_cents, psp_reference,
    ):
        case Err(error):
            return store_failure(error)
        case Ok(payment):
            if payment is not None:
                return Ok(
                    PaymentAuthorization(
                        order_id=order_id,
                        authorization_id=payment.payment_id,
                        amount_cents=input.amount_cents,
                        psp_reference=psp_reference,
                        attempt=number,
                        replayed=False,
                    ),
                )

    concurrent = _stored_authorization(order_id, number)
    if concurrent is not None:
        return concurrent
    return Err(
        StoreUnavailable(
            operation='record_payment',
            detail='the insert conflicted and no authorization row was found',
        ),
    )


@dataclass(frozen=True)
class CapturePaymentInput:
    order_id: str
    authorization: NodeOutcome[PaymentAuthorization, AuthorizeError]


@horsies.task(
    'capture_payment',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_PAYMENTS,
    retry=CRASH_RETRY,
)
def capture_payment(
    attempt: Attempt,
    input: CapturePaymentInput,
) -> TaskResult[PaymentCapture, CaptureError]:
    """Settle the hold that the authorization node produced."""
    match input.authorization:
        case Completed(hold):
            return _capture_hold(input.order_id, hold)
        case NotCompleted() | NodeNotEnded():
            return Err(DependencyNotCompleted(node='authorize_payment'))
        case Error() as declared:
            return Err(declared)


def _capture_hold(
    order_id: str,
    hold: PaymentAuthorization,
) -> TaskResult[PaymentCapture, CaptureError]:
    """Record the capture of `hold` and mark the order captured."""
    match store.find_payment(order_id, 'capture'):
        case Err(error):
            return store_failure(error)
        case Ok(existing):
            if existing is not None:
                return _capture_of(existing, hold)

    simulate.perform(tuning.CAPTURE_PAYMENT_WORK, order_id, 'capture')

    match store.record_payment(order_id, 'capture', hold.amount_cents, hold.psp_reference):
        case Err(error):
            return store_failure(error)
        case Ok(payment):
            if payment is None:
                return Err(PaymentAlreadyCaptured(order_id=order_id))
            capture = payment

    match store.set_order_status(order_id, 'captured'):
        case Err(error):
            return store_failure(error)
        case Ok(_):
            return Ok(
                PaymentCapture(
                    order_id=order_id,
                    capture_id=capture.payment_id,
                    authorization_id=hold.authorization_id,
                    amount_cents=capture.amount_cents,
                    replayed=False,
                ),
            )


def _capture_of(
    existing: PaymentIntent,
    hold: PaymentAuthorization,
) -> TaskResult[PaymentCapture, CaptureError]:
    """A recorded capture as a replay, or a refusal of a different one.

    The unique constraint on (order_id, kind) stops a double capture. This
    decides whether the row that blocked the insert is an earlier run of this
    task or another settlement.
    """
    if existing.psp_reference != hold.psp_reference:
        return Err(PaymentAlreadyCaptured(order_id=existing.order_id))
    return Ok(
        PaymentCapture(
            order_id=existing.order_id,
            capture_id=existing.payment_id,
            authorization_id=hold.authorization_id,
            amount_cents=existing.amount_cents,
            replayed=True,
        ),
    )


@horsies.task(
    'refund_payment',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_PAYMENTS,
    retry=CRASH_RETRY,
)
def refund_payment(
    attempt: Attempt,
    input: PaymentInput,
) -> TaskResult[PaymentRefund, OrderNotFound | StoreUnavailable]:
    """Return money for a disputed order."""
    match store.find_payment(input.order_id, 'capture'):
        case Err(error):
            return store_failure(error)
        case Ok(capture):
            if capture is None:
                return Err(OrderNotFound(order_id=input.order_id))

    simulate.perform(tuning.REFUND_PAYMENT_WORK, input.order_id, 'refund')

    match store.record_payment(
        input.order_id, 'refund', input.amount_cents, capture.psp_reference,
    ):
        case Err(error):
            return store_failure(error)
        case Ok(refund):
            if refund is None:
                return _stored_refund(input.order_id)
            return Ok(
                PaymentRefund(
                    order_id=input.order_id,
                    refund_id=refund.payment_id,
                    amount_cents=refund.amount_cents,
                ),
            )


def _stored_refund(
    order_id: str,
) -> TaskResult[PaymentRefund, OrderNotFound | StoreUnavailable]:
    """The refund that an earlier run of this task recorded."""
    match store.find_payment(order_id, 'refund'):
        case Err(error):
            return store_failure(error)
        case Ok(refund):
            if refund is None:
                return Err(
                    StoreUnavailable(
                        operation='record_payment',
                        detail='the insert conflicted and no refund row was found',
                    ),
                )
            return Ok(
                PaymentRefund(
                    order_id=order_id,
                    refund_id=refund.payment_id,
                    amount_cents=refund.amount_cents,
                ),
            )


@dataclass(frozen=True)
class ReconcilePaymentsInput:
    window: str


@horsies.task(
    'reconcile_payments',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_PAYMENTS,
    retry=CRASH_RETRY,
)
def reconcile_payments(
    attempt: Attempt,
    input: ReconcilePaymentsInput,
) -> TaskResult[ReconciliationReport, StoreUnavailable]:
    """Compare authorizations with captures."""
    simulate.perform(tuning.RECONCILE_PAYMENTS_WORK, input.window, 'reconcile')

    match store.payment_reconciliation():
        case Err(error):
            return store_failure(error)
        case Ok((authorizations, captures, unmatched)):
            return Ok(
                ReconciliationReport(
                    authorizations=authorizations,
                    captures=captures,
                    unmatched=unmatched,
                ),
            )
