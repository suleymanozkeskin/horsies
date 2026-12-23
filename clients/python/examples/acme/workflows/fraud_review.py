# clients/python/examples/acme/workflows/fraud_review.py
"""The fraud review: a durable function that guards a refund.

    reconcile_payments
        completed       -> refund_payment
        declared error  -> wait for `RefundDecision`
                             refund      -> refund_payment
                             refuse      -> ends with `RefundRefused`
                             no decision -> ends with `RefundDecisionExpired`

A refund moves money. When the reconciliation returns an error, a person
decides, and no money moves without that decision.

`reconcile_payments` has one declared error, `StoreUnavailable`. So a run waits
only when the reconciliation cannot read the database.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum

import horsies
from horsies import (
    Completed,
    Err,
    Execution,
    First,
    NotCompleted,
    Ok,
    Signal,
    SignalReceived,
    TimeReached,
    WorkflowContext,
    WorkflowResult,
)

from .. import tuning
from ..domain import (
    FraudReviewError,
    OrderNotFound,
    PaymentRefund,
    RefundDecisionExpired,
    RefundRefused,
    StoreUnavailable,
)
from ..tasks.payments import (
    PaymentInput,
    ReconcilePaymentsInput,
    reconcile_payments,
    refund_payment,
)
from . import REVIEW_STAGE, WORKFLOW_DEADLINE, ReviewStage


@dataclass(frozen=True)
class DisputeParams:
    order_id: str
    amount_cents: int


class RefundChoice(Enum):
    """What a person does with a disputed order."""

    REFUND = 'refund'
    REFUSE = 'refuse'


@horsies.signal('refund_decision', buffer_limit=1)
@dataclass(frozen=True)
class RefundDecision(Signal):
    """The decision about one refund. A run takes one."""

    choice: RefundChoice


@horsies.durable_function(
    'fraud_review',
    version=1,
    execution=Execution.SHARED,
    deadline=WORKFLOW_DEADLINE,
    signals=(RefundDecision,),
    published=(REVIEW_STAGE,),
)
def fraud_review(
    ctx: WorkflowContext,
    params: DisputeParams,
) -> WorkflowResult[PaymentRefund, FraudReviewError]:
    """Check the payments, then refund the disputed order."""
    order_id = params.order_id
    window = ReconcilePaymentsInput(window=f'dispute-{order_id}')
    match ctx.run_step(reconcile_payments, window):
        case Completed():
            pass
        case NotCompleted() as failure:
            return failure
        case StoreUnavailable():
            ctx.publish(REVIEW_STAGE, ReviewStage.WAITING_FOR_PERSON)
            match ctx.wait_first(
                RefundDecision.arrival(), until=tuning.HUMAN_DECISION_TIMEOUT,
            ):
                case First(SignalReceived(payload=RefundDecision(choice=choice))):
                    ctx.publish(REVIEW_STAGE, ReviewStage.DECIDED)
                    match choice:
                        case RefundChoice.REFUND:
                            pass
                        case RefundChoice.REFUSE:
                            return Err(RefundRefused(order_id=order_id))
                case TimeReached():
                    return Err(RefundDecisionExpired(order_id=order_id))

    payment = PaymentInput(order_id=order_id, amount_cents=params.amount_cents)
    match ctx.run_step(refund_payment, payment):
        case Completed(refund):
            return Ok(refund)
        case NotCompleted() as failure:
            return failure
        case OrderNotFound() | StoreUnavailable() as declared:
            return Err(declared)
