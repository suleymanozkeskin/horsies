# clients/python/examples/acme/workflows/fraud_review.py
"""Reconcile first, then refund a disputed order.

    reconcile_payments -> refund_payment

The refund moves money, so it waits for the reconciliation to complete. When
the reconciliation fails, the refund is skipped and no money moves.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import horsies
from horsies import AllOf, Execution, GraphBuilder, GraphEnd

from ..domain import PaymentRefund
from ..tasks.payments import (
    PaymentInput,
    ReconcilePaymentsInput,
    reconcile_payments,
    refund_payment,
)
from . import GRAPH_DEADLINE


@dataclass(frozen=True)
class DisputeParams:
    order_id: str
    amount_cents: int


_CHECK_PARAMS: Final[DisputeParams] = DisputeParams(
    order_id='ACME-CHECK-0001', amount_cents=4_900,
)


@horsies.graph(
    'fraud_review',
    version=1,
    execution=Execution.SHARED,
    deadline=GRAPH_DEADLINE,
    check_inputs=(_CHECK_PARAMS,),
)
def fraud_review(g: GraphBuilder, params: DisputeParams) -> GraphEnd[PaymentRefund]:
    """Check the payments, then refund the disputed order."""
    reconcile = g.task(
        'reconcile_payments',
        reconcile_payments,
        ReconcilePaymentsInput(window=f'dispute-{params.order_id}'),
    )
    refund = g.task(
        'refund_payment',
        refund_payment,
        PaymentInput(order_id=params.order_id, amount_cents=params.amount_cents),
        waits_for=AllOf(reconcile),
    )
    return g.end(output=refund, completes_when=AllOf(refund))
