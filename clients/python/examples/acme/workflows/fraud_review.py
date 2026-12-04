# clients/python/examples/acme/workflows/fraud_review.py
"""Reconcile first, refund only if a person says so.

    reconcile_payments -> refund_payment          (OnError.PAUSE)

The second `OnError.PAUSE` workflow, and deliberately a different reason from
`returns_review`. There the pause is a judgement about a physical item; here it
is a guard on an irreversible money movement. If reconciliation cannot be
completed, the run must not proceed to refund on its own — it stops, and
someone decides.

That is the useful property of PAUSE over FAIL: a failed run is over, while a
paused run is still holding its place in the graph, with everything upstream
intact and one instruction away from continuing.
"""

from __future__ import annotations

from typing import Final

from horsies import (
    OnError,
    TaskNode,
    GraphWorkflowSpec,
)

from ..app import app
from ..domain import PaymentRefund
from ..tasks.payments import reconcile_payments, refund_payment


_CHECK_ORDER: Final[str] = 'ACME-CHECK-0001'


@app.graph_workflow_builder('fraud_review')
def build_fraud_review(
    *,
    order_id: str,
    amount_cents: int,
) -> GraphWorkflowSpec[PaymentRefund]:
    """Check the books, then refund a disputed order — with a human gate."""
    reconcile = TaskNode(
        function=reconcile_payments,
        kwargs={'window': f'dispute-{order_id}'},
        node_id='reconcile_payments',
    )
    refund = TaskNode(
        function=refund_payment,
        kwargs={'order_id': order_id, 'amount_cents': amount_cents},
        waits_for=[reconcile],
        node_id='refund_payment',
    )
    return app.graph_workflow(
        nodes=[reconcile, refund],
        on_error=OnError.PAUSE,
        output=refund,
    )


build_fraud_review.add_check_case(order_id=_CHECK_ORDER, amount_cents=4_900)
