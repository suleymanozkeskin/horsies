# clients/python/examples/acme/workflows/returns_review.py
"""A returns workflow that pauses itself when it needs a person.

    receive_return -> inspect_item -> restock_or_writeoff

`on_error=OnError.PAUSE` is the whole story. When `inspect_item` reports
`DAMAGED_ITEM`, the workflow does not fail and does not carry on: it goes
PAUSED, no further node is enqueued, and it stays that way until someone
resumes or cancels it from the dashboard.

Resuming runs `restock_or_writeoff`, which is reachable on the damaged branch
only because its node declares `allow_failed_dependencies=AllowFailed.ALL`. It receives the
inspection's `TaskOutcome`, sees the error, and writes the item off. Cancelling
instead leaves the return open — which is also a legitimate answer, and the
reason the decision is a person's.
"""

from __future__ import annotations

from horsies import (
    AllowFailed,
    OnError,
    TaskNode,
    GraphWorkflowSpec,
)

from ..app import app
from ..domain import RestockDecision
from ..tasks.returns import inspect_item, receive_return, restock_or_writeoff


@app.graph_workflow_builder('returns_review')
def build_returns_review(
    *,
    return_id: str,
    order_id: str,
    sku: str,
    quantity: int,
) -> GraphWorkflowSpec[RestockDecision]:
    """One return, inspected and settled — with a pause in the middle."""
    receive = TaskNode(
        function=receive_return,
        kwargs={
            'return_id': return_id,
            'order_id': order_id,
            'sku': sku,
            'quantity': quantity,
        },
        node_id='receive_return',
    )
    inspect = TaskNode(
        function=inspect_item,
        kwargs={'return_id': return_id},
        waits_for=[receive],
        node_id='inspect_item',
    )
    settle = TaskNode(
        function=restock_or_writeoff,
        kwargs={'return_id': return_id},
        waits_for=[inspect],
        args_from={'inspection': inspect},
        allow_failed_dependencies=AllowFailed.ALL,
        node_id='restock_or_writeoff',
    )
    return app.graph_workflow(
        nodes=[receive, inspect, settle],
        on_error=OnError.PAUSE,
        output=settle,
    )


build_returns_review.add_check_case(
    return_id='RET-CHECK',
    order_id='ACME-CHECK-0001',
    sku='ACME-SKU-0001',
    quantity=1,
)
