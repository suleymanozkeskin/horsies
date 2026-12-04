# clients/python/examples/acme/workflows/shipping.py
"""The `shipping` child workflow: book a courier, print the label, seed tracking.

Started as a child graph node inside `order_fulfillment`, which forwards the
courier and express flag as inputs of the builder. The child is a workflow in its own
right — its own run, its own graph, its own node results — and its output
becomes the parent node's result.
"""

from __future__ import annotations

from horsies import (
    OnError,
    TaskNode,
    GraphWorkflowSpec,
)

from .. import tuning
from ..app import app
from ..domain import TrackingSeed
from ..tasks.shipping import book_courier, print_label, tracking_seed


@app.graph_workflow_builder('shipping')
def shipping_workflow(
    *,
    order_id: str,
    courier: str,
    express: bool,
) -> GraphWorkflowSpec[TrackingSeed]:
    """Three sequential nodes, each consuming the previous node's TaskOutcome."""
    book = TaskNode(
        function=book_courier,
        kwargs={'order_id': order_id, 'courier': courier, 'express': express},
        node_id='book_courier',
    )
    label = TaskNode(
        function=print_label,
        kwargs={'order_id': order_id},
        waits_for=[book],
        args_from={'booking': book},
        node_id='print_label',
    )
    seed = TaskNode(
        function=tracking_seed,
        kwargs={'order_id': order_id},
        waits_for=[label],
        args_from={'label': label},
        node_id='tracking_seed',
    )
    return app.graph_workflow(
        nodes=[book, label, seed],
        on_error=OnError.FAIL,
        output=seed,
    )


shipping_workflow.add_check_case(
    order_id='ACME-CHECK-0001',
    courier=tuning.COURIERS[0],
    express=False,
)
