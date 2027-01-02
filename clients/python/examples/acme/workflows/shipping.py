# clients/python/examples/acme/workflows/shipping.py
"""The `shipping` child graph: book a courier, print the label, seed tracking.

`order_fulfillment` runs it as one node. The child is a workflow run of its
own, with its own nodes, and its output is the output of that node.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd

from ..domain import TrackingSeed
from ..tasks.shipping import (
    BookCourierInput,
    PrintLabelInput,
    TrackingSeedInput,
    book_courier,
    print_label,
    tracking_seed,
)
from . import WORKFLOW_DEADLINE


@dataclass(frozen=True)
class ShippingParams:
    order_id: str
    courier: str
    express: bool


_CHECK_PARAMS: Final[ShippingParams] = ShippingParams(
    order_id='CHECK-ORDER', courier='fleetline', express=False,
)


@perennial.graph(
    'shipping',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
    check_inputs=(_CHECK_PARAMS,),
)
def shipping(g: GraphBuilder, params: ShippingParams) -> GraphEnd[TrackingSeed]:
    """Ship one order. The output is the tracking code."""
    book = g.task(
        'book_courier',
        book_courier,
        BookCourierInput(
            order_id=params.order_id,
            courier=params.courier,
            express=params.express,
        ),
    )
    label = g.task(
        'print_label',
        print_label,
        PrintLabelInput(order_id=params.order_id, booking=book.outcome()),
        waits_for=AllOf(book),
    )
    tracking = g.task(
        'tracking_seed',
        tracking_seed,
        TrackingSeedInput(order_id=params.order_id, label=label.outcome()),
        waits_for=AllOf(label),
    )
    return g.end(output=tracking, completes_when=AllOf(tracking))
