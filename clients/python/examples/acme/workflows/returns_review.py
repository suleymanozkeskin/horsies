# clients/python/examples/acme/workflows/returns_review.py
"""The returns graph: receive, inspect, then restock or write off.

    receive_return -> inspect_item -> restock_or_writeoff

A damaged item fails `inspect_item` with `DamagedItem`. The settle node waits
for the inspection to end, not to complete, so it runs and writes the item
off. The run completes when the settle node completes.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import horsies
from horsies import AllOf, Execution, GraphBuilder, GraphEnd

from ..domain import RestockDecision
from ..tasks.returns import (
    InspectItemInput,
    ReceiveReturnInput,
    RestockOrWriteoffInput,
    inspect_item,
    receive_return,
    restock_or_writeoff,
)
from . import GRAPH_DEADLINE


@dataclass(frozen=True)
class ReturnsParams:
    return_id: str
    order_id: str
    sku: str
    quantity: int


_CHECK_PARAMS: Final[ReturnsParams] = ReturnsParams(
    return_id='RET-CHECK', order_id='ACME-CHECK-0001', sku='ACME-SKU-0001', quantity=1,
)


@horsies.graph(
    'returns_review',
    version=1,
    execution=Execution.SHARED,
    deadline=GRAPH_DEADLINE,
    check_inputs=(_CHECK_PARAMS,),
)
def returns_review(g: GraphBuilder, params: ReturnsParams) -> GraphEnd[RestockDecision]:
    """Settle one return. The output says where the item went."""
    receive = g.task(
        'receive_return',
        receive_return,
        ReceiveReturnInput(
            return_id=params.return_id,
            order_id=params.order_id,
            sku=params.sku,
            quantity=params.quantity,
        ),
    )
    inspect = g.task(
        'inspect_item',
        inspect_item,
        InspectItemInput(return_id=params.return_id),
        waits_for=AllOf(receive),
    )
    settle = g.task(
        'restock_or_writeoff',
        restock_or_writeoff,
        RestockOrWriteoffInput(return_id=params.return_id, inspection=inspect.outcome()),
        waits_for=AllOf(inspect.ended()),
    )
    return g.end(output=settle, completes_when=AllOf(settle))
