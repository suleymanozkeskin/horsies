# clients/python/examples/acme/workflows/warehouse_transfer.py
"""Move stock between sites.

    allocate_warehouse -> release_stock

Short on purpose. It exists because stock movement that is not an order needs
somewhere to live, and because `allocate_warehouse` is a real decision — which
site to draw from — that the order path makes implicitly when it reserves.

The release is the second half of a transfer: units held at the source site are
handed back to available stock once the destination has been chosen.
"""

from __future__ import annotations

from typing import Final

from horsies import (
    OnError,
    TaskNode,
    GraphWorkflowSpec,
)

from ..app import app
from ..domain import StockRelease
from ..tasks.inventory import release_stock
from ..tasks.orders import allocate_warehouse


_CHECK_SKU: Final[str] = 'ACME-SKU-0001'


@app.graph_workflow_builder('warehouse_transfer')
def build_warehouse_transfer(
    *,
    sku: str,
    quantity: int,
) -> GraphWorkflowSpec[StockRelease]:
    """Allocate a destination, then free the source's hold."""
    allocate = TaskNode(
        function=allocate_warehouse,
        kwargs={'sku': sku, 'quantity': quantity},
        node_id='allocate_warehouse',
    )
    release = TaskNode(
        function=release_stock,
        kwargs={'sku': sku, 'quantity': quantity},
        waits_for=[allocate],
        node_id='release_stock',
    )
    return app.graph_workflow(
        nodes=[allocate, release],
        on_error=OnError.FAIL,
        output=release,
    )


build_warehouse_transfer.add_check_case(sku=_CHECK_SKU, quantity=5)
