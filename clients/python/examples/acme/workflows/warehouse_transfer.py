# clients/python/examples/acme/workflows/warehouse_transfer.py
"""Move stock between sites.

    allocate_warehouse -> release_stock

Pick the warehouse to draw from, then hand the units back to available stock.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd

from ..domain import StockRelease
from ..tasks.inventory import ReleaseStockInput, release_stock
from ..tasks.orders import AllocateWarehouseInput, allocate_warehouse
from . import WORKFLOW_DEADLINE


@dataclass(frozen=True)
class TransferParams:
    sku: str
    quantity: int


_CHECK_PARAMS: Final[TransferParams] = TransferParams(sku='ACME-SKU-0001', quantity=5)


@perennial.graph(
    'warehouse_transfer',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
    check_inputs=(_CHECK_PARAMS,),
)
def warehouse_transfer(
    g: GraphBuilder,
    params: TransferParams,
) -> GraphEnd[StockRelease]:
    """Transfer units of one SKU."""
    allocate = g.task(
        'allocate_warehouse',
        allocate_warehouse,
        AllocateWarehouseInput(sku=params.sku, quantity=params.quantity),
    )
    release = g.task(
        'release_stock',
        release_stock,
        ReleaseStockInput(sku=params.sku, quantity=params.quantity),
        waits_for=AllOf(allocate),
    )
    return g.end(output=release, completes_when=AllOf(release))
