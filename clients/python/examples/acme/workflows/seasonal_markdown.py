# clients/python/examples/acme/workflows/seasonal_markdown.py
"""Mark a range down, then measure the result.

    update_price[sku 1..n]  -->  sales_rollup

Each price change is its own node, and the rollup waits for all of them. One
SKU that does not reprice skips the rollup. `catalog_import` is the other
fan-out: it has no node after its chunks.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd

from ..domain import SalesRollup
from ..tasks.analytics import SalesRollupInput, sales_rollup
from ..tasks.promotions import UpdatePriceInput, update_price
from . import WORKFLOW_DEADLINE


@dataclass(frozen=True)
class MarkdownParams:
    campaign_id: str
    skus: tuple[str, ...]


_CHECK_PARAMS: Final[MarkdownParams] = MarkdownParams(
    campaign_id='MARKDOWN-CHECK',
    skus=tuple(f'ACME-SKU-{index:04d}' for index in range(1, 7)),
)


@perennial.graph(
    'seasonal_markdown',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
    check_inputs=(_CHECK_PARAMS,),
)
def seasonal_markdown(
    g: GraphBuilder,
    params: MarkdownParams,
) -> GraphEnd[SalesRollup]:
    """Reprice a range in parallel, then add up the sales."""
    repricings = [
        g.task(
            f'update_price_{index:02d}',
            update_price,
            UpdatePriceInput(sku=sku, campaign_id=params.campaign_id),
        )
        for index, sku in enumerate(params.skus)
    ]
    rollup = g.task(
        'sales_rollup',
        sales_rollup,
        SalesRollupInput(window=f'markdown-{params.campaign_id}'),
        waits_for=AllOf(*repricings) if repricings else None,
    )
    return g.end(output=rollup, completes_when=AllOf(rollup))
