# clients/python/examples/acme/workflows/seasonal_markdown.py
"""Mark a whole range down, then measure what it did.

    update_price[sku 1..n]  -->  sales_rollup

A fan-out with a real join at the end: every price change is an independent
node, and the rollup waits for all of them under the default `join='all'`. One
SKU that will not reprice stops the measurement, which is correct — a rollup
taken halfway through a markdown is worse than no rollup.

Contrast with `catalog_import`, the other fan-out here: that one has no join
node at all, because its chunks genuinely do not need each other. The shape you
choose is a claim about whether the work is related.
"""

from __future__ import annotations

from typing import Any, Final

from horsies import (
    GraphWorkflowNode,
    OnError,
    TaskNode,
    GraphWorkflowSpec,
)

from ..app import app
from ..domain import SalesRollup
from ..tasks.analytics import sales_rollup
from ..tasks.promotions import update_price


_CHECK_SKUS: Final[list[str]] = [f'ACME-SKU-{index:04d}' for index in range(1, 7)]


@app.graph_workflow_builder('seasonal_markdown')
def build_seasonal_markdown(
    *,
    campaign_id: str,
    skus: list[str],
) -> GraphWorkflowSpec[SalesRollup]:
    """Reprice a range in parallel, then roll up the result."""
    repricings: list[TaskNode[Any] | GraphWorkflowNode[Any]] = [
        TaskNode(
            function=update_price,
            kwargs={'sku': sku, 'campaign_id': campaign_id},
            node_id=f'update_price_{index:02d}',
        )
        for index, sku in enumerate(skus)
    ]
    rollup = TaskNode(
        function=sales_rollup,
        kwargs={'window': f'markdown-{campaign_id}'},
        waits_for=repricings,
        node_id='sales_rollup',
    )
    return app.graph_workflow(
        nodes=[*repricings, rollup],
        on_error=OnError.FAIL,
        output=rollup,
    )


build_seasonal_markdown.add_check_case(campaign_id='MARKDOWN-CHECK', skus=_CHECK_SKUS)
