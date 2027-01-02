# clients/python/examples/acme/workflows/restock.py
"""Three supplier feeds, of which two are enough.

    sync_supplier_feed[atlas]     --+
    sync_supplier_feed[brera]     --+-- update_stock_levels   (quorum of 2)
    sync_supplier_feed[coastline] --+

`update_stock_levels` starts when two feeds completed and does not wait for the
third. It reads the outcome of each feed node. A feed that failed, or had not
ended, is listed as missing. The run completes when the update completed, also
when one feed failed.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd, QuorumOf, outcomes_of

from .. import tuning
from ..domain import RestockPlan
from ..tasks.inventory import (
    SupplierFeedInput,
    UpdateStockLevelsInput,
    sync_supplier_feed,
    update_stock_levels,
)
from . import WORKFLOW_DEADLINE


@dataclass(frozen=True)
class RestockParams:
    suppliers: tuple[str, ...]
    """At least one supplier."""


_CHECK_PARAMS: Final[RestockParams] = RestockParams(suppliers=tuple(tuning.SUPPLIERS))


def _feed_node_id(supplier: str) -> str:
    """Stable node id of the feed of one supplier."""
    return f'feed_{supplier.replace("-", "_")}'


@perennial.graph(
    'restock',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
    check_inputs=(_CHECK_PARAMS,),
)
def restock(g: GraphBuilder, params: RestockParams) -> GraphEnd[RestockPlan]:
    """Pull every supplier feed and apply the ones that answered."""
    feed_ids = tuple(_feed_node_id(supplier) for supplier in params.suppliers)
    feeds = [
        g.task(node_id, sync_supplier_feed, SupplierFeedInput(supplier=supplier))
        for node_id, supplier in zip(feed_ids, params.suppliers, strict=True)
    ]
    quorum = min(tuning.RESTOCK_MIN_SUCCESSFUL_FEEDS, len(feeds))
    update = g.task(
        'update_stock_levels',
        update_stock_levels,
        UpdateStockLevelsInput(feed_node_ids=feed_ids, feeds=outcomes_of(feeds)),
        waits_for=QuorumOf(quorum, *feeds),
    )
    return g.end(output=update, completes_when=AllOf(update))
