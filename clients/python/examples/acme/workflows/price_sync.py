# clients/python/examples/acme/workflows/price_sync.py
"""The routine price sync: the tasks of `flash_sale` with a stricter rule.

    publish_cdn     --+
                      +-- warm_cache_edge     (both)
    publish_origin  --+

A price that reached the CDN and not the origin is a fault, so the warm-up
waits for both publishes, and one failed publish ends the run without success.
"""

from __future__ import annotations

from typing import Final

import perennial
from perennial import AllOf, Execution, GraphBuilder, GraphEnd

from ..domain import CacheWarm
from ..tasks.promotions import (
    CampaignInput,
    PublishInput,
    publish_cdn,
    publish_origin,
    warm_cache_edge,
)
from . import WORKFLOW_DEADLINE
from .flash_sale import CampaignParams

_CHECK_PARAMS: Final[CampaignParams] = CampaignParams(
    campaign_id='SYNC-CHECK', sku='ACME-SKU-0001',
)


@perennial.graph(
    'price_sync',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
    check_inputs=(_CHECK_PARAMS,),
)
def price_sync(g: GraphBuilder, params: CampaignParams) -> GraphEnd[CacheWarm]:
    """Publish one price to each target, then warm the edge."""
    publish = PublishInput(campaign_id=params.campaign_id, sku=params.sku)
    cdn = g.task('publish_cdn', publish_cdn, publish)
    origin = g.task('publish_origin', publish_origin, publish)
    warm = g.task(
        'warm_cache_edge',
        warm_cache_edge,
        CampaignInput(campaign_id=params.campaign_id),
        waits_for=AllOf(cdn, origin),
    )
    return g.end(output=warm, completes_when=AllOf(warm))
