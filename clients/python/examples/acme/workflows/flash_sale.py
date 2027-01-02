# clients/python/examples/acme/workflows/flash_sale.py
"""A sale that succeeds if one publish target accepts it.

    publish_cdn     --+
                      +-- warm_cache_edge      (any of the two)
    publish_origin  --+
    prewarm_search  (the end waits for it to finish, in any state)

`warm_cache_edge` starts when the first publish completed. The run completes
when the warm-up completed and `prewarm_search` ended, so a failed search
rebuild changes nothing. When both publishes fail, the warm-up is skipped and
the run ends `NotCompleted(EndJoinNotMet)`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

import perennial
from perennial import AllOf, AnyOf, Execution, GraphBuilder, GraphEnd

from ..domain import CacheWarm
from ..tasks.promotions import (
    CampaignInput,
    PublishInput,
    prewarm_search,
    publish_cdn,
    publish_origin,
    warm_cache_edge,
)
from . import WORKFLOW_DEADLINE


@dataclass(frozen=True)
class CampaignParams:
    campaign_id: str
    sku: str


_CHECK_PARAMS: Final[CampaignParams] = CampaignParams(
    campaign_id='FLASH-CHECK', sku='ACME-SKU-0001',
)


@perennial.graph(
    'flash_sale',
    version=1,
    execution=Execution.SHARED,
    deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE),
    check_inputs=(_CHECK_PARAMS,),
)
def flash_sale(g: GraphBuilder, params: CampaignParams) -> GraphEnd[CacheWarm]:
    """Publish a sale to two targets and warm the edge."""
    publish = PublishInput(campaign_id=params.campaign_id, sku=params.sku)
    cdn = g.task('publish_cdn', publish_cdn, publish)
    origin = g.task('publish_origin', publish_origin, publish)
    campaign = CampaignInput(campaign_id=params.campaign_id)
    search = g.task('prewarm_search', prewarm_search, campaign)
    warm = g.task(
        'warm_cache_edge', warm_cache_edge, campaign, waits_for=AnyOf(cdn, origin),
    )
    return g.end(output=warm, completes_when=AllOf(warm, search.ended()))
