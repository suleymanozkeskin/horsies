# clients/python/examples/acme/tasks/promotions.py
"""Promotions, loyalty points, price publishing, and the three error stories.

Two of the tasks hold real edge-case bugs, and the orders that reach them have
the data that does it:

  * a clearance order with each bundled line under the price floor divides by
    zero. `apply_promotions` does not catch it, so the attempt ends
    `UNHANDLED_EXCEPTION` with the exception text in the record;
  * an order line with a size code that no size has. `apply_promotions` returns
    the declared error `DataCorruption`;
  * a loyalty tier row that is a bare label. `compute_loyalty_points` returns
    the declared error `LoyaltyEngineBug`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from pydantic import BaseModel

import perennial
from perennial import Attempt, Err, Execution, Ok, TaskResult

from .. import simulate, store, tuning
from ..domain import (
    CacheWarm,
    CdnRejected,
    DataCorruption,
    LoyaltyEngineBug,
    LoyaltyPoints,
    Order,
    OrderNotFound,
    OriginRejected,
    PricePush,
    PriceUpdate,
    PromotionOutcome,
    SearchIndexStale,
    SearchPrewarm,
    StoreUnavailable,
    UnknownSku,
)
from ..queues import QUEUE_ANALYTICS, QUEUE_FULFILLMENT
from . import (
    CRASH_RETRY,
    ISOLATED_TASK_TIMEOUT,
    SHARED_TASK_TIMEOUT,
    compensate_failed_order,
    store_failure,
)

_SIZE_MULTIPLIERS: Final[dict[str, int]] = {
    'XS': 90,
    'S': 95,
    'M': 100,
    'L': 105,
    'XL': 110,
}
"""Price index of each size, in percent. `tuning.CORRUPT_SIZE_CODE` is absent."""


class LoyaltyTier(BaseModel):
    """The label of a tier and its points multiplier, in percent."""

    label: str
    multiplier: int


_TIER_TABLE: Final[dict[str, LoyaltyTier | str]] = {
    'bronze': LoyaltyTier(label='bronze', multiplier=100),
    'silver': LoyaltyTier(label='silver', multiplier=125),
    'gold': LoyaltyTier(label='gold', multiplier=150),
    # Added later by hand as a bare label: this is the bug.
    'platinum': 'platinum',
}

_TIER_THRESHOLDS: Final[list[tuple[int, str]]] = [
    (10_000, 'platinum'),
    (5_000, 'gold'),
    (1_000, 'silver'),
    (0, 'bronze'),
]


def _unknown_size_code(order: Order) -> str | None:
    """The first size code of the order that has no multiplier."""
    for line in order.lines:
        if line.size_code not in _SIZE_MULTIPLIERS:
            return line.size_code
    return None


def _size_weighted_cents(order: Order) -> int:
    """Order value weighted by the size of each line."""
    return sum(
        line.line_total_cents * _SIZE_MULTIPLIERS[line.size_code] // 100
        for line in order.lines
    )


def _bundle_discount_cents(order: Order) -> int:
    """Split the bundle pot across the units that earn a share."""
    bundled = [
        line for line in order.lines if line.quantity >= tuning.BUNDLE_MIN_QUANTITY
    ]
    if not bundled:
        return 0
    pot_cents = sum(line.line_total_cents for line in bundled) // tuning.BUNDLE_POT_DIVISOR
    earning_units = sum(
        line.quantity
        for line in bundled
        if line.unit_price_cents >= tuning.BUNDLE_PRICE_FLOOR_CENTS
    )
    return pot_cents // earning_units


@dataclass(frozen=True)
class PromotionsInput:
    order_id: str


@perennial.task(
    'apply_promotions',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def apply_promotions(
    attempt: Attempt,
    input: PromotionsInput,
) -> TaskResult[PromotionOutcome, OrderNotFound | DataCorruption | StoreUnavailable]:
    """Price the promotions of an order.

    Sent alone for each order, not as a workflow node. A refused promotion
    fails the order and releases its reservations. A crash of the pricing code
    is not retried: it happens again for the same order.
    """
    order_id = input.order_id
    simulate.perform(tuning.APPLY_PROMOTIONS_WORK, order_id, 'promotions')

    match store.get_order(order_id):
        case Err(error):
            return store_failure(error)
        case Ok(order):
            if order is None:
                return Err(OrderNotFound(order_id=order_id))
            priced = order

    corrupt = _unknown_size_code(priced)
    if corrupt is not None:
        compensate_failed_order(order_id)
        return Err(DataCorruption(order_id=order_id, size_code=corrupt))

    weighted_cents = _size_weighted_cents(priced)
    discount_cents = _bundle_discount_cents(priced)
    codes = [
        code
        for code in tuning.PROMOTION_CODES
        if simulate.draw(0.5, order_id, 'promo', code)
    ]
    return Ok(
        PromotionOutcome(
            order_id=order_id,
            discount_cents=min(discount_cents, weighted_cents),
            applied_codes=codes,
        ),
    )


def _tier_name(lifetime_points: int) -> str:
    """The tier that a lifetime point total earns."""
    for threshold, name in _TIER_THRESHOLDS:
        if lifetime_points >= threshold:
            return name
    return _TIER_THRESHOLDS[-1][1]


def _lifetime_points(customer_id: str) -> int:
    """Points that the customer has collected."""
    if simulate.draw(tuning.LOYALTY_ENGINE_BUG_RATE, customer_id, 'lifetime-bug'):
        return simulate.integer(
            tuning.LOYALTY_LIFETIME_BUG_MIN,
            tuning.LOYALTY_LIFETIME_BUG_MAX,
            customer_id,
            'lifetime',
        )
    return simulate.integer(0, tuning.LOYALTY_LIFETIME_MAX, customer_id, 'lifetime')


@dataclass(frozen=True)
class LoyaltyInput:
    customer_id: str
    order_id: str


@perennial.task(
    'compute_loyalty_points',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_ANALYTICS,
    retry=CRASH_RETRY,
)
def compute_loyalty_points(
    attempt: Attempt,
    input: LoyaltyInput,
) -> TaskResult[LoyaltyPoints, OrderNotFound | LoyaltyEngineBug | StoreUnavailable]:
    """Give points for an order at the multiplier of the customer's tier."""
    customer_id, order_id = input.customer_id, input.order_id
    simulate.perform(tuning.LOYALTY_POINTS_WORK, customer_id, order_id, 'loyalty')

    match store.get_order(order_id):
        case Err(error):
            return store_failure(error)
        case Ok(order):
            if order is None:
                return Err(OrderNotFound(order_id=order_id))
            awarded = order

    name = _tier_name(_lifetime_points(customer_id))
    match _TIER_TABLE[name]:
        case LoyaltyTier() as tier:
            base_points = awarded.total_cents // 100 * tuning.LOYALTY_POINTS_PER_EURO
            return Ok(
                LoyaltyPoints(
                    customer_id=customer_id,
                    order_id=order_id,
                    points=base_points * tier.multiplier // 100,
                    tier=tier.label,
                ),
            )
        case str():
            return Err(LoyaltyEngineBug(customer_id=customer_id, tier=name))


def _sale_price(sku: str) -> int:
    """Flash sale price of a SKU, from its stable base price."""
    base = simulate.integer(
        tuning.MIN_PRICE_CENTS, tuning.MAX_PRICE_CENTS, sku, 'price',
    )
    return base * (100 - tuning.FLASH_SALE_DISCOUNT_PERCENT) // 100


@dataclass(frozen=True)
class PublishInput:
    campaign_id: str
    sku: str


@perennial.task(
    'publish_cdn',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def publish_cdn(
    attempt: Attempt,
    input: PublishInput,
) -> TaskResult[PricePush, CdnRejected]:
    """Push sale prices to the CDN."""
    campaign_id = input.campaign_id
    simulate.perform(tuning.PUBLISH_CDN_WORK, campaign_id, 'cdn')

    if simulate.draw(tuning.CDN_REJECT_RATE, campaign_id, 'cdn-reject'):
        return Err(CdnRejected(campaign_id=campaign_id))
    return Ok(PricePush(sku=input.sku, price_cents=_sale_price(input.sku), target='cdn'))


@perennial.task(
    'publish_origin',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def publish_origin(
    attempt: Attempt,
    input: PublishInput,
) -> TaskResult[PricePush, OriginRejected]:
    """Push sale prices to the origin."""
    campaign_id = input.campaign_id
    simulate.perform(tuning.PUBLISH_ORIGIN_WORK, campaign_id, 'origin')

    if simulate.draw(tuning.ORIGIN_REJECT_RATE, campaign_id, 'origin-reject'):
        return Err(OriginRejected(campaign_id=campaign_id))
    return Ok(
        PricePush(sku=input.sku, price_cents=_sale_price(input.sku), target='origin'),
    )


@dataclass(frozen=True)
class CampaignInput:
    campaign_id: str


@perennial.task(
    'prewarm_search',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_ANALYTICS,
    retry=CRASH_RETRY,
)
def prewarm_search(
    attempt: Attempt,
    input: CampaignInput,
) -> TaskResult[SearchPrewarm, SearchIndexStale]:
    """Rebuild the search index of a sale. The sale does not need its success."""
    campaign_id = input.campaign_id
    simulate.perform(tuning.PREWARM_SEARCH_WORK, campaign_id, 'search')

    if simulate.draw(tuning.SEARCH_PREWARM_FAIL_RATE, campaign_id, 'search-fail'):
        return Err(SearchIndexStale(campaign_id=campaign_id))
    return Ok(
        SearchPrewarm(
            documents=simulate.integer(5_000, 50_000, campaign_id, 'docs'),
            index_name=f'catalog-{campaign_id}',
        ),
    )


@perennial.task(
    'warm_cache_edge',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def warm_cache_edge(
    attempt: Attempt,
    input: CampaignInput,
) -> TaskResult[CacheWarm]:
    """Warm the edge cache of a campaign."""
    campaign_id = input.campaign_id
    simulate.perform(tuning.WARM_CACHE_EDGE_WORK, campaign_id, 'warm')

    return Ok(
        CacheWarm(
            target='edge',
            keys_warmed=simulate.integer(200, 2_000, campaign_id, 'keys'),
        ),
    )


@dataclass(frozen=True)
class UpdatePriceInput:
    sku: str
    campaign_id: str


@perennial.task(
    'update_price',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    # Bulk repricing is background work on the capped `analytics` queue. The
    # flash sale scenario sends it with a deadline that the queue cannot meet
    # for every send.
    queue=QUEUE_ANALYTICS,
    retry=CRASH_RETRY,
)
def update_price(
    attempt: Attempt,
    input: UpdatePriceInput,
) -> TaskResult[PriceUpdate, UnknownSku | StoreUnavailable]:
    """Apply one sale price."""
    sku = input.sku
    simulate.perform(tuning.UPDATE_PRICE_WORK, sku, input.campaign_id, 'price')

    match store.list_catalog():
        case Err(error):
            return store_failure(error)
        case Ok(catalog):
            listed = [entry for entry in catalog if entry.product.sku == sku]

    if not listed:
        return Err(UnknownSku(sku=sku))
    was_cents = listed[0].product.price_cents
    return Ok(PriceUpdate(sku=sku, was_cents=was_cents, now_cents=_sale_price(sku)))
