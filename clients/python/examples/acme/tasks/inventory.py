# clients/python/examples/acme/tasks/inventory.py
"""Stock reservation, release, the stocktake and the supplier feeds.

`reserve_stock` reserves against the real `acme_stock` row with a conditional
UPDATE, so an order with a discontinued SKU fails because the database refused
it. A refused line fails the order and releases its other reservations.

`sync_supplier_feed` converts the `TimeoutError` of the supplier call into the
declared error `SupplierTimeout`, which its retry policy starts again.
"""

from __future__ import annotations

import time
from dataclasses import dataclass

import horsies
from horsies import (
    Attempt,
    Completed,
    Err,
    Error,
    Execution,
    NodeNotEnded,
    NodeOutcome,
    NotCompleted,
    Ok,
    TaskResult,
)

from .. import simulate, store, tuning
from ..domain import (
    InsufficientStock,
    OrderClosed,
    QuorumNotMet,
    ReserveError,
    RestockPlan,
    StockRelease,
    StockReservation,
    StocktakeSummary,
    StoreUnavailable,
    SupplierError,
    SupplierFeed,
    SupplierTimeout,
    UnknownSku,
)
from ..queues import QUEUE_ANALYTICS, QUEUE_FULFILLMENT
from . import (
    CRASH_RETRY,
    ISOLATED_TASK_TIMEOUT,
    SHARED_TASK_TIMEOUT,
    compensate_failed_order,
    store_failure,
    tuned_retry_on,
)


@dataclass(frozen=True)
class ReserveStockInput:
    order_id: str
    line_no: int
    sku: str
    quantity: int


@horsies.task(
    'reserve_stock',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def reserve_stock(
    attempt: Attempt,
    input: ReserveStockInput,
) -> TaskResult[StockReservation, ReserveError]:
    """Hold stock for one order line. One node per line runs in parallel."""
    simulate.perform(tuning.RESERVE_STOCK_WORK, input.order_id, input.sku, 'reserve')

    match store.reserve_line(input.order_id, input.line_no, input.sku, input.quantity):
        case Err(error):
            return store_failure(error)
        case Ok(outcome):
            if not outcome.order_open:
                return Err(OrderClosed(order_id=input.order_id))
            if not outcome.known_sku:
                compensate_failed_order(input.order_id)
                return Err(UnknownSku(sku=input.sku))
            if not outcome.reserved:
                compensate_failed_order(input.order_id)
                return Err(
                    InsufficientStock(
                        order_id=input.order_id,
                        sku=input.sku,
                        requested=input.quantity,
                        available=outcome.available,
                    ),
                )
            return Ok(
                StockReservation(
                    order_id=input.order_id,
                    sku=input.sku,
                    quantity=input.quantity,
                    available_after=outcome.available,
                    replayed=outcome.replayed,
                ),
            )


@dataclass(frozen=True)
class ReleaseStockInput:
    sku: str
    quantity: int


@horsies.task(
    'release_stock',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_FULFILLMENT,
    retry=CRASH_RETRY,
)
def release_stock(
    attempt: Attempt,
    input: ReleaseStockInput,
) -> TaskResult[StockRelease, UnknownSku | StoreUnavailable]:
    """Hand reserved units back to available stock."""
    simulate.perform(tuning.RELEASE_STOCK_WORK, input.sku, 'release')

    match store.release_line(input.sku, input.quantity):
        case Err(error):
            return store_failure(error)
        case Ok(available):
            if available is None:
                return Err(UnknownSku(sku=input.sku))
            return Ok(
                StockRelease(
                    sku=input.sku,
                    quantity=input.quantity,
                    available_after=available,
                ),
            )


@dataclass(frozen=True)
class ReplenishCatalogInput:
    target_units: int


@horsies.task(
    'replenish_catalog',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_ANALYTICS,
    retry=CRASH_RETRY,
)
def replenish_catalog(
    attempt: Attempt,
    input: ReplenishCatalogInput,
) -> TaskResult[StocktakeSummary, StoreUnavailable]:
    """Nightly stocktake: clear stale reservations, top every SKU up.

    Orders that fail after they reserved can keep their reservation, and SKUs
    that no supplier feed covers are not restocked. This task resets both.
    """
    simulate.perform(
        tuning.REPLENISH_WORK,
        str(int(time.time()) // 86_400),
        'stocktake',
    )

    match store.nightly_stocktake(input.target_units, tuning.STOCKTAKE_CEILING_UNITS):
        case Err(error):
            return store_failure(error)
        case Ok((topped_up, cleared)):
            return Ok(
                StocktakeSummary(
                    skus_topped_up=topped_up,
                    reservations_cleared=cleared,
                    target_units=input.target_units,
                ),
            )


def _feed_window() -> str:
    """The pull window of a feed request.

    A feed has no order id to hash. The window keeps the outcome the same for
    the attempts of one pull, and the next scheduled pull draws again.
    """
    return str(int(time.time()) // tuning.SUPPLIER_FEED_INTERVAL_SECONDS)


def _call_supplier(supplier: str, window: str) -> None:
    """The simulated supplier API. Raises `TimeoutError` when it stalls."""
    simulate.perform(tuning.SUPPLIER_FEED_WORK, supplier, window)
    if simulate.draw(tuning.SUPPLIER_TIMEOUT_RATE, supplier, window, 'timeout'):
        raise TimeoutError(f'{supplier} did not answer within the pull window')


@dataclass(frozen=True)
class SupplierFeedInput:
    supplier: str


@horsies.task(
    'sync_supplier_feed',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_ANALYTICS,
    retry=tuned_retry_on(tuning.SUPPLIER_RETRY_INTERVALS_SECONDS, SupplierTimeout),
)
def sync_supplier_feed(
    attempt: Attempt,
    input: SupplierFeedInput,
) -> TaskResult[SupplierFeed, SupplierError]:
    """Pull the catalog feed of one supplier."""
    window = _feed_window()
    try:
        _call_supplier(input.supplier, window)
    except TimeoutError:
        return Err(SupplierTimeout(supplier=input.supplier))

    match store.count_products():
        case Err(error):
            return store_failure(error)
        case Ok(sku_count):
            return Ok(
                SupplierFeed(
                    supplier=input.supplier,
                    sku_count=sku_count,
                    changed_count=simulate.integer(
                        0, 12, input.supplier, window, 'changed',
                    ),
                ),
            )


@dataclass(frozen=True)
class UpdateStockLevelsInput:
    feed_node_ids: tuple[str, ...]
    feeds: tuple[NodeOutcome[SupplierFeed, SupplierError], ...]


def _apply_feed(supplier: str, skus: list[str]) -> int | store.StoreError:
    """Add the units of one feed. Returns the number of SKUs that changed."""
    adjusted = 0
    count = min(tuning.RESTOCK_SKUS_PER_SUPPLIER, len(skus))
    for sku in simulate.sample(skus, count, supplier, 'restock'):
        match store.adjust_stock(sku, tuning.RESTOCK_UNITS_PER_SUPPLIER):
            case Err(error):
                return error
            case Ok(applied):
                adjusted += 1 if applied else 0
    return adjusted


@horsies.task(
    'update_stock_levels',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_ANALYTICS,
    retry=CRASH_RETRY,
)
def update_stock_levels(
    attempt: Attempt,
    input: UpdateStockLevelsInput,
) -> TaskResult[RestockPlan, QuorumNotMet | StoreUnavailable]:
    """Apply the supplier feeds that completed.

    The `restock` graph starts this node when a quorum of feeds completed. A
    feed that failed, or had not ended, is listed as missing.
    """
    match store.list_catalog():
        case Err(error):
            return store_failure(error)
        case Ok(catalog):
            skus = [entry.product.sku for entry in catalog]

    reporting: list[str] = []
    missing: list[str] = []
    adjusted = 0
    for node_id, outcome in zip(input.feed_node_ids, input.feeds, strict=True):
        match outcome:
            case Completed(feed):
                match _apply_feed(feed.supplier, skus):
                    case store.StoreError() as error:
                        return store_failure(error)
                    case changed:
                        adjusted += changed
                        reporting.append(feed.supplier)
            case Error() | NotCompleted() | NodeNotEnded():
                missing.append(node_id)

    required = min(tuning.RESTOCK_MIN_SUCCESSFUL_FEEDS, len(input.feed_node_ids))
    if len(reporting) < required:
        return Err(QuorumNotMet(missing=missing))

    return Ok(
        RestockPlan(
            suppliers_reporting=reporting,
            suppliers_missing=missing,
            skus_adjusted=adjusted,
            units_added=adjusted * tuning.RESTOCK_UNITS_PER_SUPPLIER,
        ),
    )
