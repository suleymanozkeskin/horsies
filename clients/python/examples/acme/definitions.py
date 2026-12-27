# clients/python/examples/acme/definitions.py
"""The registry of the showcase: its tasks, its workflows, and its schedules.

The worker, the scenarios and the web UI read the same `DEFINITIONS`. Check it
with no database, from `clients/python`:

    uv run perennial check examples.acme.definitions:DEFINITIONS
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final
from zoneinfo import ZoneInfo

from perennial import Definitions, Error, Schedule, SchedulePattern, ScheduleSet, Task, Weekday

from . import tuning
from .tasks.analytics import (
    CartSweepInput,
    ExportInput,
    RegionalRollupInput,
    RetentionAuditInput,
    SalesRollupInput,
    abandoned_cart_sweep,
    catalog_import_chunk,
    flaky_export,
    regional_rollup,
    retention_audit,
    sales_rollup,
)
from .tasks.inventory import (
    ReplenishCatalogInput,
    SupplierFeedInput,
    release_stock,
    replenish_catalog,
    reserve_stock,
    sync_supplier_feed,
    update_stock_levels,
)
from .tasks.notify import (
    MarketingBlastInput,
    marketing_blast,
    send_order_email,
    send_shipping_sms,
    winback_blast,
)
from .tasks.orders import allocate_warehouse, generate_invoice, pick_pack, validate_order
from .tasks.payments import (
    ReconcilePaymentsInput,
    authorize_payment,
    capture_payment,
    reconcile_payments,
    refund_payment,
)
from .tasks.promotions import (
    CampaignInput,
    apply_promotions,
    compute_loyalty_points,
    prewarm_search,
    publish_cdn,
    publish_origin,
    update_price,
    warm_cache_edge,
)
from .tasks.returns import inspect_item, receive_return, restock_or_writeoff
from .tasks.shipping import book_courier, print_label, tracking_seed
from .workflows.catalog_import import catalog_import
from .workflows.customer_winback import customer_winback
from .workflows.daily_report import daily_report
from .workflows.flash_sale import flash_sale
from .workflows.fraud_review import fraud_review
from .workflows.order_fulfillment import order_fulfillment
from .workflows.price_sync import price_sync
from .workflows.restock import restock
from .workflows.returns_review import returns_review
from .workflows.seasonal_markdown import seasonal_markdown
from .workflows.shipping import shipping
from .workflows.warehouse_transfer import warehouse_transfer

_UTC: Final[ZoneInfo] = ZoneInfo('UTC')

DISABLED_SCHEDULE_NAMES: Final[tuple[str, ...]] = (
    # The newsletter is written by hand, so it must not fire alone.
    'newsletter-blast',
    # Replaced by the hourly audit, kept for the end of a quarter.
    'weekly-retention-audit',
    # This export ends its own process. The chaos scenario sends it.
    'nightly-export',
)
"""Schedules that are listed and then paused. See the `pause-disabled` scenario."""


def _schedule[In, T, E: Error](
    name: str,
    task: Task[In, T, E],
    input: In,
    pattern: SchedulePattern,
) -> Schedule:
    """A UTC schedule that runs at most one missed fire after downtime."""
    return Schedule(name, task, input, pattern=pattern, timezone=_UTC, catch_up=1)


def _supplier_feeds() -> list[Schedule]:
    """One interval schedule for each supplier, out of phase."""
    return [
        _schedule(
            f'supplier-feed-{supplier}',
            sync_supplier_feed,
            SupplierFeedInput(supplier=supplier),
            SchedulePattern.interval(
                timedelta(seconds=tuning.SUPPLIER_FEED_INTERVAL_SECONDS + index * 30),
            ),
        )
        for index, supplier in enumerate(tuning.SUPPLIERS)
    ]


def _regional_rollups() -> list[Schedule]:
    """One hourly rollup for each region, five minutes apart."""
    return [
        _schedule(
            f'rollup-{region}',
            regional_rollup,
            RegionalRollupInput(region=region),
            SchedulePattern.hourly(minute=10 + index * 5),
        )
        for index, region in enumerate(tuning.REGIONS)
    ]


def _cache_warms() -> list[Schedule]:
    """One edge cache warm-up for each region, on different intervals."""
    return [
        _schedule(
            f'cache-warm-{region}',
            warm_cache_edge,
            CampaignInput(campaign_id=f'steady-{region}'),
            SchedulePattern.interval(
                timedelta(minutes=tuning.CACHE_WARM_INTERVAL_MINUTES + index),
            ),
        )
        for index, region in enumerate(tuning.REGIONS)
    ]


def _interval_and_hourly() -> list[Schedule]:
    return [
        _schedule(
            'search-prewarm',
            prewarm_search,
            CampaignInput(campaign_id='steady-state'),
            SchedulePattern.interval(
                timedelta(minutes=tuning.SEARCH_PREWARM_INTERVAL_MINUTES),
            ),
        ),
        _schedule(
            'abandoned-cart-sweep',
            abandoned_cart_sweep,
            CartSweepInput(older_than_minutes=tuning.ABANDONED_CART_AGE_MINUTES),
            SchedulePattern.hourly(minute=tuning.ABANDONED_CART_MINUTE),
        ),
        _schedule(
            'retention-audit-hourly',
            retention_audit,
            RetentionAuditInput(older_than_days=tuning.RETENTION_AUDIT_DAYS),
            SchedulePattern.hourly(minute=50),
        ),
    ]


def _daily() -> list[Schedule]:
    return [
        _schedule(
            'sales-rollup-daily',
            sales_rollup,
            SalesRollupInput(window='daily'),
            SchedulePattern.daily(hour=tuning.SALES_ROLLUP_HOUR, minute=0),
        ),
        _schedule(
            'retention-audit-daily',
            retention_audit,
            RetentionAuditInput(older_than_days=90),
            SchedulePattern.daily(hour=3, minute=30),
        ),
        _schedule(
            'nightly-stocktake',
            replenish_catalog,
            ReplenishCatalogInput(target_units=tuning.CATALOG_STOCK_PER_SKU),
            SchedulePattern.daily(hour=4, minute=15),
        ),
        _schedule(
            'reconcile-daily',
            reconcile_payments,
            ReconcilePaymentsInput(window='daily'),
            SchedulePattern.daily(hour=4, minute=0),
        ),
        _schedule(
            'winback-blast',
            marketing_blast,
            MarketingBlastInput(segment='winback'),
            SchedulePattern.daily(hour=9, minute=0),
        ),
        _schedule(
            'newsletter-blast',
            marketing_blast,
            MarketingBlastInput(segment='newsletter'),
            SchedulePattern.daily(hour=10, minute=0),
        ),
    ]


def _weekly() -> list[Schedule]:
    return [
        _schedule(
            'weekly-sales-review',
            sales_rollup,
            SalesRollupInput(window='weekly'),
            SchedulePattern.weekly(days=frozenset({Weekday.MONDAY}), hour=6, minute=0),
        ),
        _schedule(
            'weekly-supplier-audit',
            sync_supplier_feed,
            SupplierFeedInput(supplier=tuning.SUPPLIERS[0]),
            SchedulePattern.weekly(
                days=frozenset({Weekday.WEDNESDAY}), hour=7, minute=0,
            ),
        ),
        _schedule(
            'weekend-flash-prep',
            prewarm_search,
            CampaignInput(campaign_id='weekend'),
            SchedulePattern.weekly(
                days=frozenset({Weekday.FRIDAY, Weekday.SATURDAY}), hour=12, minute=0,
            ),
        ),
        _schedule(
            'weekly-retention-audit',
            retention_audit,
            RetentionAuditInput(older_than_days=180),
            SchedulePattern.weekly(days=frozenset({Weekday.SUNDAY}), hour=2, minute=0),
        ),
    ]


def _monthly() -> list[Schedule]:
    return [
        _schedule(
            'monthly-close',
            reconcile_payments,
            ReconcilePaymentsInput(window='monthly'),
            SchedulePattern.monthly(day=1, hour=5, minute=0),
        ),
        _schedule(
            'monthly-catalog-audit',
            retention_audit,
            RetentionAuditInput(older_than_days=365),
            SchedulePattern.monthly(day=15, hour=8, minute=0),
        ),
        _schedule(
            'monthly-markdown-review',
            sales_rollup,
            SalesRollupInput(window='monthly'),
            SchedulePattern.monthly(day=28, hour=11, minute=0),
        ),
        # A review on the 13th of each month, on any weekday.
        _schedule(
            'fraud-review-monthly-13th',
            reconcile_payments,
            ReconcilePaymentsInput(window='fraud-review'),
            SchedulePattern.monthly(day=13, hour=9, minute=0),
        ),
    ]


def _cron() -> list[Schedule]:
    return [
        _schedule(
            'payment-reconciliation',
            reconcile_payments,
            ReconcilePaymentsInput(window='4h'),
            SchedulePattern.cron(
                f'{tuning.RECONCILE_MINUTE} */{tuning.RECONCILE_HOUR_STEP} * * *',
            ),
        ),
        _schedule(
            'price-sync-quarter-hour',
            warm_cache_edge,
            CampaignInput(campaign_id='price-sync'),
            SchedulePattern.cron(f'*/{tuning.PRICE_SYNC_MINUTE_STEP} * * * *'),
        ),
        _schedule(
            'nightly-export',
            flaky_export,
            ExportInput(export_id='nightly'),
            SchedulePattern.cron('40 1-5/2 * * *'),
        ),
        _schedule(
            'quarterly-supplier-review',
            sync_supplier_feed,
            SupplierFeedInput(supplier=tuning.SUPPLIERS[2]),
            SchedulePattern.cron('30 6 1 1,4,7,10 *'),
        ),
    ]


DEFINITIONS: Final[Definitions] = Definitions(
    tasks=(
        sales_rollup,
        abandoned_cart_sweep,
        regional_rollup,
        retention_audit,
        catalog_import_chunk,
        flaky_export,
        reserve_stock,
        release_stock,
        replenish_catalog,
        sync_supplier_feed,
        update_stock_levels,
        send_order_email,
        send_shipping_sms,
        marketing_blast,
        winback_blast,
        validate_order,
        pick_pack,
        allocate_warehouse,
        generate_invoice,
        authorize_payment,
        capture_payment,
        refund_payment,
        reconcile_payments,
        apply_promotions,
        compute_loyalty_points,
        publish_cdn,
        publish_origin,
        prewarm_search,
        warm_cache_edge,
        update_price,
        receive_return,
        inspect_item,
        restock_or_writeoff,
        book_courier,
        print_label,
        tracking_seed,
    ),
    workflows=(
        order_fulfillment,
        shipping,
        returns_review,
        catalog_import,
        customer_winback,
        daily_report,
        flash_sale,
        fraud_review,
        price_sync,
        restock,
        seasonal_markdown,
        warehouse_transfer,
    ),
    schedules=ScheduleSet('acme', (
        *_supplier_feeds(),
        *_regional_rollups(),
        *_cache_warms(),
        *_interval_and_hourly(),
        *_daily(),
        *_weekly(),
        *_monthly(),
        *_cron(),
    )),
)
