# clients/python/examples/acme/app.py
"""The Acme Clothing horsies application: queues, recovery tuning, and schedules.

Run every process from the repository root:

    uv run horsies worker examples.acme.app:app --profile default
    uv run horsies scheduler examples.acme.app:app
    uv run horsies web examples.acme.app:app --enable-actions
    uv run horsies check examples.acme.app:app
"""

from __future__ import annotations

from datetime import time, timedelta
from typing import Final

from pydantic import SecretStr

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies import (
    AppConfig,
    ByMonthDay,
    BothDays,
    CronEnumValues,
    CronEvery,
    CronRange,
    CronSchedule,
    CronStep,
    CronValues,
    CustomQueueConfig,
    DailySchedule,
    EveryDay,
    Horsies,
    HourlySchedule,
    IntervalSchedule,
    IsolatedChildren,
    Month,
    MonthlySchedule,
    PostgresConfig,
    QueueMode,
    RecoveryConfig,
    RetentionConfig,
    ScheduleConfig,
    TaskSchedule,
    Weekday,
    WeeklySchedule,
    WorkerProfile,
)

from . import domain, tuning
from .settings import DATABASE

QUEUE_PAYMENTS: Final[str] = 'payments'
QUEUE_FULFILLMENT: Final[str] = 'fulfillment'
QUEUE_NOTIFICATIONS: Final[str] = 'notifications'
QUEUE_ANALYTICS: Final[str] = 'analytics'

# Four queues, four priorities, four caps. `payments` is claimed first and
# stays responsive; `notifications` is capped low so a marketing blast
# builds a visible PENDING backlog on one queue while the rest run clear.
# Caps are enforced cluster-wide: adding workers does not raise them.
QUEUES: Final[list[CustomQueueConfig]] = [
    CustomQueueConfig(name=QUEUE_PAYMENTS, priority=1, max_concurrency=4),
    CustomQueueConfig(name=QUEUE_FULFILLMENT, priority=10, max_concurrency=8),
    CustomQueueConfig(name=QUEUE_NOTIFICATIONS, priority=50, max_concurrency=6),
    CustomQueueConfig(name=QUEUE_ANALYTICS, priority=90, max_concurrency=4),
]

# Demo-tuned recovery: snapshots every 10 s keep the worker charts moving
# and the reaper polls at the same cadence. Everything else is the default.
RECOVERY: Final[RecoveryConfig] = RecoveryConfig(
    worker_state_snapshot_interval_ms=10_000,
    check_interval_ms=10_000,
)

# Demo-tuned retention: terminal workflow rows are kept for a day so
# yesterday's run is still readable. Task records age by retention class,
# not by this window.
RETENTION: Final[RetentionConfig] = RetentionConfig(
    terminal_record_retention_hours=24,
)

def _supplier_feeds() -> list[TaskSchedule]:
    """One interval schedule per supplier, deliberately out of phase."""
    return [
        TaskSchedule(
            name=f'supplier-feed-{supplier}',
            task_name='sync_supplier_feed',
            pattern=IntervalSchedule(
                every=timedelta(
                    seconds=tuning.SUPPLIER_FEED_INTERVAL_SECONDS + index * 30,
                ),
            ),
            kwargs={'supplier': supplier},
            catch_up_missed=False,
        )
        for index, supplier in enumerate(tuning.SUPPLIERS)
    ]


def _regional_rollups() -> list[TaskSchedule]:
    """One hourly rollup per region, staggered five minutes apart."""
    return [
        TaskSchedule(
            name=f'rollup-{region}',
            task_name='regional_rollup',
            pattern=HourlySchedule(minute=10 + index * 5, second=0),
            kwargs={'region': region},
            catch_up_missed=False,
        )
        for index, region in enumerate(tuning.REGIONS)
    ]


def _cache_warms() -> list[TaskSchedule]:
    """Edge cache warms, one per region, on staggered intervals."""
    return [
        TaskSchedule(
            name=f'cache-warm-{region}',
            task_name='warm_cache_edge',
            pattern=IntervalSchedule(
                every=timedelta(minutes=tuning.CACHE_WARM_INTERVAL_MINUTES + index),
            ),
            kwargs={'campaign_id': f'steady-{region}'},
            catch_up_missed=False,
        )
        for index, region in enumerate(tuning.REGIONS)
    ]


# Every pattern type, on jobs that would really run on that shape. Three are
# disabled on purpose — a schedules tab where everything is enabled does not
# show you what a disabled schedule looks like. `catch_up_missed` is False
# throughout: restarting a demo should not replay a backlog of missed runs.
SCHEDULES: Final[ScheduleConfig] = ScheduleConfig(
    schedules=[
        *_supplier_feeds(),
        *_regional_rollups(),
        *_cache_warms(),
        TaskSchedule(
            name='search-prewarm',
            task_name='prewarm_search',
            pattern=IntervalSchedule(
                every=timedelta(minutes=tuning.SEARCH_PREWARM_INTERVAL_MINUTES),
            ),
            kwargs={'campaign_id': 'steady-state'},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='abandoned-cart-sweep',
            task_name='abandoned_cart_sweep',
            pattern=HourlySchedule(minute=tuning.ABANDONED_CART_MINUTE, second=0),
            kwargs={'older_than_minutes': tuning.ABANDONED_CART_AGE_MINUTES},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='retention-audit-hourly',
            task_name='retention_audit',
            pattern=HourlySchedule(minute=50, second=0),
            kwargs={'older_than_days': tuning.RETENTION_AUDIT_DAYS},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='sales-rollup-daily',
            task_name='sales_rollup',
            pattern=DailySchedule(time=time(tuning.SALES_ROLLUP_HOUR, 0, 0)),
            kwargs={'window': 'daily'},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='retention-audit-daily',
            task_name='retention_audit',
            pattern=DailySchedule(time=time(3, 30, 0)),
            kwargs={'older_than_days': 90},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='nightly-stocktake',
            task_name='replenish_catalog',
            pattern=DailySchedule(time=time(4, 15, 0)),
            kwargs={'target_units': tuning.CATALOG_STOCK_PER_SKU},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='reconcile-daily',
            task_name='reconcile_payments',
            pattern=DailySchedule(time=time(4, 0, 0)),
            kwargs={'window': 'daily'},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='winback-blast',
            task_name='marketing_blast',
            pattern=DailySchedule(time=time(9, 0, 0)),
            kwargs={'segment': 'winback'},
            catch_up_missed=False,
        ),
        # Disabled: the newsletter is drafted by hand, so the schedule exists
        # but must not fire on its own.
        TaskSchedule(
            name='newsletter-blast',
            task_name='marketing_blast',
            pattern=DailySchedule(time=time(10, 0, 0)),
            kwargs={'segment': 'newsletter'},
            enabled=False,
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='weekly-sales-review',
            task_name='sales_rollup',
            pattern=WeeklySchedule(weekdays=[Weekday.MONDAY], time=time(6, 0)),
            kwargs={'window': 'weekly'},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='weekly-supplier-audit',
            task_name='sync_supplier_feed',
            pattern=WeeklySchedule(
                weekdays=[Weekday.WEDNESDAY], time=time(7, 0),
            ),
            kwargs={'supplier': tuning.SUPPLIERS[0]},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='weekend-flash-prep',
            task_name='prewarm_search',
            pattern=WeeklySchedule(
                weekdays=[Weekday.FRIDAY, Weekday.SATURDAY], time=time(12, 0),
            ),
            kwargs={'campaign_id': 'weekend'},
            catch_up_missed=False,
        ),
        # Disabled: superseded by the hourly audit, kept for the quarter-end.
        TaskSchedule(
            name='weekly-retention-audit',
            task_name='retention_audit',
            pattern=WeeklySchedule(weekdays=[Weekday.SUNDAY], time=time(2, 0)),
            kwargs={'older_than_days': 180},
            enabled=False,
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='monthly-close',
            task_name='reconcile_payments',
            pattern=MonthlySchedule(day_of_month=1, time=time(5, 0)),
            kwargs={'window': 'monthly'},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='monthly-catalog-audit',
            task_name='retention_audit',
            pattern=MonthlySchedule(day_of_month=15, time=time(8, 0)),
            kwargs={'older_than_days': 365},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='monthly-markdown-review',
            task_name='sales_rollup',
            pattern=MonthlySchedule(day_of_month=28, time=time(11, 0)),
            kwargs={'window': 'monthly'},
            catch_up_missed=False,
        ),
        # "Every 4 hours at minute 15" as typed cron terms — no cron string,
        # and `day=EveryDay()` makes the day-of-month / day-of-week choice
        # explicit rather than inheriting cron's ambiguous default.
        TaskSchedule(
            name='payment-reconciliation',
            task_name='reconcile_payments',
            pattern=CronSchedule(
                minute=[CronValues(values=[tuning.RECONCILE_MINUTE])],
                hour=[CronStep(step=tuning.RECONCILE_HOUR_STEP)],
                month=[CronEvery()],
                day=EveryDay(),
            ),
            kwargs={'window': '4h'},
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='price-sync-quarter-hour',
            task_name='warm_cache_edge',
            pattern=CronSchedule(
                minute=[CronStep(step=tuning.PRICE_SYNC_MINUTE_STEP)],
                hour=[CronEvery()],
                month=[CronEvery()],
                day=EveryDay(),
            ),
            kwargs={'campaign_id': 'price-sync'},
            catch_up_missed=False,
        ),
        # Friday the 13th, not "the 13th or a Friday" — `BothDays` is how that
        # distinction is stated, and cron cannot state it at all.
        TaskSchedule(
            name='fraud-review-friday-13th',
            task_name='reconcile_payments',
            pattern=CronSchedule(
                minute=[CronValues(values=[0])],
                hour=[CronValues(values=[9])],
                month=[CronEvery()],
                day=BothDays(
                    day_of_month=[CronValues(values=[13])],
                    day_of_week=[CronEnumValues[Weekday](values=[Weekday.FRIDAY])],
                ),
            ),
            kwargs={'window': 'fraud-review'},
            catch_up_missed=False,
        ),
        # Disabled: this export kills its own process by design. The chaos
        # scenario drives it deliberately; a schedule must not.
        TaskSchedule(
            name='nightly-export',
            task_name='flaky_export',
            pattern=CronSchedule(
                minute=[CronValues(values=[40])],
                hour=[CronRange(start=1, end=5, step=2)],
                month=[CronEvery()],
                day=EveryDay(),
            ),
            kwargs={'export_id': 'nightly'},
            enabled=False,
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='quarterly-supplier-review',
            task_name='sync_supplier_feed',
            pattern=CronSchedule(
                minute=[CronValues(values=[30])],
                hour=[CronValues(values=[6])],
                month=[
                    CronEnumValues[Month](
                        values=[Month.JANUARY, Month.APRIL, Month.JULY, Month.OCTOBER],
                    ),
                ],
                day=ByMonthDay(day_of_month=[CronValues(values=[1])]),
            ),
            kwargs={'supplier': tuning.SUPPLIERS[2]},
            catch_up_missed=False,
        ),
    ],
)

# `horsies worker ... --profile default` runs 12 isolated children: about 1.6x
# headroom over steady mode's demand, and just under the sum of the queue caps,
# so a burst still drives the caps into a visible backlog.
WORKER_PROFILES: Final[dict[str, WorkerProfile]] = {
    'default': WorkerProfile(isolated=IsolatedChildren(count=12)),
}

app = Horsies(
    config=AppConfig(
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=1),
        queue_mode=QueueMode.CUSTOM,
        custom_queues=QUEUES,
        database=PostgresConfig(database_url=SecretStr(DATABASE.url)),
        recovery=RECOVERY,
        retention=RETENTION,
        schedule=SCHEDULES,
        worker_profiles=WORKER_PROFILES,
        # One global mapping: any task that lets a KeyError escape reports
        # DATA_CORRUPTION. `apply_promotions` shows it next to an unmapped
        # exception, so the two interception paths sit side by side.
        exception_mapper={KeyError: domain.DATA_CORRUPTION},
        # Infra retry for the send/start path only — execution retries are a
        # per-task RetryPolicy concern.
        resend_on_transient_error=True,
    ),
)

app.discover_tasks([
    'examples.acme.tasks.payments',
    'examples.acme.tasks.inventory',
    'examples.acme.tasks.orders',
    'examples.acme.tasks.promotions',
    'examples.acme.tasks.shipping',
    'examples.acme.tasks.returns',
    'examples.acme.tasks.notify',
    'examples.acme.tasks.analytics',
    'examples.acme.workflows.order_fulfillment',
    'examples.acme.workflows.shipping',
    'examples.acme.workflows.returns_review',
    'examples.acme.workflows.restock',
    'examples.acme.workflows.flash_sale',
    'examples.acme.workflows.catalog_import',
    'examples.acme.workflows.daily_report',
    'examples.acme.workflows.price_sync',
    'examples.acme.workflows.customer_winback',
    'examples.acme.workflows.warehouse_transfer',
    'examples.acme.workflows.seasonal_markdown',
    'examples.acme.workflows.fraud_review',
])
