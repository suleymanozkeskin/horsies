# clients/python/examples/acme/tasks/analytics.py
"""Reports, imports, and the export that crashes.

`sales_rollup` and `abandoned_cart_sweep` are scheduled reports.
`catalog_import_chunk` is the unit of work of the catalog import.
`flaky_export` ends its own process for some export ids. It runs isolated, so
the crash ends no other run.
"""

from __future__ import annotations

import hashlib
import os
from dataclasses import dataclass

import perennial
from perennial import (
    Attempt,
    BuiltInCode,
    Err,
    Execution,
    Ok,
    TaskResult,
)

from .. import simulate, store, tuning
from ..domain import (
    AbandonedCartSweep,
    CatalogChunk,
    ExportManifest,
    RegionalRollup,
    RetentionAudit,
    SalesRollup,
    StoreUnavailable,
)
from ..queues import QUEUE_ANALYTICS
from . import (
    CRASH_RETRY,
    ISOLATED_TASK_TIMEOUT,
    SHARED_TASK_TIMEOUT,
    store_failure,
    tuned_retry_on,
)


@dataclass(frozen=True)
class SalesRollupInput:
    window: str


@perennial.task(
    'sales_rollup',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_ANALYTICS,
    retry=CRASH_RETRY,
)
def sales_rollup(
    attempt: Attempt,
    input: SalesRollupInput,
) -> TaskResult[SalesRollup, StoreUnavailable]:
    """Add up the orders of the shop."""
    simulate.perform(tuning.SALES_ROLLUP_WORK, input.window, 'rollup')

    match store.sales_totals():
        case Err(error):
            return store_failure(error)
        case Ok((orders, gross_cents, captured_cents)):
            return Ok(
                SalesRollup(
                    orders_counted=orders,
                    gross_cents=gross_cents,
                    captured_cents=captured_cents,
                ),
            )


@dataclass(frozen=True)
class CartSweepInput:
    older_than_minutes: int


@perennial.task(
    'abandoned_cart_sweep',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_ANALYTICS,
    retry=CRASH_RETRY,
)
def abandoned_cart_sweep(
    attempt: Attempt,
    input: CartSweepInput,
) -> TaskResult[AbandonedCartSweep, StoreUnavailable]:
    """Count the orders that have no capture."""
    age = input.older_than_minutes
    simulate.perform(tuning.ABANDONED_CART_WORK, str(age), 'sweep')

    match store.abandoned_orders(age):
        case Err(error):
            return store_failure(error)
        case Ok((stranded, oldest)):
            return Ok(AbandonedCartSweep(swept=stranded, oldest_order_id=oldest))


@dataclass(frozen=True)
class RegionalRollupInput:
    region: str


@perennial.task(
    'regional_rollup',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_ANALYTICS,
    retry=CRASH_RETRY,
)
def regional_rollup(
    attempt: Attempt,
    input: RegionalRollupInput,
) -> TaskResult[RegionalRollup, StoreUnavailable]:
    """Add up the orders of one region."""
    region = input.region
    simulate.perform(tuning.SALES_ROLLUP_WORK, region, 'regional')

    match store.sales_totals():
        case Err(error):
            return store_failure(error)
        case Ok((orders, gross_cents, _captured)):
            share = simulate.integer(15, 55, region, 'share')
            return Ok(
                RegionalRollup(
                    region=region,
                    orders_counted=orders * share // 100,
                    gross_cents=gross_cents * share // 100,
                ),
            )


@dataclass(frozen=True)
class RetentionAuditInput:
    older_than_days: int


@perennial.task(
    'retention_audit',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_ANALYTICS,
    retry=CRASH_RETRY,
)
def retention_audit(
    attempt: Attempt,
    input: RetentionAuditInput,
) -> TaskResult[RetentionAudit, StoreUnavailable]:
    """Report what a retention rule of the shop would remove. Removes nothing."""
    days = input.older_than_days
    simulate.perform(tuning.ABANDONED_CART_WORK, str(days), 'retention')

    match store.sales_totals():
        case Err(error):
            return store_failure(error)
        case Ok((orders, _gross, _captured)):
            return Ok(
                RetentionAudit(
                    older_than_days=days,
                    orders_examined=orders,
                    rows_prunable=0,
                ),
            )


@dataclass(frozen=True)
class CatalogChunkInput:
    import_id: str
    chunk_index: int


@perennial.task(
    'catalog_import_chunk',
    execution=Execution.SHARED,
    timeout=SHARED_TASK_TIMEOUT,
    queue=QUEUE_ANALYTICS,
    retry=CRASH_RETRY,
)
def catalog_import_chunk(
    attempt: Attempt,
    input: CatalogChunkInput,
) -> TaskResult[CatalogChunk]:
    """Import one chunk of a supplier catalog."""
    simulate.perform(
        tuning.CATALOG_IMPORT_CHUNK_WORK, input.import_id, str(input.chunk_index),
    )

    key = f'{input.import_id}:{input.chunk_index}'.encode('utf-8')
    return Ok(
        CatalogChunk(
            chunk_index=input.chunk_index,
            rows=tuning.CATALOG_IMPORT_ROWS_PER_CHUNK,
            checksum=hashlib.sha256(key).hexdigest()[:16],
        ),
    )


@dataclass(frozen=True)
class ExportInput:
    export_id: str


@perennial.task(
    'flaky_export',
    execution=Execution.ISOLATED,
    timeout=ISOLATED_TASK_TIMEOUT,
    queue=QUEUE_ANALYTICS,
    # Longer delays than the other tasks, so that each crash is easy to watch.
    retry=tuned_retry_on(
        tuning.CHAOS_EXPORT_RETRY_INTERVALS_SECONDS,
        BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS,
    ),
)
def flaky_export(
    attempt: Attempt,
    input: ExportInput,
) -> TaskResult[ExportManifest]:
    """Export a data extract, badly.

    A share of export ids end the child process with `os._exit(1)`: no
    exception and no result. The attempt ends
    `ATTEMPT_CRASHED_ITS_CHILD_PROCESS` and the retry policy starts a new one.
    The draw hashes the export id, so a crashing export crashes each time until
    no attempt is left.
    """
    simulate.perform(tuning.FLAKY_EXPORT_WORK, input.export_id, 'export')

    if simulate.draw(tuning.CHAOS_EXPORT_CRASH_RATE, input.export_id, 'crash'):
        os._exit(1)

    return Ok(
        ExportManifest(
            export_id=input.export_id,
            rows=simulate.integer(1_000, 50_000, input.export_id, 'rows'),
        ),
    )
