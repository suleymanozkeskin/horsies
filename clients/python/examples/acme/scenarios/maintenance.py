# clients/python/examples/acme/scenarios/maintenance.py
"""Start the back office workflows once each.

    uv run python -m examples.acme.scenarios maintenance

A price sync, a win-back campaign, a stock transfer, a seasonal markdown, and a
fraud review. The first four are graphs. The fraud review is a durable
function.
"""

from __future__ import annotations

from horsies import DurableFunction, Err, Error, Graph, Ok

from .. import store, tuning
from ..settings import DATABASE
from ..workflows.customer_winback import WinbackParams, customer_winback
from ..workflows.flash_sale import CampaignParams
from ..workflows.fraud_review import DisputeParams, fraud_review
from ..workflows.price_sync import price_sync
from ..workflows.seasonal_markdown import MarkdownParams, seasonal_markdown
from ..workflows.warehouse_transfer import TransferParams, warehouse_transfer
from . import WEB_BASE_URL, bullet, heading, run_url, say, start


def _start[In, T, E: Error](
    label: str,
    workflow: Graph[In, T] | DurableFunction[In, T, E],
    input: In,
) -> bool:
    """Start one run and print its address."""
    run_id = start(workflow, input)
    if run_id is None:
        say(f'{label} did not start')
        return False
    say(f'{label:22s} ->  {run_url(run_id)}')
    return True


def run() -> int:
    """Start one run of each back office workflow. Returns a process exit code."""
    heading('Acme Clothing: maintenance')
    say(f'database: {DATABASE.database_name}  (resolved from {DATABASE.source})')

    match store.list_catalog():
        case Err(error):
            say(f'cannot read the catalog: {error.message}')
            return 1
        case Ok(catalog):
            if not catalog:
                say('the catalog is empty: run the seed scenario first')
                return 1
            skus = [entry.product.sku for entry in catalog]

    heading('back office runs')
    started = [
        _start('price_sync', price_sync, CampaignParams(campaign_id='SYNC-0001', sku=skus[0])),
        _start(
            'customer_winback',
            customer_winback,
            WinbackParams(
                segment='winback-manual',
                older_than_minutes=tuning.ABANDONED_CART_AGE_MINUTES,
            ),
        ),
        _start(
            'warehouse_transfer',
            warehouse_transfer,
            TransferParams(sku=skus[1], quantity=5),
        ),
        _start(
            'seasonal_markdown',
            seasonal_markdown,
            MarkdownParams(
                campaign_id='MARKDOWN-0001',
                skus=tuple(skus[: tuning.FLASH_SALE_SKUS]),
            ),
        ),
    ]

    match store.list_returnable_orders(1):
        case Err(error):
            say(f'cannot look for a disputed order: {error.message}')
            return 1
        case Ok(orders):
            if not orders:
                say('fraud_review skipped: no captured order to dispute yet')
                say('run steady first, then run this scenario again')
                return 0 if all(started) else 1
            disputed_order_id = orders[0][0]

    started.append(
        _start(
            'fraud_review',
            fraud_review,
            DisputeParams(order_id=disputed_order_id, amount_cents=4_900),
        ),
    )

    heading('what to watch')
    bullet(f'{WEB_BASE_URL}  the web UI, page Durable functions')
    bullet('price_sync waits for both publishes; compare it with flash_sale')
    bullet('seasonal_markdown ends with one node after the fan-out')
    bullet('fraud_review waits for a person when the reconciliation fails')
    return 0 if all(started) else 1
