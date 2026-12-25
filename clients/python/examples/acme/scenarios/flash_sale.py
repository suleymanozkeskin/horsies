# clients/python/examples/acme/scenarios/flash_sale.py
"""Two sales and a burst of price updates with a deadline.

    uv run python -m examples.acme.scenarios flash-sale

The first campaign has at least one publish target that accepts it, so its run
completes. The second campaign has two targets that reject it, so the warm-up
is skipped and the run ends `NotCompleted(EndJoinNotMet)`. The scenario picks
campaign ids whose draws give those outcomes.

Then it sends the price updates, each with a deadline for its first attempt.
The sends that the queue does not start in time end with `DeadlinePassed`,
which is not a failure of the task.
"""

from __future__ import annotations

from datetime import timedelta

from horsies import Deadline, Err, Ok

from .. import simulate, store, tuning
from ..settings import DATABASE
from ..tasks.promotions import UpdatePriceInput, update_price
from ..workflows.flash_sale import CampaignParams, flash_sale
from . import WEB_BASE_URL, bullet, heading, run_url, say, send, start


def _both_reject(campaign_id: str) -> bool:
    """Whether the CDN and the origin both reject this campaign."""
    cdn = simulate.draw(tuning.CDN_REJECT_RATE, campaign_id, 'cdn-reject')
    origin = simulate.draw(tuning.ORIGIN_REJECT_RATE, campaign_id, 'origin-reject')
    return cdn and origin


def _campaign(prefix: str, *, both_reject: bool, limit: int = 500) -> str | None:
    """A campaign id with the wanted publish outcomes."""
    for index in range(limit):
        campaign_id = f'{prefix}-{index:04d}'
        if _both_reject(campaign_id) == both_reject:
            return campaign_id
    return None


def _start_sale(campaign_id: str, sku: str, label: str) -> bool:
    """Start one flash sale run and print its address."""
    run_id = start(flash_sale, CampaignParams(campaign_id=campaign_id, sku=sku))
    if run_id is None:
        return False
    say(f'{campaign_id}  ({label})  ->  {run_url(run_id)}')
    return True


def run() -> int:
    """Run both sales and the price burst. Returns a process exit code."""
    heading('Acme Clothing: flash sale')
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

    landing = _campaign('FLASH', both_reject=False)
    missing = _campaign('FLASH-MISS', both_reject=True)
    if landing is None or missing is None:
        say('could not find campaign ids with the outcomes this scenario needs')
        return 1

    heading('two campaigns')
    landing_started = _start_sale(landing, skus[0], 'completes: one target is enough')
    missing_started = _start_sale(missing, skus[1], 'both targets reject: the end is not met')

    deadline = Deadline.first_attempt(
        timedelta(seconds=tuning.PRICE_GOOD_UNTIL_SECONDS),
    )
    heading(
        f'{tuning.EXPIRING_PRICE_SENDS} price updates, '
        f'each to start within {tuning.PRICE_GOOD_UNTIL_SECONDS} s'
    )
    accepted = 0
    for index in range(tuning.EXPIRING_PRICE_SENDS):
        update = UpdatePriceInput(sku=skus[index % len(skus)], campaign_id=landing)
        if send(update_price, update, deadline=deadline) is not None:
            accepted += 1
    say(f'{accepted} sends accepted')

    heading('what to watch')
    bullet(f'{WEB_BASE_URL}  the web UI')
    bullet('Tasks: update_price runs that ended because the deadline passed')
    bullet('Durable functions: compare the two flash_sale runs')
    bullet('  a failed prewarm_search does not change the result of a sale')
    all_sent = accepted == tuning.EXPIRING_PRICE_SENDS
    return 0 if landing_started and missing_started and all_sent else 1
