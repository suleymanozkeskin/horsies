# clients/python/examples/acme/scenarios/steady.py
"""Place orders on the rhythm of a shop day until Ctrl-C.

    uv run python -m examples.acme.scenarios steady

Each order starts one `order_fulfillment` run and two sends. The failures of
the demo appear on their own over time: retried authorizations, declined cards,
short stock, a stalled invoice, and the promotion faults.

The order rate follows a daily demand curve of the shop's time zone
(`STEADY_HOURLY_DEMAND`) with a short wave on top.
"""

from __future__ import annotations

import math
import time
from collections.abc import Sequence
from datetime import datetime
from zoneinfo import ZoneInfo

from horsies import Err, Ok

from .. import simulate, tuning
from ..domain import CatalogEntry, Order
from ..settings import DATABASE
from ..tasks.promotions import (
    LoyaltyInput,
    PromotionsInput,
    apply_promotions,
    compute_loyalty_points,
)
from ..workflows.order_fulfillment import order_fulfillment
from ..workflows.restock import RestockParams, restock
from . import (
    WEB_BASE_URL,
    bullet,
    heading,
    load_catalog_or_explain,
    open_return_for,
    place_order,
    run_url,
    say,
    send,
    start,
    will_find_damage,
)


def demand_factor(now_epoch: float) -> float:
    """Demand at this moment: the hourly curve of the shop times a wave.

    The hourly profile is interpolated, so the rate moves between hours without
    steps. A lower bound keeps orders coming at night.
    """
    local = datetime.fromtimestamp(now_epoch, tz=ZoneInfo(tuning.STEADY_TIMEZONE))
    hour = local.hour + local.minute / 60.0
    profile = tuning.STEADY_HOURLY_DEMAND
    base_low = profile[int(hour) % 24]
    base_high = profile[(int(hour) + 1) % 24]
    base = base_low + (base_high - base_low) * (hour - int(hour))
    ripple = 1.0 + tuning.STEADY_RIPPLE_AMPLITUDE * math.sin(
        math.tau * now_epoch / (tuning.STEADY_RIPPLE_PERIOD_MINUTES * 60),
    )
    return max(0.05, base * ripple)


def start_fulfillment(order: Order) -> bool:
    """Start the order graph for one order and print its address. False after it printed why not."""
    run_id = start(order_fulfillment, order)
    if run_id is None:
        return False
    say(
        f'{order.order_id}  {len(order.lines)} line(s), '
        f'{order.total_cents / 100:.2f} EUR  ->  {run_url(run_id)}'
    )
    return True


def send_standalone(order: Order) -> bool:
    """Send the two tasks of an order that are not part of the graph. False when one was not sent."""
    promotions = send(apply_promotions, PromotionsInput(order_id=order.order_id))
    loyalty = send(
        compute_loyalty_points,
        LoyaltyInput(customer_id=order.customer_id, order_id=order.order_id),
    )
    return promotions is not None and loyalty is not None


def spawn_return(order: Order) -> None:
    """Open a return against an order and start its review run."""
    line = order.lines[0]
    started = open_return_for(order.order_id, line.sku, line.quantity)
    if started is None:
        return
    marker = 'damaged, will wait for a person' if will_find_damage(started.return_id) else 'resellable'
    say(
        f'{started.return_id}  return on {order.order_id} ({marker})  ->  '
        f'{run_url(started.run_id)}'
    )


def spawn_restock() -> None:
    """Start a supplier restock, which has the quorum join."""
    run_id = start(restock, RestockParams(suppliers=tuple(tuning.SUPPLIERS)))
    if run_id is not None:
        say(
            f'restock   {len(tuning.SUPPLIERS)} feeds, quorum '
            f'{tuning.RESTOCK_MIN_SUCCESSFUL_FEEDS}  ->  {run_url(run_id)}'
        )


def _what_to_watch() -> None:
    heading('what to watch')
    bullet(f'{WEB_BASE_URL}  the web UI')
    bullet('Tasks: retried authorizations, CARD_DECLINED, INSUFFICIENT_STOCK')
    bullet('Tasks: UNHANDLED_EXCEPTION, DATA_CORRUPTION, LOYALTY_ENGINE_BUG')
    bullet('Tasks: a stalled invoice render that passes its timeout')
    bullet('Durable functions: graph runs, and review runs that wait for a person')
    bullet('decide the waiting reviews: python -m examples.acme.scenarios decide-returns')
    bullet('Workers: seats, child processes, CPU and memory')
    say()
    bullet('pause a running workflow from its run page, then resume it')
    bullet('Ctrl-C stops new orders; the runs that started go on')


def run() -> int:
    """Place orders until interrupted. Returns a process exit code."""
    heading('Acme Clothing: steady')
    say(f'database: {DATABASE.database_name}  (resolved from {DATABASE.source})')

    match load_catalog_or_explain():
        case Err(_):
            return 1
        case Ok(catalog):
            if not catalog:
                return 1
            entries: Sequence[CatalogEntry] = catalog

    _what_to_watch()
    heading('orders')

    placed = 0
    try:
        while True:
            match place_order(entries):
                case Err(error):
                    say(f'could not place an order: {error.operation}: {error.message}')
                    return 1
                case Ok(order):
                    placed += 1
                    start_fulfillment(order)
                    send_standalone(order)
                    if placed % tuning.RETURN_SPAWN_EVERY == 0:
                        spawn_return(order)
                    if placed % tuning.RESTOCK_SPAWN_EVERY == 0:
                        spawn_restock()
            time.sleep(
                simulate.integer(
                    tuning.STEADY_MIN_INTERARRIVAL_SECONDS,
                    tuning.STEADY_MAX_INTERARRIVAL_SECONDS,
                    order.order_id,
                    'interarrival',
                )
                / demand_factor(time.time()),
            )
    except KeyboardInterrupt:
        say(f'\nstopped after placing {placed} orders')
        return 0
