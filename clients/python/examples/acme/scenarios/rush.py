# clients/python/examples/acme/scenarios/rush.py
"""A burst of orders, to fill the queues.

    uv run python -m examples.acme.scenarios rush

Orders arrive faster than the worker can finish them, so the queue caps apply
and runs wait. `payments` has priority 1, so authorizations are claimed before
the work of the other queues.
"""

from __future__ import annotations

import time

from horsies import Err, Ok

from .. import tuning
from ..settings import DATABASE
from . import (
    WEB_BASE_URL,
    bullet,
    heading,
    load_catalog_or_explain,
    place_order,
    say,
)
from .steady import send_standalone, start_fulfillment


def run() -> int:
    """Place a burst of orders. Returns a process exit code."""
    heading('Acme Clothing: rush')
    say(f'database: {DATABASE.database_name}  (resolved from {DATABASE.source})')

    match load_catalog_or_explain():
        case Err(_):
            return 1
        case Ok(catalog):
            if not catalog:
                return 1
            entries = catalog

    interval = tuning.RUSH_WINDOW_SECONDS / tuning.RUSH_ORDER_COUNT
    heading('what to watch')
    bullet(f'{WEB_BASE_URL}  the web UI')
    bullet('Tasks: the runs that wait, and their queues')
    bullet('Workers: busy seats and claimed attempts')
    say()

    heading(f'{tuning.RUSH_ORDER_COUNT} orders, one every {interval:.1f} s')
    placed = 0
    incomplete = 0
    for _index in range(tuning.RUSH_ORDER_COUNT):
        match place_order(entries):
            case Err(error):
                say(f'could not place an order: {error.operation}: {error.message}')
                return 1
            case Ok(order):
                placed += 1
                started = start_fulfillment(order)
                sent = send_standalone(order)
                if not (started and sent):
                    incomplete += 1
        time.sleep(interval)

    say()
    say(f'placed {placed} orders in about {tuning.RUSH_WINDOW_SECONDS} s')
    bullet('the waiting runs drain on their own')
    if incomplete:
        say(f'{incomplete} orders miss a run: the lines above say why')
        return 1
    return 0
