# clients/python/examples/acme/scenarios/problem_child.py
"""Deliberate business failures.

    uv run python -m examples.acme.scenarios problem-child

It makes three kinds of trouble:

  * returns of captured orders, some of which the inspection finds damaged, so
    the run waits for a person (see the `decide-returns` scenario);
  * orders whose card the issuer declines;
  * one order with a discontinued SKU, so the reservation fails and the nodes
    after it are skipped.

The outcomes are a stable hash of the order id, so the scenario moves the order
sequence on until it finds ids with the outcome it needs.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence

from horsies import Err, Ok

from .. import simulate, store, tuning
from ..domain import CatalogEntry, Order
from ..settings import DATABASE
from . import (
    WEB_BASE_URL,
    bullet,
    heading,
    load_catalog_or_explain,
    open_return_for,
    reserve_order_id,
    run_url,
    say,
    store_order,
    will_find_damage,
)
from .steady import send_standalone, start_fulfillment


def _order_that(
    wanted: Callable[[str], bool],
    catalog: Sequence[CatalogEntry],
) -> Order | None:
    """Store an order whose id has the wanted draws. None after it printed why."""
    match reserve_order_id(wanted):
        case Err(error):
            say(f'could not reserve an order id: {error.message}')
            return None
        case Ok(order_id):
            if order_id is None:
                say('no order id in range has that draw: check the rates')
                return None
    match store_order(order_id, catalog):
        case Err(error):
            say(f'could not store {order_id}: {error.message}')
            return None
        case Ok(order):
            return order


def _declines(order_id: str) -> bool:
    return simulate.draw(tuning.CARD_DECLINE_RATE, order_id, 'card')


def _runs_short(order_id: str) -> bool:
    return simulate.draw(tuning.STOCK_SHORTFALL_RATE, order_id, 'shortfall')


def _open_returns() -> int:
    """Start a return run for each returnable order. Returns an exit code."""
    heading(f'up to {tuning.PROBLEM_CHILD_RETURNS} returns')
    match store.list_returnable_orders(tuning.PROBLEM_CHILD_RETURNS):
        case Err(error):
            say(f'could not list returnable orders: {error.message}')
            return 1
        case Ok(returnable):
            if not returnable:
                say('no captured order to return yet: run steady first')
            exit_code = 0
            for order_id, sku, quantity in returnable:
                started = open_return_for(order_id, sku, quantity)
                if started is None:
                    exit_code = 1
                    continue
                damaged = will_find_damage(started.return_id)
                say(
                    f'{started.return_id}  {"damaged" if damaged else "resellable"}'
                    f'  ->  {run_url(started.run_id)}'
                )
            return exit_code


def run() -> int:
    """Create the failures. Returns a process exit code."""
    heading('Acme Clothing: problem child')
    say(f'database: {DATABASE.database_name}  (resolved from {DATABASE.source})')

    match load_catalog_or_explain():
        case Err(_):
            return 1
        case Ok(catalog):
            if not catalog:
                return 1
            entries = catalog

    heading(f'{tuning.PROBLEM_CHILD_DECLINES} orders that will be declined')
    for _index in range(tuning.PROBLEM_CHILD_DECLINES):
        declined = _order_that(_declines, entries)
        if declined is None:
            return 1
        started = start_fulfillment(declined)
        sent = send_standalone(declined)
        if not (started and sent):
            return 1

    heading('one order with a discontinued SKU')
    short = _order_that(_runs_short, entries)
    if short is None:
        return 1
    if not start_fulfillment(short):
        return 1

    if _open_returns() != 0:
        return 1

    heading('what to watch')
    bullet(f'{WEB_BASE_URL}  the web UI')
    bullet('Tasks: CARD_DECLINED, INSUFFICIENT_STOCK, DAMAGED_ITEM')
    bullet('Durable functions: the skipped nodes of a failed order')
    bullet('  a damaged return waits for a person')
    bullet('decide them: python -m examples.acme.scenarios decide-returns')
    return 0
