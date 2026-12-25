# clients/python/examples/acme/scenarios/__init__.py
"""Shared scenario helpers: order building, sends, starts, and printed lines.

Orders are built, not invented. Each choice (customer, lines, quantities, sizes,
prices) is a stable hash of the order id, so the same id gives the same order,
and an order that failed once fails the same way again.

Three of those choices give difficult data on purpose:

  * `STOCK_SHORTFALL_RATE` puts a discontinued SKU on the order, so the
    reservation fails against the stock row;
  * `PROMOTION_BUNDLE_BUG_RATE` marks the order down to clearance prices, which
    reaches the bundle pricing division;
  * `PROMOTION_SIZE_CODE_BUG_RATE` writes a size code that the promotions have
    no multiplier for.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Final

from horsies import (
    AnyWorkflowRunRef,
    StartBy,
    DurableFunction,
    Err,
    Error,
    Graph,
    MaybeSent,
    MaybeStarted,
    NotSent,
    NotStarted,
    Ok,
    Sent,
    Started,
    Task,
)
from horsies.sets import StartOutcome

from .. import simulate, store, tuning
from ..app import app
from ..domain import CatalogEntry, Order, OrderLine
from ..store import StoreResult
from ..workflows.returns_review import ReturnsParams, returns_review

WEB_BASE_URL: Final[str] = os.environ.get('ACME_WEB_URL', 'http://127.0.0.1:8600')
"""Where the web UI listens. Set `ACME_WEB_URL` for another host or port."""


def say(text: str = '') -> None:
    """Print one line and flush it.

    Scenarios are often piped into another program, where Python holds stdout
    in a buffer and a running scenario looks like a stopped one.
    """
    print(text, flush=True)


def heading(text: str) -> None:
    """Print a section heading."""
    say(f'\n{text}\n{"-" * len(text)}')


def bullet(text: str) -> None:
    """Print one line of guidance."""
    say(f'  {text}')


def run_url(run_id: str) -> str:
    """The address of one run in the web UI."""
    return f'{WEB_BASE_URL}/runs/{run_id}'


def send[In, T, E: Error](
    task: Task[In, T, E],
    input: In,
    *,
    start_by: StartBy | None = None,
    delay: timedelta | None = None,
) -> str | None:
    """Send one task run. Returns its id, or None after it printed why not.

    A lost reply is repaired with `app.repeat`, which keeps the run id.
    """
    match app.send(task, input, start_by=start_by, delay=delay):
        case Sent(run):
            return run.id.to_text()
        case NotSent(reason):
            say(f'send refused: {reason.code}')
            return None
        case MaybeSent() as maybe:
            match app.repeat(maybe):
                case Sent(run):
                    return run.id.to_text()
                case NotSent(reason):
                    say(f'send refused: {reason.code}')
                    return None
                case MaybeSent(reason):
                    say(f'send reply lost twice: {reason.code}')
                    return None


def start[In, T, E: Error](
    workflow: Graph[In, T] | DurableFunction[In, T, E],
    input: In,
) -> str | None:
    """Start one workflow run, of a graph or a durable function.

    Returns its id, or None after it printed why not.
    """
    match workflow:
        case Graph():
            return _started_id(app.start(workflow, input))
        case DurableFunction():
            return _started_id(app.start(workflow, input))


def _started_id[R: AnyWorkflowRunRef](outcome: StartOutcome[R]) -> str | None:
    """The run id of a start. A lost reply is repaired with `app.repeat`."""
    match outcome:
        case Started(run):
            return run.id.to_text()
        case NotStarted(reason):
            say(f'start refused: {reason.code}')
            return None
        case MaybeStarted() as maybe:
            match app.repeat(maybe):
                case Started(run):
                    return run.id.to_text()
                case NotStarted(reason):
                    say(f'start refused: {reason.code}')
                    return None
                case MaybeStarted(reason):
                    say(f'start reply lost twice: {reason.code}')
                    return None


def _customer_id(order_id: str) -> str:
    return f'CUS-{simulate.integer(1, 400, order_id, "customer"):04d}'


def _size_code(order_id: str, line_no: int, *, corrupt: bool) -> str:
    if corrupt and line_no == 1:
        return tuning.CORRUPT_SIZE_CODE
    return simulate.choice(tuning.SIZE_CODES, order_id, 'size', str(line_no))


def build_order(order_id: str, catalog: Sequence[CatalogEntry]) -> Order:
    """Shape one order from the catalog, deterministically from its id."""
    in_stock = [entry for entry in catalog if entry.stock.available > 0]
    discontinued = [entry for entry in catalog if entry.stock.on_hand == 0]
    if not in_stock:
        raise ValueError('catalog has no sellable stock : run the seed scenario')

    line_count = min(
        simulate.integer(
            tuning.MIN_LINES_PER_ORDER,
            tuning.MAX_LINES_PER_ORDER,
            order_id,
            'lines',
        ),
        len(in_stock),
    )
    picked = simulate.sample(in_stock, line_count, order_id, 'skus')
    if discontinued and simulate.draw(tuning.STOCK_SHORTFALL_RATE, order_id, 'shortfall'):
        picked[0] = simulate.choice(discontinued, order_id, 'discontinued')

    clearance = simulate.draw(tuning.PROMOTION_BUNDLE_BUG_RATE, order_id, 'bundle-bug')
    corrupt_size = simulate.draw(
        tuning.PROMOTION_SIZE_CODE_BUG_RATE, order_id, 'size-bug',
    )

    lines: list[OrderLine] = []
    for index, entry in enumerate(picked, start=1):
        quantity = (
            tuning.BUNDLE_MIN_QUANTITY
            if clearance
            else simulate.integer(
                tuning.MIN_QTY_PER_LINE,
                tuning.MAX_QTY_PER_LINE,
                order_id,
                'qty',
                str(index),
            )
        )
        lines.append(
            OrderLine(
                line_no=index,
                sku=entry.product.sku,
                size_code=_size_code(order_id, index, corrupt=corrupt_size),
                quantity=quantity,
                unit_price_cents=(
                    tuning.CLEARANCE_PRICE_CENTS if clearance else entry.product.price_cents
                ),
            ),
        )

    return Order(
        order_id=order_id,
        customer_id=_customer_id(order_id),
        status='placed',
        total_cents=sum(line.line_total_cents for line in lines),
        lines=lines,
        created_at=datetime.now(timezone.utc),
    )


def place_order(catalog: Sequence[CatalogEntry]) -> StoreResult[Order]:
    """Take the next order number, build that order, and store it."""
    match store.next_order_number():
        case Err(error):
            return Err(error)
        case Ok(number):
            order_id = f'ACME-{number:05d}'

    order = build_order(order_id, catalog)

    match store.insert_order(order):
        case Err(error):
            return Err(error)
        case Ok(_):
            return Ok(order)


def reserve_order_id(
    wanted: Callable[[str], bool],
    *,
    limit: int = 500,
) -> StoreResult[str | None]:
    """Move the order sequence on until an id whose draws match `wanted`.

    Outcomes are a stable hash of the order id, so a scenario that needs a
    declined payment looks for an id that the issuer declines. The order it
    then places is an ordinary order.
    """
    for _attempt in range(limit):
        match store.next_order_number():
            case Err(error):
                return Err(error)
            case Ok(number):
                order_id = f'ACME-{number:05d}'
        if wanted(order_id):
            return Ok(order_id)
    return Ok(None)


def store_order(order_id: str, catalog: Sequence[CatalogEntry]) -> StoreResult[Order]:
    """Build and persist an order under an id the caller already reserved."""
    order = build_order(order_id, catalog)
    match store.insert_order(order):
        case Err(error):
            return Err(error)
        case Ok(_):
            return Ok(order)


@dataclass(frozen=True)
class StartedReturn:
    """A return and the run that settles it."""

    return_id: str
    run_id: str


def open_return_for(order_id: str, sku: str, quantity: int) -> StartedReturn | None:
    """Take a return id and start a `returns_review` run for it.

    Returns None after it printed why it did not.
    """
    match store.next_return_number():
        case Err(error):
            say(f'no return number: {error.operation}: {error.message}')
            return None
        case Ok(number):
            return_id = f'RET-{number:05d}'

    run_id = start(
        returns_review,
        ReturnsParams(
            return_id=return_id, order_id=order_id, sku=sku, quantity=quantity,
        ),
    )
    if run_id is None:
        return None
    return StartedReturn(return_id=return_id, run_id=run_id)


def will_find_damage(return_id: str) -> bool:
    """Whether the inspection of this return finds damage.

    The draw is a stable hash of the return id, so it is known before the run.
    """
    return simulate.draw(tuning.RETURN_DAMAGE_RATE, return_id, 'damage')


def load_catalog_or_explain() -> StoreResult[list[CatalogEntry]]:
    """Read the catalog, or explain that the seed scenario has not run."""
    match store.list_catalog():
        case Err(error):
            say(f'cannot read the catalog: {error.operation}: {error.message}')
            say('run the seed scenario first')
            return Err(error)
        case Ok(catalog):
            if not catalog:
                say('the catalog is empty.')
                say('run the seed scenario first')
            return Ok(catalog)
