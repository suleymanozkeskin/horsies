# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The tasks and the worker app of the live tests of the Python client fixes (`HORSIES_APP_LOCATOR` entry point).

One input record per task. The record `Order` has a `ClassVar` (no field), a `Literal`, an optional int, a date, an
enum and a nested model, so one stored input that does not read can hit each read of the codec.
"""

from __future__ import annotations

import asyncio
import datetime
import enum
import os
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, ClassVar, Literal, TypedDict, cast

import pydantic

import horsies

SECOND = timedelta(seconds=1)
HOLD_QUEUE = horsies.Queue('fix_hold', priority=3)


class Color(enum.Enum):
    RED = 'red'


class Line(pydantic.BaseModel):
    quantity: int


@dataclass(frozen=True)
class Order:
    kind: ClassVar[str] = 'order'
    mode: Literal['a', 'b']
    count: int | None
    day: datetime.date
    color: Color
    line: Line


def order_of(count: int | None) -> Order:
    return Order(mode='a', count=count, day=datetime.date(2026, 1, 1), color=Color.RED, line=Line(quantity=2))


class Ticket(TypedDict):
    seat: int


def ticket_of(seat: int) -> Ticket:
    return {'seat': seat}


@dataclass(frozen=True)
class Echo:
    text: str


def _options(execution: horsies.Execution) -> dict[str, Any]:
    options: dict[str, Any] = {
        'execution': execution,
        'queue': HOLD_QUEUE,
        'timeout': 10 * SECOND,
        'retry': horsies.Retry.none(),
        'retention': horsies.Retention.days(1),
    }
    if execution is horsies.Execution.ISOLATED:
        options['cancel_grace'] = SECOND
        options['on_stop_request'] = horsies.OnStopRequest.KILL_AFTER_GRACE
    return options


@horsies.task('fix_order_async', **_options(horsies.Execution.SHARED))
async def order_async(attempt: horsies.AsyncAttempt, order: Order) -> horsies.TaskResult[str]:
    return horsies.Ok(f'{order.kind}:{order.line.quantity}:{os.getpid()}')


@horsies.task('fix_order_thread', **_options(horsies.Execution.SHARED))
def order_thread(attempt: horsies.Attempt, order: Order) -> horsies.TaskResult[str]:
    return horsies.Ok(f'{order.kind}:{order.line.quantity}:{os.getpid()}')


@horsies.task('fix_order_isolated', **_options(horsies.Execution.ISOLATED))
def order_isolated(attempt: horsies.Attempt, order: Order) -> horsies.TaskResult[str]:
    return horsies.Ok(f'{order.kind}:{order.line.quantity}:{os.getpid()}')


@horsies.task('fix_ticket_async', **_options(horsies.Execution.SHARED))
async def ticket_async(attempt: horsies.AsyncAttempt, ticket: Ticket) -> horsies.TaskResult[str]:
    return horsies.Ok(f'seat:{ticket["seat"]}')


@horsies.task('fix_ticket_thread', **_options(horsies.Execution.SHARED))
def ticket_thread(attempt: horsies.Attempt, ticket: Ticket) -> horsies.TaskResult[str]:
    return horsies.Ok(f'seat:{ticket["seat"]}')


@horsies.task('fix_ticket_isolated', **_options(horsies.Execution.ISOLATED))
def ticket_isolated(attempt: horsies.Attempt, ticket: Ticket) -> horsies.TaskResult[str]:
    return horsies.Ok(f'seat:{ticket["seat"]}')


@horsies.task('fix_echo', **_options(horsies.Execution.SHARED))
async def echo(attempt: horsies.AsyncAttempt, value: Echo) -> horsies.TaskResult[str]:
    return horsies.Ok(value.text)


@horsies.task('fix_wrong_type_async', **_options(horsies.Execution.SHARED))
async def wrong_type_async(attempt: horsies.AsyncAttempt, value: Echo) -> horsies.TaskResult[int]:
    return cast('horsies.TaskResult[int]', horsies.Ok(value.text))


@horsies.task('fix_wrong_type_thread', **_options(horsies.Execution.SHARED))
def wrong_type_thread(attempt: horsies.Attempt, value: Echo) -> horsies.TaskResult[int]:
    return cast('horsies.TaskResult[int]', horsies.Ok(value.text))


@horsies.task('fix_wrong_type_isolated', **_options(horsies.Execution.ISOLATED))
def wrong_type_isolated(attempt: horsies.Attempt, value: Echo) -> horsies.TaskResult[int]:
    return cast('horsies.TaskResult[int]', horsies.Ok(value.text))


@horsies.task('fix_nan_async', **_options(horsies.Execution.SHARED))
async def nan_async(attempt: horsies.AsyncAttempt, value: Echo) -> horsies.TaskResult[float]:
    return horsies.Ok(float('nan'))


@horsies.task('fix_nan_thread', **_options(horsies.Execution.SHARED))
def nan_thread(attempt: horsies.Attempt, value: Echo) -> horsies.TaskResult[float]:
    return horsies.Ok(float('nan'))


@horsies.task('fix_nan_isolated', **_options(horsies.Execution.ISOLATED))
def nan_isolated(attempt: horsies.Attempt, value: Echo) -> horsies.TaskResult[float]:
    return horsies.Ok(float('nan'))


@dataclass(frozen=True)
class MarkerPath:
    path: str


@horsies.task(
    'fix_slow_async',
    execution=horsies.Execution.SHARED,
    queue=horsies.Queue('fix_slow', priority=3),
    timeout=SECOND,
    cancel_grace=SECOND,
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
)
async def slow_async(attempt: horsies.AsyncAttempt, marker: MarkerPath) -> horsies.TaskResult[str]:
    await asyncio.sleep(3)
    with open(marker.path, 'a', encoding='utf-8') as handle:
        handle.write('ran after the timeout\n')
    return horsies.Ok('late')


DEFINITIONS = horsies.Definitions(
    tasks=(
        order_async,
        order_thread,
        order_isolated,
        ticket_async,
        ticket_thread,
        ticket_isolated,
        echo,
        slow_async,
        wrong_type_async,
        wrong_type_thread,
        wrong_type_isolated,
        nan_async,
        nan_thread,
        nan_isolated,
    )
)


def _build() -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        'fix-worker',
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=5 * SECOND),
        shared_thread=horsies.SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=5 * SECOND),
        isolated=horsies.IsolatedProcesses(count=1),
        shutdown_wait_limit=10 * SECOND,
    )
    created = horsies.AsyncHorsies.create(
        DEFINITIONS, database=horsies.Database(url=os.environ['DATABASE_URL']), worker=worker
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def __getattr__(name: str) -> Any:
    match name:
        case 'fix_app':
            return _build()
        case _:
            raise AttributeError(name)
