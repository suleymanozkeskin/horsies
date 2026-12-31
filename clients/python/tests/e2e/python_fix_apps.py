# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The tasks and the worker app of the live tests of the Python client fixes (`PERENNIAL_APP_LOCATOR` entry point).

One input record per task. The record `Order` has a `ClassVar` (no field), a `Literal`, an optional int, a date, an
enum and a nested model, so one stored input that does not read can hit each read of the codec.
"""

from __future__ import annotations

import asyncio
import datetime
import enum
import os
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, ClassVar, Literal, TypedDict, cast

import pydantic

import perennial
from tests import environment

SECOND = timedelta(seconds=1)
HOLD_QUEUE = perennial.Queue('fix_hold', priority=3)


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


def _options(execution: perennial.Execution) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    options: dict[str, Any] = {  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        'execution': execution,
        'queue': HOLD_QUEUE,
        'timeout': 10 * SECOND,
        'retry': perennial.Retry.none(),
        'retention': perennial.Retention.days(1),
    }
    if execution is perennial.Execution.ISOLATED:
        options['cancel_grace'] = SECOND
        options['on_stop_request'] = perennial.OnStopRequest.KILL_AFTER_GRACE
    return options


@perennial.task('fix_order_async', **_options(perennial.Execution.SHARED))
async def order_async(attempt: perennial.AsyncAttempt, order: Order) -> perennial.TaskResult[str]:
    return perennial.Ok(f'{order.kind}:{order.line.quantity}:{os.getpid()}')


@perennial.task('fix_order_thread', **_options(perennial.Execution.SHARED))
def order_thread(attempt: perennial.Attempt, order: Order) -> perennial.TaskResult[str]:
    return perennial.Ok(f'{order.kind}:{order.line.quantity}:{os.getpid()}')


@perennial.task('fix_order_isolated', **_options(perennial.Execution.ISOLATED))
def order_isolated(attempt: perennial.Attempt, order: Order) -> perennial.TaskResult[str]:
    return perennial.Ok(f'{order.kind}:{order.line.quantity}:{os.getpid()}')


@perennial.task('fix_ticket_async', **_options(perennial.Execution.SHARED))
async def ticket_async(attempt: perennial.AsyncAttempt, ticket: Ticket) -> perennial.TaskResult[str]:
    return perennial.Ok(f'seat:{ticket["seat"]}')


@perennial.task('fix_ticket_thread', **_options(perennial.Execution.SHARED))
def ticket_thread(attempt: perennial.Attempt, ticket: Ticket) -> perennial.TaskResult[str]:
    return perennial.Ok(f'seat:{ticket["seat"]}')


@perennial.task('fix_ticket_isolated', **_options(perennial.Execution.ISOLATED))
def ticket_isolated(attempt: perennial.Attempt, ticket: Ticket) -> perennial.TaskResult[str]:
    return perennial.Ok(f'seat:{ticket["seat"]}')


@perennial.task('fix_interrupt_async', **_options(perennial.Execution.SHARED))
async def interrupt_async(attempt: perennial.AsyncAttempt, value: Echo) -> perennial.TaskResult[str]:
    raise KeyboardInterrupt(value.text)


@perennial.task('fix_interrupt_thread', **_options(perennial.Execution.SHARED))
def interrupt_thread(attempt: perennial.Attempt, value: Echo) -> perennial.TaskResult[str]:
    raise KeyboardInterrupt(value.text)


@perennial.task('fix_interrupt_isolated', **_options(perennial.Execution.ISOLATED))
def interrupt_isolated(attempt: perennial.Attempt, value: Echo) -> perennial.TaskResult[str]:
    raise KeyboardInterrupt(value.text)


@perennial.task('fix_echo', **_options(perennial.Execution.SHARED))
async def echo(attempt: perennial.AsyncAttempt, value: Echo) -> perennial.TaskResult[str]:
    return perennial.Ok(value.text)


@perennial.task('fix_wrong_type_async', **_options(perennial.Execution.SHARED))
async def wrong_type_async(attempt: perennial.AsyncAttempt, value: Echo) -> perennial.TaskResult[int]:
    return cast('perennial.TaskResult[int]', perennial.Ok(value.text))  # SAFETY: the body returns the text of the input where the declared result is an `int`, on purpose: the fix under test refuses a result of the wrong type


@perennial.task('fix_wrong_type_thread', **_options(perennial.Execution.SHARED))
def wrong_type_thread(attempt: perennial.Attempt, value: Echo) -> perennial.TaskResult[int]:
    return cast('perennial.TaskResult[int]', perennial.Ok(value.text))  # SAFETY: the body returns the text of the input where the declared result is an `int`, on purpose: the fix under test refuses a result of the wrong type


@perennial.task('fix_wrong_type_isolated', **_options(perennial.Execution.ISOLATED))
def wrong_type_isolated(attempt: perennial.Attempt, value: Echo) -> perennial.TaskResult[int]:
    return cast('perennial.TaskResult[int]', perennial.Ok(value.text))  # SAFETY: the body returns the text of the input where the declared result is an `int`, on purpose: the fix under test refuses a result of the wrong type


@perennial.task('fix_nan_async', **_options(perennial.Execution.SHARED))
async def nan_async(attempt: perennial.AsyncAttempt, value: Echo) -> perennial.TaskResult[float]:
    return perennial.Ok(float('nan'))


@perennial.task('fix_nan_thread', **_options(perennial.Execution.SHARED))
def nan_thread(attempt: perennial.Attempt, value: Echo) -> perennial.TaskResult[float]:
    return perennial.Ok(float('nan'))


@perennial.task('fix_nan_isolated', **_options(perennial.Execution.ISOLATED))
def nan_isolated(attempt: perennial.Attempt, value: Echo) -> perennial.TaskResult[float]:
    return perennial.Ok(float('nan'))


@dataclass(frozen=True)
class MarkerPath:
    path: str


@perennial.task(
    'fix_slow_async',
    execution=perennial.Execution.SHARED,
    queue=perennial.Queue('fix_slow', priority=3),
    timeout=SECOND,
    cancel_grace=SECOND,
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def slow_async(attempt: perennial.AsyncAttempt, marker: MarkerPath) -> perennial.TaskResult[str]:
    await asyncio.sleep(3)
    with open(marker.path, 'a', encoding='utf-8') as handle:  # noqa: ASYNC230 -- one short marker write; the file is the proof that the body ran
        handle.write('ran after the timeout\n')
    return perennial.Ok('late')


DRAIN_SECONDS = 2.5


def _started_then_finished(marker: MarkerPath) -> str:
    with open(marker.path, 'a', encoding='utf-8') as handle:
        handle.write('started\n')
    time.sleep(DRAIN_SECONDS)
    return 'finished'


@perennial.task('fix_drain_async', **_options(perennial.Execution.SHARED))
async def drain_async(attempt: perennial.AsyncAttempt, marker: MarkerPath) -> perennial.TaskResult[str]:
    with open(marker.path, 'a', encoding='utf-8') as handle:  # noqa: ASYNC230 -- one short marker write before the drain; the file is the proof that the body started
        handle.write('started\n')
    await asyncio.sleep(DRAIN_SECONDS)
    return perennial.Ok('finished')


@perennial.task('fix_drain_thread', **_options(perennial.Execution.SHARED))
def drain_thread(attempt: perennial.Attempt, marker: MarkerPath) -> perennial.TaskResult[str]:
    return perennial.Ok(_started_then_finished(marker))


@perennial.task('fix_drain_isolated', **_options(perennial.Execution.ISOLATED))
def drain_isolated(attempt: perennial.Attempt, marker: MarkerPath) -> perennial.TaskResult[str]:
    return perennial.Ok(_started_then_finished(marker))


FLOW_QUEUE = perennial.Queue('fix_flow', priority=2)


@perennial.durable_function(
    'fix_interrupt_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=FLOW_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
)
async def interrupt_flow(ctx: perennial.AsyncWorkflowContext, text: str) -> perennial.WorkflowResult[str]:
    raise KeyboardInterrupt(text)


@perennial.durable_function(
    'fix_plain_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=FLOW_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(1),
)
async def plain_flow(ctx: perennial.AsyncWorkflowContext, text: str) -> perennial.WorkflowResult[str]:
    return perennial.Ok(text)


DEFINITIONS = perennial.Definitions(
    tasks=(
        order_async,
        order_thread,
        order_isolated,
        ticket_async,
        ticket_thread,
        ticket_isolated,
        interrupt_async,
        interrupt_thread,
        interrupt_isolated,
        drain_async,
        drain_thread,
        drain_isolated,
        echo,
        slow_async,
        wrong_type_async,
        wrong_type_thread,
        wrong_type_isolated,
        nan_async,
        nan_thread,
        nan_isolated,
    ),
    workflows=(interrupt_flow, plain_flow),
)


def _build() -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        'fix-worker',
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=1, max_drain_time=5 * SECOND),
        shared_thread=perennial.SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=5 * SECOND),
        isolated=perennial.IsolatedProcesses(count=1),
        shutdown_wait_limit=10 * SECOND,
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
    )
    created = perennial.AsyncPerennial.create(
        DEFINITIONS, database=perennial.Database(url=environment.required_variable('DATABASE_URL')), worker=worker
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> Any:
    match name:
        case 'fix_app':
            return _build()
        case _:
            raise AttributeError(name)
