"""A record that does not read ends the wake-up as an unreadable record, whatever the body does after it: code of the app
outside the body can take the signal of the record (a helper that handles every exception, `asyncio.wait`), and a fallback
value would hide the record. Each later call of the context ends the body again. A scripted core gives the answers."""

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from collections.abc import Awaitable
from datetime import timedelta
from typing import Any, Protocol

import pytest

import perennial
from perennial.core.bridge_dict import BridgeDict
from perennial.core.durable import wrap_async_durable_body, wrap_blocking_durable_body
from tests.task_support import WEEK

_RUN = uuid.UUID('01990000-0000-7000-8000-000000000001')
_PRICE = perennial.PublishedValue('ur_price', int)
_FALLBACK = 7


@perennial.durable_function(
    'ur_market', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK, published=(_PRICE,)
)
async def _market(ctx: perennial.AsyncWorkflowContext, value: None) -> perennial.WorkflowResult[int]:
    _ = (ctx, value)
    return perennial.Ok(1)


_MARKET_RUN = _market.ref(perennial.WorkflowRunId(_RUN))


class _Way(Protocol):
    """Code outside a body that waits for a call and takes whatever the call raises."""

    def __call__[A](self, call: Awaitable[A], /) -> Awaitable[object]: ...


async def _take_every_exception[A](call: Awaitable[A]) -> A | BaseException:
    try:
        return await call
    except BaseException as taken:
        return taken


async def _suppress[A](call: Awaitable[A]) -> None:
    with contextlib.suppress(BaseException):
        await call


async def _wait_for_the_task[A](call: Awaitable[A]) -> None:
    await asyncio.wait([asyncio.ensure_future(call)])


async def _gather[A](call: Awaitable[A]) -> None:
    await asyncio.gather(call, return_exceptions=True)


_WAYS: dict[str, _Way] = {
    'a-helper-that-takes-every-exception': _take_every_exception,
    'suppress': _suppress,
    'wait': _wait_for_the_task,
    'gather': _gather,
}


class _Core:
    """Answers each call with the published value `"three"`, which is no `int`, and counts the calls."""

    origin = root_origin = {'kind': 'SENT_BY_CALLER'}  # noqa: RUF012 -- the shape of the native context
    input_bytes = b'null'

    def __init__(self) -> None:
        self.calls = 0

    def dispatch_wire_blocking(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
        _ = (meta, values)
        self.calls += 1
        stored = b'\x00' + json.dumps('three').encode()
        answer = {
            'kind': 'workflow_published',
            'stored_value': {'offset': 0, 'length': len(stored)},
            'codec_role': 'PUBLISHED_VALUE',
            'codec_root': str(_RUN),
            'step_seq': 1,
        }
        return True, json.dumps({'answer': answer}).encode(), stored

    async def dispatch_wire_async(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
        return self.dispatch_wire_blocking(meta, values)


def _assert_unreadable(end: BridgeDict) -> None:
    assert (end['kind'], end.get('record'), end.get('declared_type')) == ('RECORD_UNREADABLE', 'RECORDED_CALL', 'int'), end


@pytest.mark.parametrize('way', _WAYS)
def test_a_body_that_goes_on_after_an_unreadable_record_ends_as_an_unreadable_record(way: str) -> None:
    @perennial.durable_function(
        'ur_reader', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK
    )
    async def reader(ctx: perennial.AsyncWorkflowContext, value: None) -> perennial.WorkflowResult[int]:
        _ = value
        _ = await _WAYS[way](ctx.published(_MARKET_RUN, _PRICE))
        return perennial.Ok(_FALLBACK)

    core: Any = _Core()
    _assert_unreadable(asyncio.run(wrap_async_durable_body(reader)(core)))


def test_a_blocking_body_that_goes_on_after_an_unreadable_record_ends_as_an_unreadable_record() -> None:
    @perennial.durable_function(
        'ur_blocking_reader', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK
    )
    def reader(ctx: perennial.WorkflowContext, value: None) -> perennial.WorkflowResult[int]:
        _ = value
        with contextlib.suppress(BaseException):
            _ = ctx.published(_MARKET_RUN, _PRICE)
        return perennial.Ok(_FALLBACK)

    core: Any = _Core()
    _assert_unreadable(wrap_blocking_durable_body(reader)(core))


def test_a_later_call_after_an_unreadable_record_reaches_no_core_and_ends_the_body() -> None:
    @perennial.durable_function(
        'ur_two_calls', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK
    )
    async def reader(ctx: perennial.AsyncWorkflowContext, value: None) -> perennial.WorkflowResult[int]:
        _ = value
        await _suppress(ctx.published(_MARKET_RUN, _PRICE))
        _ = await ctx.published(_MARKET_RUN, _PRICE)
        raise AssertionError('the second call gave an answer')

    core: Any = _Core()
    _assert_unreadable(asyncio.run(wrap_async_durable_body(reader)(core)))
    assert core.calls == 1
