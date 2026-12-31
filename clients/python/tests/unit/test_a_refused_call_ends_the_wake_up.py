"""A value that does not fit its declared type ends the wake-up, whatever the body does after it: the refusal comes before
the core gets the call, and a body that takes it and returns a value would complete without the call. Each later call of
the context raises the same refusal, and the core gets no call."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Any

import pytest

import perennial
from perennial.core.bridge_dict import BridgeDict
from perennial.core.durable import wrap_async_durable_body, wrap_blocking_durable_body
from tests.task_support import WEEK

_PRICE = perennial.PublishedValue('rc_price', int)
# kein-slop: ignore[no-known-value-widening] -- the type checker refuses a text for an int, and a program without a checker can give it
_WRONG: Any = 'three'


@perennial.task('rc_charge', execution=perennial.Execution.SHARED, timeout=timedelta(seconds=5), retention=WEEK)
async def _charge(attempt: perennial.AsyncAttempt, amount: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(amount)


@perennial.durable_function(
    'rc_child', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK
)
async def _child(ctx: perennial.AsyncWorkflowContext, amount: int) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(amount)


class _Core:
    """Gets no call: each call that reaches it fails the test."""

    origin = root_origin = {'kind': 'SENT_BY_CALLER'}  # noqa: RUF012 -- the shape of the native context
    input_bytes = b'null'
    is_replay_test = True

    def dispatch_wire_blocking(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
        raise AssertionError(f'the core got the call {meta!r} with {values!r}')

    async def dispatch_wire_async(self, meta: bytes, values: bytes) -> tuple[bool, bytes, bytes]:
        return self.dispatch_wire_blocking(meta, values)


def _assert_refused(end: BridgeDict, subject: str) -> None:
    assert (end['kind'], end.get('error_type')) == ('RAISED', 'PerennialDefect'), end
    assert subject in str(end.get('message')), end


type _Call = Callable[[perennial.AsyncWorkflowContext], Awaitable[object]]

# SAFETY: each value is one call of the context; the test awaits it and reads no result, because the call must raise.
_CALLS: dict[str, _Call] = {
    'ctx.run_step': lambda ctx: ctx.run_step(_charge, _WRONG),
    'ctx.start_step': lambda ctx: ctx.start_step(_charge, _WRONG),
    'ctx.run_inline_step': lambda ctx: ctx.run_inline_step(_charge, _WRONG),
    'ctx.run_child': lambda ctx: ctx.run_child(_child, _WRONG),
    'ctx.start_child': lambda ctx: ctx.start_child(_child, _WRONG, when_parent_ends=perennial.ChildAtParentEnd.CANCEL),
    'ctx.publish': lambda ctx: ctx.publish(_PRICE, _WRONG),
}


@pytest.mark.parametrize('subject', _CALLS)
def test_a_body_that_takes_the_refusal_of_a_value_does_not_complete(subject: str) -> None:
    @perennial.durable_function(
        'rc_takes', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK, published=(_PRICE,)
    )
    async def takes(ctx: perennial.AsyncWorkflowContext, value: None) -> perennial.WorkflowResult[int]:
        _ = value
        with contextlib.suppress(perennial.PerennialDefect):
            _ = await _CALLS[subject](ctx)
        return perennial.Ok(7)

    core: Any = _Core()
    _assert_refused(asyncio.run(wrap_async_durable_body(takes)(core)), subject)


def test_a_blocking_body_that_takes_the_refusal_of_a_value_does_not_complete() -> None:
    @perennial.durable_function(
        'rc_blocking_takes', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK
    )
    def takes(ctx: perennial.WorkflowContext, value: None) -> perennial.WorkflowResult[int]:
        _ = value
        with contextlib.suppress(perennial.PerennialDefect):
            _ = ctx.run_step(_charge, _WRONG)
        return perennial.Ok(7)

    core: Any = _Core()
    _assert_refused(wrap_blocking_durable_body(takes)(core), 'ctx.run_step')


def test_a_later_call_after_a_refused_value_raises_the_same_refusal_and_reaches_no_core() -> None:
    later: list[BaseException] = []

    @perennial.durable_function(
        'rc_two_calls', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(hours=1)), retention=WEEK
    )
    async def takes(ctx: perennial.AsyncWorkflowContext, value: None) -> perennial.WorkflowResult[int]:
        _ = value
        for amount in (_WRONG, 3):
            try:
                _ = await ctx.run_step(_charge, amount)
            except perennial.PerennialDefect as refused:
                later.append(refused)
        return perennial.Ok(7)

    core: Any = _Core()
    _assert_refused(asyncio.run(wrap_async_durable_body(takes)(core)), 'ctx.run_step')
    assert len(later) == 2
    assert later[0] is later[1]
