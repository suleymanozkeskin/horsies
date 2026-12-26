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

import horsies
from horsies.core.bridge_dict import BridgeDict
from horsies.core.durable import wrap_async_durable_body, wrap_blocking_durable_body
from tests.task_support import WEEK

_PRICE = horsies.PublishedValue('rc_price', int)
# kein-slop: ignore[no-known-value-widening] -- the type checker refuses a text for an int, and a program without a checker can give it
_WRONG: Any = 'three'


@horsies.task('rc_charge', execution=horsies.Execution.SHARED, timeout=timedelta(seconds=5), retention=WEEK)
async def _charge(attempt: horsies.AsyncAttempt, amount: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(amount)


@horsies.durable_function(
    'rc_child', version=1, execution=horsies.Execution.SHARED, deadline=timedelta(hours=1), retention=WEEK
)
async def _child(ctx: horsies.AsyncWorkflowContext, amount: int) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(amount)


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
    assert (end['kind'], end.get('error_type')) == ('RAISED', 'HorsiesDefect'), end
    assert subject in str(end.get('message')), end


type _Call = Callable[[horsies.AsyncWorkflowContext], Awaitable[object]]

# SAFETY: each value is one call of the context; the test awaits it and reads no result, because the call must raise.
_CALLS: dict[str, _Call] = {
    'ctx.run_step': lambda ctx: ctx.run_step(_charge, _WRONG),
    'ctx.start_step': lambda ctx: ctx.start_step(_charge, _WRONG),
    'ctx.run_inline_step': lambda ctx: ctx.run_inline_step(_charge, _WRONG),
    'ctx.run_child': lambda ctx: ctx.run_child(_child, _WRONG),
    'ctx.start_child': lambda ctx: ctx.start_child(_child, _WRONG, when_parent_ends=horsies.ChildAtParentEnd.CANCEL),
    'ctx.publish': lambda ctx: ctx.publish(_PRICE, _WRONG),
}


@pytest.mark.parametrize('subject', _CALLS)
def test_a_body_that_takes_the_refusal_of_a_value_does_not_complete(subject: str) -> None:
    @horsies.durable_function(
        'rc_takes', version=1, execution=horsies.Execution.SHARED, deadline=timedelta(hours=1), retention=WEEK, published=(_PRICE,)
    )
    async def takes(ctx: horsies.AsyncWorkflowContext, value: None) -> horsies.WorkflowResult[int]:
        _ = value
        with contextlib.suppress(horsies.HorsiesDefect):
            _ = await _CALLS[subject](ctx)
        return horsies.Ok(7)

    core: Any = _Core()
    _assert_refused(asyncio.run(wrap_async_durable_body(takes, stored_value_limit=1_000)(core)), subject)


def test_a_blocking_body_that_takes_the_refusal_of_a_value_does_not_complete() -> None:
    @horsies.durable_function(
        'rc_blocking_takes', version=1, execution=horsies.Execution.SHARED, deadline=timedelta(hours=1), retention=WEEK
    )
    def takes(ctx: horsies.WorkflowContext, value: None) -> horsies.WorkflowResult[int]:
        _ = value
        with contextlib.suppress(horsies.HorsiesDefect):
            _ = ctx.run_step(_charge, _WRONG)
        return horsies.Ok(7)

    core: Any = _Core()
    _assert_refused(wrap_blocking_durable_body(takes, stored_value_limit=1_000)(core), 'ctx.run_step')


def test_a_later_call_after_a_refused_value_raises_the_same_refusal_and_reaches_no_core() -> None:
    later: list[BaseException] = []

    @horsies.durable_function(
        'rc_two_calls', version=1, execution=horsies.Execution.SHARED, deadline=timedelta(hours=1), retention=WEEK
    )
    async def takes(ctx: horsies.AsyncWorkflowContext, value: None) -> horsies.WorkflowResult[int]:
        _ = value
        for amount in (_WRONG, 3):
            try:
                _ = await ctx.run_step(_charge, amount)
            except horsies.HorsiesDefect as refused:
                later.append(refused)
        return horsies.Ok(7)

    core: Any = _Core()
    _assert_refused(asyncio.run(wrap_async_durable_body(takes, stored_value_limit=1_000)(core)), 'ctx.run_step')
    assert len(later) == 2
    assert later[0] is later[1]
