# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The text of the end of a body that left a failed outcome names the call that gave it (`ctx.run_step`), whether the
body ignored the outcome or returned it."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Never, cast

import pytest

import perennial

import perennial.sets

_Q = perennial.Queue('cn_main', priority=1)
_Q_WF = perennial.Queue('cn_wf', priority=2)


@perennial.task(
    'cn_boom',
    execution=perennial.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _boom(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    raise RuntimeError('boom')


def _durable(name: str) -> perennial.DurableFunctionDecorator:
    return perennial.durable_function(
        name,
        version=1,
        execution=perennial.Execution.SHARED,
        queue=_Q_WF,
        deadline=perennial.RunDeadline.after(timedelta(hours=1)),
        retention=perennial.Retention.days(7),
        other_targets=(_boom,),
    )


@_durable('cn_ignores')
async def _ignores(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    _ = await ctx.run_step(_boom, x)
    return perennial.Ok(x)


async def _returned_step_outcome(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.sets.StepOutcome[int, Never]:
    return await ctx.run_step(_boom, x)


_returns = _durable('cn_returns')(
    # SAFETY: the body returns a step outcome, not a `WorkflowResult`, on purpose: the end of the run must name `ctx.run_step`
    cast(
        'Callable[[perennial.AsyncWorkflowContext, int], Awaitable[perennial.WorkflowResult[int]]]', _returned_step_outcome
    )
)


_DEFS = perennial.Definitions(tasks=(_boom,), workflows=(_ignores, _returns))


async def _end_of(db_url: str, workflow: perennial.DurableFunction[int, int, Never]) -> perennial.sets.DurableWaitOutcome[int, Never]:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        started = await rt.app.start(workflow, 1)
        assert isinstance(started, perennial.Started), started
        idle = await rt.run_until_idle(max_items=400)
        assert isinstance(idle, perennial.Ok), idle
        return await rt.app.wait(started.run, max_wait=timedelta(seconds=5))


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('workflow', 'code'),
    [
        pytest.param(_ignores, perennial.BuiltInCode.UNHANDLED_FAILED_OUTCOME, id='ignored'),
        pytest.param(_returns, perennial.BuiltInCode.FAILED_OUTCOME_RETURNED, id='returned'),
    ],
)
async def test_the_end_of_a_body_that_left_a_failed_step_outcome_names_the_call_run_step(
    db_url: str, workflow: perennial.DurableFunction[int, int, Never], code: perennial.BuiltInCode
) -> None:
    ended = await _end_of(db_url, workflow)
    assert isinstance(ended, perennial.NotCompleted), ended
    assert ended.reason.code is code
    assert 'ctx.run_step' in (ended.reason.detail or ''), ended.reason.detail
    assert 'SEND' not in (ended.reason.detail or '') and 'the call NotCompleted' not in (ended.reason.detail or '')
