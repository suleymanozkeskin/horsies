# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The text of the end of a body that left a failed outcome names the call that gave it (`ctx.run_step`), whether the
body ignored the outcome or returned it."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

import horsies

_Q = horsies.Queue('cn_main', priority=1)
_Q_WF = horsies.Queue('cn_wf', priority=2)


@horsies.task(
    'cn_boom',
    execution=horsies.Execution.SHARED,
    queue=_Q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(7),
)
async def _boom(attempt: horsies.AsyncAttempt, x: int) -> horsies.TaskResult[int]:
    raise RuntimeError('boom')


def _durable(name: str) -> Any:
    return horsies.durable_function(
        name,
        version=1,
        execution=horsies.Execution.SHARED,
        queue=_Q_WF,
        deadline=timedelta(hours=1),
        retention=horsies.Retention.days(7),
        waits_on=(_boom,),
    )


@_durable('cn_ignores')
async def _ignores(ctx: horsies.AsyncWorkflowContext, x: int) -> horsies.WorkflowResult[int]:
    _ = await ctx.run_step(_boom, x)
    return horsies.Ok(x)


@_durable('cn_returns')
async def _returns(ctx: horsies.AsyncWorkflowContext, x: int) -> Any:
    return await ctx.run_step(_boom, x)


_DEFS = horsies.Definitions(tasks=(_boom,), workflows=(_ignores, _returns))


async def _end_of(db_url: str, workflow: Any) -> Any:
    created = await horsies.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        started = await rt.app.start(workflow, 1)
        assert isinstance(started, horsies.Started), started
        idle = await rt.run_until_idle(max_steps=400)
        assert isinstance(idle, horsies.Ok), idle
        return await rt.app.wait(started.run, max_wait=timedelta(seconds=5))


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('workflow', 'code'),
    [
        pytest.param(_ignores, horsies.BuiltInCode.UNHANDLED_FAILED_OUTCOME, id='ignored'),
        pytest.param(_returns, horsies.BuiltInCode.FAILED_OUTCOME_RETURNED, id='returned'),
    ],
)
async def test_the_end_of_a_body_that_left_a_failed_step_outcome_names_the_call_run_step(
    db_url: str, workflow: Any, code: horsies.BuiltInCode
) -> None:
    ended = await _end_of(db_url, workflow)
    assert isinstance(ended, horsies.NotCompleted) and isinstance(ended.reason, horsies.SystemFailure), ended
    assert ended.reason.code is code
    assert 'ctx.run_step' in ended.reason.detail, ended.reason.detail
    assert 'SEND' not in ended.reason.detail and 'the call NotCompleted' not in ended.reason.detail
