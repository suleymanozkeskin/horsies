"""A failed outcome of a call of `tx` that the body of a database step never looked at ends the step as an unhandled
failed outcome that names the call, as it does in every other body. `ignore(...)` is the written discard."""

from __future__ import annotations

from datetime import timedelta
from typing import Never, cast

import pytest

import perennial
from tests.task_support import WEEK, shared_task

_QUEUE = perennial.Queue('ul_flows', priority=10)

# SAFETY: a value of another type than the declared `int`; the types refuse it, and the client must refuse it too.
_MISFIT = cast('int', 'not a number')


@shared_task('ul_work', retention=WEEK)
async def _work(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@perennial.database_step_task('ul_step', timeout=timedelta(seconds=10), retry=perennial.Retry.none())
async def _step(tx: perennial.AsyncCallerTransaction, by_the_core: bool) -> perennial.DatabaseStepResult[str]:
    _ = await (tx.now.send(_work, 1, priority=0) if by_the_core else tx.now.send(_work, _MISFIT))
    return perennial.Ok('returned')


@perennial.database_step_task('ul_blocking_step', timeout=timedelta(seconds=10), retry=perennial.Retry.none())
def _blocking_step(tx: perennial.CallerTransaction, by_the_core: bool) -> perennial.DatabaseStepResult[str]:
    _ = tx.now.send(_work, 1, priority=0) if by_the_core else tx.now.send(_work, _MISFIT)
    return perennial.Ok('returned')


async def _end_of(ctx: perennial.AsyncWorkflowContext, step: perennial.DatabaseStepTask[bool, str, Never], by_the_core: bool) -> str:
    match await ctx.run_database_step(step, by_the_core, among=(_step, _blocking_step)):
        case perennial.Completed(value):
            return value
        case perennial.NotCompleted(perennial.BuiltInFailure(code=code, detail=detail)):
            return f'{code.value}: {detail}'
        case perennial.NotCompleted(reason):
            return repr(reason)


@perennial.durable_function(
    'ul_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=_QUEUE,
    deadline=perennial.RunDeadline.after(timedelta(hours=1)),
    retention=WEEK,
)
async def _flow(ctx: perennial.AsyncWorkflowContext, how: tuple[bool, bool]) -> perennial.WorkflowResult[str]:
    blocking, by_the_core = how
    return perennial.Ok(await _end_of(ctx, _blocking_step if blocking else _step, by_the_core))


_DEFS = perennial.Definitions(tasks=(_work, _step, _blocking_step), workflows=(_flow,))


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('by_the_core', [False, True], ids=['refused-by-the-client', 'refused-by-the-core'])
@pytest.mark.parametrize('blocking', [False, True], ids=['async', 'def'])
async def test_a_refused_call_of_a_database_step_that_nobody_looks_at_ends_the_step_as_unhandled(
    db_url: str, blocking: bool, by_the_core: bool
) -> None:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        started = await rt.app.start(_flow, (blocking, by_the_core))
        assert isinstance(started, perennial.Started), started
        idle = await rt.run_until_idle(max_items=200)
        assert isinstance(idle, perennial.Ok), idle
        ended = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(ended, perennial.Completed), ended
        assert ended.value.startswith('UNHANDLED_FAILED_OUTCOME: '), ended
        assert 'NotSent' in ended.value and 'tx.now.send' in ended.value, ended
