"""An argument of the test runtime that is out of its range: the call answers the declared `InvalidCall` with the name of the
argument, and raises nothing."""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial
from tests.flow_support import open_runtime
from tests.task_support import WEEK, shared_task


@shared_task('refused_arguments_task', retention=WEEK)
async def _nothing(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


DEFINITIONS = perennial.Definitions(tasks=(_nothing,))


def _code_and_field[Value](
    answer: perennial.Ok[Value]
    | perennial.Err[
        perennial.InvalidConfig
        | perennial.ItemLimitReached
        | perennial.InvalidCall[perennial.InvalidCallCode]
        | perennial.DeployError[perennial.DeployCode]
        | perennial.TransientError[perennial.TransientCode]
    ],
) -> tuple[perennial.InvalidCallCode, str]:
    assert isinstance(answer, perennial.Err) and isinstance(answer.error, perennial.InvalidCall), answer
    return answer.error.code, answer.error.field


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_step_count_out_of_its_range_is_the_refusal_of_run_until_idle(db_url: str) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        for max_items in (-1, 0, 1_000_001, 2**64):
            answer = await runtime.run_until_idle(max_items=max_items)
            assert _code_and_field(answer) == (perennial.InvalidCallCode.COUNT_OUT_OF_RANGE, 'max_items'), max_items
        assert isinstance(await runtime.run_until_idle(max_items=1_000_000), perennial.Ok)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_clock_step_that_does_not_move_the_clock_forward_is_the_refusal_of_advance(db_url: str) -> None:
    async with await open_runtime(DEFINITIONS, db_url) as runtime:
        for by in (timedelta(0), timedelta(microseconds=-1), timedelta.min, timedelta.max):
            answer = await runtime.clock.advance(by)
            assert _code_and_field(answer) == (perennial.InvalidCallCode.DURATION_OUT_OF_RANGE, 'by'), by
        assert isinstance(await runtime.clock.advance(timedelta(microseconds=1)), perennial.Ok)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('limit', [-1, 0, 2**32])
async def test_a_crash_limit_out_of_its_range_is_the_refusal_of_create(db_url: str, limit: int) -> None:
    answer = await perennial.TestRuntime.create(DEFINITIONS, url=db_url, wake_up_crash_limit=limit)
    assert _code_and_field(answer) == (perennial.InvalidCallCode.COUNT_OUT_OF_RANGE, 'wake_up_crash_limit')
