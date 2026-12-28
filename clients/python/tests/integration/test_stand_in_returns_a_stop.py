"""A body of the test runtime that returns `StopRequested`: no stop request reaches a run of the test runtime, so the
attempt fails. A stand-in gets the end of a registered body, with the same words."""

from __future__ import annotations

from collections.abc import Callable
from datetime import datetime, timedelta, timezone

import pytest

import perennial
from tests.flow_support import open_runtime, run_idle
from tests.task_support import WEEK, shared_task

_STOP = perennial.StopRequested(cause=perennial.StopCause.TASK_RUN_CANCEL, requested_at=datetime(2026, 1, 1, tzinfo=timezone.utc))


@shared_task('stand_in_stop', retention=WEEK)
async def _returns_a_stop(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = (attempt, value)
    return _STOP


async def _async_stand_in(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = (attempt, value)
    return _STOP


def _blocking_stand_in(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    _ = (attempt, value)
    return _STOP


def _keep_the_registered_body(runtime: perennial.TestRuntime) -> None:
    _ = runtime


def _use_the_async_stand_in(runtime: perennial.TestRuntime) -> None:
    runtime.with_body(_returns_a_stop, _async_stand_in)


def _use_the_blocking_stand_in(runtime: perennial.TestRuntime) -> None:
    runtime.with_body(_returns_a_stop, _blocking_stand_in)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'choose_body',
    [_keep_the_registered_body, _use_the_async_stand_in, _use_the_blocking_stand_in],
    ids=['registered', 'async_stand_in', 'blocking_stand_in'],
)
async def test_a_body_that_returns_a_stop_with_no_stop_request_fails_with_the_same_words_in_every_form(
    db_url: str, choose_body: Callable[[perennial.TestRuntime], None]
) -> None:
    async with await open_runtime(perennial.Definitions(tasks=(_returns_a_stop,)), db_url) as runtime:
        choose_body(runtime)
        sent = await runtime.app.send(_returns_a_stop, 1)
        assert isinstance(sent, perennial.Sent), sent
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert isinstance(ended, perennial.NotCompleted), ended
    assert isinstance(ended.reason, perennial.BuiltInFailure), ended
    assert ended.reason.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION
    assert ended.reason.detail == "the body of task 'stand_in_stop' returned StopRequested, and no stop request reached its run"
