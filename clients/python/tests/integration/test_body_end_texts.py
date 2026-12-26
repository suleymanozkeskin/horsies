"""The end of a body that raises names the class and the text of its own exception, also when UTF-8 cannot encode the
text and when the text cannot be made. The end of a body with an error that is too large for the store names its code."""

from __future__ import annotations

from datetime import timedelta
from typing import Literal, Never

import pytest

import horsies
from tests.flow_support import open_runtime, run_idle, run_state_of
from tests.task_support import WEEK, shared_task, thread_task

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR = timedelta(hours=1)


class NoText(Exception):
    def __str__(self) -> str:
        raise RuntimeError('no text')


def _raise(which: str) -> Never:
    match which:
        case 'surrogate':
            raise ValueError('the file bad\ud83dname is not here')
        case _:
            raise NoText()


@horsies.durable_function('end_texts_async', version=1, execution=horsies.Execution.SHARED, deadline=HOUR, retention=WEEK)
async def raises_async(ctx: horsies.AsyncWorkflowContext, which: str) -> horsies.WorkflowResult[str]:
    _ = ctx
    _raise(which)


@horsies.durable_function(
    'end_texts_blocking', version=1, execution=horsies.Execution.SHARED, deadline=HOUR, retention=WEEK
)
def raises_blocking(ctx: horsies.WorkflowContext, which: str) -> horsies.WorkflowResult[str]:
    _ = ctx
    _raise(which)


@shared_task('end_texts_task_async', retention=WEEK)
async def task_raises_async(attempt: horsies.AsyncAttempt, which: str) -> horsies.TaskResult[str]:
    _ = attempt
    _raise(which)


@thread_task('end_texts_task_blocking', retention=WEEK)
def task_raises_blocking(attempt: horsies.Attempt, which: str) -> horsies.TaskResult[str]:
    _ = attempt
    _raise(which)


class TooMuchToTell(horsies.Error, code='END_TEXTS_TOO_MUCH'):
    note: str = 'nothing to tell'


class TooMuchRows(horsies.Error, code='END_TEXTS_TOO_MUCH_ROWS'):
    rows: list[str]


OVER_THE_LIMIT = 9 * 1024 * 1024
"""More bytes than the stored value limit of a new installation (8 MiB)."""


@shared_task('end_texts_large_error', retention=WEEK)
async def fails_with_a_large_error(attempt: horsies.AsyncAttempt, size: int) -> horsies.TaskResult[str, TooMuchToTell]:
    _ = attempt
    return horsies.Err(TooMuchToTell(note='x' * size))


MEBIBYTE = 1024 * 1024
type LargeEnd = tuple[Literal['output', 'error'], int]
"""Which value the body returns, and its size in mebibytes."""


def _large_end(large: LargeEnd) -> horsies.WorkflowResult[list[str], TooMuchRows]:
    which, mebibytes = large
    rows = ['x' * MEBIBYTE] * mebibytes
    match which:
        case 'output':
            return horsies.Ok(rows)
        case 'error':
            return horsies.Err(TooMuchRows(rows=rows))


@horsies.durable_function(
    'end_texts_large_async', version=1, execution=horsies.Execution.SHARED, deadline=HOUR, retention=WEEK
)
async def ends_large_async(
    ctx: horsies.AsyncWorkflowContext, large: LargeEnd
) -> horsies.WorkflowResult[list[str], TooMuchRows]:
    _ = ctx
    return _large_end(large)


@horsies.durable_function(
    'end_texts_large_blocking', version=1, execution=horsies.Execution.SHARED, deadline=HOUR, retention=WEEK
)
def ends_large_blocking(
    ctx: horsies.WorkflowContext, large: LargeEnd
) -> horsies.WorkflowResult[list[str], TooMuchRows]:
    _ = ctx
    return _large_end(large)


DEFINITIONS = horsies.Definitions(
    tasks=(task_raises_async, task_raises_blocking, fails_with_a_large_error), workflows=(raises_async, raises_blocking, ends_large_async, ends_large_blocking),
)
TEXTS = {
    'surrogate': ('ValueError', 'the file bad\\ud83dname is not here'),
    'no_text': ('NoText', '<exception __str__ failed: RuntimeError>'),
}


@pytest.mark.parametrize('which', list(TEXTS))
@pytest.mark.parametrize('body', [raises_async, raises_blocking], ids=['async', 'blocking'])
async def test_the_quarantine_of_a_durable_body_that_raises_names_the_class_and_the_text_of_the_exception(
    db_url: str, body: horsies.DurableFunction[str, str, Never], which: str
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(body, which)
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        state = await run_state_of(runtime, started.run)
    assert isinstance(state, horsies.WorkflowRunQuarantined), state
    assert state.quarantine.reason is horsies.QuarantineReason.WORKFLOW_CODE_RAISED, state
    for part in TEXTS[which]:
        assert part in state.quarantine.detail, state


@pytest.mark.parametrize('which', list(TEXTS))
@pytest.mark.parametrize('body', [task_raises_async, task_raises_blocking], ids=['async', 'blocking'])
async def test_the_end_of_a_task_body_that_raises_names_the_class_and_the_text_of_the_exception(
    db_url: str, body: horsies.Task[str, str, Never], which: str
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        sent = await runtime.app.send(body, which)
        assert isinstance(sent, horsies.Sent), sent
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert isinstance(ended, horsies.NotCompleted), ended
    assert isinstance(ended.reason, horsies.BuiltInFailure), ended
    assert ended.reason.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION, ended
    for part in TEXTS[which]:
        assert part in (ended.reason.detail or ''), ended


async def test_the_end_of_a_body_with_an_error_over_the_stored_value_limit_names_the_error_and_the_limit(
    db_url: str,
) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        sent = await runtime.app.send(fails_with_a_large_error, OVER_THE_LIMIT)
        assert isinstance(sent, horsies.Sent), sent
        await run_idle(runtime)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert isinstance(ended, horsies.NotCompleted), ended
    assert isinstance(ended.reason, horsies.BuiltInFailure), ended
    assert ended.reason.code is horsies.BuiltInCode.RESULT_TOO_LARGE, ended
    for part in ('END_TEXTS_TOO_MUCH', f'stored value limit of {8 * 1024 * 1024} bytes'):
        assert part in (ended.reason.detail or ''), ended


@pytest.mark.parametrize('mebibytes', [9, 257], ids=['over_the_limit', 'above_the_maximum'])
@pytest.mark.parametrize('which', ['output', 'error'])
@pytest.mark.parametrize('body', [ends_large_async, ends_large_blocking], ids=['async', 'blocking'])
async def test_a_durable_body_whose_value_is_too_large_ends_result_too_large(
    db_url: str,
    body: horsies.DurableFunction[LargeEnd, list[str], TooMuchRows],
    which: Literal['output', 'error'],
    mebibytes: int,
) -> None:
    """One code for a value that the core refuses (over the limit of 8 MiB) and for one that the client does not send
    (above the maximum of 256 MiB)."""
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        started = await runtime.app.start(body, (which, mebibytes))
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert isinstance(ended, horsies.NotCompleted), ended
    assert isinstance(ended.reason, horsies.BuiltInFailure), ended
    assert ended.reason.code is horsies.BuiltInCode.RESULT_TOO_LARGE, ended
    assert ('END_TEXTS_TOO_MUCH_ROWS' in (ended.reason.detail or '')) is (which == 'error'), ended
