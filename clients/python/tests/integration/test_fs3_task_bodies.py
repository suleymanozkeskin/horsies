# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""What a task body can raise, on the test runtime: an exception of any class ends the attempt as
`UNHANDLED_EXCEPTION` with the class and the text in the detail, for a `def` and an `async def` body, and a signal
class (`KeyboardInterrupt`, `asyncio.CancelledError`) is a state of the run that is not turned into a task result."""

from __future__ import annotations

import asyncio
import os
import pathlib
import subprocess
import sys
from datetime import timedelta
from typing import Any

import pytest

import horsies
from tests.flow_support import open_runtime, run_idle


def _task(name: str, **kwargs: Any) -> Any:
    return horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
        **kwargs,
    )


def _thread_task(name: str) -> Any:
    """A task with a `def` body: it runs on a thread seat, which cannot be cancelled, so it has no `cancel_grace`."""
    return horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(7),
    )


@_thread_task('fs3_def_raises')
def _def_raises(attempt: horsies.Attempt, value: str) -> horsies.TaskResult[str]:
    _ = attempt
    raise ValueError(f'oops {value}')


@_task('fs3_async_raises')
async def _async_raises(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    _ = attempt
    raise ValueError(f'oops {value}')


@_thread_task('fs3_def_unicode')
def _def_unicode(attempt: horsies.Attempt, value: str) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(value.encode('ascii').decode('ascii'))


@_task('fs3_async_unicode')
async def _async_unicode(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(value.encode('ascii').decode('ascii'))


@_thread_task('fs3_def_interrupt')
def _def_interrupt(attempt: horsies.Attempt, value: str) -> horsies.TaskResult[str]:
    _ = (attempt, value)
    raise KeyboardInterrupt


@_task('fs3_async_cancelled_inner')
async def _async_cancelled_inner(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    """Awaits an inner task that was cancelled: no cancel request reached this body, so the `CancelledError` is its own."""
    _ = attempt
    inner = asyncio.get_running_loop().create_task(asyncio.sleep(60))
    inner.cancel()
    await inner
    return horsies.Ok(value)


DEFINITIONS = horsies.Definitions(
    tasks=(_def_raises, _async_raises, _def_unicode, _async_unicode, _def_interrupt, _async_cancelled_inner)
)


async def _end_of(db_url: str, task: Any, value: str) -> Any:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        sent = await runtime.app.send(task, value)
        assert isinstance(sent, horsies.Sent), sent
        await run_idle(runtime)
        return await runtime.app.wait(sent.run, max_wait=timedelta(seconds=10))


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('task', [_def_raises, _async_raises], ids=['def', 'async'])
async def test_an_exception_of_a_body_ends_the_attempt_as_unhandled_exception_and_the_detail_names_the_class_and_the_text(
    db_url: str, task: Any
) -> None:
    ended = await _end_of(db_url, task, 'x')
    assert isinstance(ended, horsies.NotCompleted) and isinstance(ended.reason, horsies.SystemFailure), ended
    assert ended.reason.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION
    assert ended.reason.detail == 'ValueError: oops x'


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('task', [_def_unicode, _async_unicode], ids=['def', 'async'])
async def test_a_unicode_encode_error_of_a_body_is_an_unhandled_exception_and_not_a_refusal_of_the_return(
    db_url: str, task: Any
) -> None:
    ended = await _end_of(db_url, task, 'é')
    assert isinstance(ended, horsies.NotCompleted) and isinstance(ended.reason, horsies.SystemFailure), ended
    assert ended.reason.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION
    assert ended.reason.detail.startswith('UnicodeEncodeError: '), ended.reason.detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_async_body_that_awaits_a_cancelled_inner_task_ends_as_unhandled_exception_naming_the_cancelled_error(
    db_url: str,
) -> None:
    ended = await _end_of(db_url, _async_cancelled_inner, 'x')
    assert isinstance(ended, horsies.NotCompleted) and isinstance(ended.reason, horsies.SystemFailure), ended
    assert ended.reason.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION
    assert ended.reason.detail.startswith('CancelledError'), ended.reason.detail


_PY_CLIENT_DIR = pathlib.Path(__file__).resolve().parents[2]

_INTERRUPT_SCRIPT = """
import asyncio, os
from datetime import timedelta
import horsies

@horsies.task('fs3_async_interrupt', execution=horsies.Execution.SHARED, timeout=timedelta(seconds=10),
              cancel_grace=timedelta(seconds=1), retry=horsies.Retry.none(), retention=horsies.Retention.days(7))
async def interrupt(attempt, value: str) -> horsies.TaskResult[str]:
    raise KeyboardInterrupt

async def main():
    created = await horsies.TestRuntime.create(horsies.Definitions(tasks=(interrupt,)), url=os.environ['FS3_DB'])
    assert isinstance(created, horsies.Ok), created
    async with created.value as runtime:
        sent = await runtime.app.send(interrupt, 'x')
        print('SENT', flush=True)
        await runtime.run_until_idle(max_steps=50)
        ended = await runtime.app.wait(sent.run, max_wait=timedelta(seconds=3))
        print('ENDED', ended, flush=True)

asyncio.run(main())
"""


@pytest.mark.integration
def test_a_keyboard_interrupt_of_an_async_body_ends_the_attempt_as_unhandled_exception_and_the_process_goes_on(
    db_url: str,
) -> None:
    env = dict(os.environ, FS3_DB=db_url, PYTHONPATH=str(_PY_CLIENT_DIR), PYTHONDONTWRITEBYTECODE='1')
    done = subprocess.run(
        [sys.executable, '-c', _INTERRUPT_SCRIPT], env=env, capture_output=True, text=True, timeout=60, check=False
    )
    assert done.returncode == 0, (done.returncode, done.stdout, done.stderr)
    assert 'SENT' in done.stdout, (done.stdout, done.stderr)
    assert "code=<BuiltInCode.UNHANDLED_EXCEPTION: 'UNHANDLED_EXCEPTION'>, detail='KeyboardInterrupt: '" in done.stdout, (
        done.stdout
    )


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_keyboard_interrupt_of_a_def_body_ends_the_attempt_as_unhandled_exception_naming_the_type(
    db_url: str,
) -> None:
    ended = await _end_of(db_url, _def_interrupt, 'x')
    assert isinstance(ended, horsies.NotCompleted) and isinstance(ended.reason, horsies.SystemFailure), ended
    assert ended.reason.code is horsies.BuiltInCode.UNHANDLED_EXCEPTION
    assert ended.reason.detail == 'KeyboardInterrupt: '
