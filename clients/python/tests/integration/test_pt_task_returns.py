# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""What the caller sees when a task body returns a value that is not a task result, or a value of the wrong type."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pytest

import horsies

_SECRET = 'secret-marker'


class _Why(horsies.Error, code='WHY'):
    reason: str


def _task(name: str) -> Any:
    return horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=10),
        cancel_grace=timedelta(seconds=1),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(1),
    )


@_task('pt_returns_text')
async def _returns_text(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    _ = (attempt, value)
    return _SECRET  # type: ignore[return-value]  # SAFETY: the body returns a value that is no `TaskResult` on purpose: the test checks how the worker ends such a run


@_task('pt_returns_error_object')
async def _returns_error_object(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str, _Why]:
    _ = (attempt, value)
    return _Why(reason=_SECRET)  # type: ignore[return-value]  # SAFETY: the body returns a value that is no `TaskResult` on purpose: the test checks how the worker ends such a run


@_task('pt_returns_wrong_type')
async def _returns_wrong_type(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[int]:
    _ = (attempt, value)
    return horsies.Ok(_SECRET)  # type: ignore[arg-type]  # SAFETY: the body returns a value that is no `TaskResult` on purpose: the test checks how the worker ends such a run


DEFS = horsies.Definitions(tasks=(_returns_text, _returns_error_object, _returns_wrong_type))


async def _open(db_url: str) -> horsies.TestRuntime:
    created = await horsies.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(created, horsies.Ok), created
    return created.value


async def _send_and_run(rt: horsies.TestRuntime, task: Any) -> Any:
    sent = await rt.app.send(task, 'x')
    assert isinstance(sent, horsies.Sent), sent
    idle = await rt.run_until_idle(max_steps=200)
    assert isinstance(idle, horsies.Ok), idle
    return sent.run


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_body_that_returns_a_text_fails_the_run_and_the_failure_names_the_type_and_never_the_value(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        run = await _send_and_run(rt, _returns_text)
        out = await rt.app.wait(run, max_wait=timedelta(seconds=5))
    assert isinstance(out, horsies.NotCompleted) and isinstance(out.reason, horsies.SystemFailure), out
    assert out.reason.code is horsies.BuiltInCode.RETURN_NOT_A_TASK_RESULT
    assert 'the body returned str, not Ok or Err' in out.reason.detail
    assert _SECRET not in out.reason.detail and _SECRET not in repr(out)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_body_that_returns_a_text_fails_with_the_code_return_not_a_task_result(db_url: str) -> None:
    async with await _open(db_url) as rt:
        run = await _send_and_run(rt, _returns_text)
        out = await rt.app.wait(run, max_wait=timedelta(seconds=5))
    assert isinstance(out, horsies.NotCompleted) and isinstance(out.reason, horsies.SystemFailure), out
    assert out.reason.code is horsies.BuiltInCode.RETURN_NOT_A_TASK_RESULT


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_body_that_returns_a_declared_error_without_err_fails_the_run_with_the_returned_outcome_code(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        run = await _send_and_run(rt, _returns_error_object)
        out = await rt.app.wait(run, max_wait=timedelta(seconds=5))
    assert isinstance(out, horsies.NotCompleted) and isinstance(out.reason, horsies.FailedOutcomeReturned), out
    assert out.reason.code is horsies.BuiltInCode.FAILED_OUTCOME_RETURNED
    cause = out.reason.cause
    assert isinstance(cause, horsies.ReturnedDeclaredError), cause
    assert cause.code == 'WHY'
    assert _SECRET in cause.data.text
    assert _SECRET not in (out.reason.detail or '')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_value_of_the_wrong_type_is_not_stored_and_the_attempt_does_not_complete(db_url: str) -> None:
    async with await _open(db_url) as rt:
        run = await _send_and_run(rt, _returns_wrong_type)
        found = await rt.app.attempts(run)
    assert isinstance(found, horsies.Found), found
    (attempt,) = found.value
    assert isinstance(attempt, horsies.AttemptEnded), attempt
    assert not isinstance(attempt.end, horsies.AttemptCompleted), attempt.end
