"""On the test runtime: an inline step whose body returns the failed outcome of one of its calls ends with that reason,
the stand-in of a task runs in its inline step too and sees the stop of that step, and the fencing token of a stand-in
attempt grows across a rerun."""

from __future__ import annotations

import asyncio
import queue
import time
from datetime import timedelta

import pytest

import perennial
from tests.flow_support import open_runtime, run_idle
from tests.task_support import WEEK, shared_task, thread_task

LONGEST_HOLD = timedelta(seconds=10)
"""How long the stand-in of `_hold` waits for a stop: longer than the timeout of its step."""


class _Declined(perennial.Error, code='CARD_DECLINED'):
    reason: str


@shared_task('inline_end_noop', retention=WEEK)
async def _noop(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('inline_end_returns_refused_send', retention=WEEK)
async def _returns_refused_send(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
    refused = await attempt.app.send(_noop, value, priority=0)
    assert isinstance(refused, perennial.NotSent), refused
    return refused


@shared_task('stand_in_token_charge', retention=WEEK)
async def _charge(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str, _Declined]:
    _ = attempt
    return perennial.Ok(value)


@perennial.durable_function(
    'inline_end_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=WEEK,
    other_targets=(_returns_refused_send,),
)
async def _flow(ctx: perennial.AsyncWorkflowContext, value: str) -> perennial.WorkflowResult[str]:
    match await ctx.run_inline_step(_returns_refused_send, value):
        case perennial.NotCompleted(reason=perennial.FailedOutcomeReturned() as reason):
            return perennial.Ok(f'{reason.code.value} {reason.cause}')
        case perennial.NotCompleted(reason=reason):
            return perennial.Ok(f'other reason {reason}')
        case other:
            return perennial.Ok(f'other outcome {other}')


@thread_task('stand_in_hold', timeout=timedelta(seconds=1), retention=WEEK)
def _hold(attempt: perennial.Attempt, value: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(value)


@perennial.durable_function(
    'stand_in_hold_flow',
    version=1,
    execution=perennial.Execution.ISOLATED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=WEEK,
    other_targets=(_hold,),
)
async def _hold_flow(ctx: perennial.AsyncWorkflowContext, value: str) -> perennial.WorkflowResult[str]:
    """Runs `_hold` as an inline step and gives how it ended. A run of its own process may run a blocking task."""
    match await ctx.run_inline_step(_hold, value):
        case perennial.NotCompleted(reason=reason):
            return perennial.Ok(f'{reason}')
        case other:
            return perennial.Ok(f'other outcome {other}')


@shared_task('stand_in_async_hold', timeout=timedelta(seconds=1), retention=WEEK)
async def _async_hold(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(value)


@perennial.durable_function(
    'stand_in_async_hold_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=WEEK,
    other_targets=(_async_hold,),
)
async def _async_hold_flow(ctx: perennial.AsyncWorkflowContext, value: str) -> perennial.WorkflowResult[str]:
    """Runs `_async_hold` as an inline step and gives how it ended."""
    match await ctx.run_inline_step(_async_hold, value):
        case perennial.NotCompleted(reason=reason):
            return perennial.Ok(f'{reason}')
        case other:
            return perennial.Ok(f'other outcome {other}')


def _held_until_a_stop(attempt: perennial.Attempt) -> str:
    """The cause of the stop that reached `attempt`, or that none came within `LONGEST_HOLD`."""
    give_up_at = time.monotonic() + LONGEST_HOLD.total_seconds()
    while time.monotonic() < give_up_at:
        match attempt.stop_request():
            case perennial.StopRequested(cause):
                return cause.value
            case perennial.NoStopRequest():
                time.sleep(0.02)
    return 'no stop came'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_inline_step_whose_body_returns_a_failed_outcome_ends_with_that_reason(db_url: str) -> None:
    definitions = perennial.Definitions(tasks=(_noop, _returns_refused_send), workflows=(_flow,))
    async with await open_runtime(definitions, db_url) as rt:
        started = await rt.app.start(_flow, 'x')
        assert isinstance(started, perennial.Started), started
        _ = await run_idle(rt)
        end = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert isinstance(end, perennial.Completed), end
    assert end.value.startswith('FAILED_OUTCOME_RETURNED '), end.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_stand_in_of_a_task_runs_in_place_of_its_body_in_an_inline_step(db_url: str) -> None:
    async def stand_in(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
        return perennial.Ok(f'the stand-in of attempt {attempt.number} got {value}')

    definitions = perennial.Definitions(tasks=(_noop, _returns_refused_send), workflows=(_flow,))
    async with await open_runtime(definitions, db_url) as rt:
        rt.with_body(_returns_refused_send, stand_in)
        started = await rt.app.start(_flow, 'x')
        assert isinstance(started, perennial.Started), started
        _ = await run_idle(rt)
        end = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert isinstance(end, perennial.Completed), end
    assert 'the stand-in of attempt 1 got x' in end.value, end.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_stand_in_of_a_task_in_an_inline_step_sees_the_timeout_of_its_step(db_url: str) -> None:
    seen: queue.Queue[str] = queue.Queue()

    def stand_in(attempt: perennial.Attempt, value: str) -> perennial.TaskResult[str]:
        seen.put(_held_until_a_stop(attempt))
        return perennial.Ok(value)

    definitions = perennial.Definitions(tasks=(_hold,), workflows=(_hold_flow,))
    async with await open_runtime(definitions, db_url) as rt:
        rt.with_body(_hold, stand_in)
        started = await rt.app.start(_hold_flow, 'x')
        assert isinstance(started, perennial.Started), started
        _ = await run_idle(rt)
        end = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        # The step ends at its timeout. The stand-in runs on its thread until it sees the stop.
        cause = await asyncio.to_thread(seen.get, timeout=LONGEST_HOLD.total_seconds() + 5)
    assert isinstance(end, perennial.Completed), end
    assert 'TASK_TIMEOUT' in end.value, end.value
    assert cause == perennial.StopCause.TIMEOUT_PASSED.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_stand_in_of_a_task_in_an_inline_step_waits_for_the_timeout_of_its_step(db_url: str) -> None:
    causes: list[perennial.StopCause] = []

    async def stand_in(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
        _ = value
        stop = await asyncio.wait_for(attempt.wait_stop_request(), LONGEST_HOLD.total_seconds())
        causes.append(stop.cause)
        # A wait after the stop gives it at once.
        return await asyncio.wait_for(attempt.wait_stop_request(), LONGEST_HOLD.total_seconds())

    definitions = perennial.Definitions(tasks=(_async_hold,), workflows=(_async_hold_flow,))
    async with await open_runtime(definitions, db_url) as rt:
        rt.with_body(_async_hold, stand_in)
        started = await rt.app.start(_async_hold_flow, 'x')
        assert isinstance(started, perennial.Started), started
        _ = await run_idle(rt)
        end = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert causes == [perennial.StopCause.TIMEOUT_PASSED]
    assert isinstance(end, perennial.Completed) and 'TASK_TIMEOUT' in end.value, end


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_wait_of_an_attempt_that_no_stop_reaches_ends_only_with_its_cancel(db_url: str) -> None:
    async def stand_in(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str, _Declined]:
        try:
            stop = await asyncio.wait_for(attempt.wait_stop_request(), timeout=0.2)
        except TimeoutError:
            return perennial.Ok(value)
        return stop

    async with await open_runtime(perennial.Definitions(tasks=(_charge,)), db_url) as rt:
        rt.with_body(_charge, stand_in)
        sent = await rt.app.send(_charge, 'x')
        assert isinstance(sent, perennial.Sent), sent
        _ = await run_idle(rt)
        end = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert end == perennial.Completed('x'), end


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_fencing_token_of_a_stand_in_grows_across_a_rerun(db_url: str) -> None:
    tokens: list[int] = []

    async def stand_in(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str, _Declined]:
        tokens.append(attempt.fencing_token)
        return perennial.Err(_Declined(reason=value))

    async with await open_runtime(perennial.Definitions(tasks=(_charge,)), db_url) as rt:
        rt.with_body(_charge, stand_in)
        sent = await rt.app.send(_charge, 'x')
        assert isinstance(sent, perennial.Sent), sent
        _ = await run_idle(rt)
        rerun = await rt.app.rerun(sent.run, reason='the card works again')
        assert isinstance(rerun, perennial.Rerun), rerun
        _ = await run_idle(rt)
    assert len(tokens) == 2, tokens
    assert tokens[1] > tokens[0], tokens
