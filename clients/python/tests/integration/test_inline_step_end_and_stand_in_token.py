"""On the test runtime: an inline step whose body returns the failed outcome of one of its calls ends with that reason,
the stand-in of a task runs in its inline step too, and the fencing token of a stand-in attempt grows across a rerun."""

from __future__ import annotations

from datetime import timedelta

import pytest

import horsies
from tests.flow_support import open_runtime, run_idle
from tests.task_support import WEEK, shared_task


class _Declined(horsies.Error, code='CARD_DECLINED'):
    reason: str


@shared_task('inline_end_noop', retention=WEEK)
async def _noop(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(value)


@shared_task('inline_end_returns_refused_send', retention=WEEK)
async def _returns_refused_send(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    refused = await attempt.app.send(_noop, value, priority=0)
    assert isinstance(refused, horsies.NotSent), refused
    return refused


@shared_task('stand_in_token_charge', retention=WEEK)
async def _charge(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str, _Declined]:
    _ = attempt
    return horsies.Ok(value)


@horsies.durable_function(
    'inline_end_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    retention=WEEK,
    waits_on=(_returns_refused_send,),
)
async def _flow(ctx: horsies.AsyncWorkflowContext, value: str) -> horsies.WorkflowResult[str]:
    match await ctx.run_inline_step(_returns_refused_send, value):
        case horsies.NotCompleted(reason=horsies.FailedOutcomeReturned() as reason):
            return horsies.Ok(f'{reason.code.value} {reason.cause}')
        case horsies.NotCompleted(reason=reason):
            return horsies.Ok(f'other reason {reason}')
        case other:
            return horsies.Ok(f'other outcome {other}')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_inline_step_whose_body_returns_a_failed_outcome_ends_with_that_reason(db_url: str) -> None:
    definitions = horsies.Definitions(tasks=(_noop, _returns_refused_send), workflows=(_flow,))
    async with await open_runtime(definitions, db_url) as rt:
        started = await rt.app.start(_flow, 'x')
        assert isinstance(started, horsies.Started), started
        _ = await run_idle(rt)
        end = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert isinstance(end, horsies.Completed), end
    assert end.value.startswith('FAILED_OUTCOME_RETURNED '), end.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_stand_in_of_a_task_runs_in_place_of_its_body_in_an_inline_step(db_url: str) -> None:
    async def stand_in(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
        return horsies.Ok(f'the stand-in of attempt {attempt.number} got {value}')

    definitions = horsies.Definitions(tasks=(_noop, _returns_refused_send), workflows=(_flow,))
    async with await open_runtime(definitions, db_url) as rt:
        rt.with_body(_returns_refused_send, stand_in)
        started = await rt.app.start(_flow, 'x')
        assert isinstance(started, horsies.Started), started
        _ = await run_idle(rt)
        end = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert isinstance(end, horsies.Completed), end
    assert 'the stand-in of attempt 1 got x' in end.value, end.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_fencing_token_of_a_stand_in_grows_across_a_rerun(db_url: str) -> None:
    tokens: list[int] = []

    async def stand_in(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str, _Declined]:
        tokens.append(attempt.fencing_token)
        return horsies.Err(_Declined(reason=value))

    async with await open_runtime(horsies.Definitions(tasks=(_charge,)), db_url) as rt:
        rt.with_body(_charge, stand_in)
        sent = await rt.app.send(_charge, 'x')
        assert isinstance(sent, horsies.Sent), sent
        _ = await run_idle(rt)
        rerun = await rt.app.rerun(sent.run, reason='the card works again')
        assert isinstance(rerun, horsies.Rerun), rerun
        _ = await run_idle(rt)
    assert len(tokens) == 2, tokens
    assert tokens[1] > tokens[0], tokens
