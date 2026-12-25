"""On the test runtime: the body of an inline step makes calls on its app. It sends a task and reads the state of the new
run, and the run that it sent ends."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import pytest

import horsies
from tests.flow_support import open_runtime, run_idle
from tests.task_support import WEEK, shared_task


@dataclass(frozen=True)
class SentByStep:
    """What the body of the step saw of the run that it sent."""

    run: str
    state: str
    origin_is_the_step: bool


@shared_task('inline_app_echo', retention=WEEK)
async def _echo(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(value)


@shared_task('inline_app_send_and_read', retention=WEEK)
async def _send_and_read(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[SentByStep]:
    sent = await attempt.app.send(_echo, value)
    assert isinstance(sent, horsies.Sent), sent
    state = await attempt.app.state(sent.run)
    assert isinstance(state, horsies.Found), state
    return horsies.Ok(
        SentByStep(
            run=sent.run.id.to_text(),
            state=str(state.value.state),
            origin_is_the_step=state.value.origin == horsies.SentByRun(run_id=attempt.run_id, step=None),
        ),
    )


@horsies.durable_function(
    'inline_app_flow',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    retention=WEEK,
    other_targets=(_send_and_read,),
)
async def _flow(ctx: horsies.AsyncWorkflowContext, value: str) -> horsies.WorkflowResult[SentByStep]:
    outcome = await ctx.run_inline_step(_send_and_read, value)
    assert isinstance(outcome, horsies.Completed), outcome
    return horsies.Ok(outcome.value)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_body_of_an_inline_step_sends_a_task_and_reads_its_state(db_url: str) -> None:
    definitions = horsies.Definitions(tasks=(_echo, _send_and_read), workflows=(_flow,))
    async with await open_runtime(definitions, db_url) as rt:
        started = await rt.app.start(_flow, 'x')
        assert isinstance(started, horsies.Started), started
        _ = await run_idle(rt)
        end = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(end, horsies.Completed), end
        sent = horsies.TaskRunId.parse(end.value.run)
        assert isinstance(sent, horsies.Ok), sent
        echoed = await rt.app.wait(_echo.ref(sent.value), max_wait=timedelta(seconds=5))
    assert end.value.state.startswith('OPEN'), end.value
    assert end.value.origin_is_the_step, end.value
    assert isinstance(echoed, horsies.Completed), echoed
    assert echoed.value == 'x'
