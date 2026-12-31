"""On the test runtime: the body of an inline step makes calls on its app. It sends a task and reads the state of the new
run, and the run that it sent ends."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta

import pytest

import perennial
from tests.flow_support import open_runtime, run_idle
from tests.task_support import WEEK, shared_task


@dataclass(frozen=True)
class SentByStep:
    """What the body of the step saw of the run that it sent."""

    run: str
    state: str
    origin_is_the_step: bool


@shared_task('inline_app_echo', retention=WEEK)
async def _echo(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(value)


@shared_task('inline_app_send_and_read', retention=WEEK)
async def _send_and_read(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[SentByStep]:
    sent = await attempt.app.send(_echo, value)
    assert isinstance(sent, perennial.Sent), sent
    state = await attempt.app.state(sent.run)
    assert isinstance(state, perennial.Found), state
    return perennial.Ok(
        SentByStep(
            run=sent.run.id.to_text(),
            state=str(state.value.state),
            origin_is_the_step=state.value.origin == perennial.SentByRun(run_id=attempt.run_id, step=None),
        ),
    )


@perennial.durable_function(
    'inline_app_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=WEEK,
    other_targets=(_send_and_read,),
)
async def _flow(ctx: perennial.AsyncWorkflowContext, value: str) -> perennial.WorkflowResult[SentByStep]:
    outcome = await ctx.run_inline_step(_send_and_read, value)
    assert isinstance(outcome, perennial.Completed), outcome
    return perennial.Ok(outcome.value)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_body_of_an_inline_step_sends_a_task_and_reads_its_state(db_url: str) -> None:
    definitions = perennial.Definitions(tasks=(_echo, _send_and_read), workflows=(_flow,))
    async with await open_runtime(definitions, db_url) as rt:
        started = await rt.app.start(_flow, 'x')
        assert isinstance(started, perennial.Started), started
        _ = await run_idle(rt)
        end = await rt.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(end, perennial.Completed), end
        sent = perennial.TaskRunId.parse(end.value.run)
        assert isinstance(sent, perennial.Ok), sent
        echoed = await rt.app.wait(_echo.ref(sent.value), max_wait=timedelta(seconds=5))
    assert end.value.state.startswith('OPEN'), end.value
    assert end.value.origin_is_the_step, end.value
    assert isinstance(echoed, perennial.Completed), echoed
    assert echoed.value == 'x'
