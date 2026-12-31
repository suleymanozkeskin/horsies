"""`ctx.wait`: a durable body waits for one member and gets the answer of the member itself, or the time bound."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import pytest

import perennial

import perennial.sets
from tests.flow_support import FLOW_TASKS, FlowError, Num, ok_task, open_runtime, run_idle
from tests.task_support import WEEK

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR = timedelta(hours=1)


@perennial.signal('wait_one_go', buffer_limit=4)
@dataclass(frozen=True)
class Go(perennial.Signal):
    n: int


@perennial.durable_function(
    'wait_one', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.NO_DEADLINE, retention=WEEK, signals=(Go,), other_targets=(ok_task,)
)
async def one_of_each(ctx: perennial.AsyncWorkflowContext, value: Num) -> perennial.WorkflowResult[list[str], Never]:
    """Waits for a step, for the end of another run, for a signal, and for a signal that does not come."""
    answers: list[str] = []
    step = await ctx.wait(await ctx.start_step(ok_task, value), until=HOUR)
    answers.append('time' if isinstance(step, perennial.TimeReached) else _text_of(step))
    match await ctx.send(ok_task, Num(n=value.n + 1)):
        case perennial.Sent(run=run):
            ended = await ctx.wait(perennial.ChangeOf.end(run), until=HOUR)
            answers.append(_text_of(ended) if isinstance(ended, perennial.Completed) else type(ended).__name__)
        case refused:
            answers.append(type(refused).__name__)
    for _ in range(2):
        match await ctx.wait(Go.arrival(), until=HOUR):
            case perennial.SignalReceived(payload=Go(n=n)):
                answers.append(f'signal:{n}')
            case perennial.TimeReached():
                answers.append('time')
    return perennial.Ok(answers)


def _text_of(outcome: perennial.sets.StepOutcome[int, FlowError] | perennial.Completed[int]) -> str:
    match outcome:
        case perennial.Completed(value=value):
            return f'completed:{value}'
        case FlowError(why=why):
            return why
        case perennial.NotCompleted(reason=reason):
            return type(reason).__name__


async def test_a_wait_for_one_member_gives_the_answer_of_the_member_or_the_time(db_url: str) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(one_of_each,)), db_url)
    async with runtime:
        started = await runtime.app.start(one_of_each, Num(n=4))
        assert isinstance(started, perennial.Started), started
        sent = await runtime.app.signal(started.run, Go(n=7))
        assert isinstance(sent, perennial.Signaled), sent
        await run_idle(runtime)
        advanced = await runtime.clock.advance(2 * HOUR)
        assert isinstance(advanced, perennial.Ok), advanced
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert ended == perennial.Completed(['completed:4', 'completed:5', 'signal:7', 'time'])
