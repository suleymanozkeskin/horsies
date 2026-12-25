"""`ctx.wait`: a durable body waits for one member and gets the answer of the member itself, or the time bound."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import pytest

import horsies

import horsies.sets
from tests.flow_support import FLOW_TASKS, FlowError, Num, ok_task, open_runtime, run_idle
from tests.task_support import WEEK

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR = timedelta(hours=1)


@horsies.signal('wait_one_go', buffer_limit=4)
@dataclass(frozen=True)
class Go(horsies.Signal):
    n: int


@horsies.durable_function(
    'wait_one', version=1, execution=horsies.Execution.SHARED, deadline=None, retention=WEEK, signals=(Go,), other_targets=(ok_task,)
)
async def one_of_each(ctx: horsies.AsyncWorkflowContext, value: Num) -> horsies.WorkflowResult[list[str], Never]:
    """Waits for a step, for the end of another run, for a signal, and for a signal that does not come."""
    answers: list[str] = []
    step = await ctx.wait(await ctx.start_step(ok_task, value), until=HOUR)
    answers.append('time' if isinstance(step, horsies.TimeReached) else _text_of(step))
    match await ctx.send(ok_task, Num(n=value.n + 1)):
        case horsies.Sent(run=run):
            ended = await ctx.wait(horsies.ChangeOf.end(run), until=HOUR)
            answers.append(_text_of(ended) if isinstance(ended, horsies.Completed) else type(ended).__name__)
        case refused:
            answers.append(type(refused).__name__)
    for _ in range(2):
        match await ctx.wait(Go.arrival(), until=HOUR):
            case horsies.SignalReceived(payload=Go(n=n)):
                answers.append(f'signal:{n}')
            case horsies.TimeReached():
                answers.append('time')
    return horsies.Ok(answers)


def _text_of(outcome: horsies.sets.StepOutcome[int, FlowError] | horsies.Completed[int]) -> str:
    match outcome:
        case horsies.Completed(value=value):
            return f'completed:{value}'
        case FlowError(why=why):
            return why
        case horsies.NotCompleted(reason=reason):
            return type(reason).__name__


async def test_a_wait_for_one_member_gives_the_answer_of_the_member_or_the_time(db_url: str) -> None:
    runtime = await open_runtime(horsies.Definitions(tasks=FLOW_TASKS, workflows=(one_of_each,)), db_url)
    async with runtime:
        started = await runtime.app.start(one_of_each, Num(n=4))
        assert isinstance(started, horsies.Started), started
        sent = await runtime.app.signal(started.run, Go(n=7))
        assert isinstance(sent, horsies.Signaled), sent
        await run_idle(runtime)
        advanced = await runtime.clock.advance(2 * HOUR)
        assert isinstance(advanced, horsies.Ok), advanced
        await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
    assert ended == horsies.Completed(['completed:4', 'completed:5', 'signal:7', 'time'])
