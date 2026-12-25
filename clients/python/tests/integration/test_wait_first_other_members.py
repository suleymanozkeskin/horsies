"""What `wait_first` does with the members that did not come first: they go on, or they are stopped before the answer."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import pytest

import horsies
from tests.flow_support import FLOW_TASKS, Num, ok_task, open_runtime, run_idle, run_state_of
from tests.task_support import WEEK

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

HOUR = timedelta(hours=1)
BOUND = timedelta(minutes=10)


@dataclass(frozen=True)
class Race:
    child_only: bool
    stop: bool

    @property
    def others(self) -> horsies.OtherMembers:
        return horsies.OtherMembers.STOP if self.stop else horsies.OtherMembers.LET_RUN


@dataclass(frozen=True)
class Raced:
    answer: str
    child: horsies.WorkflowRunId
    child_end: str


@horsies.durable_function(
    'others_sleeper', version=1, execution=horsies.Execution.SHARED, deadline=timedelta(days=2), retention=WEEK
)
async def sleeper(ctx: horsies.AsyncWorkflowContext, value: int) -> horsies.WorkflowResult[int]:
    await ctx.sleep(timedelta(days=1))
    return horsies.Ok(value)


def _child_end[A](outcome: horsies.First[A] | horsies.TimeReached) -> str:
    """How the sleeping child ended, or that it is open one second after the race."""
    match outcome:
        case horsies.First(horsies.NotCompleted(reason=horsies.Cancelled(code=horsies.CancelCause() as cause))):
            return cause.value
        case horsies.TimeReached():
            return 'open'
        case _:
            return repr(outcome)


@horsies.durable_function(
    'others_race', version=1, execution=horsies.Execution.SHARED, deadline=timedelta(days=2), retention=WEEK
)
async def race(ctx: horsies.AsyncWorkflowContext, value: Race) -> horsies.WorkflowResult[Raced]:
    """A child that sleeps for a day loses against a step, or against the time bound."""
    child = await ctx.start_child(sleeper, 1, when_parent_ends=horsies.ChildAtParentEnd.CANCEL)
    if value.child_only:
        answer: object = await ctx.wait_first(child, until=BOUND, others=value.others)
    else:
        step = await ctx.start_step(ok_task, Num(n=7))
        answer = await ctx.wait_first(child, step, until=BOUND, others=value.others)
    after = await ctx.wait_first(child, until=timedelta(seconds=1))
    return horsies.Ok(Raced(answer=type(answer).__name__, child=child.run.id, child_end=_child_end(after)))


@horsies.durable_function(
    'others_race_blocking', version=1, execution=horsies.Execution.SHARED, deadline=timedelta(days=2), retention=WEEK
)
def race_blocking(ctx: horsies.WorkflowContext, value: Race) -> horsies.WorkflowResult[Raced]:
    child = ctx.start_child(sleeper, 1, when_parent_ends=horsies.ChildAtParentEnd.CANCEL)
    if value.child_only:
        answer: object = ctx.wait_first(child, until=BOUND, others=value.others)
    else:
        step = ctx.start_step(ok_task, Num(n=7))
        answer = ctx.wait_first(child, step, until=BOUND, others=value.others)
    after = ctx.wait_first(child, until=timedelta(seconds=1))
    return horsies.Ok(Raced(answer=type(answer).__name__, child=child.run.id, child_end=_child_end(after)))


@pytest.mark.parametrize('body', [race, race_blocking], ids=['async', 'blocking'])
@pytest.mark.parametrize(
    ('value', 'answer', 'child_end'),
    [
        (Race(child_only=False, stop=True), 'Second', 'CANCELLED_BY_PARENT'),
        (Race(child_only=True, stop=True), 'TimeReached', 'CANCELLED_BY_PARENT'),
        (Race(child_only=False, stop=False), 'Second', 'open'),
        (Race(child_only=True, stop=False), 'TimeReached', 'open'),
    ],
    ids=['a step comes first, stop', 'the time comes first, stop', 'a step comes first, let run', 'the time comes first, let run'],
)
async def test_the_members_that_did_not_come_first_go_on_or_have_ended_when_the_wait_answers(
    db_url: str, body: horsies.DurableFunction[Race, Raced, Never], value: Race, answer: str, child_end: str
) -> None:
    runtime = await open_runtime(horsies.Definitions(tasks=FLOW_TASKS, workflows=(sleeper, race, race_blocking)), db_url)
    async with runtime:
        started = await runtime.app.start(body, value)
        assert isinstance(started, horsies.Started), started
        await run_idle(runtime)
        for _ in range(2):  # the time bound of the wait, and the one second after it
            assert isinstance(await runtime.clock.advance(BOUND + timedelta(seconds=1)), horsies.Ok)
            await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(ended, horsies.Completed), ended
        assert (ended.value.answer, ended.value.child_end) == (answer, child_end)
        child = await run_state_of(runtime, sleeper.ref(ended.value.child))
    assert isinstance(child, horsies.RunEnded), child
