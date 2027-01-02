"""What `wait` and `wait_first` do with the members that have not finished: they go on, or they are stopped before the answer."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import LiteralString, Never

import pytest

import perennial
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
    def unfinished(self) -> perennial.Unfinished:
        return perennial.Unfinished.STOP if self.stop else perennial.Unfinished.LET_RUN


@dataclass(frozen=True)
class Raced:
    answer: str
    child: perennial.WorkflowRunId
    child_end: str


@perennial.durable_function(
    'unfinished_sleeper', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(days=2)), retention=WEEK
)
async def sleeper(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    await ctx.sleep(timedelta(days=1))
    return perennial.Ok(value)


def _answer_text(answer: perennial.First[LiteralString, object] | perennial.TimeReached) -> str:
    """The name of the member that came first, or that the time came first."""
    match answer:
        case perennial.First(member, _):
            return member
        case perennial.TimeReached():
            return 'TimeReached'


def _child_end(
    outcome: perennial.Completed[int] | perennial.NotCompleted | perennial.RunEndedValueTooLarge | perennial.TimeReached,
) -> str:
    """How the sleeping child ended, or that it is open one second after the race."""
    match outcome:
        case perennial.NotCompleted(reason=perennial.Cancelled(code=perennial.CancelCause() as cause)):
            return cause.value
        case perennial.TimeReached():
            return 'open'
        case _:
            return repr(outcome)


@perennial.durable_function(
    'unfinished_race', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(days=2)), retention=WEEK
)
async def race(ctx: perennial.AsyncWorkflowContext, value: Race) -> perennial.WorkflowResult[Raced]:
    """A child that sleeps for a day loses against a step, or against the time bound."""
    child = await ctx.start_child(sleeper, 1, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
    if value.child_only:
        alone = await ctx.wait(child, until=BOUND, unfinished=value.unfinished)
        answer = 'TimeReached' if isinstance(alone, perennial.TimeReached) else repr(alone)
    else:
        step = await ctx.start_step(ok_task, Num(n=7))
        first = await ctx.wait_first(
            perennial.Named('child', child), perennial.Named('step', step), until=BOUND, unfinished=value.unfinished
        )
        answer = _answer_text(first)
    after = await ctx.wait(child, until=timedelta(seconds=1))
    return perennial.Ok(Raced(answer=answer, child=child.run.id, child_end=_child_end(after)))


@perennial.durable_function(
    'unfinished_race_blocking', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(timedelta(days=2)), retention=WEEK
)
def race_blocking(ctx: perennial.WorkflowContext, value: Race) -> perennial.WorkflowResult[Raced]:
    child = ctx.start_child(sleeper, 1, when_parent_ends=perennial.ChildAtParentEnd.CANCEL)
    if value.child_only:
        alone = ctx.wait(child, until=BOUND, unfinished=value.unfinished)
        answer = 'TimeReached' if isinstance(alone, perennial.TimeReached) else repr(alone)
    else:
        step = ctx.start_step(ok_task, Num(n=7))
        first = ctx.wait_first(
            perennial.Named('child', child), perennial.Named('step', step), until=BOUND, unfinished=value.unfinished
        )
        answer = _answer_text(first)
    after = ctx.wait(child, until=timedelta(seconds=1))
    return perennial.Ok(Raced(answer=answer, child=child.run.id, child_end=_child_end(after)))


@pytest.mark.parametrize('body', [race, race_blocking], ids=['async', 'blocking'])
@pytest.mark.parametrize(
    ('value', 'answer', 'child_end'),
    [
        (Race(child_only=False, stop=True), 'step', 'CANCELLED_BY_PARENT'),
        (Race(child_only=True, stop=True), 'TimeReached', 'CANCELLED_BY_PARENT'),
        (Race(child_only=False, stop=False), 'step', 'open'),
        (Race(child_only=True, stop=False), 'TimeReached', 'open'),
    ],
    ids=['a step comes first, stop', 'the time comes first, stop', 'a step comes first, let run', 'the time comes first, let run'],
)
async def test_the_members_that_have_not_finished_go_on_or_have_ended_when_the_wait_answers(
    db_url: str, body: perennial.DurableFunction[Race, Raced, Never], value: Race, answer: str, child_end: str
) -> None:
    runtime = await open_runtime(perennial.Definitions(tasks=FLOW_TASKS, workflows=(sleeper, race, race_blocking)), db_url)
    async with runtime:
        started = await runtime.app.start(body, value)
        assert isinstance(started, perennial.Started), started
        await run_idle(runtime)
        for _ in range(2):  # the time bound of the wait, and the one second after it
            assert isinstance(await runtime.clock.advance(BOUND + timedelta(seconds=1)), perennial.Ok)
            await run_idle(runtime)
        ended = await runtime.app.wait(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(ended, perennial.Completed), ended
        assert (ended.value.answer, ended.value.child_end) == (answer, child_end)
        child = await run_state_of(runtime, sleeper.ref(ended.value.child))
    assert isinstance(child, perennial.RunEnded), child
