"""`app.wait_reply` for a signal that a workflow sent: the app finds the receiver of the signal, whose retention differs from
the retention of the sender and is not kept forever."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import cast

import pytest

import perennial
from tests.flow_support import Num

_BOUND = timedelta(seconds=10)


@perennial.signal('rsw_question', buffer_limit=1)
@dataclass(frozen=True)
class _Question(perennial.Signal[str]):
    value: int


@perennial.durable_function(
    'rsw_receiver',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    signals=(_Question,),
    retention=perennial.Retention.days(30),
)
async def _receiver(ctx: perennial.AsyncWorkflowContext, data: Num) -> perennial.WorkflowResult[int]:
    match await ctx.wait(_Question.arrival(), until=timedelta(minutes=1)):
        case perennial.SignalReceived(payload=_Question(value=value)) as question:
            await ctx.reply(question, f'answer {value + data.n}')
            return perennial.Ok(value)
        case other:
            raise AssertionError(other)


type _Ask = Callable[[perennial.AsyncWorkflowContext], Awaitable[perennial.SignalSent]]


async def _asked_with_signal(ctx: perennial.AsyncWorkflowContext) -> perennial.SignalSent:
    match await ctx.start(_receiver, Num(n=1)):
        case perennial.Started(run=run):
            pass
        case other:
            raise AssertionError(other)
    match await ctx.signal(run, _Question(value=41)):
        case perennial.Signaled(sent=sent):
            return sent
        case refused:
            raise AssertionError(refused)


async def _asked_with_signal_or_start(ctx: perennial.AsyncWorkflowContext) -> perennial.SignalSent:
    match await ctx.signal_or_start(
        _receiver, Num(n=1), _Question(value=41), key=perennial.Once.forever('rsw')
    ):
        case perennial.StartedWithSignal(sent=sent):
            return sent
        case other:
            raise AssertionError(other)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('ask', [_asked_with_signal, _asked_with_signal_or_start])
async def test_the_app_reads_the_reply_to_a_signal_that_a_workflow_sent(db_url: str, ask: _Ask) -> None:
    sent_by_the_workflow: list[perennial.SignalSent] = []

    @perennial.durable_function(
        'rsw_sender',
        version=1,
        execution=perennial.Execution.SHARED,
        deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
        retention=perennial.Retention.days(7),
    )
    async def _sender(ctx: perennial.AsyncWorkflowContext, data: Num) -> perennial.WorkflowResult[int]:
        sent_by_the_workflow.append(await ask(ctx))
        return perennial.Ok(data.n)

    definitions = perennial.Definitions(workflows=(_receiver, _sender))
    created = await perennial.TestRuntime.create(definitions, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as rt:
        started = await rt.app.start(_sender, Num(n=1))
        assert isinstance(started, perennial.Started), started
        assert isinstance(await rt.run_until_idle(max_items=50), perennial.Ok)
        sent = sent_by_the_workflow[-1]
        assert isinstance(sent, perennial.SignalAwaitingReply), sent
        # SAFETY: `_Question` declares the reply type `str`; `isinstance` does not give the type argument.
        asked = cast('perennial.SignalAwaitingReply[str]', sent)
        reply = await rt.app.wait_reply(asked, max_wait=_BOUND)
    assert reply == perennial.Replied('answer 42')
