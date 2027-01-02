"""`app.repeat` of a `signal_or_start` with no dedup key whose reply was lost, for the lost outcome and for its stored text.

The test runtime commits the first call and loses each of its replies (`lose_reply_until_give_up`)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import pytest

import perennial
from tests.flow_support import Num
from tests.give_up_bounds import LOST_REPLY_GIVE_UP


@perennial.signal('rsos_nudge', buffer_limit=4)
@dataclass(frozen=True)
class _Nudge(perennial.Signal[Never]):
    value: int


@perennial.durable_function(
    'rsos_waiting',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    signals=(_Nudge,),
)
async def _waiting(ctx: perennial.AsyncWorkflowContext, data: Num) -> perennial.WorkflowResult[int]:
    _ = data
    got = await ctx.wait(_Nudge.arrival(), until=timedelta(minutes=1))
    return perennial.Ok(0 if isinstance(got, perennial.TimeReached) else got.payload.value)


type _Run = perennial.DurableRunRef[Num, int, Never]
type _Lost = perennial.MaybeSignaledOrStarted[_Run, perennial.SignalSent, perennial.LostReplyOnlyAsRepeat]


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(
        perennial.Definitions(workflows=(_waiting,)), url=db_url, give_up_after=LOST_REPLY_GIVE_UP
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _lost_call(rt: perennial.TestRuntime, key: perennial.Once, value: int) -> _Lost:
    rt.lose_reply_until_give_up(perennial.CallName.SIGNAL_OR_START)
    lost = await rt.app.signal_or_start(_waiting, Num(n=1), _Nudge(value=value), key=key)
    assert isinstance(lost, perennial.MaybeSignaledOrStarted), lost
    assert lost.reason.retry is perennial.RetryCondition.ONLY_AS_REPEAT, lost
    return lost


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_repeat_of_a_call_that_started_its_run_answers_started_with_signal(db_url: str) -> None:
    async with await _open(db_url) as rt:
        lost = await _lost_call(rt, perennial.Once.forever('rsos-started'), 7)
        parsed = perennial.parse_lost_call(lost.to_text())
        assert isinstance(parsed, perennial.Ok) and isinstance(parsed.value, perennial.MaybeSignaledOrStarted), parsed
        repaired = await rt.app.repeat(lost)
        from_text = await rt.app.repeat(parsed.value)

    assert isinstance(repaired, perennial.StartedWithSignal), repaired
    assert isinstance(from_text, perennial.StartedWithSignal), from_text
    assert repaired.run.id == from_text.run.id == lost.run.id, (repaired, from_text, lost)
    # The run holds the signal once.
    assert (repaired.sent.delivery, repaired.sent.buffered) == (perennial.SignalDelivery.BUFFERED, 1), repaired


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_repeat_of_a_call_that_signaled_the_open_run_answers_that_run(db_url: str) -> None:
    key = perennial.Once.forever('rsos-open')
    async with await _open(db_url) as rt:
        first = await rt.app.signal_or_start(_waiting, Num(n=1), _Nudge(value=1), key=key)
        assert isinstance(first, perennial.StartedWithSignal), first
        lost = await _lost_call(rt, key, 2)
        parsed = perennial.parse_lost_call(lost.to_text())
        assert isinstance(parsed, perennial.Ok) and isinstance(parsed.value, perennial.MaybeSignaledOrStarted), parsed
        repaired = await rt.app.repeat(lost)
        from_text = await rt.app.repeat(parsed.value)

    # `lost.run` is the run that a start would have made. The signal went to the run of the key.
    assert lost.run.id != first.run.id, lost
    assert isinstance(repaired, perennial.SignaledOpenRun) and repaired.run.id == first.run.id, repaired
    assert isinstance(from_text, perennial.SignaledOpenRun) and from_text.run.id == first.run.id, from_text
    # The run holds the two signals of the two calls.
    assert (repaired.sent.delivery, repaired.sent.buffered) == (perennial.SignalDelivery.BUFFERED, 2), repaired


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_repeat_whose_reply_is_lost_too_keeps_the_text_of_the_first_call(db_url: str) -> None:
    async with await _open(db_url) as rt:
        lost = await _lost_call(rt, perennial.Once.forever('rsos-again'), 7)
        rt.lose_reply_until_give_up(perennial.CallName.REPEAT)
        lost_again = await rt.app.repeat(lost)
        assert isinstance(lost_again, perennial.MaybeSignaledOrStarted), lost_again
        assert isinstance(lost_again.reason, perennial.LostReply), lost_again
        assert lost_again.run.id == lost.run.id, (lost_again, lost)
