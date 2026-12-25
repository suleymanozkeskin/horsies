"""`app.repeat` of a `signal_or_start` with no dedup key whose reply was lost, for the lost outcome and for its stored text.

The test runtime commits the first call and loses each of its replies (`lose_reply_until_give_up`)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Never

import pytest

import horsies
from tests.flow_support import Num
from tests.give_up_bounds import LOST_REPLY_GIVE_UP


@horsies.signal('rsos_nudge', buffer_limit=4)
@dataclass(frozen=True)
class _Nudge(horsies.Signal[Never]):
    value: int


@horsies.durable_function(
    'rsos_waiting',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    signals=(_Nudge,),
)
async def _waiting(ctx: horsies.AsyncWorkflowContext, data: Num) -> horsies.WorkflowResult[int]:
    _ = data
    got = await ctx.wait_first(_Nudge.arrival(), until=timedelta(minutes=1))
    return horsies.Ok(got.value.payload.value if isinstance(got, horsies.First) else 0)


type _Run = horsies.DurableRunRef[Num, int, Never]
type _Lost = horsies.MaybeSignaledOrStarted[_Run, horsies.SignalSent, horsies.LostReplyOnlyAsRepeat]


async def _open(db_url: str) -> horsies.TestRuntime:
    created = await horsies.TestRuntime.create(
        horsies.Definitions(workflows=(_waiting,)), url=db_url, give_up_after=LOST_REPLY_GIVE_UP
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


async def _lost_call(rt: horsies.TestRuntime, key: horsies.Once, value: int) -> _Lost:
    rt.lose_reply_until_give_up(horsies.CallName.SIGNAL_OR_START)
    lost = await rt.app.signal_or_start(_waiting, Num(n=1), _Nudge(value=value), key=key)
    assert isinstance(lost, horsies.MaybeSignaledOrStarted), lost
    assert lost.reason.retry is horsies.RetryCondition.ONLY_AS_REPEAT, lost
    return lost


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_repeat_of_a_call_that_started_its_run_answers_started_with_signal(db_url: str) -> None:
    async with await _open(db_url) as rt:
        lost = await _lost_call(rt, horsies.Once.forever('rsos-started'), 7)
        parsed = horsies.parse_lost_call(lost.to_text())
        assert isinstance(parsed, horsies.Ok) and isinstance(parsed.value, horsies.MaybeSignaledOrStarted), parsed
        repaired = await rt.app.repeat(lost)
        from_text = await rt.app.repeat(parsed.value)

    assert isinstance(repaired, horsies.StartedWithSignal), repaired
    assert isinstance(from_text, horsies.StartedWithSignal), from_text
    assert repaired.run.id == from_text.run.id == lost.run.id, (repaired, from_text, lost)
    # The run holds the signal once.
    assert (repaired.sent.delivery, repaired.sent.buffered) == (horsies.SignalDelivery.BUFFERED, 1), repaired


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_repeat_of_a_call_that_signaled_the_open_run_answers_that_run(db_url: str) -> None:
    key = horsies.Once.forever('rsos-open')
    async with await _open(db_url) as rt:
        first = await rt.app.signal_or_start(_waiting, Num(n=1), _Nudge(value=1), key=key)
        assert isinstance(first, horsies.StartedWithSignal), first
        lost = await _lost_call(rt, key, 2)
        parsed = horsies.parse_lost_call(lost.to_text())
        assert isinstance(parsed, horsies.Ok) and isinstance(parsed.value, horsies.MaybeSignaledOrStarted), parsed
        repaired = await rt.app.repeat(lost)
        from_text = await rt.app.repeat(parsed.value)

    # `lost.run` is the run that a start would have made. The signal went to the run of the key.
    assert lost.run.id != first.run.id, lost
    assert isinstance(repaired, horsies.SignaledOpenRun) and repaired.run.id == first.run.id, repaired
    assert isinstance(from_text, horsies.SignaledOpenRun) and from_text.run.id == first.run.id, from_text
    # The run holds the two signals of the two calls.
    assert (repaired.sent.delivery, repaired.sent.buffered) == (horsies.SignalDelivery.BUFFERED, 2), repaired


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_repeat_whose_reply_is_lost_too_keeps_the_text_of_the_first_call(db_url: str) -> None:
    async with await _open(db_url) as rt:
        lost = await _lost_call(rt, horsies.Once.forever('rsos-again'), 7)
        rt.lose_reply_until_give_up(horsies.CallName.REPEAT)
        lost_again = await rt.app.repeat(lost)
        assert isinstance(lost_again, horsies.MaybeSignaledOrStarted), lost_again
        assert isinstance(lost_again.reason, horsies.LostReply), lost_again
        assert lost_again.run.id == lost.run.id, (lost_again, lost)
