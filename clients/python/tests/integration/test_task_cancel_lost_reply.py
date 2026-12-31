# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""A cancel whose commit reply is lost once on the test runtime: the call repairs it inside `give_up_after` and answers the
stored answer, and the run ends cancelled once."""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial

import perennial.sets
from tests.flow_support import Num, ok_task

_DEFS = perennial.Definitions(tasks=(ok_task,))


async def _runtime(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _waiting_task(rt: perennial.TestRuntime) -> perennial.AnyTaskRunRef:
    sent = await rt.app.send(ok_task, Num(n=1))
    assert isinstance(sent, perennial.Sent), sent
    return sent.run


async def _end_of(rt: perennial.TestRuntime, run: perennial.AnyTaskRunRef) -> perennial.sets.TaskWaitOutcome[object, object]:
    return await rt.app.wait(run, max_wait=timedelta(seconds=5))


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_cancel_whose_reply_is_lost_once_is_repaired_in_the_call_and_answers_applied_and_the_run_ends_cancelled_once(
    db_url: str,
) -> None:
    async with await _runtime(db_url) as rt:
        run = await _waiting_task(rt)
        rt.lose_next_reply(perennial.CallName.CANCEL_RUN)

        cancelled = await rt.app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='lost once')
        end = await _end_of(rt, run)
        # An arm of its own: a first cancel that lost no reply leaves one, and the end of the runtime reports it.
        rt.lose_next_reply(perennial.CallName.CANCEL_RUN)
        second = await rt.app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='after the end')

    assert isinstance(cancelled, perennial.Applied), cancelled  # the repair gave the stored answer, not a refusal of a second cancel
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.Cancelled), end
    assert isinstance(second, perennial.NotApplied), second  # the run had ended cancelled once, so a new cancel is refused
