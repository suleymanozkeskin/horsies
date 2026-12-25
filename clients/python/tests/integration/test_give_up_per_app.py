"""`app.with_give_up_after` on a live database: a lost reply is repeated inside the bound of the app, and not at all
with a bound of zero."""

from __future__ import annotations

from datetime import timedelta

import pytest

import horsies
from tests.give_up_bounds import LOST_REPLY_GIVE_UP
from tests.task_support import WEEK, shared_task


@shared_task('give_up_per_app_echo', retention=WEEK)
async def _echo(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
    _ = attempt
    return horsies.Ok(value)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_call_of_the_returned_app_has_its_own_bound(db_url: str) -> None:
    created = await horsies.TestRuntime.create(
        horsies.Definitions(tasks=(_echo,)), url=db_url, give_up_after=LOST_REPLY_GIVE_UP
    )
    assert isinstance(created, horsies.Ok), created
    async with created.value as rt:
        rt.lose_next_reply(horsies.CallName.SEND)
        repeated = await rt.app.send(_echo, 'repeated')
        rt.lose_next_reply(horsies.CallName.SEND)
        one_try = await rt.app.with_give_up_after(timedelta(0)).send(_echo, 'one try')

    assert isinstance(repeated, horsies.Sent), repeated
    assert isinstance(one_try, horsies.MaybeSent), one_try
