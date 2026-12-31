"""`app.with_give_up_after` on a live database: the calls of the returned app have its bound, the calls of the app keep
the bound of the app, and the two share one client."""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial
import perennial._core as _core
from tests.give_up_bounds import LOST_REPLY_GIVE_UP
from tests.task_support import WEEK, shared_task


@shared_task('give_up_per_app_echo', retention=WEEK)
async def _echo(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(value)


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(
        perennial.Definitions(tasks=(_echo,)), url=db_url, give_up_after=LOST_REPLY_GIVE_UP
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_of_the_returned_app_has_its_bound_and_the_app_keeps_its_own(db_url: str) -> None:
    async with await _open(db_url) as rt:
        one_try = rt.app.with_give_up_after(timedelta(0))
        rt.lose_next_reply(perennial.CallName.SEND)
        lost = await one_try.send(_echo, 'one try')
        rt.lose_next_reply(perennial.CallName.SEND)
        repeated = await rt.app.send(_echo, 'repeated')

    assert isinstance(lost, perennial.MaybeSent), lost
    assert isinstance(repeated, perennial.Sent), repeated


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_part_of_the_returned_app_has_its_bound(db_url: str) -> None:
    async with await _open(db_url) as rt:
        one_try = rt.app.with_give_up_after(timedelta(0))
        rt.lose_next_reply(perennial.CallName.PAUSE_QUEUE)
        lost = await one_try.queues.pause('default', reason='one try')
        rt.lose_next_reply(perennial.CallName.PAUSE_QUEUE)
        repeated = await rt.app.queues.pause('default', reason='repeated')

    assert type(lost).__name__.startswith('Maybe'), lost
    assert not type(repeated).__name__.startswith('Maybe'), repeated


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_returned_app_is_a_client_of_the_core_and_close_on_it_closes_the_app(db_url: str) -> None:
    async with await _open(db_url) as rt:
        returned = rt.app.with_give_up_after(timedelta(seconds=1))
        # The worker child, the web UI and the command line take the client object itself.
        # SAFETY: the test reads the private client of the app to check its class; it calls nothing on it.
        assert type(returned._core) is _core.CoreClient  # pyright: ignore[reportPrivateUsage]
        _ = returned.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False)
        await returned.close()
        with pytest.raises(perennial.PerennialDefect):
            _ = await rt.app.send(_echo, 'after close')


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_bound_that_the_core_cannot_hold_is_a_defect(db_url: str) -> None:
    async with await _open(db_url) as rt:
        with pytest.raises(perennial.PerennialDefect):
            _ = rt.app.with_give_up_after(timedelta(microseconds=-1))
        with pytest.raises(perennial.PerennialDefect):
            _ = rt.app.with_give_up_after(timedelta.max)
