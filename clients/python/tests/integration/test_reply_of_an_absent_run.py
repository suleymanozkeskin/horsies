"""`app.wait_reply` for a signal whose receiving run is not in the database: the answer is the reason of an absent run."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import timedelta

import pytest

import perennial
from tests.conftest import create_temp_database, drop_temp_database
from tests.flow_support import Num

_READ_ONCE = timedelta(0)


@perennial.signal('roar_question', buffer_limit=1)
@dataclass(frozen=True)
class _Question(perennial.Signal[str]):
    value: int


@perennial.durable_function(
    'roar_receiver',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    signals=(_Question,),
)
async def _receiver(ctx: perennial.AsyncWorkflowContext, data: Num) -> perennial.WorkflowResult[int]:
    _ = ctx
    return perennial.Ok(data.n)


async def _open(url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(perennial.Definitions(workflows=(_receiver,)), url=url)
    assert isinstance(created, perennial.Ok), created
    return created.value


@pytest.fixture
def other_db_url() -> Iterator[str]:
    admin_url, name, url = create_temp_database()
    try:
        yield url
    finally:
        drop_temp_database(admin_url, name)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_wait_for_the_reply_of_a_run_of_another_database_says_that_the_run_is_not_found(
    db_url: str, other_db_url: str
) -> None:
    async with await _open(db_url) as rt, await _open(other_db_url) as other:
        started = await rt.app.start(_receiver, Num(n=1))
        assert isinstance(started, perennial.Started), started
        signaled = await rt.app.signal(started.run, _Question(value=1))
        assert isinstance(signaled, perennial.Signaled), signaled

        assert isinstance(await rt.app.wait_reply(signaled.sent, max_wait=_READ_ONCE), perennial.StillOpen)
        absent = await other.app.wait_reply(signaled.sent, max_wait=_READ_ONCE)

    # The id range of the run is still open in the other database, so a run with this id could still commit there.
    assert isinstance(absent, perennial.NotRead), absent
    assert isinstance(absent.reason, perennial.RunNotFoundMayStillCommit), absent
    assert absent.reason.subject.call is perennial.CallName.WAIT_REPLY, absent
