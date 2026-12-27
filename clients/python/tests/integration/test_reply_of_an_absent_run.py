"""`app.wait_reply` for a signal whose receiving run is not in the database: the answer is the reason of an absent run."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import timedelta

import pytest

import horsies
from tests.conftest import create_temp_database, drop_temp_database
from tests.flow_support import Num

_READ_ONCE = timedelta(0)


@horsies.signal('roar_question', buffer_limit=1)
@dataclass(frozen=True)
class _Question(horsies.Signal[str]):
    value: int


@horsies.durable_function(
    'roar_receiver',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=5),
    signals=(_Question,),
)
async def _receiver(ctx: horsies.AsyncWorkflowContext, data: Num) -> horsies.WorkflowResult[int]:
    _ = ctx
    return horsies.Ok(data.n)


async def _open(url: str) -> horsies.TestRuntime:
    created = await horsies.TestRuntime.create(horsies.Definitions(workflows=(_receiver,)), url=url)
    assert isinstance(created, horsies.Ok), created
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
        assert isinstance(started, horsies.Started), started
        signaled = await rt.app.signal(started.run, _Question(value=1))
        assert isinstance(signaled, horsies.Signaled), signaled

        assert isinstance(await rt.app.wait_reply(signaled.sent, max_wait=_READ_ONCE), horsies.StillOpen)
        absent = await other.app.wait_reply(signaled.sent, max_wait=_READ_ONCE)

    # The id range of the run is still open in the other database, so a run with this id could still commit there.
    assert isinstance(absent, horsies.NotRead), absent
    assert isinstance(absent.reason, horsies.RunNotFoundMayStillCommit), absent
    assert absent.reason.subject.call is horsies.CallName.WAIT_REPLY, absent
