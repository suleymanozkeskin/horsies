"""A statement of a call runs on the connection of the caller, and the driver of the caller gives up before the server
answers. The call answers that the transaction failed. It raises no defect."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Final, final

import pytest

import perennial
from tests.task_support import WEEK, shared_task


@shared_task('statement_timeout_work', retention=WEEK)
async def _work(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@final
class _DriverThatGivesUp:
    """A connection in a transaction whose driver gives up on each statement, as asyncpg does after `command_timeout`."""

    def is_in_transaction(self) -> bool:
        return True

    async def execute(self, query: str, *params: object) -> str:
        raise TimeoutError

    async def fetch(self, query: str, *params: object) -> Sequence[Sequence[object]]:
        raise TimeoutError


_DEFINITIONS: Final[perennial.Definitions] = perennial.Definitions(tasks=(_work,))


@pytest.mark.asyncio
async def test_a_statement_that_the_driver_of_the_caller_gives_up_on_answers_a_failed_transaction(db_url: str) -> None:
    created = await perennial.TestRuntime.create(_DEFINITIONS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    async with created.value as runtime:
        sent = await runtime.app.transaction(_DriverThatGivesUp()).now.send(_work, 1)
    assert isinstance(sent, perennial.NotSent), sent
    assert isinstance(sent.reason, perennial.CallerTransactionFailed), sent.reason
    assert sent.reason.cause is perennial.TransientCode.DATABASE_CONNECTION_LOST
