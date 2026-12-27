# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""A database step task is not a queued task: a send of it is refused through the catalog (`NotSent` with a
`DeployError`), never raised. The public signature takes `Task`, so a caller reaches this only past the type check."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, cast

import pytest

import perennial
from tests.flow_support import Num, ok_task, open_runtime

@perennial.database_step_task('sdb_step', timeout=timedelta(seconds=10), retry=perennial.Retry.none())
async def _step(tx: perennial.AsyncCallerTransaction, value: Num) -> perennial.DatabaseStepResult[int]:
    _ = tx
    return perennial.Ok(value.n)


@perennial.task(
    'sdb_one_day',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def _one_day_task(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n)


DEFINITIONS = perennial.Definitions(tasks=(_step, ok_task))
DEFINITIONS_NO_7D = perennial.Definitions(tasks=(_step, _one_day_task))


# SAFETY: the send outcomes are of different shapes; the helper narrows the refusal that all of them give
def _refused_as_task_not_queued(outcome: object) -> None:
    assert isinstance(outcome, perennial.NotSent), outcome
    reason = outcome.reason
    assert isinstance(reason, perennial.DeployError), outcome
    assert reason.code is perennial.DeployCode.TASK_NOT_QUEUED, outcome


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('definitions', [DEFINITIONS, DEFINITIONS_NO_7D], ids=['with_7d', 'without_7d'])
async def test_a_send_of_a_database_step_task_is_not_sent_task_not_queued(
    db_url: str, definitions: perennial.Definitions
) -> None:
    runtime = await open_runtime(definitions, db_url)
    async with runtime:
        # SAFETY: the public signature takes a Task; the test passes a database step task on purpose
        outcome = await runtime.app.send(cast('Any', _step), Num(1))
    _refused_as_task_not_queued(outcome)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('definitions', [DEFINITIONS, DEFINITIONS_NO_7D], ids=['with_7d', 'without_7d'])
async def test_a_keyed_send_of_a_database_step_task_is_not_sent_task_not_queued(
    db_url: str, definitions: perennial.Definitions
) -> None:
    runtime = await open_runtime(definitions, db_url)
    async with runtime:
        # SAFETY: the public signature takes a Task; the test passes a database step task on purpose
        outcome = await runtime.app.send_keyed(cast('Any', _step), Num(1), key=perennial.Once.forever('sdb-key'))
    _refused_as_task_not_queued(outcome)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('definitions', [DEFINITIONS, DEFINITIONS_NO_7D], ids=['with_7d', 'without_7d'])
async def test_a_batch_send_of_a_database_step_task_is_not_sent_task_not_queued(
    db_url: str, definitions: perennial.Definitions
) -> None:
    runtime = await open_runtime(definitions, db_url)
    async with runtime:
        # SAFETY: the public signature takes a Task; the test passes a database step task on purpose
        outcome = await runtime.app.send_batch(cast('Any', _step), (perennial.SendItem(Num(1)),))
    _refused_as_task_not_queued(outcome)
