# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""A database step task is not a queued task: a send of it is refused through the catalog (`NotSent` with a
`DeployError`), never raised. The public signature takes `Task`, so a caller reaches this only past the type check."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, cast

import pytest

import horsies
from tests.flow_support import Num, ok_task, open_runtime

@horsies.database_step_task('sdb_step', timeout=timedelta(seconds=10), retry=horsies.Retry.none())
async def _step(tx: horsies.AsyncCallerTransaction, value: Num) -> horsies.DatabaseStepResult[int]:
    _ = tx
    return horsies.Ok(value.n)


@horsies.task(
    'sdb_one_day',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retry=horsies.Retry.none(),
    retention=horsies.Retention.days(1),
)
async def _one_day_task(attempt: horsies.AsyncAttempt, value: Num) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value.n)


DEFINITIONS = horsies.Definitions(tasks=(_step, ok_task))
DEFINITIONS_NO_7D = horsies.Definitions(tasks=(_step, _one_day_task))


# SAFETY: the send outcomes are of different shapes; the helper narrows the refusal that all of them give
def _refused_as_task_not_queued(outcome: object) -> None:
    assert isinstance(outcome, horsies.NotSent), outcome
    reason = outcome.reason
    assert isinstance(reason, horsies.DeployError), outcome
    assert reason.code is horsies.DeployCode.TASK_NOT_QUEUED, outcome


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('definitions', [DEFINITIONS, DEFINITIONS_NO_7D], ids=['with_7d', 'without_7d'])
async def test_a_send_of_a_database_step_task_is_not_sent_task_not_queued(
    db_url: str, definitions: horsies.Definitions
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
    db_url: str, definitions: horsies.Definitions
) -> None:
    runtime = await open_runtime(definitions, db_url)
    async with runtime:
        # SAFETY: the public signature takes a Task; the test passes a database step task on purpose
        outcome = await runtime.app.send_keyed(cast('Any', _step), Num(1), key=horsies.Once.forever('sdb-key'))
    _refused_as_task_not_queued(outcome)


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize('definitions', [DEFINITIONS, DEFINITIONS_NO_7D], ids=['with_7d', 'without_7d'])
async def test_a_batch_send_of_a_database_step_task_is_not_sent_task_not_queued(
    db_url: str, definitions: horsies.Definitions
) -> None:
    runtime = await open_runtime(definitions, db_url)
    async with runtime:
        # SAFETY: the public signature takes a Task; the test passes a database step task on purpose
        outcome = await runtime.app.send_batch(cast('Any', _step), (horsies.SendItem(Num(1)),))
    _refused_as_task_not_queued(outcome)
