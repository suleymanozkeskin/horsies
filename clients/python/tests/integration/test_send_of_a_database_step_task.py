# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportPrivateUsage=false
"""A database step task is not a queued task: a send of it is refused through the catalog (`NotSent` with a
`DeployError`), never raised. The public signature takes `Task`, so a caller reaches this only past the type check."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, cast

import pytest

import horsies
from tests.flow_support import Num, ok_task, open_runtime

DEPLOY_CODES_OF_A_TASK_THAT_IS_NOT_QUEUED = {'TASK_NOT_REGISTERED', 'TASK_NOT_QUEUED'}
"""The core answers `TASK_NOT_QUEUED` where the catalog has it, and `TASK_NOT_REGISTERED` before."""


@horsies.database_step_task('sdb_step', timeout=timedelta(seconds=10), retry=horsies.Retry.none())
async def _step(tx: horsies.AsyncCallerTransaction, value: Num) -> horsies.TaskResult[int]:
    _ = tx
    return horsies.Ok(value.n)


# `ok_task` registers the retention class of 7 days that a send of a task with no retention of its own names.
DEFINITIONS = horsies.Definitions(tasks=(_step, ok_task))


def _refused_as_a_deploy_error(outcome: Any) -> None:
    assert isinstance(outcome, horsies.NotSent), outcome
    reason = outcome.reason
    assert isinstance(reason, horsies.DeployError), outcome
    assert reason.code.value in DEPLOY_CODES_OF_A_TASK_THAT_IS_NOT_QUEUED, outcome


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_send_of_a_database_step_task_is_not_sent_with_a_deploy_error(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        outcome = await runtime.app.send(cast('Any', _step), Num(1))
    _refused_as_a_deploy_error(outcome)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_keyed_send_of_a_database_step_task_is_not_sent_with_a_deploy_error(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        outcome = await runtime.app.send_keyed(cast('Any', _step), Num(1), key=horsies.Once.forever('sdb-key'))
    _refused_as_a_deploy_error(outcome)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_batch_send_of_a_database_step_task_is_not_sent_with_a_deploy_error(db_url: str) -> None:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        outcome = await runtime.app.send_batch(cast('Any', _step), (horsies.SendItem(Num(1)),))
    _refused_as_a_deploy_error(outcome)
