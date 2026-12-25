"""Scenario WRK-03: two workers of one queue with different tasks.

A worker that claims a run of a task that it does not have gives the run back, with no attempt used. The run waits for a
worker that has the task: it does not fail, and it does not stop the other work of the queue.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final, Never

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import wait_for_end
from tests.e2e.scenarios.programs import two_task_sets as two

BOTH_LOCATOR: Final = 'tests.e2e.scenarios.programs.two_task_sets:app_both'
COMMON_LOCATOR: Final = 'tests.e2e.scenarios.programs.two_task_sets:app_common'
RARE_KEYS: Final = ('rare-1', 'rare-2', 'rare-3')
END_BOUND: Final = timedelta(seconds=60)
"""Above the 30 s for which a worker leaves out the name of a task that it does not have."""


async def _missing_body_detail(app: horsies.AsyncHorsies) -> str | None:
    """The detail of the failing check `TASK_BODY_MISSING`, once it names the task."""
    health = await app.ops.health()
    if not isinstance(health, horsies.Found):
        return None
    failing = [
        check.detail
        for check in health.value.checks
        if check.name is horsies.HealthCheckName.TASK_BODY_MISSING and check.status is horsies.HealthCheckStatus.FAILING
    ]
    return next((detail for detail in failing if two.RARE in detail), None)


async def _send[In, T](
    app: horsies.AsyncHorsies, task: horsies.Task[In, T, Never], value: In
) -> horsies.TaskRunRef[In, T, Never]:
    sent = await when_range_open(lambda: app.send(task, value))
    assert isinstance(sent, horsies.Sent), sent
    return sent.run


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_wrk_03_a_run_waits_for_the_worker_that_has_its_task_and_holds_back_no_other_work(scenario: Scenario) -> None:
    prog = two.program()
    async with open_app(prog.definitions, scenario.url) as app:
        # The full build registers both tasks, and then it stops.
        first = scenario.workers.start(BOTH_LOCATOR, name='both-1')
        _ = await live_worker_id(app, first.pid)
        assert first.terminate() == 0, first.log_tail()

        common_worker = scenario.workers.start(COMMON_LOCATOR, name='common')
        common_id = await live_worker_id(app, common_worker.pid)
        rare_runs = [await _send(app, prog.rare, two.Item(key=key)) for key in RARE_KEYS]
        detail = await wait_until(
            lambda: _missing_body_detail(app), bound=END_BOUND, what='the health check that names the task with no body'
        )
        assert f'worker {common_id}' in detail, detail

        # The worker without the task goes on with the other work of the queue.
        common_run = await _send(app, prog.common, two.Item(key='common-1'))
        assert await wait_for_end(app, common_run, bound=END_BOUND) == horsies.Completed(two.Item(key='common-1'))

        # No run of the task failed, and none used an attempt.
        for run in rare_runs:
            found = await app.state(run)
            assert isinstance(found, horsies.Found), found
            assert isinstance(found.value.state, horsies.TaskRunOpen), found
            assert await inv.attempts(app, run) == (), run.id
        inv.check_body_starts(scenario.url, {(two.COMMON, 'common-1'): 1})

        second = scenario.workers.start(BOTH_LOCATOR, name='both-2')
        both_id = await live_worker_id(app, second.pid)
        for key, run in zip(RARE_KEYS, rare_runs, strict=True):
            assert await wait_for_end(app, run, bound=END_BOUND) == horsies.Completed(two.Item(key=key))
            attempts = await inv.attempts(app, run)
            assert len(attempts) == 1, attempts
            assert isinstance(attempts[0], horsies.AttemptEnded), attempts
            assert attempts[0].worker == both_id, attempts
        inv.check_body_starts(
            scenario.url, {(two.COMMON, 'common-1'): 1, **{(two.RARE, key): 1 for key in RARE_KEYS}}
        )
