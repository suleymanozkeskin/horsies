"""A task that waits for the permit of its queue is claimed when the permit comes back, on a worker with free seats.

The tasks of the queue run in two execution modes, in turn. The notice of a returned permit names the route of the task
that ended, so the seats of the other mode learn of the permit in another way: the claim that left the queue out."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios.conftest import Scenario, scenario
from tests.e2e.scenarios.harness import open_app, serving_worker_id, wait_until, when_range_open
from tests.e2e.statement_costs import capped_queue_app

__all__ = ['scenario']

TASKS: Final = 6
END_BOUND: Final = timedelta(seconds=60)
"""Above the time of the test with one safety claim (5 s) for each task."""
GAP_BOUND_SECONDS: Final = 2.0
"""Below the time between two safety claims (5 s), far above a claim."""

GAPS_SQL: Final = """
    SELECT extract(epoch FROM began_at - lag(ended_at) OVER (ORDER BY began_at))::float8
    FROM perennial.perennial_task_run_ends ORDER BY began_at"""
"""The time from the end of each task to the begin of the next one: the cap lets one task run at a time."""


async def _gaps(url: str) -> list[float] | None:
    """The seconds between the tasks, once every task ended."""
    with psycopg.connect(url) as connection:
        rows = connection.execute(GAPS_SQL).fetchall()
    return [float(gap) for (gap,) in rows if gap is not None] if len(rows) == TASKS else None


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_that_waits_for_a_permit_begins_when_the_task_before_it_ends(scenario: Scenario) -> None:
    worker = scenario.workers.start('tests.e2e.statement_costs.capped_queue_app:app', name='worker')
    async with open_app(capped_queue_app.DEFINITIONS, scenario.url) as app:
        await serving_worker_id(app, worker.pid)
        for number in range(TASKS):
            value, task = number, (capped_queue_app.capped_isolated, capped_queue_app.capped)[number % 2]
            sent = await when_range_open(lambda: app.send(task, value))
            assert isinstance(sent, perennial.Sent), sent
        gaps = await wait_until(lambda: _gaps(scenario.url), bound=END_BOUND, what='the end of every task')
    assert min(gaps) >= 0, f'one task at a time: {gaps}'
    assert max(gaps) < GAP_BOUND_SECONDS, f'seconds from each end to the next begin: {gaps}'
