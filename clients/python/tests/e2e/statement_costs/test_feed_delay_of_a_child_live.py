"""A feed event that a child process commits reaches the feed soon, on a worker that has nothing else to do."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios.conftest import Scenario, scenario
from tests.e2e.scenarios.harness import open_app, serving_worker_id, wait_until, when_range_open
from tests.e2e.statement_costs import programs

__all__ = ['scenario']

STEPS: Final = 6
FEED_BOUND: Final = timedelta(seconds=10)
DELAY_BOUND_SECONDS: Final = 0.5
"""Half of the time between two looks of an idle sequencer, and five times the shortest one. A worker that waits for its
next look keeps this bound for one step in two, so for all six in one run of 64."""

DELAYS_SQL: Final = """
    SELECT extract(epoch FROM min(f.sequenced_at) - o.recorded_at)::float8
    FROM perennial.perennial_workflow_run_step_outcomes o
    JOIN perennial.perennial_feed_events f ON f.sequenced_at >= o.recorded_at
    GROUP BY o.step_seq, o.recorded_at ORDER BY o.step_seq"""
"""The time from each step end to the next group that got its place in the feed: nothing else writes meanwhile.
The database holds one durable run."""


async def _delays_of_every_step(url: str) -> list[float] | None:
    """The delay of each step end, in seconds, once the feed has a group after the last one."""
    with psycopg.connect(url) as connection:
        rows = connection.execute(DELAYS_SQL).fetchall()
    return [float(delay) for (delay,) in rows] if len(rows) == STEPS else None


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_step_end_that_a_child_writes_is_in_the_feed_before_the_next_idle_look(scenario: Scenario) -> None:
    worker = scenario.workers.start('tests.e2e.statement_costs.programs:app', name='worker')
    async with open_app(programs.DEFINITIONS, scenario.url) as app:
        await serving_worker_id(app, worker.pid)
        value = programs.Units(count=STEPS)
        started = await when_range_open(lambda: app.start(programs.spaced_steps, value))
        assert isinstance(started, perennial.Started), started
        ended = await app.wait(started.run, max_wait=timedelta(seconds=60))
        assert isinstance(ended, perennial.Completed), ended
        delays = await wait_until(
            lambda: _delays_of_every_step(scenario.url), bound=FEED_BOUND, what='a place in the feed after each step end'
        )
    assert max(delays) < DELAY_BOUND_SECONDS, f'seconds from each commit to its place in the feed: {delays}'
