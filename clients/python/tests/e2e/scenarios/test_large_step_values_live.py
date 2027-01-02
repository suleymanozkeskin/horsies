"""A live worker that declares a stored value limit above the default: each kind of step of a durable function takes and
gives a value up to the declared limit."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, when_range_open
from tests.e2e.scenarios.helpers_a import live_worker_id, wait_for_end
from tests.e2e.scenarios.programs.large_step_values import DECLARED_LIMIT_BYTES, TEXT_BYTES, DeclaredLimit, program

LOCATOR: Final = 'tests.e2e.scenarios.programs.large_step_values:app'
STORED: Final[dict[DeclaredLimit, tuple[int, int | None]]] = {'at_most_bytes': (1, DECLARED_LIMIT_BYTES), 'largest_storable': (2, None)}
"""The kind and the bytes of the settings row: the largest storable value has no number in the database."""
END_BOUND: Final = timedelta(seconds=60)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('how', ['queued', 'inline', 'database'])
@pytest.mark.parametrize('declared', ['at_most_bytes', 'largest_storable'])
async def test_a_step_of_a_durable_function_takes_a_value_up_to_the_declared_limit(
    scenario: Scenario, declared: DeclaredLimit, how: str
) -> None:
    prog = program(declared)
    async with open_app(prog.definitions, scenario.url) as app:
        worker = scenario.workers.start(f'{LOCATOR}_{declared}', name='w1')
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.large_steps, how))
        assert isinstance(started, perennial.Started), started
        ended = await wait_for_end(app, started.run, bound=END_BOUND)
    assert ended == perennial.Completed(TEXT_BYTES)
    with psycopg.connect(scenario.url) as connection:
        stored = connection.execute('SELECT stored_value_limit_kind, stored_value_limit FROM perennial.perennial_cluster_settings').fetchone()
    assert stored == STORED[declared]
