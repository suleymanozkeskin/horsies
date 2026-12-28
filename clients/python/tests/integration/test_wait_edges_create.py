"""`create` on the programs of the wait edge tests: the registration reads the edges that the client sent and
answers the same code as `check`."""

from __future__ import annotations

import pytest

import perennial
from tests.wait_edge_programs import (
    LIMIT_CYCLE,
    LIMIT_CYCLE_THROUGH_UNLIMITED,
    UNLIMITED_DURABLE_PARENT,
    UNLIMITED_GRAPH_PARENT,
)


async def _problem_codes_of_create(definitions: perennial.Definitions, db_url: str) -> list[str]:
    created = await perennial.TestRuntime.create(definitions, url=db_url)
    if isinstance(created, perennial.Ok):
        async with created.value:
            return []
    assert isinstance(created.error, perennial.InvalidConfig), created.error
    return [problem.code.value for problem in created.error.problems]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_create_accepts_a_durable_parent_with_no_limit_that_runs_a_limited_durable_child(db_url: str) -> None:
    assert await _problem_codes_of_create(UNLIMITED_DURABLE_PARENT, db_url) == []


@pytest.mark.integration
@pytest.mark.asyncio
async def test_create_accepts_a_graph_parent_with_no_limit_that_starts_a_limited_durable_child(db_url: str) -> None:
    assert await _problem_codes_of_create(UNLIMITED_GRAPH_PARENT, db_url) == []


@pytest.mark.integration
@pytest.mark.asyncio
async def test_create_refuses_two_limited_durable_functions_that_run_each_other_with_run_limit_wait_cycle(db_url: str) -> None:
    assert await _problem_codes_of_create(LIMIT_CYCLE, db_url) == ['RUN_LIMIT_WAIT_CYCLE', 'RUN_LIMIT_WAIT_CYCLE']


@pytest.mark.integration
@pytest.mark.asyncio
async def test_create_refuses_a_limited_durable_function_that_runs_an_unlimited_one_that_runs_it_back(db_url: str) -> None:
    assert await _problem_codes_of_create(LIMIT_CYCLE_THROUGH_UNLIMITED, db_url) == ['RUN_LIMIT_WAIT_CYCLE']
