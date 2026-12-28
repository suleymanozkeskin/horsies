"""Configuration refusals that the old integration tests checked against a database, now checked without one."""

from __future__ import annotations

from datetime import timedelta

import pytest

import perennial


@perennial.task(
    'cfg_one',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=5),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(1),
)
def _one(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


_DEFS = perennial.Definitions(tasks=(_one,))

UNREACHABLE_HOST = '127.0.0.1:1'
"""A port with no server: a refusal that needs a connect would show as a transient fault, not as a config refusal."""


@pytest.mark.parametrize('scheme', ['postgresql+psycopg', 'postgresql+asyncpg', 'postgres+psycopg2'])
def test_a_database_url_that_names_a_driver_is_refused_at_create_naming_the_scheme_and_without_a_connect(
    scheme: str,
) -> None:
    created = perennial.AsyncPerennial.create(
        _DEFS, database=perennial.Database(url=f'{scheme}://postgres@{UNREACHABLE_HOST}/perennial')
    )
    assert isinstance(created, perennial.Err), created
    assert isinstance(created.error, perennial.InvalidConfig), created
    (problem,) = created.error.problems
    assert problem.code is perennial.CheckProblemCode.DATABASE_URL_MALFORMED
    assert f'invalid database_url scheme "{scheme}"' in problem.detail, problem.detail
    assert "write 'postgresql://' instead" in problem.detail, problem.detail
