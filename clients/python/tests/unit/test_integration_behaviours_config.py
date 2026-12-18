"""Configuration refusals that the old integration tests checked against a database, now checked without one."""

from __future__ import annotations

from datetime import timedelta

import pytest

import horsies


@horsies.task(
    'cfg_one',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=5),
    cancel_grace=timedelta(seconds=1),
    retention=horsies.Retention.days(1),
)
def _one(attempt: horsies.Attempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    return horsies.Ok(value)


_DEFS = horsies.Definitions(tasks=(_one,))

UNREACHABLE_HOST = '127.0.0.1:1'
"""A port with no server: a refusal that needs a connect would show as a transient fault, not as a config refusal."""


@pytest.mark.parametrize('scheme', ['postgresql+psycopg', 'postgresql+asyncpg', 'postgres+psycopg2'])
def test_a_database_url_that_names_a_driver_is_refused_at_create_naming_the_scheme_and_without_a_connect(
    scheme: str,
) -> None:
    created = horsies.AsyncHorsies.create(
        _DEFS, database=horsies.Database(url=f'{scheme}://postgres@{UNREACHABLE_HOST}/horsies')
    )
    assert isinstance(created, horsies.Err), created
    assert isinstance(created.error, horsies.InvalidConfig), created
    (problem,) = created.error.problems
    assert problem.code is horsies.CheckProblemCode.DATABASE_URL_MALFORMED
    assert f'invalid database_url scheme "{scheme}"' in problem.detail, problem.detail
    assert "write 'postgresql://' instead" in problem.detail, problem.detail
