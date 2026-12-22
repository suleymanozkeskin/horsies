"""A set libpq variable that horsies does not apply: the first call is refused, and the refusal names the variable and what
to do. No database is needed: the refusal comes before the first connection."""

from __future__ import annotations

from datetime import timedelta

import pytest

import horsies


@pytest.mark.parametrize(
    ('name', 'value', 'advice'),
    [
        ('PGSSLMODE', 'require', 'set sslmode in the URL or unset PGSSLMODE'),
        ('PGAPPNAME', 'billing', 'set application_name in the URL or unset PGAPPNAME'),
        ('PGSERVICE', 'billing', 'unset PGSERVICE'),
    ],
)
def test_a_set_libpq_variable_that_the_url_does_not_answer_is_a_refusal_that_names_it(
    name: str, value: str, advice: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(name, value)
    created = horsies.Horsies.create(
        horsies.Definitions(),
        database=horsies.Database(url='postgresql://user:secret@127.0.0.1:1/none', acquire_timeout=timedelta(seconds=1)),
        give_up_after=timedelta(0),
    )
    assert isinstance(created, horsies.Ok), created
    with created.value as app:
        read = app.ops.database_time()
    assert isinstance(read, horsies.NotRead), read
    assert isinstance(read.reason, horsies.DeployError), read
    assert read.reason.code is horsies.DeployCode.DATABASE_CONNECTION_SETTINGS_UNREADABLE, read
    assert advice in read.reason.detail
    assert 'secret' not in read.reason.detail
