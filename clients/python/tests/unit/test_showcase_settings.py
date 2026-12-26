"""The database URL of the showcase in `examples/acme`: only `ACME_DATABASE_URL` names it, and it has no default."""

from __future__ import annotations

import runpy
from pathlib import Path
from typing import Final

import pytest

SETTINGS: Final = Path(__file__).resolve().parents[2] / 'examples' / 'acme' / 'settings.py'


def _database_name(monkeypatch: pytest.MonkeyPatch, url: str | None) -> str:
    """The database that the module names when it loads with `ACME_DATABASE_URL` set to `url` (`None`: not set)."""
    monkeypatch.setenv('DATABASE_URL', 'postgresql://user@localhost:5432/another')
    if url is None:
        monkeypatch.delenv('ACME_DATABASE_URL', raising=False)
    else:
        monkeypatch.setenv('ACME_DATABASE_URL', url)
    return runpy.run_path(str(SETTINGS))['DATABASE'].database_name


def test_the_variable_of_the_showcase_names_the_database(monkeypatch: pytest.MonkeyPatch) -> None:
    assert _database_name(monkeypatch, 'postgresql://user:p%40ss@example:5432/shop?sslmode=require') == 'shop'


@pytest.mark.parametrize(
    ('url', 'cause'),
    [
        (None, 'ACME_DATABASE_URL is not set or it is blank'),
        ('  ', 'ACME_DATABASE_URL is not set or it is blank'),
        ('mysql://user:hidden@example/shop', 'must start with "postgresql://"'),
        ('postgresql://user:hidden@example', 'has no database name'),
    ],
    ids=['not_set_beside_a_shared_url', 'blank', 'another_scheme', 'no_database_name'],
)
def test_a_url_that_names_no_database_stops_the_program_and_shows_no_password(
    monkeypatch: pytest.MonkeyPatch, url: str | None, cause: str
) -> None:
    with pytest.raises(RuntimeError, match=cause) as stopped:
        _ = _database_name(monkeypatch, url)
    assert 'hidden' not in str(stopped.value)
