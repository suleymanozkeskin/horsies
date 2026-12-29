"""Shared pytest fixtures for the Perennial 0.9.0 Python client test suite."""

from __future__ import annotations

import urllib.parse
import uuid
from collections.abc import Iterator

import psycopg
from psycopg import sql
import pytest

from tests.environment import database_prefix, database_url_or_none


def _admin_url_and_prefix() -> tuple[str, str]:
    raw_url = database_url_or_none()
    if not raw_url:
        pytest.skip('PERENNIAL_TEST_DATABASE_URL is not set')
    parsed = urllib.parse.urlparse(raw_url)
    if parsed.port == 5432 or (parsed.port is None and parsed.hostname in {'localhost', '127.0.0.1'}):
        raise RuntimeError(f'Refusing to run tests against default port 5432 URL: {raw_url!r}')
    prefix = database_prefix()
    if not prefix or not all(ch.isalnum() or ch == '_' for ch in prefix):
        raise RuntimeError(f'Invalid PERENNIAL_TEST_DATABASE_PREFIX: {prefix!r}')
    return raw_url, prefix


def _replace_db_name(url: str, db_name: str) -> str:
    parsed = urllib.parse.urlparse(url)
    return urllib.parse.urlunparse(parsed._replace(path=f'/{db_name}'))


def create_temp_database(*, idle_in_transaction_timeout: str | None = None) -> tuple[str, str, str]:
    """Create a fresh temporary database with the configured prefix and return `(admin_url, db_name, db_url)`.

    When `idle_in_transaction_timeout` is given, set it on the new database with `ALTER DATABASE ... SET` (the
    server-level setting stays untouched)."""
    admin_url, prefix = _admin_url_and_prefix()
    db_name = f'{prefix}{uuid.uuid4().hex[:12]}'
    with psycopg.connect(admin_url, autocommit=True) as conn:
        conn.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(db_name)))
        if idle_in_transaction_timeout is not None:
            conn.execute(
                sql.SQL('ALTER DATABASE {} SET idle_in_transaction_session_timeout = {}').format(
                    sql.Identifier(db_name), sql.Literal(idle_in_transaction_timeout)
                )
            )
    return admin_url, db_name, _replace_db_name(admin_url, db_name)


def drop_temp_database(admin_url: str, db_name: str) -> None:
    """Terminate active sessions and drop `db_name`."""
    with psycopg.connect(admin_url, autocommit=True) as conn:
        conn.execute(
            'SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()',
            (db_name,),
        )
        conn.execute(sql.SQL('DROP DATABASE IF EXISTS {}').format(sql.Identifier(db_name)))


@pytest.fixture
def db_url() -> Iterator[str]:
    """Yield a fresh PostgreSQL database URL and drop it on teardown."""
    admin_url, db_name, url = create_temp_database()
    try:
        yield url
    finally:
        drop_temp_database(admin_url, db_name)
