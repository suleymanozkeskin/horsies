'''Shared helpers for PgBouncer contract tests.'''

from __future__ import annotations

import os
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Final
from uuid import uuid4
from urllib.parse import urlparse, urlunparse

import psycopg
import pytest
from psycopg import sql

from horsies.core.utils.url import to_psycopg_url
from tests.session_database import database_name_prefix

DIRECT_URL_VARIABLE: Final = "HORSIES_TEST_DATABASE_URL"
TRANSACTION_URL_VARIABLE: Final = "HORSIES_TEST_DATABASE_URL_TRANSACTION"
PREPARED_URL_VARIABLE: Final = "HORSIES_TEST_DATABASE_URL_PREPARED"
SESSION_URL_VARIABLE: Final = "HORSIES_TEST_DATABASE_URL_SESSION"
STATEMENT_URL_VARIABLE: Final = "HORSIES_TEST_DATABASE_URL_STATEMENT"


def require_pgbouncer_url(
    variable: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> str:
    '''Return the configured PgBouncer endpoint URL or fail closed naming ``variable``.'''
    source = os.environ if environ is None else environ
    value = source.get(variable, "").strip()
    if not value:
        raise RuntimeError(
            f"{variable} is not set: set {variable} to the PgBouncer fixture endpoint URL; "
            "the PgBouncer tests never fall back to HORSIES_TEST_DATABASE_URL_DIRECT, "
            "DATABASE_URL, DB_PASSWORD, or localhost"
        )
    return value


def _optional_pgbouncer_url(
    variable: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> str | None:
    source = os.environ if environ is None else environ
    value = source.get(variable, "").strip()
    return value or None


@dataclass(frozen=True)
class PgbouncerUrls:
    db_name: str
    direct: str
    transaction: str
    _prepared: str | None = None
    _session: str | None = None
    _statement: str | None = None

    @property
    def prepared(self) -> str:
        if self._prepared is None:
            raise RuntimeError(
                f"{PREPARED_URL_VARIABLE} is not set: set {PREPARED_URL_VARIABLE} to the "
                "PgBouncer prepared-statement collision pool URL"
            )
        return self._prepared

    @property
    def session(self) -> str:
        if self._session is None:
            raise RuntimeError(
                f"{SESSION_URL_VARIABLE} is not set: set {SESSION_URL_VARIABLE} to the "
                "PgBouncer session-mode pool URL"
            )
        return self._session

    @property
    def statement(self) -> str:
        if self._statement is None:
            raise RuntimeError(
                f"{STATEMENT_URL_VARIABLE} is not set: set {STATEMENT_URL_VARIABLE} to the "
                "PgBouncer statement-mode pool URL"
            )
        return self._statement


def skip_if_pgbouncer_disabled() -> None:
    if os.environ.get("HORSIES_PGBOUNCER_TEST") != "1":
        pytest.skip(
            "PgBouncer contract tests require HORSIES_PGBOUNCER_TEST=1",
            allow_module_level=True,
        )


def _replace_database(url: str, database: str) -> str:
    parsed = urlparse(url)
    return urlunparse(
        (
            parsed.scheme,
            parsed.netloc,
            f"/{database}",
            parsed.params,
            parsed.query,
            parsed.fragment,
        )
    )


def _template_urls(
    environ: Mapping[str, str] | None = None,
) -> tuple[str, str, str | None, str | None, str | None]:
    return (
        require_pgbouncer_url(DIRECT_URL_VARIABLE, environ=environ),
        require_pgbouncer_url(TRANSACTION_URL_VARIABLE, environ=environ),
        _optional_pgbouncer_url(PREPARED_URL_VARIABLE, environ=environ),
        _optional_pgbouncer_url(SESSION_URL_VARIABLE, environ=environ),
        _optional_pgbouncer_url(STATEMENT_URL_VARIABLE, environ=environ),
    )


def _admin_url() -> str:
    direct = require_pgbouncer_url(DIRECT_URL_VARIABLE)
    return _replace_database(direct, "postgres")


@contextmanager
def isolated_pgbouncer_database(
    role: str = "pgbouncer",
) -> Generator[PgbouncerUrls, None, None]:
    '''Create a per-test Postgres database and return URLs for every configured pool mode.

    The database is named ``<run prefix><role>_<12 hex>``
    (``tests/session_database.database_name_prefix``).
    '''
    (
        direct_template,
        tx_template,
        prepared_template,
        session_template,
        statement_template,
    ) = _template_urls()
    db_name = f"{database_name_prefix()}{role}_{uuid4().hex[:12]}"
    admin_url = to_psycopg_url(_admin_url())

    with psycopg.connect(admin_url, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(db_name)))

    urls = PgbouncerUrls(
        db_name=db_name,
        direct=_replace_database(direct_template, db_name),
        transaction=_replace_database(tx_template, db_name),
        _prepared=(
            _replace_database(prepared_template, db_name)
            if prepared_template is not None
            else None
        ),
        _session=(
            _replace_database(session_template, db_name)
            if session_template is not None
            else None
        ),
        _statement=(
            _replace_database(statement_template, db_name)
            if statement_template is not None
            else None
        ),
    )

    try:
        yield urls
    finally:
        with psycopg.connect(admin_url, autocommit=True) as conn:
            conn.execute(
                """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = %s
                AND pid <> pg_backend_pid()
                """,
                (db_name,),
            )
            conn.execute(sql.SQL("DROP DATABASE IF EXISTS {}").format(sql.Identifier(db_name)))
