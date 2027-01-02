"""How the apps of a scenario reach the scenario database: directly, or through a transaction pooler.

`PERENNIAL_TEST_DATABASE_URL_TRANSACTION` names a PgBouncer in transaction mode in front of the test server. When it is set,
every app that a scenario makes with `scenario_database` sends its statements through the pool and has the direct URL as its
session URL. So a scenario proves the same behaviour behind a pooler, with no change of its own. The harness reads and writes the
scenario database directly in both cases.

The fixture `scenario` asks the pool at the end how many transactions it carried for the scenario database: a run that went
around the pool fails.
"""

from __future__ import annotations

from typing import Final
from urllib.parse import urlsplit, urlunsplit

import psycopg

import perennial
from tests import environment

TRANSACTION_POOL_VARIABLE: Final = 'PERENNIAL_TEST_DATABASE_URL_TRANSACTION'
ADMIN_CONSOLE: Final = 'pgbouncer'
"""The database name of the admin console of PgBouncer."""


def _with_database(url: str, name: str) -> str:
    return urlunsplit(urlsplit(url)._replace(path=f'/{name}'))


def pool_url_or_none(direct_url: str) -> str | None:
    """The URL of the scenario database through the transaction pool, or None when the run has no pool."""
    pool = environment.optional_variable(TRANSACTION_POOL_VARIABLE)
    return _with_database(pool, urlsplit(direct_url).path.lstrip('/')) if pool else None


def application_url(direct_url: str) -> str:
    """The URL for a connection of the application itself, which has a transaction of its own."""
    return pool_url_or_none(direct_url) or direct_url


def scenario_database(direct_url: str) -> perennial.Database:
    """The database settings of a scenario app."""
    pooled = pool_url_or_none(direct_url)
    if pooled is None:
        return perennial.Database(url=direct_url)
    return perennial.Database(url=pooled, pooler_session_url=direct_url)


def transactions_through_the_pool(direct_url: str) -> int | None:
    """How many transactions the pool has carried for the scenario database, or None when the run has no pool."""
    pool = environment.optional_variable(TRANSACTION_POOL_VARIABLE)
    if not pool:
        return None
    name = urlsplit(direct_url).path.lstrip('/')
    # The admin console takes the simple query protocol only.
    with psycopg.connect(
        _with_database(pool, ADMIN_CONSOLE), autocommit=True, cursor_factory=psycopg.ClientCursor
    ) as console:
        cursor = console.execute('SHOW STATS')
        assert cursor.description is not None
        columns = [column.name for column in cursor.description]
        rows = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
    return sum(int(row['total_xact_count']) for row in rows if row['database'] == name)
