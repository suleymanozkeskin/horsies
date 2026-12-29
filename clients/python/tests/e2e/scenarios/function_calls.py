"""How often the sessions of a scenario database called an SQL function of Perennial.

A write that Perennial refuses changes no row, so no read of the API shows that a worker sent it. PostgreSQL counts the calls
of functions (`track_functions`), so a scenario can wait until the write ran before it asserts that nothing changed.
"""

from __future__ import annotations

import psycopg
from psycopg import sql


def count_calls_of_new_sessions(url: str) -> None:
    """From now on each new session of the scenario database counts its calls. A session that is open already does not."""
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(
            sql.SQL("ALTER DATABASE {} SET track_functions = 'pl'").format(sql.Identifier(connection.info.dbname))
        )


def counted_calls(url: str, function: str) -> int:
    """The counted calls of the function `function`. A session adds its calls at its end, or after some seconds idle."""
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute(
            "SELECT coalesce(sum(calls), 0)::bigint FROM pg_stat_user_functions WHERE schemaname = 'perennial' AND funcname = %s",
            (function,),
        ).fetchone()
    assert row is not None
    return int(row[0])
