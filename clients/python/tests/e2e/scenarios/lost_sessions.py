"""A database session of a live worker that the server ends inside one statement.

`held_writes` holds the writes of one table, so the statement of the worker that writes it waits. `end_waiting_session`
finds the session of that statement by its text and ends it at the server. The loss lands inside that statement:
PostgreSQL rolls its transaction back, and the worker sees a lost connection.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager

import psycopg
from psycopg import sql

from tests.e2e.scenarios.harness import wait_until
from tests.e2e.scenarios.helpers_a import STEP_BOUND


@contextmanager
def held_writes(url: str, table: str) -> Generator[int]:
    """Each write of `perennial.<table>` waits while the context is open. Gives the backend pid that it waits for."""
    with psycopg.connect(url) as holder:
        # The scenario database ends a session that idles in a transaction (harness.py); this session does so on purpose.
        holder.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        holder.execute(sql.SQL('LOCK TABLE perennial.{} IN SHARE MODE').format(sql.Identifier(table)))
        yield holder.info.backend_pid


async def end_waiting_session(url: str, *, statement: str, behind: int) -> None:
    """Wait until a session waits for a lock of the backend `behind` in a statement whose text holds `statement`. End that
    session."""

    async def read() -> int | None:
        with psycopg.connect(url, autocommit=True) as connection:
            row = connection.execute(
                'SELECT pid FROM pg_stat_activity WHERE position(%s IN query) > 0 AND %s = ANY(pg_blocking_pids(pid))',
                (statement, behind),
            ).fetchone()
        return None if row is None else int(row[0])

    waiting = await wait_until(read, bound=STEP_BOUND, what=f'a session that waits in a statement with {statement}')
    await end_session(url, waiting)


async def end_session(url: str, backend_pid: int) -> None:
    """End the session of `backend_pid` at the server, and wait until it is gone."""
    with psycopg.connect(url, autocommit=True) as connection:
        ended = connection.execute('SELECT pg_terminate_backend(%s)', (backend_pid,)).fetchone()
    assert ended == (True,), f'the session {backend_pid} had ended before: {ended}'

    async def read() -> bool | None:
        with psycopg.connect(url, autocommit=True) as connection:
            row = connection.execute('SELECT 1 FROM pg_stat_activity WHERE pid = %s', (backend_pid,)).fetchone()
        return True if row is None else None

    await wait_until(read, bound=STEP_BOUND, what=f'the end of the session {backend_pid}')
