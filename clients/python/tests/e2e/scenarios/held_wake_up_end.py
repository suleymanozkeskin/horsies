"""A hold on the end of a wake-up: a test transaction locks a row that the end needs, so the end stands still before it writes.

`perennial_release_wake_up` (core/store/baseline/0005_workflow_functions.sql) ends a wake-up that did not end its run. It locks the
row of the run, then takes the lock of the run, then locks the queue entry of the wake-up. The end of a task run that is a
step takes the lock of the run as a shared lock before it writes. So the row that a test holds decides the order of a step
end and the end of the wake-up:

- `HeldRow.WAKE_UP_ENTRY`: the end of the wake-up has the lock of the run, and a step end waits for it.
- `HeldRow.RUN`: the end of the wake-up waits before the lock of the run, and a step end commits.

`waiting_statement` names the end of the wake-up by the function that its statement calls. `waiting_step_end` names the end of a
step by the lock that it asks for: the statement that takes this lock has no text of its own, because the pass over passed
deadlines sends the same one (core/store/src/broker/terminalization.rs and expiry_and_orphans.rs). Nothing here changes a row.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import Final, LiteralString

import psycopg

import perennial
from tests.e2e.scenarios.harness import wait_until
from tests.ss_support import uuid_of

WAKE_UP_END: Final = 'perennial_release_wake_up'
"""The SQL function that ends a wake-up whose run goes on."""
ENTRY_CLAIMED: Final = 2
"""The state of a queue entry that a worker holds (`perennial_wake_up_queue.state` in core/store/baseline/0001_schema.sql)."""


class HeldRow(Enum):
    """The row that the test transaction locks."""

    WAKE_UP_ENTRY = 'WAKE_UP_ENTRY'
    RUN = 'RUN'

    def lock_statement(self) -> LiteralString:
        match self:
            case HeldRow.WAKE_UP_ENTRY:
                return 'SELECT 1 FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = %s FOR UPDATE'
            case HeldRow.RUN:
                # The weakest row lock that a `FOR UPDATE` waits for: a plain read and an update of the row go on.
                return 'SELECT 1 FROM perennial.perennial_workflow_runs WHERE id = %s FOR KEY SHARE'


@dataclass(frozen=True)
class Hold:
    """An open test transaction that holds one row of a run."""

    row: HeldRow
    backend_pid: int
    generation: int
    """The claim generation of the wake-up that has the queue entry during the hold."""


@contextlib.asynccontextmanager
async def holding(url: str, run: perennial.AnyWorkflowRunRef, row: HeldRow) -> AsyncGenerator[Hold]:
    """Hold `row` of `run` until the block ends. A run whose queue entry no wake-up has fails: the end that the test wants to
    hold has committed already."""
    async with await psycopg.AsyncConnection.connect(url) as connection:
        # The scenario database ends a session that idles in a transaction (harness.py); this session does so on purpose.
        await connection.execute("SET LOCAL idle_in_transaction_session_timeout = '0'")
        await connection.execute(row.lock_statement(), (uuid_of(run),))
        cursor = await connection.execute(
            'SELECT claim_generation FROM perennial.perennial_wake_up_queue WHERE workflow_run_id = %s AND state = %s',
            (uuid_of(run), ENTRY_CLAIMED),
        )
        entry = await cursor.fetchone()
        assert entry is not None, f'{run.id}: no wake-up has the queue entry, so there is no end of a wake-up to hold'
        yield Hold(row=row, backend_pid=connection.info.backend_pid, generation=int(entry[0]))


async def statements_waiting(url: str, function: str, *, behind: int) -> list[int]:
    """The backends whose statement calls the SQL function `function` and waits for the backend `behind` alone."""
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as connection:
        cursor = await connection.execute(
            "SELECT pid FROM pg_stat_activity WHERE datname = current_database() AND state = 'active'"
            " AND wait_event_type = 'Lock' AND position(%s IN query) > 0 AND pg_blocking_pids(pid) = ARRAY[%s::integer]"
            ' ORDER BY pid',
            (function, behind),
        )
        return [int(row[0]) for row in await cursor.fetchall()]


async def waiting_statement(url: str, function: str, *, behind: int, bound: timedelta) -> int:
    """Wait until one statement that calls `function` waits for the backend `behind`; gives its backend."""

    async def read() -> int | None:
        waiting = await statements_waiting(url, function, behind=behind)
        assert len(waiting) <= 1, f'{len(waiting)} statements of {function} wait for backend {behind}: {waiting}'
        return waiting[0] if waiting else None

    return await wait_until(read, bound=bound, what=f'a statement of {function} that waits for backend {behind}')


async def step_ends_waiting(url: str, *, behind: int) -> list[int]:
    """The backends that ask, as a shared lock, for the advisory lock of the backend `behind`, and wait for that backend alone."""
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as connection:
        cursor = await connection.execute(
            'SELECT asked.pid FROM pg_locks had JOIN pg_locks asked USING (locktype, database, classid, objid, objsubid)'
            " WHERE had.pid = %(behind)s AND had.locktype = 'advisory' AND had.mode = 'ExclusiveLock' AND had.granted"
            " AND asked.mode = 'ShareLock' AND NOT asked.granted"
            ' AND pg_blocking_pids(asked.pid) = ARRAY[%(behind)s::integer] ORDER BY asked.pid',
            {'behind': behind},
        )
        return [int(row[0]) for row in await cursor.fetchall()]


async def waiting_step_end(url: str, *, behind: int, bound: timedelta) -> int:
    """Wait until the end of a step stands at the lock of its run, which the wake-up end of the backend `behind` has; gives its
    backend.

    The end of a wake-up takes one advisory lock, the lock of its run. Signals, and the pass over passed deadlines, ask for it as
    a shared lock too; so the caller sends no signal meanwhile, and no task run of the run has a deadline."""

    async def read() -> int | None:
        waiting = await step_ends_waiting(url, behind=behind)
        assert len(waiting) <= 1, f'{len(waiting)} backends ask for the lock of backend {behind}: {waiting}'
        return waiting[0] if waiting else None

    return await wait_until(read, bound=bound, what=f'a step end at the lock of the run that backend {behind} has')
