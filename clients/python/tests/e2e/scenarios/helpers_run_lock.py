"""The lock of a workflow run, held by the test.

Every change of a run takes one lock of the run. While the test holds it, a call or a wake-up that needs it stands at the
lock, and the test sees it wait in `pg_stat_activity`. PostgreSQL gives the lock in the order in which the waiters asked.
"""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import AsyncGenerator, Awaitable
from typing import Final, LiteralString

import psycopg
from psycopg.rows import TupleRow

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.harness import wait_until
from tests.e2e.scenarios.helpers_a import STEP_BOUND
from tests.ss_support import uuid_of

STAND_IDLE: Final = "SET LOCAL idle_in_transaction_session_timeout = '0'"
"""The first statement of a session of the test: its transaction may stand idle while the test waits for a timer. A
scenario database ends a session that is idle in its transaction for 2 s (`IDLE_IN_TRANSACTION_SESSION_TIMEOUT` of
`harness.py`)."""
TAKE_THE_LOCK: Final = 'SELECT pg_advisory_xact_lock(1213354823, perennial.perennial_workflow_run_lock_key(%s::uuid))'
"""Lock X of a workflow run until the end of the transaction, as a command, a signal and a wake-up take it
(`LOCK_NS_WORKFLOW_RUN` of the core)."""
HOLDS_THE_LOCK: Final = "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = %s AND locktype = 'advisory' AND granted)"
"""Whether one session of the test holds the lock. It takes no other advisory lock."""
WAITERS_BEHIND: Final = (
    "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'advisory' "
    'AND %s = ANY(pg_blocking_pids(pid))'
)
"""The sessions that wait at the lock for one backend, or behind it."""
STANDING_BEFORE: Final = 'SELECT cardinality(pg_blocking_pids(%s))'
"""The sessions that one waiting backend waits for: the holder of the lock, and each waiter that asked before it."""


async def wait_for_step_at_rest(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, kind: perennial.StepKind, *, what: str
) -> None:
    """Wait until the last step of `kind` in `run` is open, and the wake-up that opened it has ended: no transaction of
    the run is on its way to the lock. The history shows both; the counts of `ops.health` can be 30 s old."""

    async def at_rest() -> bool | None:
        events = [event for _, event in await inv.history(app, run)]
        records = [(i, e.state) for i, e in enumerate(events) if isinstance(e, perennial.StepRecordedEvent) and e.kind is kind]
        wake_up_ends = [i for i, e in enumerate(events) if isinstance(e, perennial.WakeUpEndedEvent)]
        if not records or not wake_up_ends:
            return None
        recorded_at, state = records[-1]
        return True if state is perennial.StepStateCode.STARTED and wake_up_ends[-1] > recorded_at else None

    await wait_until(at_rest, bound=STEP_BOUND, what=what)


async def _begin_session(url: str) -> psycopg.AsyncConnection[TupleRow]:
    """A session of the test with an open transaction that may stand idle."""
    session = await psycopg.AsyncConnection.connect(url)
    await session.execute(STAND_IDLE)
    return session


class HeldRunLock:
    """The lock of one run while the test holds it. Only `run_lock_held` makes one."""

    def __init__(self, url: str, run: uuid.UUID, holder: psycopg.AsyncConnection[TupleRow]) -> None:
        self._url = url
        self._run = run
        self._holder = holder

    async def _count(self, query: LiteralString, backend_pid: int) -> int:
        """Count sessions at the lock. The count has a meaning only while the test holds the lock: a lost lock fails."""
        holder = self._holder.info.backend_pid
        async with await psycopg.AsyncConnection.connect(self._url, autocommit=True) as probe:
            held = await (await probe.execute(HOLDS_THE_LOCK, (holder,))).fetchone()
            assert held == (True,), f'the test lost the lock of run {self._run}: its session {holder} holds it no more'
            read = await probe.execute(query, (backend_pid,))
            row = await read.fetchone()
        assert row is not None
        return row[0]

    async def wait_for_waiters(self, count: int, *, what: str) -> None:
        """Wait until `count` transactions or more stand at the lock."""

        async def standing() -> bool | None:
            return True if await self._count(WAITERS_BEHIND, self._holder.info.backend_pid) >= count else None

        await wait_until(standing, bound=STEP_BOUND, what=f'{what} at the lock of the run')

    async def queue[T](self, call: Awaitable[T], *, what: str) -> asyncio.Task[T]:
        """Make `call`, which needs the lock, and wait until it stands at the lock behind the others. The task gives its
        answer once the lock is free."""
        standing = await self._count(WAITERS_BEHIND, self._holder.info.backend_pid)
        made = asyncio.ensure_future(call)
        await self.wait_for_waiters(standing + 1, what=what)
        return made

    async def let_one_pass(self, *, what: str) -> None:
        """Let the one transaction that waits have the lock, and hold the lock again as soon as it ends."""
        await self.wait_for_waiters(1, what=what)
        behind = await _begin_session(self._url)
        take = asyncio.create_task(behind.execute(TAKE_THE_LOCK, (self._run,)))

        async def queued() -> int | None:
            standing_before = await self._count(STANDING_BEFORE, behind.info.backend_pid)
            return standing_before if standing_before > 0 else None

        before = await wait_until(queued, bound=STEP_BOUND, what=f'{what}: the test behind it at the lock of the run')
        await self._holder.close()
        await take
        self._holder = behind
        assert before == 2, f'{what}: the holder and one transaction stood before the test, not {before} sessions'

    async def release(self) -> None:
        """Release the lock; the waiters go on."""
        await self._holder.close()


@contextlib.asynccontextmanager
async def run_lock_held(url: str, run: perennial.AnyWorkflowRunRef) -> AsyncGenerator[HeldRunLock]:
    """Hold the lock of `run` until the end of the block, or until its `release`."""
    held = uuid_of(run)
    holder = await _begin_session(url)
    lock = HeldRunLock(url, held, holder)
    try:
        await holder.execute(TAKE_THE_LOCK, (held,))
        yield lock
    finally:
        await lock.release()
