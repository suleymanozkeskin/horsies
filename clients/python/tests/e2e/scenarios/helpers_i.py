# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Shared reads and bounds of the fault scenarios of group i (FLT-01, FLT-02, FLT-03, FLT-05, FLT-06, FLT-08, FLT-09).

These helpers add to `harness.py`, `invariants.py` and `helpers_a.py` without changing them.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final
from urllib.parse import urlsplit

import psycopg
from psycopg import sql
from psycopg.rows import TupleRow

import perennial
from tests import environment
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import IDLE_IN_TRANSACTION_SESSION_TIMEOUT
from tests.e2e.scenarios.helpers_a import STEP_BOUND
from tests.e2e.scenarios.programs.common import BEAT_INTERVAL, LIVENESS_MARGIN, SELF_STOP_AFTER

CHILD_KILL_WAIT: Final = timedelta(seconds=5)
"""The bound that a worker waits for killed child processes to exit: `CHILD_KILL_WAIT_MICROS` of
core/model/src/core/defaults.rs. It is a term of the death span."""

DEATH_SPAN_OF_PROFILE: Final = SELF_STOP_AFTER + BEAT_INTERVAL + CHILD_KILL_WAIT + LIVENESS_MARGIN
"""The silent span after which a peer declares a worker of the scenario profile dead (core/worker/src/worker/liveness.rs
`death_span`: self_stop_after + beat_interval + child_kill_wait + liveness_margin = 10 s). The `DEATH_SPAN` of
`programs.common` (4 s) leaves out the beat interval and the child kill wait: it is the time after which a silent worker
stops itself, not the span of its declaration."""

SETTLE_SPAN_OF_PROFILE: Final = BEAT_INTERVAL + CHILD_KILL_WAIT
"""The span between the declaration of the death of a worker and the end of its attempts (core/worker/src/worker/liveness.rs
`settle_span`: beat_interval + child_kill_wait = 6 s): a worker that still runs has it to learn of its death and to end
its child processes."""

DEATH_WATCH_BOUND: Final = DEATH_SPAN_OF_PROFILE + SETTLE_SPAN_OF_PROFILE + 4 * BEAT_INTERVAL
"""From the SIGKILL of a worker to the end of its attempts: the death span, the settle span and a few beat intervals (the
recovery turn of the surviving worker runs at the beat interval)."""

RECOVERED_WORK_BOUND: Final = DEATH_WATCH_BOUND + STEP_BOUND
"""From a worker kill to the end of a run whose lost work the recovery ended: the death watch bound, and the time that
the work after the recovery (a node, a step, a wake-up) needs on a loaded machine."""


def is_lost_with_worker(outcome: object) -> bool:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The outcome is `NotCompleted(BuiltInFailure(ATTEMPT_LOST_WITH_WORKER))`."""
    return (
        isinstance(outcome, perennial.NotCompleted) and isinstance(outcome.reason, perennial.BuiltInFailure)
        and outcome.reason.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER
    )


async def node_read[In, T, E](
    app: perennial.AsyncPerennial, run: perennial.GraphRunRef[object, object], node_id: str, definition: perennial.Task[In, T, E]
) -> perennial.StepState[T, E]:
    """The read of one node of a graph run (its outcome and its facts)."""
    found = await app.step(run, node_id, definition)
    assert isinstance(found, perennial.Found), f'node {node_id} of {run.id}: {found}'
    return found.value


def attempt_interval(attempt: perennial.AttemptFacts) -> tuple[datetime, datetime]:
    """The time from which an ended attempt ran to its end (it must have begun)."""
    assert isinstance(attempt, perennial.AttemptEnded), attempt
    assert attempt.began_at is not None, f'attempt {attempt.number} never began'
    return attempt.began_at, attempt.end.ended_at


async def check_lost_once(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef, *, worker: perennial.WorkerId, subject: str) -> None:
    """crash_traceable: the task run has exactly one attempt; it ended `ATTEMPT_LOST_WITH_WORKER`, ended by recovery, on
    the killed worker."""
    facts = await inv.attempts(app, run)
    assert len(facts) == 1, f'{subject}: {len(facts)} attempts, expected 1: {facts}'
    attempt = facts[0]
    assert isinstance(attempt, perennial.AttemptEnded), f'{subject}: {attempt}'
    end = attempt.end
    assert isinstance(end, perennial.AttemptEndedByEngine), f'{subject}: {attempt}'
    assert end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, f'{subject}: {attempt}'
    assert end.ended_by is perennial.EndedBy.RECOVERY, f'{subject}: {attempt}'
    assert attempt.worker == worker, f'{subject}: lost on {attempt.worker}, the killed worker is {worker}'


async def check_queue(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef, queue_name: str, *, subject: str) -> None:
    """The task run waited on the queue `queue_name`."""
    state = await app.state(run)
    assert isinstance(state, perennial.Found), f'{subject}: {state}'
    assert state.value.queue == perennial.OnQueue(name=queue_name), f'{subject}: queue {state.value.queue}'


def timedelta_text(value: timedelta) -> str:
    return f'{value.total_seconds():.1f} s'


# --- Database outage (FLT-03)

OUTAGE_TERMINATE_BOUND: Final = timedelta(seconds=10)
"""How long the harness ends backends of the refused database until none is left: a connection that was being made
when the refusal began shows up one pass later."""


class DatabaseOutage:
    """Refuses every connection to one database and ends its backends, from a control database of its own.

    The control database is never the `postgres` database: the scenario owns it and drops it at the end (`close`).
    `begin` and `end` are the only two states; the database accepts connections again after `end`.
    """

    def __init__(self, admin_url: str, control_name: str, control_url: str, subject_name: str) -> None:
        self.admin_url = admin_url
        self.control_name = control_name
        self.control_url = control_url
        self.subject_name = subject_name

    @staticmethod
    def create(subject_url: str) -> DatabaseOutage:
        """A control database beside the scenario database `subject_url`."""
        from tests.conftest import create_temp_database

        subject_name = urlsplit(subject_url).path.lstrip('/')
        admin_url, control_name, control_url = create_temp_database(
            idle_in_transaction_timeout=IDLE_IN_TRANSACTION_SESSION_TIMEOUT
        )
        return DatabaseOutage(admin_url, control_name, control_url, subject_name)

    def begin(self) -> None:
        """Refuse new connections and end every backend of the database."""
        with psycopg.connect(self.control_url, autocommit=True) as connection:
            connection.execute(
                sql.SQL('ALTER DATABASE {} ALLOW_CONNECTIONS false').format(sql.Identifier(self.subject_name))
            )
            deadline = time.monotonic() + OUTAGE_TERMINATE_BOUND.total_seconds()
            while True:
                connection.execute(
                    'SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()',
                    (self.subject_name,),
                ).fetchall()
                remaining = connection.execute(
                    'SELECT count(*) FROM pg_stat_activity WHERE datname = %s', (self.subject_name,)
                ).fetchone()
                assert remaining is not None
                if remaining[0] == 0:
                    return
                if time.monotonic() >= deadline:
                    raise AssertionError(f'outage: {remaining[0]} backends of {self.subject_name} are still connected')
                time.sleep(0.05)

    def end(self) -> None:
        """Accept connections again."""
        with psycopg.connect(self.control_url, autocommit=True) as connection:
            connection.execute(
                sql.SQL('ALTER DATABASE {} ALLOW_CONNECTIONS true').format(sql.Identifier(self.subject_name))
            )

    def close(self) -> None:
        from tests.conftest import drop_temp_database

        drop_temp_database(self.admin_url, self.control_name)


@dataclass(frozen=True)
class _GateFound:
    pass


@dataclass(frozen=True)
class _GateNotOpenYet:
    pass


@dataclass(frozen=True)
class _DatabaseUnavailable:
    cause: str


async def _poll_gate_once(
    connection: psycopg.AsyncConnection[TupleRow] | None,
    url: str,
    gate: str,
) -> tuple[psycopg.AsyncConnection[TupleRow] | None, _GateFound | _GateNotOpenYet | _DatabaseUnavailable]:
    try:
        if connection is None or connection.closed:
            connection = await psycopg.AsyncConnection.connect(url, autocommit=True)
        cursor = await connection.execute('SELECT 1 FROM e2e_gates WHERE gate = %s', (gate,))
        if await cursor.fetchone() is not None:
            return connection, _GateFound()
        return connection, _GateNotOpenYet()
    except psycopg.OperationalError as refused:
        return None, _DatabaseUnavailable(cause=str(refused))


async def wait_gate_through_outages(gate: str) -> ledger.GateTimedOut | None:
    """Wait at `gate` like `ledger.wait_gate_async`, and keep waiting through a database outage: a read that fails on
    a lost or refused connection is made again on a new connection. A body that must live through an outage waits so;
    the harness opens the gate only when the database accepts connections."""
    deadline = time.monotonic() + ledger.GATE_BOUND.total_seconds()
    url = environment.required_variable(ledger.DATABASE_URL_VARIABLE)
    connection: psycopg.AsyncConnection[TupleRow] | None = None
    try:
        while time.monotonic() < deadline:
            connection, polled = await _poll_gate_once(connection, url, gate)
            if isinstance(polled, _GateFound):
                return None
            await asyncio.sleep(ledger.GATE_POLL.total_seconds())
        return ledger.GateTimedOut(gate)
    finally:
        if connection is not None and not connection.closed:
            await connection.close()
