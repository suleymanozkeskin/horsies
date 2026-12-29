"""The ledger of a scenario: what task bodies did, written by the bodies into the scenario database.

Bodies run in worker child processes. They record each start (with the attempt, the fencing token and the pid of
their process), apply effects under a business key, and wait at named gates that the harness opens. Durable bodies do
no I/O, so only task bodies (steps, nodes, hooks) use the ledger. The harness reads the ledger to check the invariants
and to place faults: a body that waits at a gate is inside a known step, and its pid is known.

Tables (in the scenario database, beside the Perennial schema):
- `e2e_body_starts`: one row per body start. `task_run_id` (the run the attempt belongs to) and `input_digest` (the bound
  inputs of a graph node, as canonical JSON) are NULL for a start that gives none (database steps, bodies of the
  hand-written scenarios).
- `e2e_effect_fences`: the highest fencing token that took the fence of each operation key.
- `e2e_effects`: one row per business key; the first apply wins.
- `e2e_effect_repeats`: every later apply of a key that already exists, with the operation key that made it.
- `e2e_effect_refusals`: every write of a stale attempt that the fence refused, with its facts.
- `e2e_gates`: one row per opened gate.
"""

from __future__ import annotations

import asyncio
import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final

import psycopg
from tests import environment

DATABASE_URL_VARIABLE: Final = 'DATABASE_URL'
"""The variable that names the scenario database in a worker process (set by the harness)."""

GATE_POLL: Final = timedelta(milliseconds=100)
"""Time between two reads of a gate. Short against every step time of the scenarios (seconds)."""

GATE_BOUND: Final = timedelta(seconds=300)
"""The longest wait of a body at a gate. It is longer than any scenario; a body that reaches it reports an error,
so a harness that forgot a gate fails visibly instead of hanging."""

SCHEMA: Final = """
CREATE TABLE IF NOT EXISTS e2e_body_starts (
    id bigserial PRIMARY KEY,
    body text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    pid integer NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    task_run_id text,
    input_digest text
);
CREATE TABLE IF NOT EXISTS e2e_effect_fences (
    operation_key text PRIMARY KEY,
    fence bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS e2e_effects (
    effect text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (effect, key)
);
CREATE TABLE IF NOT EXISTS e2e_effect_repeats (
    id bigserial PRIMARY KEY,
    effect text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS e2e_effect_refusals (
    id bigserial PRIMARY KEY,
    effect text NOT NULL,
    key text NOT NULL,
    operation_key text NOT NULL,
    attempt integer NOT NULL,
    fencing_token bigint NOT NULL,
    refused_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS e2e_gates (
    gate text PRIMARY KEY,
    opened_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
"""


@dataclass(frozen=True)
class BodyStart:
    """One start of a body, as the body recorded it."""

    body: str
    key: str
    operation_key: str
    attempt: int
    fencing_token: int
    pid: int
    started_at: datetime


@dataclass(frozen=True)
class Effect:
    """The first apply of a business key."""

    effect: str
    key: str
    operation_key: str
    attempt: int
    fencing_token: int


@dataclass(frozen=True)
class Repeat:
    """A later apply of a business key that the ledger already holds."""

    effect: str
    key: str
    operation_key: str
    attempt: int


@dataclass(frozen=True)
class Refusal:
    """A stale attempt whose write the fence refused: its token was not above the fence of its operation key."""

    effect: str
    key: str
    operation_key: str
    attempt: int
    fencing_token: int


@dataclass(frozen=True)
class GateTimedOut:
    """A body waited `GATE_BOUND` at a gate that the harness never opened."""

    gate: str


def _url() -> str:
    url = environment.optional_variable(DATABASE_URL_VARIABLE)
    if url is None:
        raise RuntimeError(f'ledger: {DATABASE_URL_VARIABLE} is not set in this process (the harness sets it)')
    return url


# --- Harness side


def install(url: str) -> None:
    """Create the ledger tables in the scenario database."""
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(SCHEMA)


def database_time(url: str | None = None) -> datetime:
    """The database clock now. A task body gives no URL: it reads the one of its worker."""
    with psycopg.connect(_url() if url is None else url, autocommit=True) as connection:
        row = connection.execute('SELECT clock_timestamp()').fetchone()
    assert row is not None, 'SELECT clock_timestamp() gave no row'
    return row[0]


def open_gate(url: str, gate: str) -> None:
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute('INSERT INTO e2e_gates (gate) VALUES (%s) ON CONFLICT DO NOTHING', (gate,))


def body_starts(url: str, body: str | None = None) -> list[BodyStart]:
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT body, key, operation_key, attempt, fencing_token, pid, started_at FROM e2e_body_starts'
            ' WHERE %s::text IS NULL OR body = %s ORDER BY id',
            (body, body),
        ).fetchall()
    return [BodyStart(r[0], r[1], r[2], r[3], r[4], r[5], r[6]) for r in rows]


@dataclass(frozen=True)
class DetailedBodyStart:
    """One start of a body with the facts that only the generated programs record. `None`: the start recorded none."""

    start: BodyStart
    task_run_id: str | None
    input_digest: str | None


def detailed_body_starts(url: str) -> list[DetailedBodyStart]:
    """Every body start in start order, with its run id and input digest."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT body, key, operation_key, attempt, fencing_token, pid, started_at, task_run_id, input_digest'
            ' FROM e2e_body_starts ORDER BY id'
        ).fetchall()
    return [DetailedBodyStart(BodyStart(r[0], r[1], r[2], r[3], r[4], r[5], r[6]), r[7], r[8]) for r in rows]


def effects(url: str) -> list[Effect]:
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT effect, key, operation_key, attempt, fencing_token FROM e2e_effects ORDER BY effect, key'
        ).fetchall()
    return [Effect(r[0], r[1], r[2], r[3], r[4]) for r in rows]


def repeats(url: str) -> list[Repeat]:
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute('SELECT effect, key, operation_key, attempt FROM e2e_effect_repeats ORDER BY id').fetchall()
    return [Repeat(r[0], r[1], r[2], r[3]) for r in rows]


def refusals(url: str) -> list[Refusal]:
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(
            'SELECT effect, key, operation_key, attempt, fencing_token FROM e2e_effect_refusals ORDER BY id'
        ).fetchall()
    return [Refusal(r[0], r[1], r[2], r[3], r[4]) for r in rows]


def start_times(url: str, body: str) -> dict[str, list[datetime]]:
    """The database time of each start of `body`, by business key, oldest first (new: for order checks)."""
    times: dict[str, list[datetime]] = {}
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute('SELECT key, started_at FROM e2e_body_starts WHERE body = %s ORDER BY id', (body,)).fetchall()
    for key, started_at in rows:
        times.setdefault(key, []).append(started_at)
    return times


def effect_times(url: str, effect: str) -> dict[str, datetime]:
    """The database time at which each key of `effect` was first applied (new: for order checks)."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute('SELECT key, applied_at FROM e2e_effects WHERE effect = %s', (effect,)).fetchall()
    return {key: applied_at for key, applied_at in rows}


# --- Body side, blocking form (def bodies)

_START_SQL: Final = (
    'INSERT INTO e2e_body_starts (body, key, operation_key, attempt, fencing_token, pid, task_run_id, input_digest)'
    ' VALUES (%s, %s, %s, %s, %s, %s, %s, %s)'
)
_START_NUMBER_SQL: Final = 'SELECT count(*) FROM e2e_body_starts WHERE body = %s AND key = %s'
_TAKE_FENCE_SQL: Final = (
    'INSERT INTO e2e_effect_fences (operation_key, fence) VALUES (%s, %s)'
    ' ON CONFLICT (operation_key) DO UPDATE SET fence = EXCLUDED.fence'
    ' WHERE e2e_effect_fences.fence <= EXCLUDED.fence RETURNING fence'
)
_EFFECT_SQL: Final = (
    'INSERT INTO e2e_effects (effect, key, operation_key, attempt, fencing_token) VALUES (%s, %s, %s, %s, %s)'
    ' ON CONFLICT (effect, key) DO NOTHING RETURNING effect'
)
_REPEAT_SQL: Final = (
    'INSERT INTO e2e_effect_repeats (effect, key, operation_key, attempt, fencing_token) VALUES (%s, %s, %s, %s, %s)'
)
_REFUSAL_SQL: Final = (
    'INSERT INTO e2e_effect_refusals (effect, key, operation_key, attempt, fencing_token) VALUES (%s, %s, %s, %s, %s)'
)


@dataclass(frozen=True)
class AttemptFacts:
    """The facts of the attempt that a body records with each ledger write."""

    operation_key: str
    attempt: int
    fencing_token: int


def record_start(
    body: str, key: str, facts: AttemptFacts, *, task_run_id: str | None = None, input_digest: str | None = None
) -> None:
    with psycopg.connect(_url(), autocommit=True) as connection:
        connection.execute(
            _START_SQL,
            (body, key, facts.operation_key, facts.attempt, facts.fencing_token, os.getpid(), task_run_id, input_digest),
        )


def record_counted_start(body: str, key: str, facts: AttemptFacts) -> int:
    """Record a start and give its 1-based number among the starts of this body and key (a body that has no attempt
    number of its own, a database step, counts its starts)."""
    with psycopg.connect(_url(), autocommit=True) as connection:
        connection.execute(
            _START_SQL, (body, key, facts.operation_key, facts.attempt, facts.fencing_token, os.getpid(), None, None)
        )
        row = connection.execute(_START_NUMBER_SQL, (body, key)).fetchone()
    assert row is not None, 'count(*) gave no row'
    return int(row[0])


def apply_effect(effect: str, key: str, facts: AttemptFacts) -> None:
    """Take the fence of the operation key with the attempt's token, then apply the effect `effect` of the business
    key `key` once. A token below the fence is a stale write: it is refused and kept as a refusal. A later apply by an
    attempt that holds the fence is kept as a repeat."""
    with psycopg.connect(_url()) as connection:
        row = connection.execute(_TAKE_FENCE_SQL, (facts.operation_key, facts.fencing_token)).fetchone()
        if row is None:
            connection.execute(
                _REFUSAL_SQL, (effect, key, facts.operation_key, facts.attempt, facts.fencing_token)
            )
        else:
            first = connection.execute(
                _EFFECT_SQL, (effect, key, facts.operation_key, facts.attempt, facts.fencing_token)
            ).fetchone()
            if first is None:
                connection.execute(
                    _REPEAT_SQL, (effect, key, facts.operation_key, facts.attempt, facts.fencing_token)
                )
        connection.commit()


def wait_gate(gate: str) -> GateTimedOut | None:
    """Wait until the harness opens `gate`; `GateTimedOut` after `GATE_BOUND`."""
    deadline = time.monotonic() + GATE_BOUND.total_seconds()
    with psycopg.connect(_url(), autocommit=True) as connection:
        while time.monotonic() < deadline:
            if connection.execute('SELECT 1 FROM e2e_gates WHERE gate = %s', (gate,)).fetchone() is not None:
                return None
            time.sleep(GATE_POLL.total_seconds())
    return GateTimedOut(gate)


# --- Body side, async form (async def bodies: no blocking call on the event loop)


async def record_start_async(
    body: str, key: str, facts: AttemptFacts, *, task_run_id: str | None = None, input_digest: str | None = None
) -> None:
    async with await psycopg.AsyncConnection.connect(_url(), autocommit=True) as connection:
        await connection.execute(
            _START_SQL,
            (body, key, facts.operation_key, facts.attempt, facts.fencing_token, os.getpid(), task_run_id, input_digest),
        )


async def record_counted_start_async(body: str, key: str, facts: AttemptFacts) -> int:
    """The async form of `record_counted_start`."""
    async with await psycopg.AsyncConnection.connect(_url(), autocommit=True) as connection:
        await connection.execute(
            _START_SQL, (body, key, facts.operation_key, facts.attempt, facts.fencing_token, os.getpid(), None, None)
        )
        cursor = await connection.execute(_START_NUMBER_SQL, (body, key))
        row = await cursor.fetchone()
    assert row is not None, 'count(*) gave no row'
    return int(row[0])


async def apply_effect_async(effect: str, key: str, facts: AttemptFacts) -> None:
    """The async form of `apply_effect`."""
    await apply_effect_at(_url(), effect, key, facts)


async def apply_effect_at(url: str, effect: str, key: str, facts: AttemptFacts) -> None:
    """`apply_effect` on the database at `url` (the harness side, with the attempt facts of a stale writer)."""
    async with await psycopg.AsyncConnection.connect(url) as connection:
        cursor = await connection.execute(_TAKE_FENCE_SQL, (facts.operation_key, facts.fencing_token))
        if await cursor.fetchone() is None:
            await connection.execute(
                _REFUSAL_SQL, (effect, key, facts.operation_key, facts.attempt, facts.fencing_token)
            )
        else:
            cursor = await connection.execute(
                _EFFECT_SQL, (effect, key, facts.operation_key, facts.attempt, facts.fencing_token)
            )
            if await cursor.fetchone() is None:
                await connection.execute(
                    _REPEAT_SQL, (effect, key, facts.operation_key, facts.attempt, facts.fencing_token)
                )
        await connection.commit()


async def wait_gate_async(gate: str) -> GateTimedOut | None:
    deadline = time.monotonic() + GATE_BOUND.total_seconds()
    async with await psycopg.AsyncConnection.connect(_url(), autocommit=True) as connection:
        while time.monotonic() < deadline:
            cursor = await connection.execute('SELECT 1 FROM e2e_gates WHERE gate = %s', (gate,))
            if await cursor.fetchone() is not None:
                return None
            await asyncio.sleep(GATE_POLL.total_seconds())
    return GateTimedOut(gate)


@dataclass(frozen=True)
class GateStopped:
    """The body was asked to stop (a stop request of its attempt) while it waited at `gate`."""

    gate: str


def wait_gate_or_stop(gate: str, stop_requested: Callable[[], bool]) -> GateTimedOut | GateStopped | None:
    """Like `wait_gate`, and gives `GateStopped` as soon as `stop_requested()` is true: a body that ends at the first
    stop request, as a thread body must (a thread seat cannot be cancelled)."""
    deadline = time.monotonic() + GATE_BOUND.total_seconds()
    with psycopg.connect(_url(), autocommit=True) as connection:
        while time.monotonic() < deadline:
            if connection.execute('SELECT 1 FROM e2e_gates WHERE gate = %s', (gate,)).fetchone() is not None:
                return None
            if stop_requested():
                return GateStopped(gate)
            time.sleep(GATE_POLL.total_seconds())
    return GateTimedOut(gate)


async def wait_gate_or_stop_async(gate: str, stop_requested: Callable[[], bool]) -> GateTimedOut | GateStopped | None:
    """Like `wait_gate_async`, and gives `GateStopped` as soon as `stop_requested()` is true."""
    deadline = time.monotonic() + GATE_BOUND.total_seconds()
    async with await psycopg.AsyncConnection.connect(_url(), autocommit=True) as connection:
        while time.monotonic() < deadline:
            cursor = await connection.execute('SELECT 1 FROM e2e_gates WHERE gate = %s', (gate,))
            if await cursor.fetchone() is not None:
                return None
            if stop_requested():
                return GateStopped(gate)
            await asyncio.sleep(GATE_POLL.total_seconds())
    return GateTimedOut(gate)
