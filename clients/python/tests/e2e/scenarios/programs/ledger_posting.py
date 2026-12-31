# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-02: ledger posting.

Durable function post_ledger posts one entry through five inline steps and four database steps:
- compute_fee: inline, retried on the declared error FeeServiceBusy; fails twice, completes in the same wake-up
  (the retry delay is shorter than the linger window).
- quote_fx: inline, retried on FxQuoteBusy; its retry delay is longer than the linger window, so the wake-up
  suspends and the retry runs in the next wake-up.
- check_limits: inline, two attempts that both fail with FeeServiceBusy: the retry is exhausted and the declared error
  comes back; the body goes on.
- sign: inline, no retry; waits at the gate `inline_a`: a kill of the worker loses its attempt.
- stamp: inline, retried on the loss codes; waits at the gate `inline_b`: lost once, then completes.
- post_entry: database step; inserts a row, sends the task notify and starts the durable function reconcile in its
  transaction, and waits at the gate `db` with the transaction open: a kill rolls all of it back.
- reject_entry: database step; inserts a row, returns the declared error EntryRejected: the row is rolled back.
- flaky_entry: database step retried on its declared error; attempt 1 inserts a row and fails (the savepoint rolls it
  back), attempt 2 inserts a row and completes.
- bad_entry: database step; inserts a row and raises: UNHANDLED_EXCEPTION, the row is rolled back, the body goes on.

Durable function book_transfer books one transfer through the database step transfer: it inserts the debit row, waits at
the gate `transfer:<id>` with the transaction open, and inserts the credit row before or after the gate (`credit`). A
connection that breaks at the gate meets the next statement of the body, or only the write of the step's end.

Durable function seal_entry writes the process of its wake-up to the ledger and then runs the inline step seal (retried
on the loss codes; waits at the gate `seal`), in each wake-up again: the rows show the process of both.

An inline step must be declared on a shared seat kind (never isolated): in the isolated mode they are async tasks that
run on the isolated wake-up seat; on the two shared modes they follow the seat kind of the mode.

`program(mode)` builds the definitions; `app_<mode>` is the worker app (locator
`tests.e2e.scenarios.programs.ledger_posting:app_<mode>`).
"""

from __future__ import annotations

import asyncio
import functools
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from typing import Any, Final, Never

import psycopg

import perennial
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.programs.common import (
    BEAT_INTERVAL,
    CLAIM_LEASE,
    LIVENESS_MARGIN,
    LOSS_CODES,
    MAX_DRAIN_TIME,
    RETRY_DELAY,
    SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT,
    WAKE_UP_CRASH_LIMIT,
    BODY_TIMEOUT,
    Mode,
    facts_of,
    worker_app,
)
from tests import environment

LINGER: Final = timedelta(seconds=3)
"""The linger window of the worker: above the delay of compute_fee and check_limits (1 s), below the delay of quote_fx."""
LONG_RETRY_DELAY: Final = timedelta(seconds=5)
"""The retry delay of quote_fx: longer than `LINGER`."""
INLINE_TIMEOUT: Final = timedelta(seconds=30)
"""The timeout of an inline step: below the 60 s wake-up time limit (a configuration rule), far above its work."""
INLINE_GATED_TIMEOUT: Final = timedelta(seconds=45)
"""The timeout of an inline step that waits at a gate: below the 60 s wake-up time limit (a configuration rule), far
above the seconds that the harness takes to place a kill."""
DB_STEP_TIMEOUT: Final = timedelta(seconds=45)
WORKFLOW_DEADLINE: Final = timedelta(minutes=15)
SEATS_PER_SHARED_PROCESS: Final = 8
ISOLATED_PROCESSES: Final = 2
DATABASE_STEP_CONNECTIONS: Final = 2
"""Connections per shared child process for database steps (a shared group refuses a database step without them)."""

GATE_SIGN: Final = 'inline_a'
GATE_STAMP: Final = 'inline_b'
GATE_POST_ENTRY: Final = 'db'
POST_ENTRY_OPEN: Final = 'post_entry_open'
"""The ledger body that post_entry records when its transaction holds its writes and waits at the gate: the harness
reads it to kill the worker while the transaction is open."""


GATE_SEAL: Final = 'seal'
SEAL_WAKE_UP: Final = 'seal_wake_up'
"""The ledger body that seal_entry records right before it runs seal: its pid is the process of the wake-up. (The write
is the test's instrument: the durable function of an app does no I/O.)"""
WAKE_UP_FACTS: Final = ledger.AttemptFacts(operation_key='wake-up', attempt=0, fencing_token=0)
"""The ledger facts of a wake-up: a durable body is not an attempt."""
TRANSFER_OPEN: Final = 'transfer_open'
"""The ledger body that transfer records when its transaction holds its first row and waits at the gate."""


def transfer_gate(transfer_id: str) -> str:
    return f'transfer:{transfer_id}'


def open_facts(number: int) -> ledger.AttemptFacts:
    """A database step body has no attempt object: its facts in the ledger carry the number of its start."""
    return ledger.AttemptFacts(operation_key='database-step', attempt=number, fencing_token=0)


ROWS_SCHEMA: Final = """
CREATE TABLE IF NOT EXISTS e2e_ledger_rows (
    entry text NOT NULL,
    kind text NOT NULL,
    attempt integer NOT NULL
);
CREATE TABLE IF NOT EXISTS e2e_db_step_starts (
    id bigserial PRIMARY KEY,
    body text NOT NULL,
    key text NOT NULL
);
"""
INSERT_ROW: Final = 'INSERT INTO e2e_ledger_rows (entry, kind, attempt) VALUES ($1, $2, $3)'


# --- Harness side: the rows of the database steps and their starts (tables of the scenario database)


def install_rows(url: str) -> None:
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(ROWS_SCHEMA)


def ledger_rows(url: str) -> list[tuple[str, str, int]]:
    """The rows that the database steps committed, as (entry, kind, attempt)."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute('SELECT entry, kind, attempt FROM e2e_ledger_rows ORDER BY kind, attempt').fetchall()
    return [(r[0], r[1], r[2]) for r in rows]


def db_step_starts(url: str) -> dict[str, int]:
    """The starts of each database step body, by body name: a start is recorded outside the step transaction."""
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute('SELECT body, count(*) FROM e2e_db_step_starts GROUP BY body').fetchall()
    return {r[0]: r[1] for r in rows}


# --- Body side: a start of a database step, recorded on a connection of its own (it survives a rollback)

_START_ROW: Final = 'INSERT INTO e2e_db_step_starts (body, key) VALUES (%s, %s)'
_COUNT_STARTS: Final = 'SELECT count(*) FROM e2e_db_step_starts WHERE body = %s AND key = %s'


def record_db_step_start(body: str, key: str) -> int:
    """Record a start and give its 1-based number among the starts of this body and key."""
    url = environment.required_variable(ledger.DATABASE_URL_VARIABLE)
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(_START_ROW, (body, key))
        row = connection.execute(_COUNT_STARTS, (body, key)).fetchone()
    assert row is not None
    return int(row[0])


async def record_db_step_start_async(body: str, key: str) -> int:
    url = environment.required_variable(ledger.DATABASE_URL_VARIABLE)
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as connection:
        await connection.execute(_START_ROW, (body, key))
        cursor = await connection.execute(_COUNT_STARTS, (body, key))
        row = await cursor.fetchone()
    assert row is not None
    return int(row[0])


# --- Types


@dataclass(frozen=True)
class PostingRef:
    entry_id: str


@dataclass(frozen=True)
class Fee:
    entry_id: str


@dataclass(frozen=True)
class FxQuote:
    entry_id: str


@dataclass(frozen=True)
class LimitsChecked:
    entry_id: str


@dataclass(frozen=True)
class Signed:
    entry_id: str


@dataclass(frozen=True)
class Stamped:
    entry_id: str


@dataclass(frozen=True)
class EntryPosted:
    entry_id: str


@dataclass(frozen=True)
class EntryFlaked:
    entry_id: str


@dataclass(frozen=True)
class NotifyIn:
    entry_id: str


@dataclass(frozen=True)
class Notified:
    entry_id: str


@dataclass(frozen=True)
class ReconcileIn:
    entry_id: str


@dataclass(frozen=True)
class Reconciled:
    entry_id: str


@dataclass(frozen=True)
class Sealed:
    entry_id: str


class CreditRow(Enum):
    """When transfer writes its credit row, seen from its gate."""

    BEFORE_THE_GATE = 'before_the_gate'
    AFTER_THE_GATE = 'after_the_gate'


@dataclass(frozen=True)
class TransferIn:
    transfer_id: str
    credit: CreditRow


@dataclass(frozen=True)
class Transferred:
    transfer_id: str


@dataclass(frozen=True)
class Posted:
    """What each step of the posting gave, as text: `COMPLETED <step name>`, the code of a declared error, or the code
    of a built-in failure."""

    entry_id: str
    fee: str
    fx: str
    limits: str
    sign: str
    stamp: str
    entry: str
    reject: str
    flaky: str
    bad: str


class FeeServiceBusy(perennial.Error, code='FEE_SERVICE_BUSY'):
    entry_id: str


class FxQuoteBusy(perennial.Error, code='FX_QUOTE_BUSY'):
    entry_id: str


class EntryRejected(perennial.Error, code='ENTRY_REJECTED'):
    entry_id: str


class FlakyEntry(perennial.Error, code='FLAKY_ENTRY'):
    entry_id: str


def describe(outcome: object) -> str:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    """The text of a step outcome that `Posted` carries."""
    match outcome:
        case perennial.Completed(value):
            return f'COMPLETED {type(value).__name__}'
        case FeeServiceBusy():
            return 'FEE_SERVICE_BUSY'
        case FxQuoteBusy():
            return 'FX_QUOTE_BUSY'
        case EntryRejected():
            return 'ENTRY_REJECTED'
        case FlakyEntry():
            return 'FLAKY_ENTRY'
        case perennial.NotCompleted(perennial.BuiltInFailure(code=code)):
            return code.value
        case _:
            return f'OTHER {outcome!r}'


# --- Inline step bodies: one sync core each


def _compute_fee(facts: ledger.AttemptFacts, value: PostingRef) -> perennial.TaskResult[Fee, FeeServiceBusy]:
    ledger.record_start('compute_fee', value.entry_id, facts)
    if facts.attempt < 3:
        return perennial.Err(FeeServiceBusy(entry_id=value.entry_id))
    ledger.apply_effect('fee', value.entry_id, facts)
    return perennial.Ok(Fee(entry_id=value.entry_id))


def _quote_fx(facts: ledger.AttemptFacts, value: PostingRef) -> perennial.TaskResult[FxQuote, FxQuoteBusy]:
    ledger.record_start('quote_fx', value.entry_id, facts)
    if facts.attempt < 2:
        return perennial.Err(FxQuoteBusy(entry_id=value.entry_id))
    ledger.apply_effect('fx', value.entry_id, facts)
    return perennial.Ok(FxQuote(entry_id=value.entry_id))


def _check_limits(facts: ledger.AttemptFacts, value: PostingRef) -> perennial.TaskResult[LimitsChecked, FeeServiceBusy]:
    ledger.record_start('check_limits', value.entry_id, facts)
    return perennial.Err(FeeServiceBusy(entry_id=value.entry_id))


def _sign(facts: ledger.AttemptFacts, value: PostingRef) -> perennial.TaskResult[Signed]:
    ledger.record_start('sign', value.entry_id, facts)
    closed = ledger.wait_gate(GATE_SIGN)
    if closed is not None:
        raise RuntimeError(f'sign: the gate {closed.gate} was never opened')
    ledger.apply_effect('sign', value.entry_id, facts)
    return perennial.Ok(Signed(entry_id=value.entry_id))


def _stamp(facts: ledger.AttemptFacts, value: PostingRef) -> perennial.TaskResult[Stamped]:
    ledger.record_start('stamp', value.entry_id, facts)
    closed = ledger.wait_gate(GATE_STAMP)
    if closed is not None:
        raise RuntimeError(f'stamp: the gate {closed.gate} was never opened')
    ledger.apply_effect('stamp', value.entry_id, facts)
    return perennial.Ok(Stamped(entry_id=value.entry_id))


def _seal(facts: ledger.AttemptFacts, value: PostingRef) -> perennial.TaskResult[Sealed]:
    ledger.record_start('seal', value.entry_id, facts)
    closed = ledger.wait_gate(GATE_SEAL)
    if closed is not None:
        raise RuntimeError(f'seal: the gate {closed.gate} was never opened')
    return perennial.Ok(Sealed(entry_id=value.entry_id))


def _notify(facts: ledger.AttemptFacts, value: NotifyIn) -> perennial.TaskResult[Notified]:
    ledger.record_start('notify', value.entry_id, facts)
    ledger.apply_effect('notify', value.entry_id, facts)
    return perennial.Ok(Notified(entry_id=value.entry_id))


def _reconcile_step(facts: ledger.AttemptFacts, value: ReconcileIn) -> perennial.TaskResult[Reconciled]:
    ledger.record_start('reconcile', value.entry_id, facts)
    ledger.apply_effect('reconcile', value.entry_id, facts)
    return perennial.Ok(Reconciled(entry_id=value.entry_id))


@dataclass(frozen=True)
class Program:
    """The definitions of one mode and the handles that the scenario test reads."""

    mode: Mode
    definitions: perennial.Definitions
    post_ledger: perennial.DurableFunction[PostingRef, Posted, Any]
    reconcile: perennial.DurableFunction[ReconcileIn, Reconciled, Any]
    compute_fee: perennial.Task[PostingRef, Fee, FeeServiceBusy]
    quote_fx: perennial.Task[PostingRef, FxQuote, FxQuoteBusy]
    check_limits: perennial.Task[PostingRef, LimitsChecked, FeeServiceBusy]
    sign: perennial.Task[PostingRef, Signed, Any]
    stamp: perennial.Task[PostingRef, Stamped, Any]
    notify: perennial.Task[NotifyIn, Notified, Any]
    reconcile_step: perennial.Task[ReconcileIn, Reconciled, Any]
    post_entry: perennial.DatabaseStepTask[PostingRef, EntryPosted, Any]
    reject_entry: perennial.DatabaseStepTask[PostingRef, EntryPosted, EntryRejected]
    flaky_entry: perennial.DatabaseStepTask[PostingRef, EntryFlaked, FlakyEntry]
    bad_entry: perennial.DatabaseStepTask[PostingRef, EntryPosted, Any]
    book_transfer: perennial.DurableFunction[TransferIn, Transferred, Never]
    transfer: perennial.DatabaseStepTask[TransferIn, Transferred, Never]
    seal_entry: perennial.DurableFunction[PostingRef, Sealed, Never]
    seal: perennial.Task[PostingRef, Sealed, Never]


def _inline_tasks(mode: Mode) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """The inline step tasks and the queued tasks of the program, as `def` bodies on a thread seat and as `async def`
    bodies otherwise. Inline tasks are always shared (an isolated task is refused as an inline step)."""
    shared = perennial.Execution.SHARED
    fee_retry = perennial.Retry.fixed(max_attempts=3, delay=RETRY_DELAY, on=(FeeServiceBusy,))
    fx_retry = perennial.Retry.fixed(max_attempts=2, delay=LONG_RETRY_DELAY, on=(FxQuoteBusy,))
    limits_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(FeeServiceBusy,))
    stamp_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    queued = mode.execution
    if mode.blocking:

        @perennial.task('dur02_compute_fee', execution=shared, timeout=INLINE_TIMEOUT, retry=fee_retry)
        def compute_fee(attempt: perennial.Attempt, value: PostingRef) -> perennial.TaskResult[Fee, FeeServiceBusy]:
            return _compute_fee(facts_of(attempt), value)

        @perennial.task('dur02_quote_fx', execution=shared, timeout=INLINE_TIMEOUT, retry=fx_retry)
        def quote_fx(attempt: perennial.Attempt, value: PostingRef) -> perennial.TaskResult[FxQuote, FxQuoteBusy]:
            return _quote_fx(facts_of(attempt), value)

        @perennial.task('dur02_check_limits', execution=shared, timeout=INLINE_TIMEOUT, retry=limits_retry)
        def check_limits(attempt: perennial.Attempt, value: PostingRef) -> perennial.TaskResult[LimitsChecked, FeeServiceBusy]:
            return _check_limits(facts_of(attempt), value)

        @perennial.task('dur02_sign', execution=shared, timeout=INLINE_GATED_TIMEOUT)
        def sign(attempt: perennial.Attempt, value: PostingRef) -> perennial.TaskResult[Signed]:
            return _sign(facts_of(attempt), value)

        @perennial.task('dur02_stamp', execution=shared, timeout=INLINE_GATED_TIMEOUT, retry=stamp_retry)
        def stamp(attempt: perennial.Attempt, value: PostingRef) -> perennial.TaskResult[Stamped]:
            return _stamp(facts_of(attempt), value)

        @perennial.task('dur02_notify', execution=queued, timeout=BODY_TIMEOUT)
        def notify(attempt: perennial.Attempt, value: NotifyIn) -> perennial.TaskResult[Notified]:
            return _notify(facts_of(attempt), value)

        @perennial.task('dur02_reconcile_step', execution=queued, timeout=BODY_TIMEOUT)
        def reconcile_step(attempt: perennial.Attempt, value: ReconcileIn) -> perennial.TaskResult[Reconciled]:
            return _reconcile_step(facts_of(attempt), value)

    else:

        @perennial.task('dur02_compute_fee', execution=shared, timeout=INLINE_TIMEOUT, retry=fee_retry)
        async def compute_fee(
            attempt: perennial.AsyncAttempt, value: PostingRef
        ) -> perennial.TaskResult[Fee, FeeServiceBusy]:
            return await asyncio.to_thread(_compute_fee, facts_of(attempt), value)

        @perennial.task('dur02_quote_fx', execution=shared, timeout=INLINE_TIMEOUT, retry=fx_retry)
        async def quote_fx(
            attempt: perennial.AsyncAttempt, value: PostingRef
        ) -> perennial.TaskResult[FxQuote, FxQuoteBusy]:
            return await asyncio.to_thread(_quote_fx, facts_of(attempt), value)

        @perennial.task('dur02_check_limits', execution=shared, timeout=INLINE_TIMEOUT, retry=limits_retry)
        async def check_limits(
            attempt: perennial.AsyncAttempt, value: PostingRef
        ) -> perennial.TaskResult[LimitsChecked, FeeServiceBusy]:
            return await asyncio.to_thread(_check_limits, facts_of(attempt), value)

        @perennial.task('dur02_sign', execution=shared, timeout=INLINE_GATED_TIMEOUT)
        async def sign(attempt: perennial.AsyncAttempt, value: PostingRef) -> perennial.TaskResult[Signed]:
            return await asyncio.to_thread(_sign, facts_of(attempt), value)

        @perennial.task('dur02_stamp', execution=shared, timeout=INLINE_GATED_TIMEOUT, retry=stamp_retry)
        async def stamp(attempt: perennial.AsyncAttempt, value: PostingRef) -> perennial.TaskResult[Stamped]:
            return await asyncio.to_thread(_stamp, facts_of(attempt), value)

        @perennial.task('dur02_notify', execution=queued, timeout=BODY_TIMEOUT)
        async def notify(attempt: perennial.AsyncAttempt, value: NotifyIn) -> perennial.TaskResult[Notified]:
            return await asyncio.to_thread(_notify, facts_of(attempt), value)

        @perennial.task('dur02_reconcile_step', execution=queued, timeout=BODY_TIMEOUT)
        async def reconcile_step(attempt: perennial.AsyncAttempt, value: ReconcileIn) -> perennial.TaskResult[Reconciled]:
            return await asyncio.to_thread(_reconcile_step, facts_of(attempt), value)

    return {
        'compute_fee': compute_fee, 'quote_fx': quote_fx, 'check_limits': check_limits, 'sign': sign, 'stamp': stamp,
        'notify': notify, 'reconcile_step': reconcile_step,
    }


def _database_steps(mode: Mode, notify: Any, reconcile: Any) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """The four database step tasks. The body of each runs inside the step transaction of the wake-up."""
    flaky_retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=(FlakyEntry,))
    if mode.blocking:

        @perennial.database_step_task('dur02_post_entry', timeout=DB_STEP_TIMEOUT)
        def post_entry(tx: perennial.CallerTransaction, value: PostingRef) -> perennial.DatabaseStepResult[EntryPosted]:
            number = record_db_step_start('post_entry', value.entry_id)
            tx.connection.execute(INSERT_ROW, (value.entry_id, 'post', number))
            sent = tx.now.send(notify, NotifyIn(entry_id=value.entry_id))
            assert isinstance(sent, perennial.SentOnCommit), sent
            started = tx.now.start(reconcile, ReconcileIn(entry_id=value.entry_id))
            assert isinstance(started, perennial.StartedOnCommit), started
            ledger.record_start(POST_ENTRY_OPEN, value.entry_id, open_facts(number))
            closed = ledger.wait_gate(GATE_POST_ENTRY)
            if closed is not None:
                raise RuntimeError(f'post_entry: the gate {closed.gate} was never opened')
            return perennial.Ok(EntryPosted(entry_id=value.entry_id))

        @perennial.database_step_task('dur02_reject_entry', timeout=DB_STEP_TIMEOUT)
        def reject_entry(tx: perennial.CallerTransaction, value: PostingRef) -> perennial.DatabaseStepResult[EntryPosted, EntryRejected]:
            number = record_db_step_start('reject_entry', value.entry_id)
            tx.connection.execute(INSERT_ROW, (value.entry_id, 'reject', number))
            return perennial.Err(EntryRejected(entry_id=value.entry_id))

        @perennial.database_step_task('dur02_flaky_entry', timeout=DB_STEP_TIMEOUT, retry=flaky_retry)
        def flaky_entry(tx: perennial.CallerTransaction, value: PostingRef) -> perennial.DatabaseStepResult[EntryFlaked, FlakyEntry]:
            number = record_db_step_start('flaky_entry', value.entry_id)
            tx.connection.execute(INSERT_ROW, (value.entry_id, 'flaky', number))
            if number == 1:
                return perennial.Err(FlakyEntry(entry_id=value.entry_id))
            return perennial.Ok(EntryFlaked(entry_id=value.entry_id))

        @perennial.database_step_task('dur02_bad_entry', timeout=DB_STEP_TIMEOUT)
        def bad_entry(tx: perennial.CallerTransaction, value: PostingRef) -> perennial.DatabaseStepResult[EntryPosted]:
            number = record_db_step_start('bad_entry', value.entry_id)
            tx.connection.execute(INSERT_ROW, (value.entry_id, 'bad', number))
            raise RuntimeError('bad_entry raises on purpose')

    else:

        @perennial.database_step_task('dur02_post_entry', timeout=DB_STEP_TIMEOUT)
        async def post_entry(tx: perennial.AsyncCallerTransaction, value: PostingRef) -> perennial.DatabaseStepResult[EntryPosted]:
            number = await record_db_step_start_async('post_entry', value.entry_id)
            await tx.connection.execute(INSERT_ROW, (value.entry_id, 'post', number))
            sent = await tx.now.send(notify, NotifyIn(entry_id=value.entry_id))
            assert isinstance(sent, perennial.SentOnCommit), sent
            started = await tx.now.start(reconcile, ReconcileIn(entry_id=value.entry_id))
            assert isinstance(started, perennial.StartedOnCommit), started
            await ledger.record_start_async(POST_ENTRY_OPEN, value.entry_id, open_facts(number))
            closed = await ledger.wait_gate_async(GATE_POST_ENTRY)
            if closed is not None:
                raise RuntimeError(f'post_entry: the gate {closed.gate} was never opened')
            return perennial.Ok(EntryPosted(entry_id=value.entry_id))

        @perennial.database_step_task('dur02_reject_entry', timeout=DB_STEP_TIMEOUT)
        async def reject_entry(
            tx: perennial.AsyncCallerTransaction, value: PostingRef
        ) -> perennial.DatabaseStepResult[EntryPosted, EntryRejected]:
            number = await record_db_step_start_async('reject_entry', value.entry_id)
            await tx.connection.execute(INSERT_ROW, (value.entry_id, 'reject', number))
            return perennial.Err(EntryRejected(entry_id=value.entry_id))

        @perennial.database_step_task('dur02_flaky_entry', timeout=DB_STEP_TIMEOUT, retry=flaky_retry)
        async def flaky_entry(
            tx: perennial.AsyncCallerTransaction, value: PostingRef
        ) -> perennial.DatabaseStepResult[EntryFlaked, FlakyEntry]:
            number = await record_db_step_start_async('flaky_entry', value.entry_id)
            await tx.connection.execute(INSERT_ROW, (value.entry_id, 'flaky', number))
            if number == 1:
                return perennial.Err(FlakyEntry(entry_id=value.entry_id))
            return perennial.Ok(EntryFlaked(entry_id=value.entry_id))

        @perennial.database_step_task('dur02_bad_entry', timeout=DB_STEP_TIMEOUT)
        async def bad_entry(tx: perennial.AsyncCallerTransaction, value: PostingRef) -> perennial.DatabaseStepResult[EntryPosted]:
            number = await record_db_step_start_async('bad_entry', value.entry_id)
            await tx.connection.execute(INSERT_ROW, (value.entry_id, 'bad', number))
            raise RuntimeError('bad_entry raises on purpose')

    return {'post_entry': post_entry, 'reject_entry': reject_entry, 'flaky_entry': flaky_entry, 'bad_entry': bad_entry}


def _transfer_step(mode: Mode) -> perennial.DatabaseStepTask[TransferIn, Transferred, Never]:
    if mode.blocking:

        @perennial.database_step_task('dur02_transfer', timeout=DB_STEP_TIMEOUT)
        def transfer(tx: perennial.CallerTransaction, value: TransferIn) -> perennial.DatabaseStepResult[Transferred]:
            number = record_db_step_start('transfer', value.transfer_id)
            tx.connection.execute(INSERT_ROW, (value.transfer_id, 'debit', number))
            if value.credit is CreditRow.BEFORE_THE_GATE:
                tx.connection.execute(INSERT_ROW, (value.transfer_id, 'credit', number))
            ledger.record_start(TRANSFER_OPEN, value.transfer_id, open_facts(number))
            closed = ledger.wait_gate(transfer_gate(value.transfer_id))
            if closed is not None:
                raise RuntimeError(f'transfer {value.transfer_id}: the gate {closed.gate} was never opened')
            if value.credit is CreditRow.AFTER_THE_GATE:
                tx.connection.execute(INSERT_ROW, (value.transfer_id, 'credit', number))
            return perennial.Ok(Transferred(transfer_id=value.transfer_id))

        return transfer

    @perennial.database_step_task('dur02_transfer', timeout=DB_STEP_TIMEOUT)
    async def async_transfer(tx: perennial.AsyncCallerTransaction, value: TransferIn) -> perennial.DatabaseStepResult[Transferred]:
        number = await record_db_step_start_async('transfer', value.transfer_id)
        await tx.connection.execute(INSERT_ROW, (value.transfer_id, 'debit', number))
        if value.credit is CreditRow.BEFORE_THE_GATE:
            await tx.connection.execute(INSERT_ROW, (value.transfer_id, 'credit', number))
        await ledger.record_start_async(TRANSFER_OPEN, value.transfer_id, open_facts(number))
        closed = await ledger.wait_gate_async(transfer_gate(value.transfer_id))
        if closed is not None:
            raise RuntimeError(f'transfer {value.transfer_id}: the gate {closed.gate} was never opened')
        if value.credit is CreditRow.AFTER_THE_GATE:
            await tx.connection.execute(INSERT_ROW, (value.transfer_id, 'credit', number))
        return perennial.Ok(Transferred(transfer_id=value.transfer_id))

    return async_transfer


def _book_transfer(
    mode: Mode, transfer: perennial.DatabaseStepTask[TransferIn, Transferred, Never]
) -> perennial.DurableFunction[TransferIn, Transferred, Never]:
    if mode.blocking:

        @perennial.durable_function('dur02_book_transfer', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def book_transfer(ctx: perennial.WorkflowContext, value: TransferIn) -> perennial.WorkflowResult[Transferred]:
            match ctx.run_database_step(transfer, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

        return book_transfer

    @perennial.durable_function('dur02_book_transfer', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def async_book_transfer(ctx: perennial.AsyncWorkflowContext, value: TransferIn) -> perennial.WorkflowResult[Transferred]:
        match await ctx.run_database_step(transfer, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    return async_book_transfer


def _seal_step(mode: Mode) -> perennial.Task[PostingRef, Sealed, Never]:
    retry = perennial.Retry.fixed(max_attempts=2, delay=RETRY_DELAY, on=LOSS_CODES)
    if mode.blocking:

        @perennial.task('dur02_seal', execution=perennial.Execution.SHARED, timeout=INLINE_GATED_TIMEOUT, retry=retry)
        def seal(attempt: perennial.Attempt, value: PostingRef) -> perennial.TaskResult[Sealed]:
            return _seal(facts_of(attempt), value)

        return seal

    @perennial.task('dur02_seal', execution=perennial.Execution.SHARED, timeout=INLINE_GATED_TIMEOUT, retry=retry)
    async def async_seal(attempt: perennial.AsyncAttempt, value: PostingRef) -> perennial.TaskResult[Sealed]:
        return await asyncio.to_thread(_seal, facts_of(attempt), value)

    return async_seal


def _seal_entry(
    mode: Mode, seal: perennial.Task[PostingRef, Sealed, Never]
) -> perennial.DurableFunction[PostingRef, Sealed, Never]:
    if mode.blocking:

        @perennial.durable_function('dur02_seal_entry', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def seal_entry(ctx: perennial.WorkflowContext, value: PostingRef) -> perennial.WorkflowResult[Sealed]:
            ledger.record_start(SEAL_WAKE_UP, value.entry_id, WAKE_UP_FACTS)
            match ctx.run_inline_step(seal, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

        return seal_entry

    @perennial.durable_function('dur02_seal_entry', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
    async def async_seal_entry(ctx: perennial.AsyncWorkflowContext, value: PostingRef) -> perennial.WorkflowResult[Sealed]:
        ledger.record_start(SEAL_WAKE_UP, value.entry_id, WAKE_UP_FACTS)
        match await ctx.run_inline_step(seal, value):
            case perennial.Completed(done):
                return perennial.Ok(done)
            case perennial.NotCompleted() as failure:
                return failure

    return async_seal_entry


@functools.cache
def program(mode: Mode) -> Program:
    tasks = _inline_tasks(mode)
    compute_fee, quote_fx, check_limits = tasks['compute_fee'], tasks['quote_fx'], tasks['check_limits']
    sign, stamp, notify, reconcile_step = tasks['sign'], tasks['stamp'], tasks['notify'], tasks['reconcile_step']

    if mode.blocking:

        @perennial.durable_function('dur02_reconcile', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def reconcile(ctx: perennial.WorkflowContext, value: ReconcileIn) -> perennial.WorkflowResult[Reconciled]:
            match ctx.run_step(reconcile_step, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
    else:

        @perennial.durable_function('dur02_reconcile', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def reconcile(ctx: perennial.AsyncWorkflowContext, value: ReconcileIn) -> perennial.WorkflowResult[Reconciled]:
            match await ctx.run_step(reconcile_step, value):
                case perennial.Completed(done):
                    return perennial.Ok(done)
                case perennial.NotCompleted() as failure:
                    return failure

                case other:
                    raise AssertionError(f'unexpected match value: {other!r}')
    steps = _database_steps(mode, notify, reconcile)
    post_entry, reject_entry, flaky_entry, bad_entry = (
        steps['post_entry'], steps['reject_entry'], steps['flaky_entry'], steps['bad_entry'],
    )

    if mode.blocking:

        @perennial.durable_function('dur02_post_ledger', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        def post_ledger(ctx: perennial.WorkflowContext, value: PostingRef) -> perennial.WorkflowResult[Posted]:
            fee = ctx.run_inline_step(compute_fee, value)
            fx = ctx.run_inline_step(quote_fx, value)
            limits = ctx.run_inline_step(check_limits, value)
            signed = ctx.run_inline_step(sign, value)
            stamped = ctx.run_inline_step(stamp, value)
            entry = ctx.run_database_step(post_entry, value)
            rejected = ctx.run_database_step(reject_entry, value)
            flaky = ctx.run_database_step(flaky_entry, value)
            bad = ctx.run_database_step(bad_entry, value)
            return perennial.Ok(
                Posted(
                    entry_id=value.entry_id, fee=describe(fee), fx=describe(fx), limits=describe(limits),
                    sign=describe(signed), stamp=describe(stamped), entry=describe(entry), reject=describe(rejected),
                    flaky=describe(flaky), bad=describe(bad),
                )
            )

    else:

        @perennial.durable_function('dur02_post_ledger', version=1, execution=mode.execution, deadline=perennial.RunDeadline.after(WORKFLOW_DEADLINE))
        async def post_ledger(ctx: perennial.AsyncWorkflowContext, value: PostingRef) -> perennial.WorkflowResult[Posted]:
            fee = await ctx.run_inline_step(compute_fee, value)
            fx = await ctx.run_inline_step(quote_fx, value)
            limits = await ctx.run_inline_step(check_limits, value)
            signed = await ctx.run_inline_step(sign, value)
            stamped = await ctx.run_inline_step(stamp, value)
            entry = await ctx.run_database_step(post_entry, value)
            rejected = await ctx.run_database_step(reject_entry, value)
            flaky = await ctx.run_database_step(flaky_entry, value)
            bad = await ctx.run_database_step(bad_entry, value)
            return perennial.Ok(
                Posted(
                    entry_id=value.entry_id, fee=describe(fee), fx=describe(fx), limits=describe(limits),
                    sign=describe(signed), stamp=describe(stamped), entry=describe(entry), reject=describe(rejected),
                    flaky=describe(flaky), bad=describe(bad),
                )
            )

    transfer = _transfer_step(mode)
    book_transfer = _book_transfer(mode, transfer)
    seal = _seal_step(mode)
    seal_entry = _seal_entry(mode, seal)
    definitions = perennial.Definitions(
        tasks=(
            compute_fee, quote_fx, check_limits, sign, stamp, notify, reconcile_step, post_entry, reject_entry, flaky_entry,
            bad_entry, transfer, seal,
        ),
        workflows=(post_ledger, reconcile, book_transfer, seal_entry),
    )
    return Program(
        mode=mode, definitions=definitions, post_ledger=post_ledger, reconcile=reconcile, compute_fee=compute_fee,
        quote_fx=quote_fx, check_limits=check_limits, sign=sign, stamp=stamp, notify=notify,
        reconcile_step=reconcile_step, post_entry=post_entry, reject_entry=reject_entry, flaky_entry=flaky_entry,
        bad_entry=bad_entry, book_transfer=book_transfer, transfer=transfer, seal_entry=seal_entry, seal=seal,
    )


def _worker(name: str) -> perennial.Worker:
    """All three child groups; the shared groups hold connections for database steps; the linger window is `LINGER`."""
    return perennial.Worker(
        name,
        isolated=perennial.IsolatedProcesses(count=ISOLATED_PROCESSES),
        shared_async=perennial.SharedAsyncProcesses(
            count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME,
            database_step_connections=DATABASE_STEP_CONNECTIONS,
        ),
        shared_thread=perennial.SharedThreadProcesses(
            count=1, seats_per_process=SEATS_PER_SHARED_PROCESS, max_drain_time=MAX_DRAIN_TIME,
            database_step_connections=DATABASE_STEP_CONNECTIONS,
        ),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=WAKE_UP_CRASH_LIMIT, linger=LINGER),
        claim_lease=CLAIM_LEASE,
        beat_interval=BEAT_INTERVAL,
        self_stop_after=SELF_STOP_AFTER,
        liveness_margin=LIVENESS_MARGIN,
        shutdown_wait_limit=SHUTDOWN_WAIT_LIMIT,
    )


def _app(mode: Mode) -> perennial.AsyncPerennial:
    return worker_app(program(mode).definitions, _worker(f'dur02-{mode.value}'))


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """`app_<mode>`: the async worker app of a mode (isolated, shared_async, shared_thread)."""
    for mode in Mode:
        if name == f'app_{mode.value}':
            return _app(mode)
    raise AttributeError(name)
