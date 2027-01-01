"""Caller-transaction driver adapters and database-step SQL connections."""

from __future__ import annotations

import asyncio
import importlib
import inspect
import json
import re
import uuid
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any, Final, Literal, Protocol, TypeIs, cast, final

import perennial._core as _core
from perennial._reasons import CallName, PerennialDefect, InvalidCall, InvalidCallCode, ReasonSubject
from perennial.core.run_limit_key import INT64_MAXIMUM, INT64_MINIMUM
from perennial.core.wire_fields import required_field

_DOLLAR_PARAM_RE: Final[re.Pattern[str]] = re.compile(r'\$(\d+)')
# Engine tuning: the number of SQL texts whose driver form stays kept. A text past it is translated again for each call;
# no answer changes, because the driver form depends only on the text.
_SQL_CACHE_LIMIT: Final[int] = 256
_PSYCOPG_SQL_CACHE: Final[dict[str, str]] = {}
# SAFETY: each value is the `sqlalchemy.text` clause of its key; sqlalchemy is an optional dependency, so its type is not imported here.
_SA_TEXT_CACHE: Final[dict[str, object]] = {}
_sa_text_fn: Callable[[str], object] | None = None


def _translate_dollar_to_psycopg(sql: str) -> str:
    """Convert PostgreSQL `$1`, `$2`, ... placeholders to psycopg `%(p1)s`, `%(p2)s` placeholders."""
    escaped = sql.replace('%', '%%')
    return _DOLLAR_PARAM_RE.sub(r'%(p\1)s', escaped)


def _psycopg_sql(sql: str) -> str:
    cached = _PSYCOPG_SQL_CACHE.get(sql)
    if cached is not None:
        return cached
    translated = _translate_dollar_to_psycopg(sql)
    if len(_PSYCOPG_SQL_CACHE) < _SQL_CACHE_LIMIT:
        _PSYCOPG_SQL_CACHE[sql] = translated
    return translated


def _sqlalchemy_text(named_sql: str) -> object:
    global _sa_text_fn
    cached = _SA_TEXT_CACHE.get(named_sql)
    if cached is not None:
        return cached
    if _sa_text_fn is None:
        sa_mod: Any = importlib.import_module('sqlalchemy')
        # SAFETY: `sqlalchemy.text` takes one SQL text and returns its clause.
        _sa_text_fn = cast('Callable[[str], object]', sa_mod.text)
    clause = _sa_text_fn(named_sql)
    if len(_SA_TEXT_CACHE) < _SQL_CACHE_LIMIT:
        _SA_TEXT_CACHE[named_sql] = clause
    return clause


# SAFETY: a database cell has the type that the driver gives; only the types that `isinstance` checks below are looked at.
def _cell_needs_normalize(val: object) -> bool:
    if isinstance(val, datetime) and val.tzinfo is not None:
        return True
    if isinstance(val, list):
        # SAFETY: `isinstance(val, list)` above; each element is inspected recursively.
        return any(_cell_needs_normalize(item) for item in cast('list[object]', val))
    return False


# SAFETY: a database cell has the type that the driver gives; only the types that `isinstance` checks below are converted, every other value is returned unchanged.
def _normalize_cell(val: object) -> object:
    if isinstance(val, datetime) and val.tzinfo is not None:
        return val.astimezone(timezone.utc)
    if isinstance(val, list):
        # SAFETY: `isinstance(val, list)` above; each element goes to `_normalize_cell`, which accepts any object.
        return [_normalize_cell(item) for item in cast('list[object]', val)]
    return val


def _normalize_rows(rows: Sequence[Sequence[object]]) -> Sequence[Sequence[object]]:
    for row in rows:
        for cell in row:
            if _cell_needs_normalize(cell):
                return [[_normalize_cell(c) for c in r] for r in rows]
    return rows


type _ConnectionState = Literal['CONNECTION_OPEN', 'CONNECTION_CLOSED', 'CONNECTION_STATE_UNKNOWN']
"""What a driver says of its connection. `CONNECTION_STATE_UNKNOWN`: it has no closed mark that this library reads."""


# SAFETY: `conn` is the caller connection of any driver; the function reads only its closed mark, and any other form of it is `CONNECTION_STATE_UNKNOWN`.
def _connection_state(conn: object) -> _ConnectionState:
    """What the driver says of its connection: `is_closed()` of asyncpg, `closed` of psycopg."""
    is_closed = getattr(conn, 'is_closed', None)
    if callable(is_closed):
        try:
            closed = is_closed()
        # kein-slop: ignore[no-swallowed-failure] -- a connection that went back to its pool refuses every read: the named state says that its driver told nothing
        except Exception:
            return 'CONNECTION_STATE_UNKNOWN'
    else:
        closed = getattr(conn, 'closed', None)
    if not isinstance(closed, int):
        return 'CONNECTION_STATE_UNKNOWN'
    return 'CONNECTION_CLOSED' if closed else 'CONNECTION_OPEN'


# SAFETY: `conn` is the caller connection of any driver; only `_connection_state` reads it.
def _extract_sqlstate(exc: BaseException, conn: object) -> tuple[str | None, bool]:
    """Extract PostgreSQL SQLSTATE and connection-loss hint from an exception of the driver of `conn`.

    An `InterfaceError` or an `OperationalError` with no SQLSTATE has two causes: the connection is lost, or the driver
    refused the statement (another statement runs on the connection). SQLAlchemy tells which in `connection_invalidated`,
    and a driver connection by its closed mark. With neither, the connection counts as lost.
    An `OSError` is an error of the socket, or the `TimeoutError` that asyncpg raises for a statement that passed its
    `command_timeout`. In both cases the answer of the server did not come."""
    for val in (getattr(exc, 'sqlstate', None), getattr(exc, 'pgcode', None)):
        if isinstance(val, str) and len(val) == 5:
            return val, val.startswith('08')
    orig = getattr(exc, 'orig', None)
    if isinstance(orig, BaseException):
        sqlstate, lost = _extract_sqlstate(orig, conn)
        invalidated = getattr(exc, 'connection_invalidated', None)
        if sqlstate is None and isinstance(invalidated, bool) and not isinstance(orig, OSError):
            return None, invalidated
        return sqlstate, lost
    cls_name = type(exc).__name__.lower()
    if isinstance(exc, OSError) or 'connectiondoesnotexist' in cls_name:
        return None, True
    if 'operationalerror' in cls_name or 'interfaceerror' in cls_name:
        return None, _connection_state(conn) != 'CONNECTION_OPEN'
    return None, False


def _coerce_param(param: tuple[str, object]) -> object:
    """Extract raw Python value from a bridge `(type_name, value)` caller statement parameter."""
    _ty, val = param
    return val


# SAFETY: a driver status has the type that the driver gives; the function reads only `int` and `str` and raises a defect for a status that names no count.
def _extract_affected_from_status(status: object) -> int:
    if isinstance(status, int) and not isinstance(status, bool):
        if status < 0:
            raise PerennialDefect('caller_tx', f'driver fact missing: the command status {status} names no affected row count')
        return status
    if isinstance(status, str):
        parts = status.rsplit(' ', 1)
        if len(parts) == 2 and parts[1].isdigit():
            return int(parts[1])
        raise PerennialDefect('caller_tx', f'driver fact missing: the command status {status!r} names no affected row count')
    raise PerennialDefect('caller_tx', f'driver fact missing: the command status {status!r} names no affected row count')


class _HasExecute(Protocol):
    execute: Callable[..., object]


class _PsycopgConnection(Protocol):
    autocommit: bool

    @property
    def info(self) -> _PsycopgInfo: ...


class _PsycopgInfo(Protocol):
    transaction_status: int


class _AsyncpgConnection(Protocol):
    def is_in_transaction(self) -> bool: ...


type DriverKind = Literal['asyncpg', 'psycopg_sync', 'psycopg_async', 'sqlalchemy_sync', 'sqlalchemy_async', 'generic']


# SAFETY: a caller connection is a connection object of any driver; the driver family is read from the class module and name, and no attribute is used before that.
def _driver_kind(conn: object) -> DriverKind:
    """Identify the database driver family of `conn` without importing optional drivers eagerly."""
    mod = type(conn).__module__
    name = type(conn).__name__
    if mod.startswith('asyncpg'):
        return 'asyncpg'
    if mod.startswith('psycopg'):
        if 'Async' in name:
            return 'psycopg_async'
        return 'psycopg_sync'
    if mod.startswith('sqlalchemy'):
        if 'Async' in name:
            return 'sqlalchemy_async'
        return 'sqlalchemy_sync'
    if hasattr(conn, 'fetch') and hasattr(conn, 'execute'):
        # SAFETY: `hasattr` above proved that `execute` exists; the cast only gives its name a type.
        if inspect.iscoroutinefunction(cast('_HasExecute', conn).execute):
            return 'asyncpg'
    return 'generic'


@final
@dataclass(frozen=True, slots=True)
class TransactionOpen:
    """The connection has an open transaction (or a driver that starts one with the first statement and holds it for the caller)."""


@final
@dataclass(frozen=True, slots=True)
class TransactionNotOpen:
    """The driver says that a statement on this connection would commit at once. `why` names the fact."""

    why: str


@final
@dataclass(frozen=True, slots=True)
class TransactionStateUnknown:
    """The driver of this connection cannot tell reliably. The connection is not checked."""

    driver: str


type TransactionState = TransactionOpen | TransactionNotOpen | TransactionStateUnknown

_PSYCOPG_IDLE_STATUS: Final[int] = 0
"""`psycopg.pq.TransactionStatus.IDLE`: no transaction is open on the connection."""


# SAFETY: `conn` is a connection of psycopg, by the driver kind that the caller of this function read: it has `autocommit` and `info.transaction_status`.
def _state_of_psycopg(conn: object) -> TransactionState:
    # SAFETY: the caller read the driver kind: the module of the connection class is psycopg.
    psycopg_conn = cast('_PsycopgConnection', conn)
    if psycopg_conn.autocommit and int(psycopg_conn.info.transaction_status) == _PSYCOPG_IDLE_STATUS:
        return TransactionNotOpen('the psycopg connection is in autocommit and has no open transaction')
    return TransactionOpen()


# SAFETY: `conn` is a connection of asyncpg, by the driver kind that the caller of this function read: it has `is_in_transaction()`.
def _state_of_asyncpg(conn: object) -> TransactionState:
    # SAFETY: the caller read the driver kind: the module of the connection class is asyncpg.
    if cast('_AsyncpgConnection', conn).is_in_transaction():
        return TransactionOpen()
    return TransactionNotOpen('the asyncpg connection has no open transaction block')


# SAFETY: the driver connection under SQLAlchemy is of any driver; the driver family is read first.
def _driver_has_open_transaction(driver_conn: object) -> bool:
    """Whether the driver under a SQLAlchemy connection says that a transaction is open, for example after a `BEGIN` that
    the caller wrote as text. `False` for a driver that this library does not ask."""
    match _driver_kind(driver_conn):
        case 'psycopg_sync' | 'psycopg_async':
            return isinstance(_state_of_psycopg(driver_conn), TransactionOpen)
        case 'asyncpg':
            return isinstance(_state_of_asyncpg(driver_conn), TransactionOpen)
        case 'sqlalchemy_sync' | 'sqlalchemy_async' | 'generic':
            return False


# SAFETY: `conn` is an object of an async class of SQLAlchemy, by the driver kind that the caller of this function read; its class is checked before a member is used.
def _sync_connection_of(conn: object) -> object:
    """The connection that a started `AsyncConnection` runs its statements on, else `None`."""
    from sqlalchemy.ext.asyncio import AsyncConnection

    return conn.sync_connection if isinstance(conn, AsyncConnection) else None


# SAFETY: `conn` is an object of a class of SQLAlchemy, by the driver kind that the caller of this function read; its class is checked before a member is used.
def _state_of_sqlalchemy(conn: object, kind: DriverKind) -> TransactionState:
    """Without autocommit SQLAlchemy begins a transaction with the first statement and keeps it for the caller. In
    autocommit it begins none, also inside `conn.begin()`."""
    from sqlalchemy.engine import Connection

    sync_conn = _sync_connection_of(conn) if kind == 'sqlalchemy_async' else conn
    if not isinstance(sync_conn, Connection) or sync_conn.closed:
        return TransactionStateUnknown(kind)
    if sync_conn.invalidated:
        # A read of `connection` would open a new connection here.
        return TransactionNotOpen('the SQLAlchemy connection lost its database connection, and its transaction with it')
    pooled = sync_conn.connection
    autocommit = getattr(pooled.dbapi_connection, 'autocommit', None)
    if not isinstance(autocommit, bool):
        return TransactionStateUnknown(kind)
    if autocommit and not _driver_has_open_transaction(pooled.driver_connection):
        return TransactionNotOpen('the SQLAlchemy connection is in autocommit and has no open transaction')
    return TransactionOpen()


# SAFETY: a caller connection is a connection object of any driver; the driver family is read first, and a connection of an unknown family gets `TransactionStateUnknown`.
def transaction_state_of(conn: object) -> TransactionState:
    """The transaction state of a caller connection, asked of the driver. Does no I/O and changes nothing.

    - psycopg (sync and async): not open when the connection is in autocommit and its transaction status is idle.
      Without autocommit the driver starts a transaction with the first statement and keeps it for the caller.
    - asyncpg: not open when `is_in_transaction()` is false (asyncpg commits each statement outside a transaction block).
    - SQLAlchemy (`Connection` and `AsyncConnection`): not open when the connection under it is in autocommit and its
      driver has no open transaction, or when the connection is invalidated.
    - Any other object, an ORM session of SQLAlchemy too: not checked.
    """
    kind = _driver_kind(conn)
    match kind:
        case 'psycopg_sync' | 'psycopg_async':
            return _state_of_psycopg(conn)
        case 'asyncpg':
            return _state_of_asyncpg(conn)
        case 'sqlalchemy_sync' | 'sqlalchemy_async':
            return _state_of_sqlalchemy(conn, kind)
        case 'generic':
            return TransactionStateUnknown(kind)


# SAFETY: a caller connection is a connection object of any driver; it is passed on to `transaction_state_of`, which reads the driver family first.
def refusal_if_transaction_not_open(conn: object, call: CallName) -> InvalidCall[Any] | None:
    """`InvalidCall(CALLER_TRANSACTION_NOT_OPEN)` for a connection that would commit the Perennial write at once, else
    `None`. Nothing is written when it answers: the check is made before the first statement."""
    state = transaction_state_of(conn)
    match state:
        case TransactionNotOpen(why=why):
            return InvalidCall(
                code=InvalidCallCode.CALLER_TRANSACTION_NOT_OPEN,
                field='connection',
                subject=ReasonSubject(call=call, target=None),
                detail=f'{why}: the call would commit at once, and a rollback of the caller could not take it back',
            )
        case TransactionOpen() | TransactionStateUnknown():
            return None


@final
@dataclass(frozen=True, slots=True)
class _Statement:
    """One caller statement, read from the bridge dict. `params` are the raw Python values, without type names."""

    sql: str
    named_sql: str
    params: list[object]
    shape: str


@final
@dataclass(frozen=True, slots=True)
class _AffectedRows:
    """A statement of shape `NO_ROWS` ran and changed `affected` rows."""

    affected: int


@final
@dataclass(frozen=True, slots=True)
class _ReturnedRows:
    """A statement that returns rows ran and gave `rows`, with every timezone-aware datetime in UTC."""

    rows: Sequence[Sequence[object]]


type _StatementOutcome = _AffectedRows | _ReturnedRows


class _AsyncpgDriver(Protocol):
    execute: Callable[..., Awaitable[object]]
    fetch: Callable[..., Awaitable[Sequence[Sequence[object]]]]


class _SyncRowSource(Protocol):
    fetchall: Callable[[], Sequence[Sequence[object]]]


class _AsyncRowSource(Protocol):
    fetchall: Callable[[], Awaitable[Sequence[Sequence[object]]]]


class _PsycopgAsyncDriver(Protocol):
    execute: Callable[..., Awaitable[_AsyncRowSource]]


class _PsycopgSyncDriver(Protocol):
    execute: Callable[..., _SyncRowSource]


class _SqlAlchemyAsyncDriver(Protocol):
    execute: Callable[..., Awaitable[_SyncRowSource]]


class _SqlAlchemySyncDriver(Protocol):
    execute: Callable[..., _SyncRowSource]


class _GenericAsyncDriver(Protocol):
    execute: Callable[..., Awaitable[object]]


class _GenericSyncDriver(Protocol):
    execute: Callable[..., object]


class _MaybeAwaitableRowSource(Protocol):
    fetchall: Callable[[], Sequence[Sequence[object]] | Awaitable[Sequence[Sequence[object]]]]


# SAFETY: the generated stub of `perennial._core` types a bridge statement as `dict[str, object]`; the function reads only the keys `sql`, `named_sql`, `parameters` and `shape`, which `statement_to_py_dict` in bridge/src/caller_tx.rs always sets.
def _read_statement(stmt: dict[str, object]) -> _Statement:
    # SAFETY: `statement_to_py_dict` in bridge/src/caller_tx.rs sets `parameters` to a list of `(type_name, value)` tuples.
    raw_params = cast('list[tuple[str, object]]', stmt['parameters'])
    return _Statement(
        sql=str(stmt['sql']),
        named_sql=str(stmt['named_sql']),
        params=[_coerce_param(p) for p in raw_params],
        shape=str(stmt['shape']),
    )


# SAFETY: the generated stub of `perennial._core` types the driver answer as `dict[str, object]`; the answer has the fixed keys `ok` and `affected` or `rows`.
def _outcome_to_bridge(outcome: _StatementOutcome) -> dict[str, object]:
    match outcome:
        case _AffectedRows(affected=affected):
            return {'ok': True, 'affected': affected}
        case _ReturnedRows(rows=rows):
            return {'ok': True, 'rows': rows}


# SAFETY: the generated stub of `perennial._core` types the driver answer as `dict[str, object]`; the answer has the fixed keys `ok`, `sqlstate`, `lost_connection` and `message`.
def _failure_to_bridge(exc: Exception, conn: object) -> dict[str, object]:
    sqlstate, lost = _extract_sqlstate(exc, conn)
    return {
        'ok': False,
        'sqlstate': sqlstate,
        'lost_connection': lost,
        'message': f'{type(exc).__name__}: {exc}',
    }


# SAFETY: the generated stub of `perennial._core` types the driver runner as `Callable[[dict[str, object]], Awaitable[dict[str, object]]]`; `_read_statement` parses the statement dict and the answer is built by `_outcome_to_bridge` and `_failure_to_bridge`.
def make_async_driver_runner(conn: object) -> AsyncDriverRunner:
    """Build an async statement runner matching `bridge/src/caller_tx.rs` for `conn`."""
    kind = _driver_kind(conn)

    # SAFETY: same bridge signature as `make_async_driver_runner`.
    async def _run(stmt: dict[str, object]) -> dict[str, object]:
        statement = _read_statement(stmt)
        try:
            return _outcome_to_bridge(await _run_async_statement(conn, kind, statement))
        except PerennialDefect:
            raise
        except Exception as exc:
            return _failure_to_bridge(exc, conn)

    return _run


# SAFETY: the generated stub of `perennial._core` types a statement and its answer this way; `_read_statement` parses the statement, and `_outcome_to_bridge` and `_failure_to_bridge` build the answer.
type _BridgeDict = dict[str, object]

type AsyncDriverRunner = Callable[[_BridgeDict], Awaitable[_BridgeDict]]
"""Runs one statement of the core on the connection of a caller, and answers its outcome or its driver failure."""

type _WireReply = tuple[bool, bytes, bytes]


@final
@dataclass(frozen=True, slots=True)
class _HandedStatement:
    """A statement that the core waits for, and the future that takes its answer."""

    statement: _BridgeDict
    answer: asyncio.Future[_BridgeDict]


def _caller_left_answer() -> _BridgeDict:
    """The answer for a statement whose caller left the call, with the keys of `_failure_to_bridge`. The statement did not
    run. The core reads a lost connection, so the call ends with no statement after it."""
    return {
        'ok': False,
        'sqlstate': None,
        'lost_connection': True,
        'message': 'the caller left the call (a cancel or an error); the statement did not run',
    }


@final
class _CallerStatements:
    """The statements that the core hands over for one call, and the caller of the call, which runs them in its task."""

    __slots__ = ('_caller_left', '_handed', '_wake')
    _caller_left: bool
    _handed: deque[_HandedStatement]
    _wake: asyncio.Event

    def __init__(self) -> None:
        self._caller_left = False
        self._handed = deque()
        self._wake = asyncio.Event()

    async def hand_over(self, statement: _BridgeDict) -> _BridgeDict:
        """The driver runner of the core: hands `statement` to the caller and gives its answer. After the caller left,
        the answer is a failure and nothing runs."""
        if self._caller_left:
            return _caller_left_answer()
        handed = _HandedStatement(statement, asyncio.get_running_loop().create_future())
        self._handed.append(handed)
        self._wake.set()
        return await handed.answer

    async def run_until_end(self, call: asyncio.Future[_WireReply], runner: AsyncDriverRunner) -> _WireReply:
        """Run the handed statements with `runner`, in the calling task, until `call` ended; give its reply.

        Raises what `runner` raises, and the cancel of the calling task. Then the caller has left: `call` is
        cancelled, and every statement that waits or comes later gets a failure and does not run.
        """
        call.add_done_callback(lambda _ended: self._wake.set())
        try:
            while not call.done():
                await self._wake.wait()
                self._wake.clear()
                while self._handed:
                    outcome = await runner(self._handed[0].statement)
                    handed = self._handed.popleft()
                    if not handed.answer.done():
                        handed.answer.set_result(outcome)
            return call.result()
        finally:
            self._leave(call)

    def _leave(self, call: asyncio.Future[_WireReply]) -> None:
        self._caller_left = True
        for handed in self._handed:
            if not handed.answer.done():
                handed.answer.set_result(_caller_left_answer())
        self._handed.clear()
        call.cancel()


async def run_in_caller_task(
    runner: AsyncDriverRunner, start_call: Callable[[AsyncDriverRunner], asyncio.Future[_WireReply]]
) -> _WireReply:
    """Run one core call whose statements run on the connection of the caller, and run them here, in the caller's task.

    `start_call` starts the call with the driver runner that the core gives its statements to. The caller owns the
    transaction: when it leaves (a cancel, a timeout), the cancel reaches the driver at the statement that runs, and no
    statement of the call runs after that. So a caller that rolls back rolls back the whole call, and its connection is
    free for other work.
    """
    statements = _CallerStatements()
    return await statements.run_until_end(start_call(statements.hand_over), runner)


# SAFETY: `conn` is the caller connection of any driver; `kind` is `_driver_kind(conn)`, and each arm casts `conn` to the protocol of that driver family.
async def _run_async_statement(conn: object, kind: DriverKind, statement: _Statement) -> _StatementOutcome:
    match kind:
        case 'asyncpg':
            # SAFETY: `kind` is `asyncpg`: `_driver_kind` read the asyncpg module (or `fetch` and a coroutine `execute`) from `conn`.
            return await _exec_asyncpg(cast('_AsyncpgDriver', conn), statement)
        case 'psycopg_async':
            # SAFETY: `kind` is `psycopg_async`: `_driver_kind` read the psycopg module and an `Async` class name from `conn`.
            return await _exec_psycopg_async(cast('_PsycopgAsyncDriver', conn), statement)
        case 'sqlalchemy_async':
            # SAFETY: `kind` is `sqlalchemy_async`: `_driver_kind` read the sqlalchemy module and an `Async` class name from `conn`.
            return await _exec_sqlalchemy_async(cast('_SqlAlchemyAsyncDriver', conn), statement)
        case 'psycopg_sync' | 'sqlalchemy_sync' | 'generic':
            # SAFETY: the runner is for an async caller; a connection without a known async family has the public form `AsyncDbConnection`: an `execute(query, params)` that is awaited.
            return await _exec_generic_async(cast('_GenericAsyncDriver', conn), statement)


# SAFETY: the generated stub of `perennial._core` types the driver runner as `Callable[[dict[str, object]], dict[str, object]]`; `_read_statement` parses the statement dict and the answer is built by `_outcome_to_bridge` and `_failure_to_bridge`.
def make_blocking_driver_runner(conn: object) -> Callable[[dict[str, object]], dict[str, object]]:
    """Build a synchronous statement runner matching `bridge/src/caller_tx.rs` for `conn`."""
    kind = _driver_kind(conn)

    # SAFETY: same bridge signature as `make_blocking_driver_runner`.
    def _run(stmt: dict[str, object]) -> dict[str, object]:
        statement = _read_statement(stmt)
        try:
            return _outcome_to_bridge(_run_blocking_statement(conn, kind, statement))
        except PerennialDefect:
            raise
        except Exception as exc:
            return _failure_to_bridge(exc, conn)

    return _run


# SAFETY: `conn` is the caller connection of any driver; `kind` is `_driver_kind(conn)`, and each arm casts `conn` to the protocol of that driver family.
def _run_blocking_statement(conn: object, kind: DriverKind, statement: _Statement) -> _StatementOutcome:
    match kind:
        case 'psycopg_sync':
            # SAFETY: `kind` is `psycopg_sync`: `_driver_kind` read the psycopg module and a class name without `Async` from `conn`.
            return _exec_psycopg_sync(cast('_PsycopgSyncDriver', conn), statement)
        case 'sqlalchemy_sync':
            # SAFETY: `kind` is `sqlalchemy_sync`: `_driver_kind` read the sqlalchemy module and a class name without `Async` from `conn`.
            return _exec_sqlalchemy_sync(cast('_SqlAlchemySyncDriver', conn), statement)
        case 'asyncpg' | 'psycopg_async' | 'sqlalchemy_async' | 'generic':
            # SAFETY: the runner is for a blocking caller; any other connection has the public form `DbConnection`: a blocking `execute(query, params)`.
            return _exec_generic_sync(cast('_GenericSyncDriver', conn), statement)


# SAFETY: a driver `rowcount` has the type that the driver gives; the function counts it only when `isinstance` says it is an `int`, and uses 0 for any other value.
async def _exec_asyncpg(conn: _AsyncpgDriver, statement: _Statement) -> _StatementOutcome:
    if statement.shape == 'NO_ROWS':
        status = await conn.execute(statement.sql, *statement.params)
        return _AffectedRows(_extract_affected_from_status(status))
    records = await conn.fetch(statement.sql, *statement.params)
    return _ReturnedRows(_normalize_rows(records))


async def _exec_psycopg_async(conn: _PsycopgAsyncDriver, statement: _Statement) -> _StatementOutcome:
    pg_sql = _psycopg_sql(statement.sql)
    bind_map = {f'p{idx + 1}': val for idx, val in enumerate(statement.params)}
    cur = await conn.execute(pg_sql, bind_map)
    if statement.shape == 'NO_ROWS':
        return _AffectedRows(_generic_rowcount(cur))
    return _ReturnedRows(_normalize_rows(await cur.fetchall()))


def _exec_psycopg_sync(conn: _PsycopgSyncDriver, statement: _Statement) -> _StatementOutcome:
    pg_sql = _psycopg_sql(statement.sql)
    bind_map = {f'p{idx + 1}': val for idx, val in enumerate(statement.params)}
    cur = conn.execute(pg_sql, bind_map)
    if statement.shape == 'NO_ROWS':
        return _AffectedRows(_generic_rowcount(cur))
    return _ReturnedRows(_normalize_rows(cur.fetchall()))


async def _exec_sqlalchemy_async(conn: _SqlAlchemyAsyncDriver, statement: _Statement) -> _StatementOutcome:
    clause = _sqlalchemy_text(statement.named_sql)
    bind_map = {f'p{idx + 1}': val for idx, val in enumerate(statement.params)}
    res = await conn.execute(clause, bind_map)
    if statement.shape == 'NO_ROWS':
        return _AffectedRows(_generic_rowcount(res))
    return _ReturnedRows(_normalize_rows(res.fetchall()))


def _exec_sqlalchemy_sync(conn: _SqlAlchemySyncDriver, statement: _Statement) -> _StatementOutcome:
    clause = _sqlalchemy_text(statement.named_sql)
    bind_map = {f'p{idx + 1}': val for idx, val in enumerate(statement.params)}
    res = conn.execute(clause, bind_map)
    if statement.shape == 'NO_ROWS':
        return _AffectedRows(_generic_rowcount(res))
    return _ReturnedRows(_normalize_rows(res.fetchall()))


# SAFETY: `res` is the result object of a DB-API driver of the caller, of any class; the function reads its `rowcount` and refuses a result without a non-negative integer one with `PerennialDefect`.
def _generic_rowcount(res: object) -> int:
    """The affected-row count of the result of a statement: its DB-API `rowcount`. A result with no non-negative integer
    `rowcount` (for example `-1`, which means the driver cannot tell) is a defect of the driver adapter."""
    rowcount = getattr(res, 'rowcount', None)
    if not isinstance(rowcount, int) or isinstance(rowcount, bool):
        raise PerennialDefect('caller_tx', f'driver fact missing: the result of type {type(res).__name__} has no integer rowcount')
    if rowcount < 0:
        raise PerennialDefect(
            'caller_tx',
            f'driver fact missing: the result of type {type(res).__name__} has rowcount {rowcount} and cannot tell its affected rows',
        )
    return rowcount


async def _exec_generic_async(conn: _GenericAsyncDriver, statement: _Statement) -> _StatementOutcome:
    res = await conn.execute(statement.sql, statement.params)
    if statement.shape == 'NO_ROWS':
        if isinstance(res, str):
            return _AffectedRows(_extract_affected_from_status(res))
        return _AffectedRows(_generic_rowcount(res))
    if hasattr(res, 'fetchall'):
        # SAFETY: `hasattr(res, 'fetchall')` above; the result of a generic driver may give its rows directly or as an awaitable, which is handled below.
        fetched = cast('_MaybeAwaitableRowSource', res).fetchall()
        rows = await fetched if inspect.isawaitable(fetched) else fetched
        return _ReturnedRows(_normalize_rows(rows))
    if isinstance(res, list):
        # SAFETY: `isinstance(res, list)` above; a generic driver that returns a list gives one sequence per row, and `_normalize_rows` iterates each row.
        return _ReturnedRows(_normalize_rows(cast('list[Sequence[object]]', res)))
    raise PerennialDefect('caller_tx', f'driver fact missing: a statement result of type {type(res).__name__} has no rows, no list and no row count to read')


def _exec_generic_sync(conn: _GenericSyncDriver, statement: _Statement) -> _StatementOutcome:
    res = conn.execute(statement.sql, statement.params)
    if statement.shape == 'NO_ROWS':
        if isinstance(res, str):
            return _AffectedRows(_extract_affected_from_status(res))
        return _AffectedRows(_generic_rowcount(res))
    if hasattr(res, 'fetchall'):
        # SAFETY: `hasattr(res, 'fetchall')` above; the generic sync result gives its rows directly.
        rows = cast('_SyncRowSource', res).fetchall()
        return _ReturnedRows(_normalize_rows(rows))
    if isinstance(res, list):
        # SAFETY: `isinstance(res, list)` above; a generic driver that returns a list gives one sequence per row, and `_normalize_rows` iterates each row.
        return _ReturnedRows(_normalize_rows(cast('list[Sequence[object]]', res)))
    raise PerennialDefect('caller_tx', f'driver fact missing: a statement result of type {type(res).__name__} has no rows, no list and no row count to read')


# --- Database-step SQL connections over CoreStepTx


@final
@dataclass(frozen=True, slots=True)
class StatementAnswer:
    """What a statement of a database step answers. `rows`: each row holds its values in column order; a statement with no
    result set answers no row. `row_count`: the rows that the command read or wrote, also when it answers none of them
    (`UPDATE` with no `RETURNING`); `None`: the command has no count (`CREATE TABLE`, `SET`)."""

    rows: tuple[tuple[object, ...], ...]
    row_count: int | None


class StatementRefusalCode(StrEnum):
    """The rules of Perennial for a statement of a database step."""
    NO_OPEN_STEP = 'NO_OPEN_STEP'
    """The body of the step has ended. The statement did not run."""
    TRANSACTION_CONTROL = 'TRANSACTION_CONTROL'
    """The statement starts with a word that controls the transaction (`COMMIT`, `ROLLBACK`, `SAVEPOINT`). It did not run."""
    TRANSACTION_ABORTED = 'TRANSACTION_ABORTED'
    """An earlier statement of the transaction failed, or an earlier call in it was refused, so the transaction can only
    roll back. The statement did not run."""
    STEP_TIMEOUT_PASSED = 'STEP_TIMEOUT_PASSED'
    """The `timeout` of the step passed before the statement. It did not run, and the attempt ends with `TASK_TIMEOUT`."""
    WAKE_UP_STOPPED = 'WAKE_UP_STOPPED'
    """The wake-up that runs the step passed its time limit, or its worker stopped it. The statement did not run. The next
    wake-up runs the body again, and this uses no attempt."""
    WORKFLOW_RUN_ENDING = 'WORKFLOW_RUN_ENDING'
    """The run ends with its running steps (a cancel, a fail or its deadline). The statement did not run."""
    ANSWER_TOO_LARGE = 'ANSWER_TOO_LARGE'
    """The statement ran and answered more than 10,000 rows."""
    COLUMN_TYPE_NOT_SUPPORTED = 'COLUMN_TYPE_NOT_SUPPORTED'
    """The statement ran and answered a column of a type that no value holds. Cast the column in the statement
    (`ids::text`)."""
    PARAMETER_REFUSED = 'PARAMETER_REFUSED'
    """A parameter has a type or a value that no statement takes. The statement did not run."""
    TIME_ZONE_MISSING = 'TIME_ZONE_MISSING'
    """A `datetime` parameter has no time zone. The statement did not run."""


@final
@dataclass(frozen=True, slots=True)
class StatementRefusedByDatabase:
    """The database refused the statement. The transaction of the step can only roll back. `sqlstate`: the SQLSTATE that the
    database gave."""

    sqlstate: str


@final
@dataclass(frozen=True, slots=True)
class StatementConnectionLost:
    """The connection of the step was lost. Nothing of the transaction of the step
    commits, whatever the body does next. The step is not recorded and uses no attempt of its retry policy: the next
    wake-up runs its body again."""


@final
@dataclass(frozen=True, slots=True)
class StatementRefusedByEngine:
    """Perennial refused the statement, or the answer of a statement that ran. `code`: the rule that it broke."""

    code: StatementRefusalCode


type StatementFailureCause = StatementRefusedByDatabase | StatementConnectionLost | StatementRefusedByEngine
"""Why a statement of a database step failed."""


@final
class DatabaseStatementFailed(Exception):
    """A statement of a database step that the database or Perennial refused, or that a lost connection ended. `execute` of
    the step connection raises it. `cause` says which of the three it is."""

    cause: StatementFailureCause

    def __init__(self, message: str, cause: StatementFailureCause) -> None:
        super().__init__(message)
        self.cause = cause


def _refused_statement(message: str, code: StatementRefusalCode) -> DatabaseStatementFailed:
    return DatabaseStatementFailed(f'{code.value}: {message}', StatementRefusedByEngine(code))


# SAFETY: a parameter of a database step is a user value of any type; the function maps it with `isinstance` checks to one wire type and raises `DatabaseStatementFailed` with its code for a value that has none.
def _encode_step_param(val: object) -> tuple[str, object]:
    if val is None:
        return ('NULL', None)
    if isinstance(val, bool):
        return ('BOOL', val)
    if isinstance(val, int):
        if not INT64_MINIMUM <= val <= INT64_MAXIMUM:
            raise _refused_statement(
                f'an integer parameter has {val.bit_length()} bits; a parameter of a database step is a 64-bit integer',
                StatementRefusalCode.PARAMETER_REFUSED,
            )
        return ('INT64', val)
    if isinstance(val, float):
        return ('FLOAT64', val)
    if isinstance(val, str):
        return ('TEXT', val)
    if isinstance(val, bytes):
        return ('BYTES', val)
    if isinstance(val, uuid.UUID):
        return ('UUID', val)
    if isinstance(val, datetime):
        if val.tzinfo is None or val.utcoffset() is None:
            raise _refused_statement('a timestamp parameter must have a time zone', StatementRefusalCode.TIME_ZONE_MISSING)
        return ('TIMESTAMP', val.astimezone(timezone.utc))
    if isinstance(val, (dict, list)):
        try:
            return ('JSON', json.dumps(val, separators=(',', ':'), allow_nan=False))
        # A value nested deeper than `json.dumps` can walk raises `RecursionError`: it is the same refusal.
        except (TypeError, ValueError, RecursionError) as err:
            raise _refused_statement(f'the JSON parameter cannot be encoded: {err}', StatementRefusalCode.PARAMETER_REFUSED) from err
    raise _refused_statement(f'a parameter has the type {type(val).__name__}', StatementRefusalCode.PARAMETER_REFUSED)


# SAFETY: a cell of a database step answer comes from the core as a decoded value of any wire type; only the `('JSON', text)` pair is decoded, every other cell is returned unchanged.
def _decode_step_cell(cell: object) -> object:
    return json.loads(cell[1]) if _is_json_step_cell(cell) else cell


# SAFETY: a cell of a database step answer comes from the core as a decoded value of any wire type; only a tuple is looked at.
def _is_json_step_cell(cell: object) -> TypeIs[tuple[str, str]]:
    """Whether `cell` is the `('JSON', text)` pair of a JSON value."""
    if isinstance(cell, tuple):
        # SAFETY: `isinstance(cell, tuple)` above; the elements are only compared and type-checked.
        tup = cast('tuple[object, ...]', cell)
        return len(tup) == 2 and tup[0] == 'JSON' and isinstance(tup[1], str)
    return False


# SAFETY: the generated stub of `perennial._core` types the step outcome as `dict[str, object]`; the function reads the keys `kind`, `rows`, `sqlstate`, `message` and `refusal` and checks each value's kind before use.
def _unwrap_step_outcome(outcome: dict[str, object]) -> StatementAnswer:
    kind = required_field(outcome, 'kind', 'database_step.outcome')
    match kind:
        case 'ROWS':
            # SAFETY: `step_rows_to_py_with_flag` in bridge/src/durable_context.rs sets `rows` to a tuple of cell tuples when `kind` is `ROWS` (unit mocks may pass lists).
            raw_rows = required_field(outcome, 'rows', 'database_step.outcome')
            row_count = outcome.get('row_count')
            if row_count is not None and not isinstance(row_count, int):
                raise PerennialDefect('database_step.outcome', f'core fact broken: the row count is {row_count!r}, not a number')
            if isinstance(raw_rows, tuple):
                # SAFETY: `step_rows_to_py_with_flag` builds `tuple[tuple[object, ...], ...]`; when `has_json` is False no cell needs JSON decoding.
                tuple_rows = cast('tuple[tuple[object, ...], ...]', raw_rows)
                if outcome.get('has_json') is False:
                    return StatementAnswer(tuple_rows, row_count)
                has_json_cell = any(_is_json_step_cell(c) for row in tuple_rows for c in row)
                if not has_json_cell:
                    return StatementAnswer(tuple_rows, row_count)
                return StatementAnswer(tuple(tuple(_decode_step_cell(c) for c in row) for row in tuple_rows), row_count)
            # SAFETY: fallback for callers/mocks passing a sequence of row sequences.
            seq_rows = cast('Sequence[Sequence[object]]', raw_rows)
            return StatementAnswer(tuple(tuple(_decode_step_cell(c) for c in row) for row in seq_rows), row_count)
        case 'FAILED':
            msg_value = required_field(outcome, 'message', 'database_step.outcome')
            if not isinstance(msg_value, str):
                raise PerennialDefect('database_step.outcome', f'core fact broken: the failure message is {msg_value!r}, not text')
            failure = required_field(outcome, 'failure', 'database_step.outcome')
            match failure:
                case 'SERVER_REFUSED':
                    sqlstate = required_field(outcome, 'sqlstate', 'database_step.outcome')
                    if not isinstance(sqlstate, str):
                        raise PerennialDefect('database_step.outcome', f'core fact broken: the SQLSTATE is {sqlstate!r}, not text')
                    raise DatabaseStatementFailed(f'{sqlstate}: {msg_value}', StatementRefusedByDatabase(sqlstate))
                case 'NOT_SENT' | 'OUTCOME_UNKNOWN':
                    raise DatabaseStatementFailed(msg_value, StatementConnectionLost())
                case other:
                    raise PerennialDefect('database_step.outcome', f'core fact broken: the step failure {other!r} is unknown')
        case 'REFUSED':
            refusal_value = required_field(outcome, 'refusal', 'database_step.outcome')
            msg_value = required_field(outcome, 'message', 'database_step.outcome')
            if not isinstance(refusal_value, str):
                raise PerennialDefect('database_step.outcome', f'core fact broken: the refusal code is {refusal_value!r}, not text')
            if not isinstance(msg_value, str):
                raise PerennialDefect('database_step.outcome', f'core fact broken: the refusal message is {msg_value!r}, not text')
            raise _refused_statement(msg_value, StatementRefusalCode(refusal_value))
        case other:
            raise PerennialDefect(
                'database_step.outcome', f'core fact broken: the step outcome kind {other!r} is neither ROWS, FAILED nor REFUSED'
            )


@final
class StepWork:
    """The statements and the calls that an `async def` body of a database step gives to the core.

    Each one that the body started is a part of the step, also when the body did not await it or was cancelled in it: the
    core ends the step when the body ends, so `end` waits for them before that. One that starts after `end` is refused.
    """

    __slots__ = ('_open', '_running', '_tx')
    _open: bool
    _running: set[asyncio.Future[Any]]
    _tx: _core.CoreStepTx

    def __init__(self, tx: _core.CoreStepTx) -> None:
        self._open = True
        self._running = set()
        self._tx = tx

    async def execute_statement(self, query: str, params: list[tuple[str, object]]) -> _BridgeDict:
        """Runs one statement in the transaction of the step. The outcome after the end of the body is a refusal with the
        code `NO_OPEN_STEP`, as the core gives it."""
        if not self._open:
            return {'kind': 'REFUSED', 'refusal': 'NO_OPEN_STEP', 'message': 'no database step is open with this transaction'}
        return await self._run(self._tx.execute_statement_async(query, params))

    async def run_caller_wire(self, meta: bytes, values: bytes) -> _WireReply:
        """Runs one call of the transaction object in the transaction of the step. A call after the end of the body is a
        defect, as it is in the core."""
        if not self._open:
            raise PerennialDefect('DatabaseStepTask.tx', 'no open database step transaction')
        return await self._run(self._tx.run_caller_wire_async(meta, values))

    async def end(self) -> None:
        """Waits for the work that the body started. The time limit of the step bounds each statement, and so this wait."""
        # A coroutine that the body gave to a task starts in the next turn of the loop.
        await asyncio.sleep(0)
        self._open = False
        while self._running:
            await asyncio.wait(self._running)

    async def _run[T](self, work: asyncio.Future[T]) -> T:
        self._running.add(work)
        work.add_done_callback(self._running.discard)
        # A cancel of the task that waits here does not end the work: the core runs it to its end.
        return await asyncio.shield(work)


@final
class AsyncStepConnection:
    """The connection of an `async def` body of a database step: its statements run in the transaction of the step, which
    commits or rolls back with the step. A statement that controls the transaction (`COMMIT`, `ROLLBACK`, `SAVEPOINT`) is
    refused. A parameter is `None`, a `bool`, an `int`, a `float`, a `str`, a `bytes`, a `UUID`, a `datetime` with a time
    zone, or a `dict` or `list` (as `jsonb`). An answered value has one of these types: cast a column of another type in
    the statement (`ids::text`). One statement answers at most 10,000 rows."""

    __slots__ = ('_work',)
    _work: StepWork

    def __init__(self, work: StepWork) -> None:
        self._work = work

    async def execute(self, query: str, params: Sequence[object], /) -> StatementAnswer:
        """Runs one statement and answers its rows and the row count of its command."""
        encoded = [_encode_step_param(p) for p in params]
        return _unwrap_step_outcome(await self._work.execute_statement(query, encoded))


@final
class StepConnection:
    """The connection of a `def` body of a database step, as `AsyncStepConnection` for an `async def` body."""

    __slots__ = ('_tx',)
    _tx: _core.CoreStepTx

    def __init__(self, tx: _core.CoreStepTx) -> None:
        self._tx = tx

    def execute(self, query: str, params: Sequence[object], /) -> StatementAnswer:
        """Runs one statement and answers its rows and the row count of its command."""
        encoded = [_encode_step_param(p) for p in params]
        outcome = self._tx.execute_statement_blocking(query, encoded)
        return _unwrap_step_outcome(outcome)
