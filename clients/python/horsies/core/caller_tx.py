"""Caller-transaction driver adapters and database-step SQL connections."""

from __future__ import annotations

import importlib
import inspect
import json
import re
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Final, cast, final

import horsies._core as _core
from horsies._reasons import CallName, HorsiesDefect, InvalidCall, InvalidCallCode, ReasonSubject
from horsies.core.wire_fields import required_field

_DOLLAR_PARAM_RE: Final[re.Pattern[str]] = re.compile(r'\$(\d+)')


def _translate_dollar_to_psycopg(sql: str) -> str:
    """Convert PostgreSQL `$1`, `$2`, ... placeholders to psycopg `%(p1)s`, `%(p2)s` placeholders."""
    escaped = sql.replace('%', '%%')
    return _DOLLAR_PARAM_RE.sub(r'%(p\1)s', escaped)


def _normalize_cell(val: object) -> object:
    if isinstance(val, datetime) and val.tzinfo is not None:
        return val.astimezone(timezone.utc)
    if isinstance(val, list):
        return [_normalize_cell(item) for item in cast('list[object]', val)]
    return val


def _normalize_rows(rows: Sequence[Sequence[object]]) -> list[list[object]]:
    return [[_normalize_cell(cell) for cell in row] for row in rows]


def _extract_sqlstate(exc: BaseException) -> tuple[str | None, bool]:
    """Extract PostgreSQL SQLSTATE and connection-loss hint from a driver exception."""
    for attr in ('sqlstate', 'pgcode'):
        val = getattr(exc, attr, None)
        if isinstance(val, str) and len(val) == 5:
            return val, val.startswith('08')
    orig = getattr(exc, 'orig', None)
    if isinstance(orig, BaseException):
        return _extract_sqlstate(orig)
    cls_name = type(exc).__name__.lower()
    lost = any(tok in cls_name for tok in ('connectiondoesnotexist', 'operationalerror', 'interfaceerror', 'brokenpipe', 'connectionreset'))
    return None, lost


def _coerce_param(param: tuple[str, object]) -> object:
    """Extract raw Python value from a bridge `(type_name, value)` caller statement parameter."""
    _ty, val = param
    return val


def _extract_affected_from_status(status: object) -> int:
    if isinstance(status, int):
        return max(0, status)
    if isinstance(status, str):
        parts = status.rsplit(' ', 1)
        if len(parts) == 2 and parts[1].isdigit():
            return int(parts[1])
    return 0


def _driver_kind(conn: object) -> str:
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
        if inspect.iscoroutinefunction(getattr(conn, 'execute')):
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


def transaction_state_of(conn: object) -> TransactionState:
    """The transaction state of a caller connection, asked of the driver. Does no I/O and changes nothing.

    - psycopg (sync and async): not open when the connection is in autocommit and its transaction status is idle.
      Without autocommit the driver starts a transaction with the first statement and keeps it for the caller.
    - asyncpg: not open when `is_in_transaction()` is false (asyncpg commits each statement outside a transaction block).
    - SQLAlchemy: the connection begins a transaction itself with the first statement, so a closed transaction does
      not tell autocommit from not yet begun. Not checked.
    - Any other connection: not checked.
    """
    kind = _driver_kind(conn)
    if kind in ('psycopg_sync', 'psycopg_async'):
        autocommit = bool(getattr(conn, 'autocommit'))
        status = int(getattr(getattr(conn, 'info'), 'transaction_status'))
        if autocommit and status == _PSYCOPG_IDLE_STATUS:
            return TransactionNotOpen('the psycopg connection is in autocommit and has no open transaction')
        return TransactionOpen()
    if kind == 'asyncpg':
        if getattr(conn, 'is_in_transaction')():
            return TransactionOpen()
        return TransactionNotOpen('the asyncpg connection has no open transaction block')
    return TransactionStateUnknown(kind)


def refusal_if_transaction_not_open(conn: object, call: CallName) -> InvalidCall[Any] | None:
    """`InvalidCall(CALLER_TRANSACTION_NOT_OPEN)` for a connection that would commit the horsies write at once, else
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


def make_async_driver_runner(conn: object) -> Callable[[dict[str, object]], Awaitable[dict[str, object]]]:
    """Build an async statement runner matching `bridge/src/caller_tx.rs` for `conn`."""
    kind = _driver_kind(conn)

    async def _run(stmt: dict[str, object]) -> dict[str, object]:
        sql = str(stmt['sql'])
        named_sql = str(stmt['named_sql'])
        raw_params = cast('list[tuple[str, object]]', stmt['parameters'])
        params = [_coerce_param(p) for p in raw_params]
        shape = str(stmt['shape'])
        try:
            if kind == 'asyncpg':
                return await _exec_asyncpg(conn, sql, params, shape)
            if kind == 'psycopg_async':
                return await _exec_psycopg_async(conn, sql, params, shape)
            if kind == 'sqlalchemy_async':
                return await _exec_sqlalchemy_async(conn, named_sql, params, shape)
            return await _exec_generic_async(conn, sql, params, shape)
        except BaseException as exc:
            if isinstance(exc, (KeyboardInterrupt, SystemExit, HorsiesDefect)):
                raise
            sqlstate, lost = _extract_sqlstate(exc)
            return {
                'ok': False,
                'sqlstate': sqlstate,
                'lost_connection': lost,
                'message': f'{type(exc).__name__}: {exc}',
            }

    return _run


def make_blocking_driver_runner(conn: object) -> Callable[[dict[str, object]], dict[str, object]]:
    """Build a synchronous statement runner matching `bridge/src/caller_tx.rs` for `conn`."""
    kind = _driver_kind(conn)

    def _run(stmt: dict[str, object]) -> dict[str, object]:
        sql = str(stmt['sql'])
        named_sql = str(stmt['named_sql'])
        raw_params = cast('list[tuple[str, object]]', stmt['parameters'])
        params = [_coerce_param(p) for p in raw_params]
        shape = str(stmt['shape'])
        try:
            if kind == 'psycopg_sync':
                return _exec_psycopg_sync(conn, sql, params, shape)
            if kind == 'sqlalchemy_sync':
                return _exec_sqlalchemy_sync(conn, named_sql, params, shape)
            return _exec_generic_sync(conn, sql, params, shape)
        except BaseException as exc:
            if isinstance(exc, (KeyboardInterrupt, SystemExit, HorsiesDefect)):
                raise
            sqlstate, lost = _extract_sqlstate(exc)
            return {
                'ok': False,
                'sqlstate': sqlstate,
                'lost_connection': lost,
                'message': f'{type(exc).__name__}: {exc}',
            }

    return _run


async def _exec_asyncpg(
    conn: Any, sql: str, params: list[object], shape: str
) -> dict[str, object]:
    if shape == 'NO_ROWS':
        status = await conn.execute(sql, *params)
        return {'ok': True, 'affected': _extract_affected_from_status(status)}
    records = await conn.fetch(sql, *params)
    return {'ok': True, 'rows': _normalize_rows(records)}


async def _exec_psycopg_async(
    conn: Any, sql: str, params: list[object], shape: str
) -> dict[str, object]:
    pg_sql = _translate_dollar_to_psycopg(sql)
    bind_map = {f'p{idx + 1}': val for idx, val in enumerate(params)}
    cur = await conn.execute(pg_sql, bind_map)
    if shape == 'NO_ROWS':
        return {'ok': True, 'affected': max(0, int(cur.rowcount))}
    rows = await cur.fetchall()
    return {'ok': True, 'rows': _normalize_rows(rows)}


def _exec_psycopg_sync(
    conn: Any, sql: str, params: list[object], shape: str
) -> dict[str, object]:
    pg_sql = _translate_dollar_to_psycopg(sql)
    bind_map = {f'p{idx + 1}': val for idx, val in enumerate(params)}
    cur = conn.execute(pg_sql, bind_map)
    if shape == 'NO_ROWS':
        return {'ok': True, 'affected': max(0, int(cur.rowcount))}
    rows = cur.fetchall()
    return {'ok': True, 'rows': _normalize_rows(rows)}


async def _exec_sqlalchemy_async(
    conn: Any, named_sql: str, params: list[object], shape: str
) -> dict[str, object]:
    sa_mod: Any = importlib.import_module('sqlalchemy')
    sa_text: Any = sa_mod.text
    bind_map = {f'p{idx + 1}': val for idx, val in enumerate(params)}
    res = await conn.execute(sa_text(named_sql), bind_map)
    if shape == 'NO_ROWS':
        return {'ok': True, 'affected': max(0, int(res.rowcount))}
    return {'ok': True, 'rows': _normalize_rows(res.fetchall())}


def _exec_sqlalchemy_sync(
    conn: Any, named_sql: str, params: list[object], shape: str
) -> dict[str, object]:
    sa_mod: Any = importlib.import_module('sqlalchemy')
    sa_text: Any = sa_mod.text
    bind_map = {f'p{idx + 1}': val for idx, val in enumerate(params)}
    res = conn.execute(sa_text(named_sql), bind_map)
    if shape == 'NO_ROWS':
        return {'ok': True, 'affected': max(0, int(res.rowcount))}
    return {'ok': True, 'rows': _normalize_rows(res.fetchall())}


def _generic_rowcount(res: object) -> int:
    """The affected-row count of the result of a statement of an unknown driver. The DB-API `rowcount` is -1 when the
    driver cannot tell; that reads as 0 rows. A result with no integer `rowcount` is a defect of the driver adapter."""
    rowcount = getattr(res, 'rowcount', None)
    if not isinstance(rowcount, int) or isinstance(rowcount, bool):
        raise HorsiesDefect('caller_tx', f'driver fact missing: the result of type {type(res).__name__} has no integer rowcount')
    return max(0, rowcount)


async def _exec_generic_async(
    conn: Any, sql: str, params: list[object], shape: str
) -> dict[str, object]:
    res = await conn.execute(sql, *params)
    if shape == 'NO_ROWS':
        if isinstance(res, str):
            return {'ok': True, 'affected': _extract_affected_from_status(res)}
        return {'ok': True, 'affected': _generic_rowcount(res)}
    if hasattr(res, 'fetchall'):
        fetched = res.fetchall()
        rows = await fetched if inspect.isawaitable(fetched) else fetched
        return {'ok': True, 'rows': _normalize_rows(rows)}
    if isinstance(res, list):
        return {'ok': True, 'rows': _normalize_rows(cast('list[Sequence[object]]', res))}
    raise HorsiesDefect('caller_tx', f'driver fact missing: a statement result of type {type(res).__name__} has no rows, no list and no row count to read')


def _exec_generic_sync(
    conn: Any, sql: str, params: list[object], shape: str
) -> dict[str, object]:
    res = conn.execute(sql, *params)
    if shape == 'NO_ROWS':
        if isinstance(res, str):
            return {'ok': True, 'affected': _extract_affected_from_status(res)}
        return {'ok': True, 'affected': _generic_rowcount(res)}
    if hasattr(res, 'fetchall'):
        rows = res.fetchall()
        return {'ok': True, 'rows': _normalize_rows(rows)}
    if isinstance(res, list):
        return {'ok': True, 'rows': _normalize_rows(cast('list[Sequence[object]]', res))}
    raise HorsiesDefect('caller_tx', f'driver fact missing: a statement result of type {type(res).__name__} has no rows, no list and no row count to read')


# --- Database-step SQL connections over CoreStepTx


def _encode_step_param(val: object) -> tuple[str, object]:
    if val is None:
        return ('NULL', None)
    if isinstance(val, bool):
        return ('BOOL', val)
    if isinstance(val, int):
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
            raise ValueError('database step timestamp parameter must be timezone-aware')
        return ('TIMESTAMP', val.astimezone(timezone.utc))
    if isinstance(val, (dict, list)):
        return ('JSON', json.dumps(val, separators=(',', ':'), allow_nan=False))
    raise TypeError(f'unsupported database step parameter type {type(val).__name__}')


def _decode_step_cell(cell: object) -> object:
    if isinstance(cell, tuple):
        tup = cast('tuple[object, ...]', cell)
        if len(tup) == 2 and tup[0] == 'JSON' and isinstance(tup[1], str):
            return json.loads(tup[1])
        return tup
    return cell


def _unwrap_step_outcome(outcome: dict[str, object]) -> list[tuple[object, ...]]:
    kind = str(required_field(outcome, 'kind', 'database_step.outcome'))
    if kind == 'ROWS':
        raw_rows = cast('list[list[object]]', required_field(outcome, 'rows', 'database_step.outcome'))
        return [tuple(_decode_step_cell(c) for c in row) for row in raw_rows]
    msg = str(required_field(outcome, 'message', 'database_step.outcome'))
    if kind == 'FAILED':
        sqlstate = outcome.get('sqlstate')
        err = RuntimeError(f'{sqlstate}: {msg}' if sqlstate else msg)
        if isinstance(sqlstate, str):
            setattr(err, 'sqlstate', sqlstate)
        raise err
    refusal = required_field(outcome, 'refusal', 'database_step.outcome')
    raise RuntimeError(f'{refusal}: {msg}')


class StepDbError(RuntimeError):
    """Error raised when a SQL statement inside a database step fails or is refused."""


class AsyncStepConnection:
    """Async `AsyncDbConnection` adapter backed by `CoreStepTx` for `DatabaseStepTask` bodies."""

    __slots__ = ('_tx',)
    _tx: _core.CoreStepTx

    def __init__(self, tx: _core.CoreStepTx) -> None:
        self._tx = tx

    async def execute(self, query: str, params: Sequence[object], /) -> list[tuple[object, ...]]:
        encoded = [_encode_step_param(p) for p in params]
        outcome = await self._tx.execute_statement_async(query, encoded)
        return _unwrap_step_outcome(outcome)


class BlockingStepConnection:
    """Blocking `DbConnection` adapter backed by `CoreStepTx` for blocking `DatabaseStepTask` bodies."""

    __slots__ = ('_tx',)
    _tx: _core.CoreStepTx

    def __init__(self, tx: _core.CoreStepTx) -> None:
        self._tx = tx

    def execute(self, query: str, params: Sequence[object], /) -> list[tuple[object, ...]]:
        encoded = [_encode_step_param(p) for p in params]
        outcome = self._tx.execute_statement_blocking(query, encoded)
        return _unwrap_step_outcome(outcome)
