"""The caller's connection of a send in the caller's transaction: the checks
before any statement, the one statement, and the SQLSTATE of a driver error.

Checks, before any statement (`TransactionNotUsableReason`):

- SQLAlchemy `Connection` / `AsyncConnection`: `NOT_CONNECTED` (closed, or
  invalidated: the server connection is gone; read before anything else, so
  the check never checks out a new connection and never raises
  `PendingRollbackError`), `NOT_POSTGRESQL` (the dialect is not
  `postgresql`), `NOT_CONNECTED` (no driver connection),
  `AUTOCOMMIT` (the driver connection runs in autocommit),
  `AUTOCOMMIT_NOT_READABLE` (the driver connection has no `autocommit`
  flag), `NO_OPEN_TRANSACTION` (`in_transaction()` is false: autobegin would
  start a transaction that the caller may never commit),
  `FAILED_TRANSACTION` (the SQLAlchemy transaction is no longer active, or
  the psycopg driver connection is `INERROR`).
- psycopg 3 `Connection` / `AsyncConnection`: `NOT_CONNECTED` (closed, or
  the status is `UNKNOWN`), `FAILED_TRANSACTION` (`INERROR`),
  `NO_OPEN_TRANSACTION` (`IDLE` outside autocommit, or `ACTIVE`: another
  command runs, so the transaction state is not known), `AUTOCOMMIT`
  (`IDLE` in autocommit). A transaction block opened in autocommit
  (`connection.transaction()`) is `INTRANS` and holds the statement.

The statement runs unnamed on psycopg (`RawCursor`, `prepare=False`), with
the positional placeholders of the core: on a psycopg connection, and on the
psycopg driver connection under a SQLAlchemy connection (the same server
transaction; psycopg sends the `BEGIN` that SQLAlchemy has not sent yet).
Under SQLAlchemy with another driver it runs as `text()` with named binds,
under the engine's own driver settings: SQLAlchemy's asyncpg dialect
prepares a named statement and caches it on the connection
(`prepared_statement_cache_size`), so behind PgBouncer in transaction mode
the engine needs `prepared_statement_cache_size=0`.

SQLSTATE of a driver error: psycopg's `Error.sqlstate`; through SQLAlchemy,
`DBAPIError.orig.sqlstate` (asyncpg: SQLAlchemy's asyncpg dialect copies the
asyncpg SQLSTATE to `sqlstate` and `pgcode`) or `orig.pgcode` (psycopg2).
With no SQLSTATE, the connection is lost when the driver reports it gone
after the error (psycopg: `broken` or `closed`; SQLAlchemy:
`DBAPIError.connection_invalidated`); else the error did not come from a
server reply.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Final, LiteralString, Protocol, assert_never, cast, runtime_checkable

import psycopg
from psycopg.pq import TransactionStatus
from sqlalchemy import Connection, text
from sqlalchemy.exc import DBAPIError, ResourceClosedError
from sqlalchemy.ext.asyncio import AsyncConnection

from horsies._catalog.send_in import TransactionNotUsableReason
from horsies._core import PreparedStatement
from horsies.core.types.result import Err, Ok, Result

POSTGRESQL_DIALECT: Final = "postgresql"
"""The SQLAlchemy dialect name of PostgreSQL."""


@runtime_checkable
class _HasAutocommit(Protocol):
    autocommit: bool


@runtime_checkable
class _HasSqlState(Protocol):
    sqlstate: str | None


@runtime_checkable
class _HasPgCode(Protocol):
    pgcode: str | None


@dataclass(frozen=True, slots=True)
class StatementRow:
    '''The one row of the statement, as a tuple in column order.'''

    values: tuple[object, ...]


@dataclass(frozen=True, slots=True)
class StatementRowCount:
    '''The statement gave `count` rows, not one.'''

    count: int


@dataclass(frozen=True, slots=True)
class StatementDriverFailed:
    """The caller's driver failed the statement with `error`; `sql_state` is
    the SQLSTATE that it gave, or `None` when it gave none;
    `connection_lost` is true when the driver reports its connection gone
    after the error."""

    error: BaseException
    sql_state: str | None
    connection_lost: bool


type StatementAnswer = StatementRow | StatementRowCount | StatementDriverFailed
"""What one run of the statement gave."""


@dataclass(frozen=True, slots=True)
class SqlAlchemyReading:
    """What a SQLAlchemy connection reports before the statement:
    `dbapi_connection` is the DBAPI connection that the pool holds (it has
    the `autocommit` flag), `driver_connection` the driver's own connection
    (psycopg's has the transaction status)."""

    dialect_name: str
    in_transaction: bool
    transaction_active: bool
    dbapi_connection: object
    driver_connection: object


def sqlalchemy_reason(reading: SqlAlchemyReading) -> TransactionNotUsableReason | None:
    '''The reason that a SQLAlchemy connection cannot hold the statement, or
    `None` when it can. Pure: reads `reading` only.'''
    if reading.dialect_name != POSTGRESQL_DIALECT:
        return TransactionNotUsableReason.NOT_POSTGRESQL
    match reading.dbapi_connection:
        case None:
            return TransactionNotUsableReason.NOT_CONNECTED
        case _HasAutocommit(autocommit=True):
            return TransactionNotUsableReason.AUTOCOMMIT
        case _HasAutocommit(autocommit=False):
            pass
        case _:
            return TransactionNotUsableReason.AUTOCOMMIT_NOT_READABLE
    status = _psycopg_status(reading.driver_connection)
    match (reading.in_transaction, reading.transaction_active, status):
        case (False, _, _):
            return TransactionNotUsableReason.NO_OPEN_TRANSACTION
        case (True, False, _) | (True, True, TransactionStatus.INERROR):
            return TransactionNotUsableReason.FAILED_TRANSACTION
        case (True, True, _):
            return None


def _psycopg_status(driver_connection: object) -> TransactionStatus | None:
    '''The transaction status of a psycopg driver connection, or `None` for
    another driver. Pure.'''
    match driver_connection:
        case psycopg.Connection() | psycopg.AsyncConnection():
            return driver_connection.info.transaction_status
        case _:
            return None


def psycopg_reason(
    closed: bool,
    autocommit: bool,
    status: TransactionStatus,
) -> TransactionNotUsableReason | None:
    '''The reason that a psycopg connection cannot hold the statement, or
    `None` when it can. Pure.'''
    if closed:
        return TransactionNotUsableReason.NOT_CONNECTED
    match (status, autocommit):
        case (TransactionStatus.INTRANS, _):
            return None
        case (TransactionStatus.INERROR, _):
            return TransactionNotUsableReason.FAILED_TRANSACTION
        case (TransactionStatus.IDLE, True):
            return TransactionNotUsableReason.AUTOCOMMIT
        case (TransactionStatus.IDLE, False) | (TransactionStatus.ACTIVE, _):
            return TransactionNotUsableReason.NO_OPEN_TRANSACTION
        case (TransactionStatus.UNKNOWN, _):
            return TransactionNotUsableReason.NOT_CONNECTED
        case _ as unreachable:
            assert_never(unreachable)


def _sqlalchemy_transaction_active(connection: Connection | AsyncConnection) -> bool:
    '''Whether the SQLAlchemy transaction of `connection` is active: true
    with no transaction (the open check refuses that).'''
    match connection.get_transaction():
        case None:
            return True
        case transaction:
            return transaction.is_active


def blocking_reason(
    connection: Connection | psycopg.Connection[Any],
) -> TransactionNotUsableReason | None:
    """The reason that a blocking connection cannot hold the statement, or
    `None` when it can. Reads the connection's state only; runs nothing."""
    match connection:
        case psycopg.Connection():
            return psycopg_reason(
                connection.closed,
                connection.autocommit,
                connection.info.transaction_status,
            )
        case Connection():
            match _sqlalchemy_detached(connection):
                case True:
                    return TransactionNotUsableReason.NOT_CONNECTED
                case False:
                    pass
            try:
                pooled = connection.connection
                reading = SqlAlchemyReading(
                    dialect_name=connection.dialect.name,
                    in_transaction=connection.in_transaction(),
                    transaction_active=_sqlalchemy_transaction_active(connection),
                    dbapi_connection=pooled.dbapi_connection,
                    driver_connection=pooled.driver_connection,
                )
            except ResourceClosedError:
                return TransactionNotUsableReason.NOT_CONNECTED
            return sqlalchemy_reason(reading)
        case _:
            return TransactionNotUsableReason.NOT_POSTGRESQL


def _sqlalchemy_detached(connection: Connection | AsyncConnection) -> bool:
    '''Whether a SQLAlchemy connection holds no DBAPI connection: it is
    closed, or it was invalidated (the server connection is gone). Reads two
    attributes; checks out nothing.'''
    return connection.closed or connection.invalidated


async def async_reason(
    connection: AsyncConnection | psycopg.AsyncConnection[Any],
) -> TransactionNotUsableReason | None:
    '''`blocking_reason` of an async connection.'''
    match connection:
        case psycopg.AsyncConnection():
            return psycopg_reason(
                connection.closed,
                connection.autocommit,
                connection.info.transaction_status,
            )
        case AsyncConnection():
            match _sqlalchemy_detached(connection):
                case True:
                    return TransactionNotUsableReason.NOT_CONNECTED
                case False:
                    pass
            try:
                raw_connection = await connection.get_raw_connection()
                reading = SqlAlchemyReading(
                    dialect_name=connection.dialect.name,
                    in_transaction=connection.in_transaction(),
                    transaction_active=_sqlalchemy_transaction_active(connection),
                    dbapi_connection=raw_connection.dbapi_connection,
                    driver_connection=raw_connection.driver_connection,
                )
            except ResourceClosedError:
                return TransactionNotUsableReason.NOT_CONNECTED
            return sqlalchemy_reason(reading)
        case _:
            return TransactionNotUsableReason.NOT_POSTGRESQL


def driver_sql_state(error: BaseException) -> str | None:
    """The SQLSTATE that the caller's driver gave with `error`, or `None` when
    it gave none. Pure."""
    match error:
        case psycopg.Error(sqlstate=str() as code):
            return code
        case DBAPIError():
            return _driver_error_sql_state(error.orig)
        case _:
            return None


def _driver_error_sql_state(driver_error: object) -> str | None:
    '''The SQLSTATE of the driver error under a SQLAlchemy error: its
    `sqlstate` (psycopg, asyncpg), else its `pgcode` (psycopg2, asyncpg), or
    `None`. Pure.'''
    match driver_error:
        case _HasSqlState(sqlstate=str() as code):
            return code
        case _HasPgCode(pgcode=str() as code):
            return code
        case _:
            return None


def _one_row(rows: list[tuple[object, ...]]) -> StatementAnswer:
    '''The answer of the rows of one run. Pure.'''
    match rows:
        case [row]:
            return StatementRow(cell_values(row))
        case _:
            return StatementRowCount(len(rows))


def run_blocking(
    connection: Connection | psycopg.Connection[Any],
    statement: PreparedStatement,
) -> StatementAnswer:
    '''Run `statement` once on `connection`, in its transaction: unprepared
    on psycopg (directly, or the psycopg driver connection under
    SQLAlchemy), else through SQLAlchemy. A driver error is
    `StatementDriverFailed`; any other exception is a defect and
    propagates. The caller checked the connection (`blocking_reason`).'''
    match connection:
        case psycopg.Connection():
            return _run_psycopg(connection, statement)
        case Connection():
            match _blocking_psycopg_driver(connection.connection.driver_connection):
                case psycopg.Connection() as driver:
                    return _run_psycopg(driver, statement)
                case None:
                    return _run_sqlalchemy(connection, statement)
        case _ as unreachable:
            assert_never(unreachable)


def _blocking_psycopg_driver(driver_connection: object) -> psycopg.Connection[Any] | None:
    '''The psycopg connection under a SQLAlchemy connection, or `None` for
    another driver. Pure.'''
    match driver_connection:
        case psycopg.Connection():
            return cast(psycopg.Connection[Any], driver_connection)
        case _:
            return None


def _async_psycopg_driver(driver_connection: object) -> psycopg.AsyncConnection[Any] | None:
    '''The async psycopg connection under a SQLAlchemy connection, or `None`
    for another driver. Pure.'''
    match driver_connection:
        case psycopg.AsyncConnection():
            return cast(psycopg.AsyncConnection[Any], driver_connection)
        case _:
            return None


def _run_psycopg(
    connection: psycopg.Connection[Any],
    statement: PreparedStatement,
) -> StatementAnswer:
    '''Run `statement` once on a psycopg connection: one unnamed statement
    (`RawCursor`, `prepare=False`), with the core's positional
    placeholders.'''
    try:
        with psycopg.RawCursor(connection) as cursor:
            _ = cursor.execute(
                _static_sql(statement),
                statement.positional_parameters,
                prepare=False,
            )
            rows = [tuple(row) for row in cursor.fetchall()]
    except psycopg.Error as error:
        return StatementDriverFailed(
            error, driver_sql_state(error), _psycopg_connection_lost(connection),
        )
    return _one_row(rows)


def _run_sqlalchemy(connection: Connection, statement: PreparedStatement) -> StatementAnswer:
    '''Run `statement` once through SQLAlchemy, as `text()` with named
    binds.'''
    try:
        result = connection.execute(text(statement.sql), statement.parameters)
        rows = [tuple(row) for row in result.all()]
    except DBAPIError as error:
        return StatementDriverFailed(
            error, driver_sql_state(error), error.connection_invalidated,
        )
    return _one_row(rows)


async def run_async(
    connection: AsyncConnection | psycopg.AsyncConnection[Any],
    statement: PreparedStatement,
) -> StatementAnswer:
    '''`run_blocking` on an async connection. The caller checked the
    connection (`async_reason`).'''
    match connection:
        case psycopg.AsyncConnection():
            return await _run_psycopg_async(connection, statement)
        case AsyncConnection():
            raw_connection = await connection.get_raw_connection()
            match _async_psycopg_driver(raw_connection.driver_connection):
                case psycopg.AsyncConnection() as driver:
                    return await _run_psycopg_async(driver, statement)
                case None:
                    return await _run_sqlalchemy_async(connection, statement)
        case _ as unreachable:
            assert_never(unreachable)


async def _run_psycopg_async(
    connection: psycopg.AsyncConnection[Any],
    statement: PreparedStatement,
) -> StatementAnswer:
    '''`_run_psycopg` on an async psycopg connection.'''
    try:
        async with psycopg.AsyncRawCursor(connection) as cursor:
            _ = await cursor.execute(
                _static_sql(statement),
                statement.positional_parameters,
                prepare=False,
            )
            rows = [tuple(row) for row in await cursor.fetchall()]
    except psycopg.Error as error:
        return StatementDriverFailed(
            error, driver_sql_state(error), _psycopg_connection_lost(connection),
        )
    return _one_row(rows)


async def _run_sqlalchemy_async(
    connection: AsyncConnection, statement: PreparedStatement,
) -> StatementAnswer:
    '''`_run_sqlalchemy` on an async SQLAlchemy connection.'''
    try:
        result = await connection.execute(text(statement.sql), statement.parameters)
        rows = [tuple(row) for row in result.all()]
    except DBAPIError as error:
        return StatementDriverFailed(
            error, driver_sql_state(error), error.connection_invalidated,
        )
    return _one_row(rows)


def _static_sql(statement: PreparedStatement) -> LiteralString:
    '''The positional text of `statement`: a static statement of the core,
    with no value of the caller in it (the values are parameters). Pure.'''
    return cast(LiteralString, statement.positional_sql)


def _psycopg_connection_lost(
    connection: psycopg.Connection[Any] | psycopg.AsyncConnection[Any],
) -> bool:
    '''Whether psycopg reports `connection` gone after an error: broken (the
    server connection failed) or closed. Reads two attributes.'''
    return connection.broken or connection.closed


def cell_values(row: tuple[object, ...]) -> tuple[object, ...]:
    '''`row` as the core reads it: a `memoryview` as `bytes`. Pure.'''
    return tuple(
        value.tobytes() if isinstance(value, memoryview) else value
        for value in row
    )


def check_reason(
    reason: TransactionNotUsableReason | None,
) -> Result[None, TransactionNotUsableReason]:
    '''`Ok` when no reason refuses the connection. Pure.'''
    match reason:
        case None:
            return Ok(None)
        case TransactionNotUsableReason() as refused:
            return Err(refused)
