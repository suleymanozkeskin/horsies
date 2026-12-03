"""A send in the caller's transaction, through the Python API, against the
installed schema: SQLAlchemy (psycopg 3 under it) and psycopg 3 directly, in
the blocking and the async form, and SQLAlchemy over asyncpg in the async
form.

Each outcome of `send_in` / `send_in_async` and of `command_result` is one
test. The caller commits or rolls back; the send never does.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from datetime import timedelta
from enum import Enum
from typing import Any, Final, cast
from uuid import UUID, uuid4

import time

import psycopg
import pytest
from pydantic import SecretStr
from sqlalchemy import create_engine, text
from sqlalchemy.ext.asyncio import create_async_engine

from horsies import (
    AppTransaction,
    CallerTransactionAfter,
    CommandApplied,
    CommandId,
    CommandIdNotAUuid,
    CommandIdNotCanonical,
    CommandIdNotVersion7,
    CommandNotRecorded,
    CommandReadAsyncContext,
    CommandRefused,
    ConnectionLostSqlState,
    InstallationRecorded,
    NoSqlState,
    Queued,
    SameAsHorsiesDatabase,
    SendInRetry,
    ServerSqlState,
    TaskEnqueued,
    TaskKeyConflict,
    TaskKeyReplayed,
    TaskSendAsyncContext,
    TaskSendInAppDatabaseNotDeclared,
    TaskSendInHandleConnectFailed,
    TaskSendInHorsiesSchemaMissing,
    TaskSendInRefused,
    TaskSendInStatementFailed,
    TaskSendInTransactionNotUsable,
    TaskSendInTransactionOnOtherDatabase,
    TaskSendSuppressed,
    TaskSendValidationFailed,
    TransactionNotUsableReason,
)
from horsies._core import (
    DeclaredAppDatabase,
    PreparedStatement,
    SendInPrepared,
    SendInStatementFailed,
)
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker, SendInRecheckAnswer
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.tasks import TaskError
from horsies.core.send_in.connection import StatementDriverFailed, driver_sql_state, run_blocking
from horsies.core.send_in.flow import TaskSendAnswers, statement_error
from horsies.core.types.result import Err, Ok, Result, is_ok
from tests.integration.conftest import DB_URL
from tests.sqlalchemy_url import sqlalchemy_url

pytestmark = [pytest.mark.integration]

SENDS_PAST_PREPARE_THRESHOLD: Final = 8
"""More sends on one connection than psycopg's default `prepare_threshold`
(5), after which psycopg prepares a named statement."""

DATABASE: Final = "core"
UNREACHABLE_URL: Final = "postgresql://postgres@127.0.0.1:1/postgres"
LOCK_TIMEOUT: Final = "SET LOCAL lock_timeout = '200ms'"
CONFLICT_ANSWER_SQL: Final = (
    "SELECT command_id::text FROM horsies_command_answers "
    "WHERE subject_task_id = '{holder}' AND answer = 'KEY_CONFLICT' "
    "ORDER BY recorded_at DESC LIMIT 1"
)


class Driver(Enum):
    '''The blocking connection type of the caller.'''

    SQLALCHEMY = "SQLALCHEMY"
    PSYCOPG = "PSYCOPG"


class AsyncDriver(Enum):
    '''The async connection type of the caller.'''

    SQLALCHEMY_PSYCOPG = "SQLALCHEMY_PSYCOPG"
    PSYCOPG = "PSYCOPG"
    SQLALCHEMY_ASYNCPG = "SQLALCHEMY_ASYNCPG"


def _asyncpg_url(url: str) -> str:
    '''The SQLAlchemy URL that opens `url` with asyncpg.'''
    _, _, rest = url.partition("://")
    return f"postgresql+asyncpg://{rest}"


def _app(database_url: str = DB_URL) -> Horsies:
    '''An app that declares the app database `core` on the suite database.'''
    return Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(database_url=SecretStr(database_url)),
            app_databases={DATABASE: SameAsHorsiesDatabase()},
        )
    )


@pytest.fixture
def app() -> Iterator[Horsies]:
    horsies_app = _app()
    yield horsies_app
    _ = horsies_app.get_broker().close()


def _receipt(app: Horsies) -> Any:
    @app.task(f"send_in.receipt.{uuid4().hex[:8]}")
    def receipt(*, order_id: int) -> Result[int, TaskError]:
        return Ok(order_id)

    return receipt


@contextmanager
def blocking_transaction(driver: Driver, *setup: str) -> Iterator[Any]:
    '''An open blocking transaction of `driver`; each `setup` statement runs
    in it first. The caller of the block commits; an exception rolls back.'''
    match driver:
        case Driver.SQLALCHEMY:
            engine = create_engine(sqlalchemy_url(DB_URL))
            try:
                with engine.connect() as connection:
                    with connection.begin():
                        for statement in setup:
                            _ = connection.execute(text(statement))
                        yield connection
            finally:
                engine.dispose()
        case Driver.PSYCOPG:
            with psycopg.connect(DB_URL) as connection:
                with connection.transaction():
                    for statement in setup:
                        _ = connection.execute(statement)
                    yield connection


@asynccontextmanager
async def async_transaction(driver: AsyncDriver, *setup: str) -> AsyncIterator[Any]:
    '''`blocking_transaction` on an async connection.'''
    match driver:
        case AsyncDriver.SQLALCHEMY_PSYCOPG | AsyncDriver.SQLALCHEMY_ASYNCPG:
            url = (
                sqlalchemy_url(DB_URL)
                if driver is AsyncDriver.SQLALCHEMY_PSYCOPG
                else _asyncpg_url(DB_URL)
            )
            engine = create_async_engine(url)
            try:
                async with engine.connect() as connection:
                    async with connection.begin():
                        for statement in setup:
                            _ = await connection.execute(text(statement))
                        yield connection
            finally:
                await engine.dispose()
        case AsyncDriver.PSYCOPG:
            async with await psycopg.AsyncConnection.connect(DB_URL) as connection:
                async with connection.transaction():
                    for statement in setup:
                        _ = await connection.execute(statement)
                    yield connection


class RolledBack(Exception):
    '''Raised in a transaction block to roll it back.'''


def _task_count(task_id: UUID) -> int:
    with psycopg.connect(DB_URL) as connection:
        row = connection.execute(
            "SELECT count(*) FROM horsies_tasks WHERE id = %s", (task_id,),
        ).fetchone()
    assert row is not None
    return int(row[0])


def _queued(result: Result[Any, Any]) -> Queued[Any, Any]:
    match result:
        case Ok(Queued() as queued):
            return queued
        case other:
            raise AssertionError(f"the send was not queued: {other!r}")


DRIVERS: Final = pytest.mark.parametrize("driver", list(Driver))
ASYNC_DRIVERS: Final = pytest.mark.parametrize("driver", list(AsyncDriver))


async def _execute(connection: Any, sql: str) -> None:
    '''Run `sql` on an async connection of either kind.'''
    match connection:
        case psycopg.AsyncConnection():
            _ = await connection.execute(sql)
        case _:
            _ = await connection.execute(text(sql))


@DRIVERS
def test_a_committed_send_is_its_task(app: Horsies, driver: Driver) -> None:
    receipt = _receipt(app)
    with blocking_transaction(driver) as connection:
        queued = _queued(receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=1))
        before_commit = app.command_result(queued.command_id)
    assert before_commit == Ok(CommandNotRecorded())
    match app.command_result(queued.command_id):
        case Ok(CommandApplied(TaskEnqueued(handle))):
            assert handle.task_id == queued.command_id.value
        case other:
            raise AssertionError(f"the committed send gave {other!r}")
    assert _task_count(queued.command_id.value) == 1


@DRIVERS
def test_a_rolled_back_send_leaves_nothing(app: Horsies, driver: Driver) -> None:
    receipt = _receipt(app)
    queued: Queued[Any, Any] | None = None
    with pytest.raises(RolledBack):
        with blocking_transaction(driver) as connection:
            queued = _queued(receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=2))
            raise RolledBack
    assert queued is not None
    assert app.command_result(queued.command_id) == Ok(CommandNotRecorded())
    assert _task_count(queued.command_id.value) == 0


@ASYNC_DRIVERS
@pytest.mark.asyncio
async def test_an_async_send_commits_with_the_callers_transaction(
    app: Horsies, driver: AsyncDriver,
) -> None:
    receipt = _receipt(app)
    async with async_transaction(driver) as connection:
        result = await receipt.send_in_async(AppTransaction(connection, database=DATABASE), order_id=3)
        queued = _queued(result)
    match await app.command_result_async(queued.command_id):
        case Ok(CommandApplied(TaskEnqueued(handle))):
            assert handle.task_id == queued.command_id.value
        case other:
            raise AssertionError(f"the committed async send gave {other!r}")


@DRIVERS
def test_a_repeated_key_with_the_same_command_replays_the_first_task(
    app: Horsies, driver: Driver,
) -> None:
    receipt = _receipt(app)
    key = f"receipt-{uuid4()}"
    with blocking_transaction(driver) as connection:
        first = _queued(
            receipt.with_options(idempotency_key=key).send_in(
                AppTransaction(connection, database=DATABASE), order_id=4,
            )
        )
    with blocking_transaction(driver) as connection:
        second = _queued(
            receipt.with_options(idempotency_key=key).send_in(
                AppTransaction(connection, database=DATABASE), order_id=4,
            )
        )
    match app.command_result(second.command_id):
        case Ok(CommandApplied(TaskKeyReplayed(handle))):
            assert handle.task_id == first.command_id.value
        case other:
            raise AssertionError(f"the replay gave {other!r}")
    assert _task_count(second.command_id.value) == 0


@DRIVERS
def test_a_key_conflict_is_refused_at_the_call_and_the_transaction_commits(
    app: Horsies, driver: Driver,
) -> None:
    receipt = _receipt(app)
    key = f"receipt-{uuid4()}"
    with blocking_transaction(driver) as connection:
        first = _queued(
            receipt.with_options(idempotency_key=key).send_in(
                AppTransaction(connection, database=DATABASE), order_id=5,
            )
        )
    with blocking_transaction(driver) as connection:
        refused_id = _key_conflict_id(
            receipt.with_options(idempotency_key=key).send_in(
                AppTransaction(connection, database=DATABASE), order_id=6,
            ),
            holder=first.command_id.value,
        )
        # The transaction is usable after the refusal, and holds the answer
        # under the returned id.
        answer_sql = CONFLICT_ANSWER_SQL.format(holder=first.command_id.value)
        row = connection.execute(
            text(answer_sql) if driver is Driver.SQLALCHEMY else answer_sql
        ).fetchone()
        assert row is not None
        assert str(row[0]) == str(refused_id)
    match app.command_result(refused_id):
        case Ok(CommandRefused(TaskKeyConflict(holder_task_id=holder))):
            assert holder == first.command_id.value
        case other:
            raise AssertionError(f"the recorded conflict gave {other!r}")


@DRIVERS
def test_a_key_conflict_that_rolls_back_is_not_recorded(app: Horsies, driver: Driver) -> None:
    receipt = _receipt(app)
    key = f"receipt-{uuid4()}"
    with blocking_transaction(driver) as connection:
        first = _queued(
            receipt.with_options(idempotency_key=key).send_in(
                AppTransaction(connection, database=DATABASE), order_id=24,
            )
        )
    refused_id: CommandId[Any, Any] | None = None
    with pytest.raises(RolledBack):
        with blocking_transaction(driver) as connection:
            refused_id = _key_conflict_id(
                receipt.with_options(idempotency_key=key).send_in(
                    AppTransaction(connection, database=DATABASE), order_id=25,
                ),
                holder=first.command_id.value,
            )
            raise RolledBack
    assert refused_id is not None
    assert app.command_result(refused_id) == Ok(CommandNotRecorded())


def _key_conflict_id(result: Result[Any, Any], *, holder: UUID) -> CommandId[Any, Any]:
    '''The typed command id of a key conflict refusal of the holder
    `holder`; any other result fails the test.'''
    match result:
        case Err(TaskSendInRefused(
            command_id=refused_id,
            refusal=TaskKeyConflict(holder_task_id=found_holder),
            transaction_after=after,
            retry=retry,
        )):
            assert found_holder == holder
            assert refused_id.value != holder
            assert after is CallerTransactionAfter.USABLE_ANSWER_WRITTEN
            assert retry is SendInRetry.NEVER
            return cast(CommandId[Any, Any], refused_id)
        case other:
            raise AssertionError(f"the conflict gave {other!r}")


def _transaction_payment(app: Horsies) -> Any:
    @app.task(f"send_in.payment.{uuid4().hex[:8]}")
    def payment(*, transaction: str) -> Result[str, TaskError]:
        return Ok(transaction)

    return payment


@DRIVERS
def test_a_task_parameter_named_transaction_is_sent(app: Horsies, driver: Driver) -> None:
    '''`transaction` is positional-only, so a task input named `transaction`
    is a keyword argument of the task.'''
    payment = _transaction_payment(app)
    with blocking_transaction(driver) as connection:
        plain = _queued(
            payment.send_in(AppTransaction(connection, database=DATABASE), transaction="t-1"),
        )
        with_options = _queued(
            payment.with_options(idempotency_key=f"payment-{uuid4()}").send_in(
                AppTransaction(connection, database=DATABASE), transaction="t-2",
            ),
        )
    assert _task_count(plain.command_id.value) == 1
    assert _task_count(with_options.command_id.value) == 1


@pytest.mark.asyncio
async def test_an_async_task_parameter_named_transaction_is_sent(app: Horsies) -> None:
    payment = _transaction_payment(app)
    async with async_transaction(AsyncDriver.PSYCOPG) as connection:
        plain = _queued(
            await payment.send_in_async(
                AppTransaction(connection, database=DATABASE), transaction="t-3",
            ),
        )
        with_options = _queued(
            await payment.with_options(idempotency_key=f"payment-{uuid4()}").send_in_async(
                AppTransaction(connection, database=DATABASE), transaction="t-4",
            ),
        )
    assert _task_count(plain.command_id.value) == 1
    assert _task_count(with_options.command_id.value) == 1


@ASYNC_DRIVERS
@pytest.mark.asyncio
async def test_an_async_rolled_back_send_leaves_nothing(
    app: Horsies, driver: AsyncDriver,
) -> None:
    receipt = _receipt(app)
    queued: Queued[Any, Any] | None = None
    with pytest.raises(RolledBack):
        async with async_transaction(driver) as connection:
            queued = _queued(
                await receipt.send_in_async(
                    AppTransaction(connection, database=DATABASE), order_id=26,
                )
            )
            raise RolledBack
    assert queued is not None
    assert await app.command_result_async(queued.command_id) == Ok(CommandNotRecorded())
    assert _task_count(queued.command_id.value) == 0


@ASYNC_DRIVERS
@pytest.mark.asyncio
async def test_an_async_repeated_key_with_options_replays_the_first_task(
    app: Horsies, driver: AsyncDriver,
) -> None:
    receipt = _receipt(app)
    key = f"receipt-{uuid4()}"
    async with async_transaction(driver) as connection:
        first = _queued(
            await receipt.with_options(idempotency_key=key).send_in_async(
                AppTransaction(connection, database=DATABASE), order_id=27,
            )
        )
    async with async_transaction(driver) as connection:
        second = _queued(
            await receipt.with_options(idempotency_key=key).send_in_async(
                AppTransaction(connection, database=DATABASE), order_id=27,
            )
        )
    match await app.command_result_async(second.command_id):
        case Ok(CommandApplied(TaskKeyReplayed(handle))):
            assert handle.task_id == first.command_id.value
        case other:
            raise AssertionError(f"the async replay gave {other!r}")
    assert _task_count(second.command_id.value) == 0


@ASYNC_DRIVERS
@pytest.mark.asyncio
async def test_an_async_key_conflict_keeps_the_transaction_usable(
    app: Horsies, driver: AsyncDriver,
) -> None:
    receipt = _receipt(app)
    key = f"receipt-{uuid4()}"
    async with async_transaction(driver) as connection:
        first = _queued(
            await receipt.with_options(idempotency_key=key).send_in_async(
                AppTransaction(connection, database=DATABASE), order_id=28,
            )
        )
    async with async_transaction(driver) as connection:
        refused_id = _key_conflict_id(
            await receipt.with_options(idempotency_key=key).send_in_async(
                AppTransaction(connection, database=DATABASE), order_id=29,
            ),
            holder=first.command_id.value,
        )
        await _execute(connection, "SELECT 1")
    match await app.command_result_async(refused_id):
        case Ok(CommandRefused(TaskKeyConflict(holder_task_id=holder))):
            assert holder == first.command_id.value
        case other:
            raise AssertionError(f"the recorded async conflict gave {other!r}")


@ASYNC_DRIVERS
@pytest.mark.asyncio
async def test_an_async_send_with_no_reachable_schema_is_schema_missing(
    app: Horsies, driver: AsyncDriver,
) -> None:
    receipt = _receipt(app)
    with pytest.raises(RolledBack):
        async with async_transaction(driver, "SET LOCAL search_path TO pg_catalog") as connection:
            match await receipt.send_in_async(
                AppTransaction(connection, database=DATABASE), order_id=30,
            ):
                case Err(TaskSendInHorsiesSchemaMissing(
                    sql_state="42883",
                    transaction_after=CallerTransactionAfter.ABORTED,
                )):
                    pass
                case result:
                    raise AssertionError(f"a missing schema gave {result!r}")
            raise RolledBack


@ASYNC_DRIVERS
@pytest.mark.asyncio
async def test_an_async_failed_transaction_is_refused_or_fails_with_25p02(
    app: Horsies, driver: AsyncDriver,
) -> None:
    '''psycopg reports the failed transaction (`INERROR`), so the check
    refuses it before the statement; asyncpg does not, so the statement runs
    and the server refuses it with `25P02`.'''
    receipt = _receipt(app)
    result: Any = None
    with pytest.raises(RolledBack):
        async with async_transaction(driver) as connection:
            with pytest.raises(Exception):
                await _execute(connection, "SELECT 1 / 0")
            result = await receipt.send_in_async(
                AppTransaction(connection, database=DATABASE), order_id=31,
            )
            raise RolledBack
    match (driver, result):
        case (
            AsyncDriver.SQLALCHEMY_ASYNCPG,
            Err(TaskSendInStatementFailed(
                sql_state=ServerSqlState(code="25P02"),
                transaction_after=CallerTransactionAfter.ABORTED,
                retry=SendInRetry.DRIVER_RULE,
            )),
        ):
            pass
        case (AsyncDriver.SQLALCHEMY_PSYCOPG | AsyncDriver.PSYCOPG, _):
            _assert_not_usable(result, TransactionNotUsableReason.FAILED_TRANSACTION)
        case other:
            raise AssertionError(f"a failed transaction gave {other!r}")


def test_psycopg_under_sqlalchemy_leaves_no_prepared_statement(app: Horsies) -> None:
    """psycopg prepares a query after `prepare_threshold` (5) runs on one
    connection; the send runs unprepared on the driver connection, so the
    caller's connection holds no named statement after many sends."""
    receipt = _receipt(app)
    with blocking_transaction(Driver.SQLALCHEMY) as connection:
        for order_id in range(SENDS_PAST_PREPARE_THRESHOLD):
            _ = _queued(
                receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=order_id),
            )
        row = connection.execute(text("SELECT count(*) FROM pg_prepared_statements")).fetchone()
    assert row is not None
    assert int(row[0]) == 0


class _SelectOne:
    '''A statement with the attributes that the psycopg runner reads.'''

    positional_sql = "SELECT 1"
    positional_parameters: tuple[object, ...] = ()


def test_a_lost_psycopg_connection_retries_the_whole_transaction(app: Horsies) -> None:
    '''A psycopg connection lost in the transaction gives no SQLSTATE and is
    closed; the core classifies it as a lost connection: the transaction is
    aborted, and the retry rule is the whole transaction.'''
    broker = app.get_broker()
    database = broker.app_database(DATABASE)
    assert isinstance(database, DeclaredAppDatabase)
    with psycopg.connect(DB_URL) as connection:
        _ = connection.execute("SELECT 1")  # opens the transaction
        connection.pgconn.finish()  # the server connection is gone
        answer = run_blocking(connection, cast(PreparedStatement, _SelectOne()))
    match answer:
        case StatementDriverFailed(sql_state=None, connection_lost=True):
            pass
        case other:
            raise AssertionError(f"a lost connection gave {other!r}")
    failure = broker.send_in_failure(database, None, connection_lost=True)
    match failure:
        case SendInStatementFailed(
            sql_state_kind="CONNECTION_LOST", transaction_after="ABORTED", retry="WHOLE_TRANSACTION",
        ):
            pass
        case other:
            raise AssertionError(f"the core classified a lost connection as {other!r}")
    answers: TaskSendAnswers[Any, Any] = TaskSendAnswers(handle_of=_no_handle)
    match statement_error(failure, answer, answers):
        case TaskSendInStatementFailed(
            sql_state=ConnectionLostSqlState(), retry=SendInRetry.WHOLE_TRANSACTION,
        ):
            pass
        case other:
            raise AssertionError(f"a lost connection error gave {other!r}")


def _no_handle(task_id: UUID) -> Any:
    raise AssertionError(f"a statement failure builds no handle ({task_id})")


@DRIVERS
def test_an_undeclared_app_database_is_refused_before_any_statement(
    app: Horsies, driver: Driver,
) -> None:
    receipt = _receipt(app)
    with blocking_transaction(driver) as connection:
        match receipt.send_in(AppTransaction(connection, database="audit"), order_id=7):
            case Err(TaskSendInAppDatabaseNotDeclared(database="audit", declared=("core",))):
                pass
            case other:
                raise AssertionError(f"an undeclared database gave {other!r}")


def test_a_sqlalchemy_connection_with_no_open_transaction_is_refused(app: Horsies) -> None:
    receipt = _receipt(app)
    engine = create_engine(sqlalchemy_url(DB_URL))
    try:
        with engine.connect() as connection:
            result = receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=8)
            in_transaction = connection.in_transaction()
    finally:
        engine.dispose()
    assert not in_transaction, "the refused send began no transaction"
    _assert_not_usable(result, TransactionNotUsableReason.NO_OPEN_TRANSACTION)


def test_a_sqlalchemy_autocommit_connection_is_refused(app: Horsies) -> None:
    receipt = _receipt(app)
    engine = create_engine(sqlalchemy_url(DB_URL), isolation_level="AUTOCOMMIT")
    try:
        with engine.connect() as connection:
            with connection.begin():
                result = receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=9)
    finally:
        engine.dispose()
    _assert_not_usable(result, TransactionNotUsableReason.AUTOCOMMIT)


@pytest.mark.parametrize(
    ("autocommit", "reason"),
    [
        (True, TransactionNotUsableReason.AUTOCOMMIT),
        (False, TransactionNotUsableReason.NO_OPEN_TRANSACTION),
    ],
)
def test_a_psycopg_connection_with_no_open_transaction_is_refused(
    app: Horsies, autocommit: bool, reason: TransactionNotUsableReason,
) -> None:
    receipt = _receipt(app)
    with psycopg.connect(DB_URL, autocommit=autocommit) as connection:
        result = receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=10)
    _assert_not_usable(result, reason)


def test_a_psycopg_transaction_block_in_autocommit_holds_the_send(app: Horsies) -> None:
    receipt = _receipt(app)
    with psycopg.connect(DB_URL, autocommit=True) as connection:
        with connection.transaction():
            queued = _queued(receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=11))
    assert _task_count(queued.command_id.value) == 1


def test_a_failed_psycopg_transaction_is_refused(app: Horsies) -> None:
    receipt = _receipt(app)
    with psycopg.connect(DB_URL) as connection:
        with pytest.raises(psycopg.errors.DivisionByZero):
            _ = connection.execute("SELECT 1 / 0")
        result = receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=12)
        connection.rollback()
    _assert_not_usable(result, TransactionNotUsableReason.FAILED_TRANSACTION)


def test_a_closed_psycopg_connection_is_refused(app: Horsies) -> None:
    receipt = _receipt(app)
    connection = psycopg.connect(DB_URL)
    connection.close()
    result = receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=13)
    _assert_not_usable(result, TransactionNotUsableReason.NOT_CONNECTED)


def test_an_invalidated_sqlalchemy_connection_is_not_connected(app: Horsies) -> None:
    '''An invalidated connection (its server connection is gone) is refused
    before any statement; the check raises nothing and checks out no new
    connection.'''
    receipt = _receipt(app)
    engine = create_engine(sqlalchemy_url(DB_URL))
    try:
        with engine.connect() as connection:
            transaction = connection.begin()
            _ = connection.execute(text("SELECT 1"))
            connection.invalidate()
            result = receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=33)
            transaction.rollback()
    finally:
        engine.dispose()
    _assert_not_usable(result, TransactionNotUsableReason.NOT_CONNECTED)


@pytest.mark.asyncio
async def test_an_invalidated_async_sqlalchemy_connection_is_not_connected(app: Horsies) -> None:
    receipt = _receipt(app)
    engine = create_async_engine(sqlalchemy_url(DB_URL))
    try:
        async with engine.connect() as connection:
            transaction = await connection.begin()
            _ = await connection.execute(text("SELECT 1"))
            await connection.invalidate()
            result = await receipt.send_in_async(
                AppTransaction(connection, database=DATABASE), order_id=34,
            )
            await transaction.rollback()
    finally:
        await engine.dispose()
    _assert_not_usable(result, TransactionNotUsableReason.NOT_CONNECTED)


def _assert_not_usable(result: Result[Any, Any], reason: TransactionNotUsableReason) -> None:
    match result:
        case Err(TaskSendInTransactionNotUsable(
            database="core",
            reason=refused,
            transaction_after=CallerTransactionAfter.UNCHANGED,
        )):
            assert refused is reason
        case other:
            raise AssertionError(f"expected TransactionNotUsable({reason}), got {other!r}")


@DRIVERS
def test_another_installation_is_refused_and_the_transaction_stays_usable(
    app: Horsies, driver: Driver,
) -> None:
    receipt = _receipt(app)
    other = uuid4()
    with pytest.raises(RolledBack):
        with blocking_transaction(
            driver, f"UPDATE horsies_installation SET installation_id = '{other}'",
        ) as connection:
            match receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=14):
                case Err(TaskSendInTransactionOnOtherDatabase(
                    found=InstallationRecorded(installation_id=found),
                    transaction_after=CallerTransactionAfter.USABLE_NOTHING_WRITTEN,
                )):
                    assert found == other
                case result:
                    raise AssertionError(f"another installation gave {result!r}")
            raise RolledBack


RESET_INSTALLATION_SQL: Final = (
    "SELECT installation_id FROM horsies_reset_installation("
    "(SELECT installation_id FROM horsies_installation))"
)
"""The reset of the stored installation id of the suite database; one row,
the new id."""


def _reset_installation() -> UUID:
    '''Reset the installation id of the suite database on a connection of its
    own (committed at once): the new id.'''
    with psycopg.connect(DB_URL) as connection:
        row = connection.execute(RESET_INSTALLATION_SQL).fetchone()
    assert row is not None
    return cast(UUID, row[0])


def _stored_installation() -> UUID:
    '''The installation id that the suite database stores.'''
    with psycopg.connect(DB_URL) as connection:
        row = connection.execute("SELECT installation_id FROM horsies_installation").fetchone()
    assert row is not None
    return cast(UUID, row[0])


@DRIVERS
def test_a_reset_between_two_sends_in_one_transaction_queues_the_second_send(
    app: Horsies, driver: Driver,
) -> None:
    receipt = _receipt(app)
    with blocking_transaction(driver) as connection:
        first = _queued(receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=41))
        _ = _reset_installation()
        second = _queued(receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=42))
    assert _task_count(first.command_id.value) == 1
    assert _task_count(second.command_id.value) == 1


@ASYNC_DRIVERS
@pytest.mark.asyncio
async def test_an_async_send_after_a_reset_queues_in_the_same_transaction(
    app: Horsies, driver: AsyncDriver,
) -> None:
    receipt = _receipt(app)
    async with async_transaction(driver) as connection:
        first = _queued(
            await receipt.send_in_async(AppTransaction(connection, database=DATABASE), order_id=43)
        )
        _ = _reset_installation()
        second = _queued(
            await receipt.send_in_async(AppTransaction(connection, database=DATABASE), order_id=44)
        )
    assert _task_count(first.command_id.value) == 1
    assert _task_count(second.command_id.value) == 1


@DRIVERS
def test_a_second_reset_in_the_same_send_is_a_transaction_on_another_database(
    app: Horsies, driver: Driver, monkeypatch: pytest.MonkeyPatch,
) -> None:
    receipt = _receipt(app)
    with pytest.raises(RolledBack):
        with blocking_transaction(driver) as connection:
            _ = _queued(receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=45))
            raise RolledBack
    first_reset = _reset_installation()
    recheck = PostgresBroker.recheck_send_in

    def recheck_then_reset(
        broker: PostgresBroker, prepared: SendInPrepared, found: UUID | None,
    ) -> SendInRecheckAnswer:
        answer = recheck(broker, prepared, found)
        _ = _reset_installation()
        return answer

    monkeypatch.setattr(PostgresBroker, "recheck_send_in", recheck_then_reset)
    with pytest.raises(RolledBack):
        with blocking_transaction(driver) as connection:
            match receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=46):
                case Err(TaskSendInTransactionOnOtherDatabase(
                    expected=expected,
                    found=InstallationRecorded(installation_id=found),
                    transaction_after=CallerTransactionAfter.USABLE_NOTHING_WRITTEN,
                    retry=SendInRetry.NEVER,
                )):
                    assert expected == first_reset
                    assert found == _stored_installation()
                    assert found != first_reset
                case result:
                    raise AssertionError(f"a second reset in the send gave {result!r}")
            raise RolledBack


@DRIVERS
def test_a_database_with_no_reachable_schema_is_schema_missing(
    app: Horsies, driver: Driver,
) -> None:
    receipt = _receipt(app)
    with pytest.raises(RolledBack):
        with blocking_transaction(driver, "SET LOCAL search_path TO pg_catalog") as connection:
            match receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=15):
                case Err(TaskSendInHorsiesSchemaMissing(
                    sql_state="42883",
                    transaction_after=CallerTransactionAfter.ABORTED,
                )):
                    pass
                case result:
                    raise AssertionError(f"a missing schema gave {result!r}")
            raise RolledBack


@DRIVERS
def test_a_driver_error_is_a_statement_failure_with_its_sql_state(
    app: Horsies, driver: Driver,
) -> None:
    receipt = _receipt(app)
    # One send first: the app's handle installs the schema and keeps the
    # installation id, so the send under the lock reads nothing on the
    # handle and only the statement waits for the lock.
    with blocking_transaction(driver) as connection:
        _ = _queued(receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=32))
    with psycopg.connect(DB_URL) as holder:
        with holder.transaction():
            _ = holder.execute("LOCK TABLE horsies_installation IN ACCESS EXCLUSIVE MODE")
            with pytest.raises(RolledBack):
                with blocking_transaction(driver, LOCK_TIMEOUT) as connection:
                    match receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=16):
                        case Err(TaskSendInStatementFailed(
                            sql_state=ServerSqlState(code="55P03"),
                            transaction_after=CallerTransactionAfter.ABORTED,
                            retry=SendInRetry.DRIVER_RULE,
                        )):
                            pass
                        case result:
                            raise AssertionError(f"a lock timeout gave {result!r}")
                    raise RolledBack


def test_a_serialization_failure_retries_the_whole_transaction(app: Horsies) -> None:
    receipt = _receipt(app)
    key = f"receipt-{uuid4()}"
    # The startup install of the documented rule: the app's handle registers
    # the retention class before the caller's snapshot.
    installed = app.install_schema()
    assert is_ok(installed), installed
    with psycopg.connect(DB_URL) as caller:
        caller.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        with pytest.raises(RolledBack):
            with caller.transaction():
                _ = caller.execute("SELECT 1")  # takes the snapshot
                with blocking_transaction(Driver.PSYCOPG) as other:
                    _ = _queued(
                        receipt.with_options(idempotency_key=key).send_in(
                            AppTransaction(other, database=DATABASE), order_id=17,
                        )
                    )
                match receipt.with_options(idempotency_key=key).send_in(
                    AppTransaction(caller, database=DATABASE), order_id=17,
                ):
                    case Err(TaskSendInStatementFailed(
                        sql_state=ServerSqlState(code="40001"),
                        retry=SendInRetry.WHOLE_TRANSACTION,
                    )):
                        pass
                    case result:
                        raise AssertionError(f"a serialization failure gave {result!r}")
                raise RolledBack


def test_an_app_whose_handle_cannot_reach_the_database_is_handle_connect_failed() -> None:
    app = _app(UNREACHABLE_URL)
    receipt = _receipt(app)
    with blocking_transaction(Driver.PSYCOPG) as connection:
        result = receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=18)
    match result:
        case Err(TaskSendInHandleConnectFailed(transaction_after=CallerTransactionAfter.UNCHANGED)):
            pass
        case other:
            raise AssertionError(f"an unreachable handle gave {other!r}")


def test_refusals_before_any_statement(app: Horsies) -> None:
    receipt = _receipt(app)
    with blocking_transaction(Driver.PSYCOPG) as connection:
        transaction = AppTransaction(connection, database=DATABASE)
        match receipt.send_in(transaction, 19):
            case Err(TaskSendValidationFailed()):
                pass
            case other:
                raise AssertionError(f"a positional argument gave {other!r}")
        app.suppress_sends(True)
        try:
            match receipt.send_in(transaction, order_id=20):
                case Err(TaskSendSuppressed()):
                    pass
                case other:
                    raise AssertionError(f"a suppressed send gave {other!r}")
        finally:
            app.suppress_sends(False)


@pytest.mark.asyncio
async def test_the_blocking_forms_refuse_a_thread_that_runs_an_event_loop(app: Horsies) -> None:
    receipt = _receipt(app)
    async with async_transaction(AsyncDriver.PSYCOPG) as async_connection:
        queued = _queued(
            await receipt.send_in_async(AppTransaction(async_connection, database=DATABASE), order_id=21)
        )
    assert isinstance(app.command_result(queued.command_id), Err)
    match app.command_result(queued.command_id):
        case Err(CommandReadAsyncContext()):
            pass
        case other:
            raise AssertionError(f"a blocking read on the loop gave {other!r}")
    with psycopg.connect(DB_URL) as connection:
        with connection.transaction():
            match receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=22):
                case Err(TaskSendAsyncContext()):
                    pass
                case other:
                    raise AssertionError(f"a blocking send on the loop gave {other!r}")


def test_a_command_id_text_round_trips_and_a_bad_text_names_its_rule(app: Horsies) -> None:
    receipt = _receipt(app)
    with blocking_transaction(Driver.PSYCOPG) as connection:
        queued = _queued(receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=23))
    assert receipt.parse_command_id(str(queued.command_id)) == Ok(queued.command_id)
    assert isinstance(receipt.parse_command_id("not a uuid"), Err)
    match receipt.parse_command_id("not a uuid"):
        case Err(CommandIdNotAUuid()):
            pass
        case other:
            raise AssertionError(f"{other!r}")
    match receipt.parse_command_id(str(queued.command_id).upper()):
        case Err(CommandIdNotCanonical()):
            pass
        case other:
            raise AssertionError(f"{other!r}")
    match receipt.parse_command_id(str(uuid4())):
        case Err(CommandIdNotVersion7(version=4)):
            pass
        case other:
            raise AssertionError(f"{other!r}")


@pytest.mark.asyncio
async def test_asyncpg_through_sqlalchemy_gives_the_server_sql_state() -> None:
    """SQLAlchemy's asyncpg dialect copies the asyncpg SQLSTATE to its DBAPI
    error (`sqlstate`, `pgcode`), so `driver_sql_state` reads it."""
    engine = create_async_engine(_asyncpg_url(DB_URL))
    try:
        async with engine.connect() as connection:
            with pytest.raises(Exception) as raised:
                _ = await connection.execute(text("SELECT horsies_function_that_does_not_exist()"))
    finally:
        await engine.dispose()
    assert driver_sql_state(raised.value) == "42883"


def test_no_sql_state_is_a_failure_without_a_server_reply() -> None:
    assert driver_sql_state(psycopg.OperationalError("gone")) is None
    assert NoSqlState() == NoSqlState()


WAKE_BOUND_S: Final = 1.0
"""The bound of the wake of a listener after the caller's commit: well under
the poll of a listener that reads no notice (the default
`notify_poll_interval_ms`, 5 s)."""

WARM_UP_DRAINS_END_S: Final = 1.0
"""How long a test waits after its warm-up send, so the drains that the
writes of the app's handle started have ended."""

WATCH_END_WAIT_S: Final = 0.5
"""How long a test waits after the caller's rollback: the watch of the
caller's commit reads at about 0, 1, 3 and 7 ms, and the first read after the
rollback ends it."""


def _owed_rows(channel: str) -> int:
    with psycopg.connect(DB_URL) as connection:
        row = connection.execute(
            "SELECT count(*) FROM horsies_notice_outbox WHERE channel = %s", (channel,),
        ).fetchone()
    assert row is not None
    return int(row[0])


def test_a_committed_send_wakes_a_listener_well_under_the_listener_poll(app: Horsies) -> None:
    """The send owes the notices of its task in the caller's transaction; the
    app's handle watches the transaction, and its commit starts a drain."""
    receipt = _receipt(app)
    with psycopg.connect(DB_URL, autocommit=True) as listener:
        _ = listener.execute("LISTEN task_new")
        with blocking_transaction(Driver.PSYCOPG) as connection:
            queued = _queued(receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=40))
        committed = time.monotonic()
        task_id = str(queued.command_id.value)
        woken = False
        for notify in listener.notifies(timeout=WAKE_BOUND_S):
            if notify.payload == task_id:
                woken = True
                break
        elapsed = time.monotonic() - committed
    assert woken, f"no task_new of the task within {WAKE_BOUND_S} s of the commit"
    assert elapsed < WAKE_BOUND_S


def test_a_rolled_back_send_ends_its_watch_with_no_drain(app: Horsies) -> None:
    '''A row that a raw write owed before the send is still owed after the
    rollback ended the watch: no drain ran.'''
    receipt = _receipt(app)
    with pytest.raises(RolledBack):
        with blocking_transaction(Driver.PSYCOPG) as connection:
            _ = _queued(receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=41))
            raise RolledBack
    time.sleep(WARM_UP_DRAINS_END_S)
    marker = f"send_in_marker_{uuid4().hex[:8]}"
    with psycopg.connect(DB_URL, autocommit=True) as owing:
        _ = owing.execute("SELECT horsies_owe_notice(%s, 'owed before the send')", (marker,))
    with pytest.raises(RolledBack):
        with blocking_transaction(Driver.PSYCOPG) as connection:
            _ = _queued(receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=42))
            raise RolledBack
    time.sleep(WATCH_END_WAIT_S)
    assert _owed_rows(marker) == 1
