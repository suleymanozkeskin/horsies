"""A send in the caller's transaction, through the Python API, against the
installed schema, on both drivers: SQLAlchemy (psycopg 3 under it) and
psycopg 3 directly, in the blocking and the async form.

Each outcome of `send_in` / `send_in_async` and of `command_result` is one
test. The caller commits or rolls back; the send never does.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from datetime import timedelta
from enum import Enum
from typing import Any, Final
from uuid import UUID, uuid4

import psycopg
import pytest
from pydantic import SecretStr
from sqlalchemy import create_engine, text
from sqlalchemy.ext.asyncio import create_async_engine

from horsies import (
    AppTransaction,
    CallerTransactionAfter,
    CommandApplied,
    CommandIdNotAUuid,
    CommandIdNotCanonical,
    CommandIdNotVersion7,
    CommandNotRecorded,
    CommandReadAsyncContext,
    CommandRefused,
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
from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.tasks import TaskError
from horsies.core.send_in.connection import driver_sql_state
from horsies.core.types.result import Err, Ok, Result
from tests.integration.conftest import DB_URL
from tests.sqlalchemy_url import sqlalchemy_url

pytestmark = [pytest.mark.integration]

DATABASE: Final = "core"
UNREACHABLE_URL: Final = "postgresql://postgres@127.0.0.1:1/postgres"
LOCK_TIMEOUT: Final = "SET LOCAL lock_timeout = '200ms'"
CONFLICT_ANSWER_SQL: Final = (
    "SELECT command_id::text FROM horsies_command_answers "
    "WHERE subject_task_id = '{holder}' AND answer = 'KEY_CONFLICT' "
    "ORDER BY recorded_at DESC LIMIT 1"
)


class Driver(Enum):
    '''The connection type of the caller.'''

    SQLALCHEMY = "SQLALCHEMY"
    PSYCOPG = "PSYCOPG"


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
async def async_transaction(driver: Driver, *setup: str) -> AsyncIterator[Any]:
    '''`blocking_transaction` on an async connection.'''
    match driver:
        case Driver.SQLALCHEMY:
            engine = create_async_engine(sqlalchemy_url(DB_URL))
            try:
                async with engine.connect() as connection:
                    async with connection.begin():
                        for statement in setup:
                            _ = await connection.execute(text(statement))
                        yield connection
            finally:
                await engine.dispose()
        case Driver.PSYCOPG:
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


@DRIVERS
@pytest.mark.asyncio
async def test_an_async_send_commits_with_the_callers_transaction(
    app: Horsies, driver: Driver,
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
    command_text: str | None = None
    with blocking_transaction(driver) as connection:
        match receipt.with_options(idempotency_key=key).send_in(
            AppTransaction(connection, database=DATABASE), order_id=6,
        ):
            case Err(TaskSendInRefused(
                command_id=refused_id,
                refusal=TaskKeyConflict(holder_task_id=holder),
                transaction_after=after,
                retry=retry,
            )):
                assert holder == first.command_id.value
                assert refused_id != first.command_id.value
                assert after is CallerTransactionAfter.USABLE_ANSWER_WRITTEN
                assert retry is SendInRetry.NEVER
            case other:
                raise AssertionError(f"the conflict gave {other!r}")
        # The transaction is usable after the refusal.
        match driver:
            case Driver.SQLALCHEMY:
                _ = connection.execute(text("SELECT 1"))
            case Driver.PSYCOPG:
                _ = connection.execute("SELECT 1")
        answer_sql = CONFLICT_ANSWER_SQL.format(holder=first.command_id.value)
        row = connection.execute(
            text(answer_sql) if driver is Driver.SQLALCHEMY else answer_sql
        ).fetchone()
        assert row is not None
        command_text = str(row[0])
    assert command_text is not None
    match receipt.parse_command_id(command_text):
        case Ok(command_id):
            match app.command_result(command_id):
                case Ok(CommandRefused(TaskKeyConflict(holder_task_id=holder))):
                    assert holder == first.command_id.value
                case other:
                    raise AssertionError(f"the recorded conflict gave {other!r}")
        case Err(refused):
            raise AssertionError(f"the stored command id did not parse: {refused!r}")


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
    with psycopg.connect(DB_URL) as caller:
        caller.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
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
            caller.rollback()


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
    async with async_transaction(Driver.PSYCOPG) as async_connection:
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
    _, _, rest = DB_URL.partition("://")
    engine = create_async_engine(f"postgresql+asyncpg://{rest}")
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

