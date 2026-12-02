"""The parts of a send in the caller's transaction that need no database:
the connection checks, the SQLSTATE of a driver error, the app databases of
the config and of the manifest, and the answers of a command id text.
"""

from __future__ import annotations

import asyncio
import dataclasses
from datetime import timedelta
from types import SimpleNamespace
from typing import Any, Final, cast

import psycopg
import pytest
from psycopg.pq import TransactionStatus
from pydantic import SecretStr
from sqlalchemy import create_engine
from sqlalchemy.exc import DBAPIError

from horsies import (
    CommandAnswerUnreadable,
    CommandReadAsyncContext,
    CommandReadErrorCode,
    CommandReadFailed,
    CommandReadHandleConnectFailed,
    CallerTransactionAfter,
    ConnectionLostSqlState,
    MalformedSqlState,
    NoSqlState,
    SameAsHorsiesDatabase,
    SendInRetry,
    ServerSqlState,
    TaskSendAsyncContext,
    TaskSendInAppDatabaseNotDeclared,
    TaskSendInErrorCode,
    TaskSendInHandleConnectFailed,
    TaskSendInHorsiesSchemaMissing,
    TaskSendInRefused,
    TaskSendInReleaseLineMigrationFailed,
    TaskSendInReleaseLineNewer,
    TaskSendInReleaseLineNotRead,
    TaskSendInReleaseLineNotYetAdvanced,
    TaskSendInReleaseLineSuperseded,
    TaskSendInRowRefused,
    TaskSendInStatementFailed,
    TaskSendInTransactionNotUsable,
    TaskSendInTransactionOnOtherDatabase,
    TaskSendPayloadTooLarge,
    TaskSendSuppressed,
    TaskSendValidationFailed,
    TransactionNotUsableReason,
)
from horsies._catalog.manifest import AppDatabaseManifestSameAsHorsiesDatabase
from horsies.core.errors import ConfigurationError, HorsiesErrorCode, MultipleValidationErrors
from horsies.core.models.app import AppConfig
from horsies.core.models.app_database import app_databases_manifest
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.types.result import Err
from horsies._core import TooManyPendingCalls
from horsies.core.send_in import flow
from horsies.core.send_in.connection import (
    SqlAlchemyReading,
    StatementDriverFailed,
    StatementRow,
    blocking_reason,
    driver_sql_state,
    psycopg_reason,
    sqlalchemy_reason,
)
from horsies.core.send_in.flow import (
    classified_sql_state,
    unclassified_sql_state,
)

pytestmark = [pytest.mark.unit]

DB_URL: Final = "postgresql://user@localhost:1/app"


class _Driver:
    '''A DBAPI connection with an `autocommit` flag.'''

    def __init__(self, autocommit: bool) -> None:
        self.autocommit = autocommit


class _NoFlag:
    '''A DBAPI connection with no `autocommit` flag.'''


def _reading(
    *,
    dialect: str = "postgresql",
    in_transaction: bool = True,
    active: bool = True,
    dbapi: object = None,
) -> SqlAlchemyReading:
    return SqlAlchemyReading(
        dialect_name=dialect,
        in_transaction=in_transaction,
        transaction_active=active,
        dbapi_connection=_Driver(False) if dbapi is None else dbapi,
        driver_connection=None,
    )


class TestSqlAlchemyReasons:
    def test_an_open_transaction_outside_autocommit_holds_the_statement(self) -> None:
        assert sqlalchemy_reason(_reading()) is None

    @pytest.mark.parametrize(
        ("reading", "reason"),
        [
            (_reading(dialect="sqlite"), TransactionNotUsableReason.NOT_POSTGRESQL),
            (_reading(dbapi=_Driver(True)), TransactionNotUsableReason.AUTOCOMMIT),
            (_reading(dbapi=_NoFlag()), TransactionNotUsableReason.AUTOCOMMIT_NOT_READABLE),
            (_reading(in_transaction=False), TransactionNotUsableReason.NO_OPEN_TRANSACTION),
            (_reading(active=False), TransactionNotUsableReason.FAILED_TRANSACTION),
        ],
    )
    def test_each_refused_state_has_its_reason(
        self, reading: SqlAlchemyReading, reason: TransactionNotUsableReason,
    ) -> None:
        assert sqlalchemy_reason(reading) is reason

    def test_a_detached_connection_is_not_connected(self) -> None:
        reading = SqlAlchemyReading(
            dialect_name="postgresql",
            in_transaction=True,
            transaction_active=True,
            dbapi_connection=None,
            driver_connection=None,
        )
        assert sqlalchemy_reason(reading) is TransactionNotUsableReason.NOT_CONNECTED


class TestSqlAlchemyDetached:
    '''A closed or invalidated SQLAlchemy connection holds no DBAPI
    connection. The check reads that first: it raises nothing and checks out
    no new connection (an in-memory SQLite engine; the check reads the state
    before the dialect).'''

    def test_an_invalidated_connection_in_a_transaction_is_not_connected(self) -> None:
        engine = create_engine("sqlite://")
        try:
            with engine.connect() as connection:
                transaction = connection.begin()
                connection.invalidate()
                reason = blocking_reason(connection)
                transaction.rollback()
        finally:
            engine.dispose()
        assert reason is TransactionNotUsableReason.NOT_CONNECTED

    def test_a_closed_connection_is_not_connected(self) -> None:
        engine = create_engine("sqlite://")
        try:
            connection = engine.connect()
            connection.close()
            reason = blocking_reason(connection)
        finally:
            engine.dispose()
        assert reason is TransactionNotUsableReason.NOT_CONNECTED


class TestPsycopgReasons:
    @pytest.mark.parametrize("autocommit", [True, False])
    def test_an_open_transaction_holds_the_statement_also_in_autocommit(
        self, autocommit: bool,
    ) -> None:
        assert psycopg_reason(False, autocommit, TransactionStatus.INTRANS) is None

    @pytest.mark.parametrize(
        ("closed", "autocommit", "status", "reason"),
        [
            (True, False, TransactionStatus.INTRANS, TransactionNotUsableReason.NOT_CONNECTED),
            (False, False, TransactionStatus.UNKNOWN, TransactionNotUsableReason.NOT_CONNECTED),
            (False, False, TransactionStatus.INERROR, TransactionNotUsableReason.FAILED_TRANSACTION),
            (False, True, TransactionStatus.IDLE, TransactionNotUsableReason.AUTOCOMMIT),
            (False, False, TransactionStatus.IDLE, TransactionNotUsableReason.NO_OPEN_TRANSACTION),
            (False, False, TransactionStatus.ACTIVE, TransactionNotUsableReason.NO_OPEN_TRANSACTION),
        ],
    )
    def test_each_refused_state_has_its_reason(
        self,
        closed: bool,
        autocommit: bool,
        status: TransactionStatus,
        reason: TransactionNotUsableReason,
    ) -> None:
        assert psycopg_reason(closed, autocommit, status) is reason


class _OrigWithSqlState(Exception):
    sqlstate = "40001"


class _OrigWithPgCode(Exception):
    pgcode = "23505"


class TestDriverSqlState:
    def test_psycopg_gives_the_server_code(self) -> None:
        assert driver_sql_state(psycopg.errors.UndefinedFunction()) == "42883"

    def test_a_psycopg_error_without_a_server_reply_has_none(self) -> None:
        assert driver_sql_state(psycopg.OperationalError("connection lost")) is None

    def test_sqlalchemy_reads_sqlstate_then_pgcode_of_the_driver_error(self) -> None:
        with_sqlstate = DBAPIError("SELECT 1", None, _OrigWithSqlState())
        with_pgcode = DBAPIError("SELECT 1", None, _OrigWithPgCode())
        without = DBAPIError("SELECT 1", None, Exception("no code"))
        assert driver_sql_state(with_sqlstate) == "40001"
        assert driver_sql_state(with_pgcode) == "23505"
        assert driver_sql_state(without) is None

    def test_an_unclassified_code_keeps_its_shape(self) -> None:
        assert unclassified_sql_state("40P01", False) == ServerSqlState(code="40P01")
        assert unclassified_sql_state("08006", True) == ServerSqlState(code="08006")
        assert unclassified_sql_state("4000", False) == MalformedSqlState(text="4000")
        assert unclassified_sql_state("4000a", False) == MalformedSqlState(text="4000a")
        assert unclassified_sql_state(None, False) == NoSqlState()
        assert unclassified_sql_state(None, True) == ConnectionLostSqlState()

    def test_each_core_kind_has_its_class(self) -> None:
        assert classified_sql_state("DATABASE", "40001") == ServerSqlState(code="40001")
        assert classified_sql_state("DATABASE_CODE_MALFORMED", "x") == MalformedSqlState(text="x")
        assert classified_sql_state("CONNECTION_LOST", None) == ConnectionLostSqlState()
        assert classified_sql_state("NOT_A_DATABASE_ERROR", None) == NoSqlState()
        with pytest.raises(AssertionError):
            _ = classified_sql_state("CONNECTION_LOST", "08006")


def _config(**app_databases: SameAsHorsiesDatabase) -> AppConfig:
    return AppConfig(
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=1),
        database=PostgresConfig(database_url=SecretStr(DB_URL)),
        app_databases=dict(app_databases),
    )


class TestAppDatabasesConfig:
    def test_no_entry_and_valid_entries_build(self) -> None:
        assert _config().app_databases == {}
        config = _config(core=SameAsHorsiesDatabase(), audit_2=SameAsHorsiesDatabase())
        assert set(config.app_databases) == {"core", "audit_2"}

    @pytest.mark.parametrize("name", ["Core", "1core", "core-db", "a" * 64, ""])
    def test_a_name_outside_the_rule_is_refused_with_its_code(self, name: str) -> None:
        with pytest.raises((ConfigurationError, MultipleValidationErrors)) as raised:
            _ = AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(database_url=SecretStr(DB_URL)),
                app_databases={name: SameAsHorsiesDatabase()},
            )
        error = raised.value
        codes = (
            [item.code for item in error.report.refusals]
            if isinstance(error, MultipleValidationErrors)
            else [error.code]
        )
        assert HorsiesErrorCode.CONFIG_INVALID_APP_DATABASES in codes

    def test_more_than_64_entries_are_refused(self) -> None:
        with pytest.raises((ConfigurationError, MultipleValidationErrors)):
            _ = AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=PostgresConfig(database_url=SecretStr(DB_URL)),
                app_databases={f"db_{index}": SameAsHorsiesDatabase() for index in range(65)},
            )

    def test_the_manifest_holds_each_entry_by_name(self) -> None:
        assert app_databases_manifest({"core": SameAsHorsiesDatabase()}) == {
            "core": AppDatabaseManifestSameAsHorsiesDatabase(),
        }
        assert app_databases_manifest({}) == {}


SEND_IN_ERROR_CLASSES: Final[tuple[type, ...]] = (
    TaskSendSuppressed,
    TaskSendAsyncContext,
    TaskSendValidationFailed,
    TaskSendPayloadTooLarge,
    TaskSendInAppDatabaseNotDeclared,
    TaskSendInTransactionNotUsable,
    TaskSendInHandleConnectFailed,
    TaskSendInReleaseLineNewer,
    TaskSendInReleaseLineSuperseded,
    TaskSendInReleaseLineNotYetAdvanced,
    TaskSendInReleaseLineMigrationFailed,
    TaskSendInTransactionOnOtherDatabase,
    TaskSendInRefused,
    TaskSendInHorsiesSchemaMissing,
    TaskSendInReleaseLineNotRead,
    TaskSendInStatementFailed,
    TaskSendInRowRefused,
)
"""Every class of `TaskSendInError`, in the order of the code catalog."""

COMMAND_READ_ERROR_CLASSES: Final[tuple[type, ...]] = (
    CommandReadAsyncContext,
    CommandReadHandleConnectFailed,
    CommandReadFailed,
    CommandAnswerUnreadable,
)
"""Every class of `CommandReadError`, in the order of the code catalog."""


def _field_names(error_class: type) -> set[str]:
    return {field.name for field in dataclasses.fields(error_class)}


class TestErrorClassShape:
    def test_every_send_error_has_its_code_a_message_and_a_cause(self) -> None:
        codes = [
            TaskSendInErrorCode(getattr(error_class, "code"))
            for error_class in SEND_IN_ERROR_CLASSES
        ]
        assert codes == list(TaskSendInErrorCode)
        for error_class in SEND_IN_ERROR_CLASSES:
            assert "message" in _field_names(error_class), error_class.__name__
            assert callable(getattr(error_class, "failure_cause")), error_class.__name__

    def test_every_read_error_has_its_code_a_message_a_retry_rule_and_a_cause(self) -> None:
        codes = [getattr(error_class, "code") for error_class in COMMAND_READ_ERROR_CLASSES]
        assert codes == list(CommandReadErrorCode)
        for error_class in COMMAND_READ_ERROR_CLASSES:
            assert {"message", "retry"} <= _field_names(error_class), error_class.__name__
            assert "retryable" not in _field_names(error_class), error_class.__name__
            assert callable(getattr(error_class, "failure_cause")), error_class.__name__


@dataclasses.dataclass(frozen=True)
class FakeLineNotYetAdvanced:
    stored: str
    own_line: int
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeLineMigrationFailed:
    from_line: int
    to_line: int
    own_line: int
    version: int
    sqlstate: str
    failure: str
    failed_at: str
    message: str
    transaction_after: str
    retry: str


LINE_FAILED_AT: Final = "2026-12-02 08:30:00 UTC"
LINE_REFUSED: Final = FakeLineNotYetAdvanced(
    "migrating 2 -> 3", 3, "not yet", "USABLE_NOTHING_WRITTEN", "AFTER_LINE_SETTLES",
)
LINE_FAILED: Final = FakeLineMigrationFailed(
    2, 3, 3, 1024, "23505", "a test refusal", LINE_FAILED_AT,
    "the advance failed", "USABLE_NOTHING_WRITTEN", "NEVER",
)


def _line_broker(line_answer: object) -> Any:
    '''A broker that classifies every statement failure as the refusal as not
    yet advanced, and whose read of the failure record gives `line_answer`.'''

    async def failure_async(*_args: object, **_kwargs: object) -> object:
        return LINE_REFUSED

    async def line_record_async(_record: object) -> object:
        return line_answer

    return SimpleNamespace(
        send_in_failure=lambda *_args, **_kwargs: LINE_REFUSED,
        send_in_failure_async=failure_async,
        send_in_line_record=lambda _record: line_answer,
        send_in_line_record_async=line_record_async,
    )


@pytest.fixture
def fake_line_records(monkeypatch: pytest.MonkeyPatch) -> None:
    '''Replace the line records of the core in `flow` by dataclasses of the
    same fields, and the statement runs by a failed driver call.'''
    monkeypatch.setattr(flow, "SendInLineNotYetAdvanced", FakeLineNotYetAdvanced)
    monkeypatch.setattr(flow, "SendInLineMigrationFailed", FakeLineMigrationFailed)
    failed = StatementDriverFailed(
        error=RuntimeError("refused"), sql_state="P0001", connection_lost=False,
    )

    async def run_async(*_args: object) -> StatementDriverFailed:
        return failed

    monkeypatch.setattr(flow, "run_blocking", lambda *_args: failed)
    monkeypatch.setattr(flow, "run_async", run_async)


def _statement_blocking(broker: Any) -> Any:
    return flow._statement_blocking(
        broker, cast(Any, None), cast(Any, SimpleNamespace(statement="s")),
        cast(Any, SimpleNamespace(name="core")), cast(Any, None),
    )


def _statement_async(broker: Any) -> Any:
    return asyncio.run(
        flow._statement_async(
            broker, cast(Any, None), cast(Any, SimpleNamespace(statement="s")),
            cast(Any, SimpleNamespace(name="core")), cast(Any, None),
        )
    )


def _assert_migration_failed(error: object) -> None:
    assert isinstance(error, TaskSendInReleaseLineMigrationFailed)
    assert (error.from_line, error.to_line, error.own_line) == (2, 3, 3)
    assert error.version == 1024
    assert error.sqlstate == "23505"
    assert error.failure == "a test refusal"
    assert error.failed_at == LINE_FAILED_AT
    assert error.message == "the advance failed"
    assert error.transaction_after is CallerTransactionAfter.USABLE_NOTHING_WRITTEN
    assert error.retry is SendInRetry.NEVER


@pytest.mark.usefixtures("fake_line_records")
class TestLineRecord:
    def test_a_recorded_failed_migration_gives_its_class(self) -> None:
        for result in (
            _statement_blocking(_line_broker(LINE_FAILED)),
            _statement_async(_line_broker(LINE_FAILED)),
        ):
            assert isinstance(result, Err)
            _assert_migration_failed(result.err_value)

    def test_a_refusal_that_stands_keeps_the_not_yet_advanced_class(self) -> None:
        for result in (
            _statement_blocking(_line_broker(LINE_REFUSED)),
            _statement_async(_line_broker(LINE_REFUSED)),
        ):
            assert isinstance(result, Err)
            assert isinstance(result.err_value, TaskSendInReleaseLineNotYetAdvanced)
            assert result.err_value.retry is SendInRetry.AFTER_LINE_SETTLES

    def test_a_refused_call_of_the_record_read_is_a_handle_failure(self) -> None:
        refusal = TooManyPendingCalls("CoreHandle.send_in_line_record", 65_536)
        result = _statement_blocking(_line_broker(refusal))
        assert isinstance(result, Err)
        assert isinstance(result.err_value, TaskSendInHandleConnectFailed)

    def test_the_row_of_a_refused_statement_reads_the_record_too(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(flow, "run_blocking", lambda *_args: StatementRow(values=()))
        monkeypatch.setattr(flow, "decode_send_in", lambda *_args: LINE_REFUSED)
        result = _statement_blocking(_line_broker(LINE_FAILED))
        assert isinstance(result, Err)
        _assert_migration_failed(result.err_value)
