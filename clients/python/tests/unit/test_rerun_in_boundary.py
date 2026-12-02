"""The parts of a rerun in the caller's transaction that need no database:
the checks before any statement, the answers of a rerun command id text, the
shape of every error class, the mapping of each core record to its public
class, and the choice of the record that a command id reads.

The records of the core cannot be built in Python, so the mapping tests
replace the record classes that `rerun_flow` and `flow` match on with
dataclasses of the same fields.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
from datetime import timedelta
from enum import Enum
from types import SimpleNamespace
from typing import Any, Final, cast
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr
from sqlalchemy import Connection, create_engine
from sqlalchemy.exc import ResourceClosedError
from sqlalchemy.ext.asyncio import AsyncConnection

from horsies import (
    AppTransaction,
    CallerTransactionAfter,
    CommandApplied,
    CommandId,
    CommandIdNotAUuid,
    CommandIdNotCanonical,
    CommandIdNotVersion7,
    CommandNotRecorded,
    CommandPending,
    CommandRefused,
    ConnectionLostSqlState,
    FamilyNotRecorded,
    FamilyRecorded,
    InstallationNotRecorded,
    InstallationRecorded,
    NotEligibleReason,
    Ok,
    PostgresConfig,
    RerunCommand,
    RerunEnqueued,
    RerunEnqueuePolicy,
    RerunInAppDatabaseNotDeclared,
    RerunInAsyncContext,
    RerunInClientFamilyMismatch,
    RerunInErrorCode,
    RerunInHandleConnectFailed,
    RerunInHorsiesSchemaMissing,
    RerunInIdempotencyKeyRefused,
    RerunInValidationFailed,
    ClientFamily,
    InputDisposition,
    RerunInputCorrupt,
    RerunInputUnavailable,
    RerunInRefused,
    RerunInReleaseLineMigrationFailed,
    RerunInReleaseLineNewer,
    RerunInReleaseLineNotRead,
    RerunInReleaseLineNotYetAdvanced,
    RerunInReleaseLineSuperseded,
    RerunInRetryCodeNotDeclared,
    RerunInRowRefused,
    RerunInStatementFailed,
    RerunInTaskNotRegistered,
    RerunInTransactionNotUsable,
    RerunInTransactionOnOtherDatabase,
    RerunInUnknownStoredFamily,
    RerunKeyConflict,
    RerunKeyReplayed,
    RerunNotEligible,
    RerunRetentionClassNotRegistered,
    RerunSourceAbsent,
    RerunSourceCorrupt,
    RerunSourceLive,
    SameAsHorsiesDatabase,
    SendInRetry,
    TaskAbsenceReason,
    TransactionNotUsableReason,
)
from horsies._core import TooManyPendingCalls
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.tasks import RetryPolicy, TaskError
from horsies.core.send_in import flow, rerun_flow
from horsies.core.send_in.connection import StatementDriverFailed
from horsies.core.send_in.flow import TaskSendAnswers
from horsies.core.send_in.rerun_flow import (
    RERUN_ANSWERS,
    RerunAnswers,
    rerun_request,
    statement_error,
)
from horsies.core.send_in.types import CommandReadAsyncContext, CommandReadHandleConnectFailed
from horsies.core.telemetry.send_telemetry import NO_TRACE_CARRIER
from horsies.core.types.result import Err, Result

pytestmark = [pytest.mark.unit]

DB_URL: Final = "postgresql://user@127.0.0.1:1/app"
DATABASE: Final = "core"
SOURCE: Final = UUID("0192f0a0-0000-7000-8000-000000000001")
OWNER: Final = UUID("0192f0a0-0000-7000-8000-000000000002")
ROOT: Final = UUID("0192f0a0-0000-7000-8000-000000000003")
NEW: Final = UUID("0192f0a0-0000-7000-8000-000000000004")


def _app() -> Horsies:
    return Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(database_url=SecretStr(DB_URL)),
            app_databases={DATABASE: SameAsHorsiesDatabase()},
        )
    )


def _command() -> RerunCommand:
    return RerunCommand(source_task_id=SOURCE, good_until=None)


def _policy() -> RerunEnqueuePolicy:
    return RerunEnqueuePolicy(
        retention=timedelta(days=30),
        retain_rerun_input=True,
        reservation_window=timedelta(hours=24),
    )


def _transaction(connection: object, database: str = DATABASE) -> AppTransaction[Any]:
    return AppTransaction(connection, database=database)


def _blocking_mock(
    *,
    autocommit: bool = False,
    in_transaction: bool = True,
    closed: bool = False,
) -> MagicMock:
    '''A SQLAlchemy `Connection` stand-in with the state that the check reads.

    `Connection` sets `dialect` in `__init__`, so the spec has no such
    attribute to read: the stand-in is given one.'''
    connection = MagicMock(spec=Connection)
    connection.closed = False
    connection.invalidated = False
    connection.dialect = SimpleNamespace(name="postgresql")
    connection.in_transaction.return_value = in_transaction
    connection.get_transaction.return_value = None
    if closed:
        type(connection).connection = property(
            lambda _self: (_ for _ in ()).throw(ResourceClosedError("closed")),
        )
    else:
        connection.connection.dbapi_connection = SimpleNamespace(autocommit=autocommit)
        connection.connection.driver_connection = None
    return connection


def _async_mock(
    *,
    autocommit: bool = False,
    in_transaction: bool = True,
    closed: bool = False,
) -> MagicMock:
    '''An `AsyncConnection` stand-in with the state that the check reads.'''
    connection = MagicMock(spec=AsyncConnection)
    connection.closed = False
    connection.invalidated = False
    connection.dialect.name = "postgresql"
    connection.in_transaction.return_value = in_transaction
    connection.get_transaction.return_value = None
    connection.execute = AsyncMock()
    if closed:
        connection.get_raw_connection = AsyncMock(side_effect=ResourceClosedError("closed"))
    else:
        connection.get_raw_connection = AsyncMock(
            return_value=SimpleNamespace(
                dbapi_connection=SimpleNamespace(autocommit=autocommit),
                driver_connection=None,
            ),
        )
    return connection


CONNECTION_CASES: Final = [
    ({"autocommit": True}, TransactionNotUsableReason.AUTOCOMMIT),
    ({"in_transaction": False}, TransactionNotUsableReason.NO_OPEN_TRANSACTION),
    ({"closed": True}, TransactionNotUsableReason.NOT_CONNECTED),
]


def _assert_not_usable(result: object, reason: TransactionNotUsableReason) -> None:
    match result:
        case Err(
            RerunInTransactionNotUsable(
                database="core",
                reason=refused,
                transaction_after=CallerTransactionAfter.UNCHANGED,
                retry=SendInRetry.NEVER,
            )
        ):
            assert refused is reason
        case other:
            raise AssertionError(f"expected TransactionNotUsable({reason}), got {other!r}")


class TestChecksBeforeAnyStatement:
    @pytest.mark.parametrize(("state", "reason"), CONNECTION_CASES)
    def test_the_blocking_rerun_refuses_a_connection_that_cannot_hold_it(
        self, state: dict[str, bool], reason: TransactionNotUsableReason,
    ) -> None:
        connection = _blocking_mock(**state)

        result = _app().rerun_task_in(_transaction(connection), _command(), _policy())

        _assert_not_usable(result, reason)
        assert connection.execute.call_count == 0

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("state", "reason"), CONNECTION_CASES)
    async def test_the_async_rerun_refuses_a_connection_that_cannot_hold_it(
        self, state: dict[str, bool], reason: TransactionNotUsableReason,
    ) -> None:
        connection = _async_mock(**state)

        result = await _app().rerun_task_in_async(_transaction(connection), _command(), _policy())

        _assert_not_usable(result, reason)
        assert connection.execute.await_count == 0

    def test_a_sqlite_connection_is_not_postgresql(self) -> None:
        engine = create_engine("sqlite://")
        try:
            with engine.connect() as connection:
                result = _app().rerun_task_in(_transaction(connection), _command(), _policy())
        finally:
            engine.dispose()
        _assert_not_usable(result, TransactionNotUsableReason.NOT_POSTGRESQL)

    def test_an_undeclared_app_database_is_refused_before_the_connection_check(self) -> None:
        connection = _blocking_mock(autocommit=True)

        result = _app().rerun_task_in(_transaction(connection, "audit"), _command(), _policy())

        match result:
            case Err(
                RerunInAppDatabaseNotDeclared(
                    database="audit",
                    declared=("core",),
                    transaction_after=CallerTransactionAfter.UNCHANGED,
                    retry=SendInRetry.NEVER,
                )
            ):
                pass
            case other:
                raise AssertionError(f"an undeclared database gave {other!r}")

    @pytest.mark.asyncio
    async def test_an_undeclared_app_database_is_refused_by_the_async_form(self) -> None:
        result = await _app().rerun_task_in_async(
            _transaction(_async_mock(), "audit"), _command(), _policy(),
        )

        assert isinstance(result, Err)
        assert isinstance(result.err_value, RerunInAppDatabaseNotDeclared)

    @pytest.mark.asyncio
    async def test_the_blocking_form_refuses_a_thread_that_runs_an_event_loop(self) -> None:
        connection = _blocking_mock()

        result = _app().rerun_task_in(_transaction(connection), _command(), _policy())

        match result:
            case Err(
                RerunInAsyncContext(
                    message=message,
                    transaction_after=CallerTransactionAfter.UNCHANGED,
                    retry=SendInRetry.USE_ASYNC_FORM,
                )
            ):
                assert "rerun_task_in_async" in message
            case other:
                raise AssertionError(f"a blocking rerun on the loop gave {other!r}")
        assert connection.execute.call_count == 0

    def test_the_blocking_read_refuses_a_thread_that_runs_an_event_loop(self) -> None:
        async def read_on_the_loop() -> object:
            return _app().command_result(CommandId(NEW, RERUN_ANSWERS))

        match asyncio.run(read_on_the_loop()):
            case Err(CommandReadAsyncContext()):
                pass
            case other:
                raise AssertionError(f"a blocking read on the loop gave {other!r}")


@pytest.mark.parametrize("method", [Horsies.rerun_task_in, Horsies.rerun_task_in_async])
def test_the_transaction_is_positional_only(method: object) -> None:
    """The transaction is positional-only, as in `send_in`: a keyword named
    `transaction` never collides with the call's own argument."""
    parameters = inspect.signature(cast(Any, method)).parameters
    assert parameters["transaction"].kind is inspect.Parameter.POSITIONAL_ONLY
    assert parameters["command"].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD


class TestRerunCommandIdText:
    def test_the_text_of_a_rerun_command_id_restores_it(self) -> None:
        app = _app()
        command_id = CommandId(NEW, RERUN_ANSWERS)

        match app.parse_rerun_command_id(str(command_id)):
            case Ok(parsed):
                assert parsed == command_id
                assert isinstance(parsed.answers, RerunAnswers)
            case other:
                raise AssertionError(f"{other!r}")

    def test_a_bad_text_names_its_rule(self) -> None:
        app = _app()
        match app.parse_rerun_command_id("not a uuid"):
            case Err(CommandIdNotAUuid()):
                pass
            case other:
                raise AssertionError(f"{other!r}")
        match app.parse_rerun_command_id(str(NEW).upper()):
            case Err(CommandIdNotCanonical()):
                pass
            case other:
                raise AssertionError(f"{other!r}")
        match app.parse_rerun_command_id(str(uuid4())):
            case Err(CommandIdNotVersion7(version=4)):
                pass
            case other:
                raise AssertionError(f"{other!r}")


RERUN_IN_ERROR_CLASSES: Final[tuple[type, ...]] = (
    RerunInAsyncContext,
    RerunInValidationFailed,
    RerunInAppDatabaseNotDeclared,
    RerunInTransactionNotUsable,
    RerunInHandleConnectFailed,
    RerunInReleaseLineNewer,
    RerunInReleaseLineSuperseded,
    RerunInReleaseLineNotYetAdvanced,
    RerunInReleaseLineMigrationFailed,
    RerunInTransactionOnOtherDatabase,
    RerunInRefused,
    RerunInClientFamilyMismatch,
    RerunInUnknownStoredFamily,
    RerunInIdempotencyKeyRefused,
    RerunInRetryCodeNotDeclared,
    RerunInTaskNotRegistered,
    RerunInHorsiesSchemaMissing,
    RerunInReleaseLineNotRead,
    RerunInStatementFailed,
    RerunInRowRefused,
)
"""Every class of `RerunInError`, in the order of the code catalog."""


class TestErrorClassShape:
    def test_every_error_has_its_code_in_catalog_order(self) -> None:
        codes = [
            RerunInErrorCode(getattr(error_class, "code"))
            for error_class in RERUN_IN_ERROR_CLASSES
        ]
        assert codes == list(RerunInErrorCode)

    def test_every_error_has_a_message_a_state_a_retry_rule_and_a_cause(self) -> None:
        for error_class in RERUN_IN_ERROR_CLASSES:
            names = {field.name for field in dataclasses.fields(error_class)}
            assert {"message", "transaction_after", "retry"} <= names, error_class.__name__
            assert callable(getattr(error_class, "failure_cause")), error_class.__name__

    def test_a_statement_failure_names_the_driver_error_as_its_cause(self) -> None:
        driver_error = RuntimeError("boom")
        error = RerunInStatementFailed(
            database=DATABASE,
            sql_state=ConnectionLostSqlState(),
            driver_error=driver_error,
            message="a rerun statement failed",
            transaction_after=CallerTransactionAfter.ABORTED,
            retry=SendInRetry.WHOLE_TRANSACTION,
        )
        assert error.failure_cause() is driver_error


@dataclasses.dataclass(frozen=True)
class FakeRefusedRecord:
    command_id: UUID
    refusal: Any
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeFamilyRecord:
    stored: str | None
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeUnknownFamilyRecord:
    stored: str
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeKeyRecord:
    cause: str
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeRetryCodeRecord:
    task_name: str
    retry_code: str
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeTaskRecord:
    task_name: str
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeLineNewer:
    stored: str
    own_line: int
    missing_function_sql_state: str | None
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeLineSuperseded:
    own_line: int
    to_line: int
    missing_function_sql_state: str | None
    message: str
    transaction_after: str
    retry: str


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


@dataclasses.dataclass(frozen=True)
class FakeOtherInstallation:
    database: str
    expected: UUID
    found: UUID | None
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeSchemaMissing:
    database: str
    sql_state: str
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeLineNotRead:
    database: str
    sql_state: str
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeStatementFailed:
    database: str
    sql_state_kind: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeRowRefused:
    database: str
    detail: str
    message: str
    transaction_after: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeSourceLive:
    source_task_id: UUID


@dataclasses.dataclass(frozen=True)
class FakeSourceAbsent:
    source_task_id: UUID
    reason: str


@dataclasses.dataclass(frozen=True)
class FakeSourceCorrupt:
    source_task_id: UUID
    detail: str


@dataclasses.dataclass(frozen=True)
class FakeNotEligible:
    source_task_id: UUID
    reason: str


@dataclasses.dataclass(frozen=True)
class FakeInputUnavailable:
    source_task_id: UUID
    disposition: str


@dataclasses.dataclass(frozen=True)
class FakeInputCorrupt:
    source_task_id: UUID
    detail: str


@dataclasses.dataclass(frozen=True)
class FakeKeyConflict:
    source_task_id: UUID
    owner_task_id: UUID


@dataclasses.dataclass(frozen=True)
class FakeClassNotRegistered:
    source_task_id: UUID
    class_key: str


@dataclasses.dataclass(frozen=True)
class FakeCommandEnqueued:
    new_task_id: UUID
    source_task_id: UUID
    rerun_root_task_id: UUID


@dataclasses.dataclass(frozen=True)
class FakeCommandKeyReplayed:
    existing_task_id: UUID


@dataclasses.dataclass(frozen=True)
class FakeTaskSendEnqueued:
    task_id: UUID


@dataclasses.dataclass(frozen=True)
class FakeTaskSendKeyReplayed:
    task_id: UUID


@dataclasses.dataclass(frozen=True)
class FakeTaskSendKeyConflict:
    holder_task_id: UUID


@dataclasses.dataclass(frozen=True)
class FakeTaskSendClassNotRegistered:
    class_key: str


@dataclasses.dataclass(frozen=True)
class FakePending:
    pass


@dataclasses.dataclass(frozen=True)
class FakeNotRecorded:
    pass


@dataclasses.dataclass(frozen=True)
class FakeReadHandleFailed:
    message: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeReadFailed:
    message: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeAnswerUnreadable:
    detail: str
    message: str


@dataclasses.dataclass(frozen=True)
class FakeSendInHandleFailed:
    message: str
    retry: str


@dataclasses.dataclass(frozen=True)
class FakeValidationFailedRecord:
    message: str


@dataclasses.dataclass(frozen=True)
class FakeReadPrepared:
    statement: str
    command_id: UUID


RERUN_FLOW_RECORDS: Final[dict[str, type]] = {
    "RerunInRefusedRecord": FakeRefusedRecord,
    "RerunInClientFamilyMismatchRecord": FakeFamilyRecord,
    "RerunInUnknownStoredFamilyRecord": FakeUnknownFamilyRecord,
    "RerunInIdempotencyKeyRefusedRecord": FakeKeyRecord,
    "RerunInRetryCodeNotDeclaredRecord": FakeRetryCodeRecord,
    "RerunInTaskNotRegisteredRecord": FakeTaskRecord,
    "RerunInValidationFailedRecord": FakeValidationFailedRecord,
    "RerunInReadPrepared": FakeReadPrepared,
    "SendInLineNewer": FakeLineNewer,
    "SendInLineSuperseded": FakeLineSuperseded,
    "SendInLineNotYetAdvanced": FakeLineNotYetAdvanced,
    "SendInLineMigrationFailed": FakeLineMigrationFailed,
    "RerunInLineMigrationFailed": FakeLineMigrationFailed,
    "SendInOtherInstallation": FakeOtherInstallation,
    "SendInSchemaMissing": FakeSchemaMissing,
    "SendInLineNotRead": FakeLineNotRead,
    "SendInStatementFailed": FakeStatementFailed,
    "SendInRowRefused": FakeRowRefused,
    "SendInHandleFailed": FakeSendInHandleFailed,
    "RerunSourceLiveRecord": FakeSourceLive,
    "RerunSourceAbsentRecord": FakeSourceAbsent,
    "RerunSourceCorruptRecord": FakeSourceCorrupt,
    "RerunNotEligibleRecord": FakeNotEligible,
    "RerunInputUnavailableRecord": FakeInputUnavailable,
    "RerunInputCorruptRecord": FakeInputCorrupt,
    "RerunKeyConflictRecord": FakeKeyConflict,
    "RerunClassNotRegisteredRecord": FakeClassNotRegistered,
    "RerunCommandEnqueuedRecord": FakeCommandEnqueued,
    "RerunCommandKeyReplayedRecord": FakeCommandKeyReplayed,
    "CommandEnqueuedRecord": FakeTaskSendEnqueued,
    "CommandKeyReplayedRecord": FakeTaskSendKeyReplayed,
    "CommandKeyConflictRecord": FakeTaskSendKeyConflict,
    "CommandClassNotRegisteredRecord": FakeTaskSendClassNotRegistered,
    "CommandPendingRecord": FakePending,
    "CommandNotRecordedRecord": FakeNotRecorded,
    "CommandReadHandleFailedRecord": FakeReadHandleFailed,
    "CommandReadFailedRecord": FakeReadFailed,
    "CommandAnswerUnreadableRecord": FakeAnswerUnreadable,
}
"""The record classes that `rerun_flow` and `flow` match on, by name, and the
dataclass that stands in for each."""


@pytest.fixture
def fake_records(monkeypatch: pytest.MonkeyPatch) -> None:
    '''Replace the record classes of the core in `rerun_flow` and `flow` by
    dataclasses of the same fields.'''
    for module in (rerun_flow, flow):
        for name, fake in RERUN_FLOW_RECORDS.items():
            if hasattr(module, name):
                monkeypatch.setattr(module, name, fake)


def _fields(**more: object) -> dict[str, Any]:
    return {
        "message": "the core text",
        "transaction_after": "USABLE_ANSWER_WRITTEN",
        "retry": "NEVER",
        **more,
    }


def _refused(refusal: object) -> RerunInRefused:
    '''The error that `statement_error` gives for a refusal record.'''
    record = FakeRefusedRecord(command_id=NEW, refusal=refusal, **_fields())
    error = statement_error(cast(Any, record), None)
    assert isinstance(error, RerunInRefused)
    assert error.command_id == CommandId(NEW, RERUN_ANSWERS)
    assert isinstance(error.command_id.answers, RerunAnswers)
    assert error.message == "the core text"
    assert error.transaction_after is CallerTransactionAfter.USABLE_ANSWER_WRITTEN
    assert error.retry is SendInRetry.NEVER
    return error


@pytest.mark.usefixtures("fake_records")
class TestRefusalMapping:
    '''Each refusal carries the source task id that the core gave.'''

    def test_a_live_source(self) -> None:
        assert _refused(FakeSourceLive(SOURCE)).refusal == RerunSourceLive(source_task_id=SOURCE)

    @pytest.mark.parametrize("reason", list(TaskAbsenceReason), ids=lambda reason: reason.value)
    def test_an_absent_source_has_the_staged_reason(self, reason: TaskAbsenceReason) -> None:
        assert _refused(FakeSourceAbsent(SOURCE, reason.value)).refusal == RerunSourceAbsent(
            source_task_id=SOURCE, reason=reason,
        )

    def test_a_source_that_does_not_decode(self) -> None:
        assert _refused(FakeSourceCorrupt(SOURCE, "bad status")).refusal == RerunSourceCorrupt(
            source_task_id=SOURCE, detail="bad status",
        )

    @pytest.mark.parametrize("reason", list(NotEligibleReason), ids=lambda reason: reason.value)
    def test_a_source_that_cannot_be_rerun(self, reason: NotEligibleReason) -> None:
        assert _refused(FakeNotEligible(SOURCE, reason.value)).refusal == RerunNotEligible(
            source_task_id=SOURCE, reason=reason,
        )

    @pytest.mark.parametrize(
        "disposition", list(InputDisposition), ids=lambda disposition: disposition.value,
    )
    def test_input_that_is_not_stored_has_its_disposition(
        self, disposition: InputDisposition,
    ) -> None:
        refusal = _refused(FakeInputUnavailable(SOURCE, disposition.value)).refusal
        assert refusal == RerunInputUnavailable(source_task_id=SOURCE, disposition=disposition)
        assert isinstance(refusal, RerunInputUnavailable)
        assert isinstance(refusal.disposition, InputDisposition)

    def test_a_disposition_outside_the_catalog_is_a_defect(self) -> None:
        with pytest.raises(ValueError):
            _ = _refused(FakeInputUnavailable(SOURCE, "INLINE"))

    def test_input_that_does_not_decode(self) -> None:
        assert _refused(FakeInputCorrupt(SOURCE, "digest")).refusal == RerunInputCorrupt(
            source_task_id=SOURCE, detail="digest",
        )

    def test_a_key_conflict(self) -> None:
        assert _refused(FakeKeyConflict(SOURCE, OWNER)).refusal == RerunKeyConflict(
            source_task_id=SOURCE, owner_task_id=OWNER,
        )

    def test_a_class_that_is_not_registered(self) -> None:
        assert _refused(FakeClassNotRegistered(SOURCE, "standard_8d")).refusal == (
            RerunRetentionClassNotRegistered(source_task_id=SOURCE, class_key="standard_8d")
        )


def _error(record: object) -> Any:
    return statement_error(cast(Any, record), None)


@pytest.mark.usefixtures("fake_records")
class TestErrorMapping:
    def test_a_newer_line_keeps_stored_and_how_it_was_seen(self) -> None:
        newer = _error(FakeLineNewer("settled 3", 3, None, "text", "USABLE_NOTHING_WRITTEN", "NEVER"))
        assert isinstance(newer, RerunInReleaseLineNewer)
        assert newer.stored == "settled 3"
        assert newer.own_line == 3
        assert newer.seen == rerun_flow.line_seen(None)
        assert newer.transaction_after is CallerTransactionAfter.USABLE_NOTHING_WRITTEN

        missing = _error(FakeLineNewer("settled 3", 3, "42883", "text", "ABORTED", "NEVER"))
        assert isinstance(missing, RerunInReleaseLineNewer)
        assert missing.seen == rerun_flow.line_seen("42883")

    def test_a_superseded_line_keeps_to_line_and_how_it_was_seen(self) -> None:
        superseded = _error(FakeLineSuperseded(2, 3, None, "text", "USABLE_NOTHING_WRITTEN", "NEVER"))
        assert isinstance(superseded, RerunInReleaseLineSuperseded)
        assert superseded.own_line == 2
        assert superseded.to_line == 3
        assert superseded.seen == rerun_flow.line_seen(None)
        assert superseded.transaction_after is CallerTransactionAfter.USABLE_NOTHING_WRITTEN

        missing = _error(FakeLineSuperseded(2, 3, "42883", "text", "ABORTED", "NEVER"))
        assert isinstance(missing, RerunInReleaseLineSuperseded)
        assert missing.seen == rerun_flow.line_seen("42883")

    def test_each_record_has_its_class_with_the_core_state_and_retry_rule(self) -> None:
        after = "USABLE_NOTHING_WRITTEN"
        not_yet = _error(FakeLineNotYetAdvanced("target 4", 3, "text", after, "AFTER_LINE_SETTLES"))
        assert isinstance(not_yet, RerunInReleaseLineNotYetAdvanced)
        assert not_yet.retry is SendInRetry.AFTER_LINE_SETTLES

        recorded = _error(FakeOtherInstallation(DATABASE, NEW, OWNER, "text", after, "NEVER"))
        assert isinstance(recorded, RerunInTransactionOnOtherDatabase)
        assert recorded.found == InstallationRecorded(installation_id=OWNER)
        none_recorded = _error(FakeOtherInstallation(DATABASE, NEW, None, "text", after, "NEVER"))
        assert none_recorded.found == InstallationNotRecorded()

        schema = _error(FakeSchemaMissing(DATABASE, "42883", "text", "ABORTED", "NEVER"))
        assert isinstance(schema, RerunInHorsiesSchemaMissing)
        assert schema.sql_state == "42883"
        assert schema.transaction_after is CallerTransactionAfter.ABORTED

        not_read = _error(FakeLineNotRead(DATABASE, "42P01", "read failed", "ABORTED", "WHEN_CAUSE_CLEARS"))
        assert isinstance(not_read, RerunInReleaseLineNotRead)
        assert not_read.message == "read failed"
        assert not_read.retry is SendInRetry.WHEN_CAUSE_CLEARS

        row = _error(FakeRowRefused(DATABASE, "two rows", "text", "MAY_HAVE_WRITTEN", "NEVER"))
        assert isinstance(row, RerunInRowRefused)
        assert row.transaction_after is CallerTransactionAfter.MAY_HAVE_WRITTEN

    def test_a_family_that_is_not_python(self) -> None:
        rust = _error(FakeFamilyRecord("RUST", "text", "USABLE_NOTHING_WRITTEN", "NEVER"))
        assert isinstance(rust, RerunInClientFamilyMismatch)
        assert rust.stored == FamilyRecorded(family=ClientFamily.RUST)
        typescript = _error(FakeFamilyRecord("TYPESCRIPT", "text", "USABLE_NOTHING_WRITTEN", "NEVER"))
        assert typescript.stored == FamilyRecorded(family=ClientFamily.TYPESCRIPT)
        none = _error(FakeFamilyRecord(None, "text", "USABLE_NOTHING_WRITTEN", "NEVER"))
        assert none.stored == FamilyNotRecorded()

    def test_a_stored_family_that_is_not_a_family(self) -> None:
        error = _error(FakeUnknownFamilyRecord("GO", "text", "USABLE_NOTHING_WRITTEN", "NEVER"))
        assert isinstance(error, RerunInUnknownStoredFamily)
        assert error.stored == "GO"

    def test_a_key_that_is_not_valid(self) -> None:
        error = _error(FakeKeyRecord("must be non-empty", "text", "USABLE_NOTHING_WRITTEN", "NEVER"))
        assert isinstance(error, RerunInIdempotencyKeyRefused)
        assert error.cause == "must be non-empty"

    def test_the_checks_of_the_stored_retry_list(self) -> None:
        undeclared = _error(
            FakeRetryCodeRecord("charge", "TRANSIENT", "text", "USABLE_NOTHING_WRITTEN", "NEVER"),
        )
        assert isinstance(undeclared, RerunInRetryCodeNotDeclared)
        assert (undeclared.task_name, undeclared.retry_code) == ("charge", "TRANSIENT")
        unregistered = _error(FakeTaskRecord("charge", "text", "USABLE_NOTHING_WRITTEN", "NEVER"))
        assert isinstance(unregistered, RerunInTaskNotRegistered)
        assert unregistered.task_name == "charge"

    def test_a_driver_failure_is_classified_by_the_core(self) -> None:
        from horsies.core.send_in.connection import StatementDriverFailed

        driver = StatementDriverFailed(RuntimeError("lock timeout"), "55P03", False)
        error = statement_error(
            cast(Any, FakeStatementFailed(DATABASE, "DATABASE", "ABORTED", "DRIVER_RULE")),
            driver,
        )
        assert isinstance(error, RerunInStatementFailed)
        assert error.sql_state.code == "55P03"  # pyright: ignore[reportAttributeAccessIssue]
        assert error.driver_error is driver.error
        assert "a rerun statement failed" in error.message
        assert error.retry is SendInRetry.DRIVER_RULE

    def test_a_statement_failure_with_no_driver_failure_is_a_defect(self) -> None:
        with pytest.raises(AssertionError):
            _ = _error(FakeStatementFailed(DATABASE, "DATABASE", "ABORTED", "DRIVER_RULE"))


class _FakeBroker:
    '''A broker that gives fixed answers and records the reads that it
    served.'''

    def __init__(self, *, task_send: object, rerun: object) -> None:
        self.task_send = task_send
        self.rerun = rerun
        self.reads: list[str] = []

    def task_send_command_result(self, command_id: UUID) -> object:
        self.reads.append(f"task_send:{command_id}")
        return self.task_send

    def rerun_command_result(self, command_id: UUID) -> object:
        self.reads.append(f"rerun:{command_id}")
        return self.rerun


def _broker(task_send: object, rerun: object) -> tuple[_FakeBroker, PostgresBroker]:
    broker = _FakeBroker(task_send=task_send, rerun=rerun)
    return broker, cast(PostgresBroker, broker)


def _no_handle(task_id: UUID) -> Any:
    raise AssertionError(f"no handle is built here ({task_id})")


LINE_FAILED_AT: Final = "2026-12-02 08:30:00 UTC"
LINE_FAILURE_REFUSED: Final = FakeLineNotYetAdvanced(
    "migrating 2 -> 3", 3, "not yet", "USABLE_NOTHING_WRITTEN", "AFTER_LINE_SETTLES",
)
LINE_FAILURE_RECORDED: Final = FakeLineMigrationFailed(
    2, 3, 3, 1024, "23505", "a test refusal", LINE_FAILED_AT,
    "the advance failed", "USABLE_NOTHING_WRITTEN", "NEVER",
)


def _line_broker(line_answer: object) -> Any:
    '''A broker whose statement classification gives the refusal as not yet
    advanced, and whose read of the failure record gives `line_answer`.'''

    async def failure_async(*_args: object, **_kwargs: object) -> object:
        return LINE_FAILURE_REFUSED

    async def line_record_async(_record: object) -> object:
        return line_answer

    return SimpleNamespace(
        rerun_in_failure=lambda *_args, **_kwargs: LINE_FAILURE_REFUSED,
        rerun_in_failure_async=failure_async,
        rerun_in_line_record=lambda _record: line_answer,
        rerun_in_line_record_async=line_record_async,
    )


def _driver_failed() -> StatementDriverFailed:
    return StatementDriverFailed(error=RuntimeError("refused"), sql_state="P0001", connection_lost=False)


def _line_database() -> Any:
    return SimpleNamespace(name=DATABASE)


def _assert_migration_failed(error: object) -> None:
    assert isinstance(error, RerunInReleaseLineMigrationFailed)
    assert (error.from_line, error.to_line, error.own_line) == (2, 3, 3)
    assert error.version == 1024
    assert error.sqlstate == "23505"
    assert error.failure == "a test refusal"
    assert error.failed_at == LINE_FAILED_AT
    assert error.message == "the advance failed"
    assert error.transaction_after is CallerTransactionAfter.USABLE_NOTHING_WRITTEN
    assert error.retry is SendInRetry.NEVER


@pytest.mark.usefixtures("fake_records")
class TestLineRecord:
    def test_a_recorded_failed_migration_gives_its_class_blocking(self) -> None:
        error = rerun_flow._driver_error_blocking(
            _line_broker(LINE_FAILURE_RECORDED), _line_database(), _driver_failed(),
        )
        _assert_migration_failed(error)

    def test_a_recorded_failed_migration_gives_its_class_async(self) -> None:
        error = asyncio.run(
            rerun_flow._driver_error_async(
                _line_broker(LINE_FAILURE_RECORDED), _line_database(), _driver_failed(),
            )
        )
        _assert_migration_failed(error)

    def test_a_refusal_that_stands_keeps_the_not_yet_advanced_class(self) -> None:
        error = rerun_flow._driver_error_blocking(
            _line_broker(LINE_FAILURE_REFUSED), _line_database(), _driver_failed(),
        )
        assert isinstance(error, RerunInReleaseLineNotYetAdvanced)
        assert error.retry is SendInRetry.AFTER_LINE_SETTLES
        error_async = asyncio.run(
            rerun_flow._driver_error_async(
                _line_broker(LINE_FAILURE_REFUSED), _line_database(), _driver_failed(),
            )
        )
        assert isinstance(error_async, RerunInReleaseLineNotYetAdvanced)

    def test_a_refused_call_of_the_record_read_is_a_handle_failure(self) -> None:
        refusal = TooManyPendingCalls("CoreHandle.rerun_in_line_record", 65_536)
        error = rerun_flow._driver_error_blocking(
            _line_broker(refusal), _line_database(), _driver_failed(),
        )
        assert isinstance(error, RerunInHandleConnectFailed)

    def test_the_refusal_of_a_decided_row_reads_the_record_too(self) -> None:
        kept = rerun_flow._error_or_line_record(cast(Any, LINE_FAILURE_REFUSED))
        assert kept is LINE_FAILURE_REFUSED
        error = rerun_flow._settled_blocking(
            _line_broker(LINE_FAILURE_RECORDED), cast(Any, kept),
        )
        _assert_migration_failed(error)
        error_async = asyncio.run(
            rerun_flow._settled_async(_line_broker(LINE_FAILURE_RECORDED), cast(Any, kept))
        )
        _assert_migration_failed(error_async)


@pytest.mark.usefixtures("fake_records")
class TestCommandResult:
    def test_a_rerun_id_reads_the_rerun_record(self) -> None:
        fake, broker = _broker(
            task_send=FakeTaskSendEnqueued(NEW),
            rerun=FakeCommandEnqueued(NEW, SOURCE, ROOT),
        )

        result = RERUN_ANSWERS.read_blocking(broker, NEW)

        assert fake.reads == [f"rerun:{NEW}"]
        assert result == Ok(
            CommandApplied(
                RerunEnqueued(new_task_id=NEW, source_task_id=SOURCE, rerun_root_task_id=ROOT),
            ),
        )

    def test_a_task_send_id_reads_the_task_send_record(self) -> None:
        fake, broker = _broker(task_send=FakePending(), rerun=FakeCommandEnqueued(NEW, SOURCE, ROOT))
        answers: TaskSendAnswers[Any, Any] = TaskSendAnswers(handle_of=_no_handle)

        result = answers.read_blocking(broker, NEW)

        assert fake.reads == [f"task_send:{NEW}"]
        assert result == Ok(CommandPending())

    def test_the_app_reads_through_the_answers_of_the_id(self) -> None:
        fake, broker = _broker(task_send=FakePending(), rerun=FakeKeyConflict(SOURCE, OWNER))
        app = _app()
        setattr(app, "get_broker", lambda: broker)

        result = app.command_result(CommandId(NEW, RERUN_ANSWERS))

        assert fake.reads == [f"rerun:{NEW}"]
        assert result == Ok(
            CommandRefused(RerunKeyConflict(source_task_id=SOURCE, owner_task_id=OWNER)),
        )

    @pytest.mark.asyncio
    async def test_the_async_form_reads_the_record_of_its_own_kind(self) -> None:
        class AsyncBroker(_FakeBroker):
            async def rerun_command_result_async(self, command_id: UUID) -> object:
                return self.rerun_command_result(command_id)

            async def task_send_command_result_async(self, command_id: UUID) -> object:
                return self.task_send_command_result(command_id)

        fake = AsyncBroker(task_send=FakePending(), rerun=FakeKeyConflict(SOURCE, OWNER))

        result = await RERUN_ANSWERS.read_async(cast(PostgresBroker, fake), NEW)

        assert fake.reads == [f"rerun:{NEW}"]
        assert result == Ok(
            CommandRefused(RerunKeyConflict(source_task_id=SOURCE, owner_task_id=OWNER)),
        )
        answers: TaskSendAnswers[Any, Any] = TaskSendAnswers(handle_of=_no_handle)
        _ = await answers.read_async(cast(PostgresBroker, fake), NEW)
        assert fake.reads == [f"rerun:{NEW}", f"task_send:{NEW}"]

    def test_each_recorded_rerun_answer_has_its_public_value(self) -> None:
        command_id = NEW
        answers = RERUN_ANSWERS
        assert answers.result_of(command_id, cast(Any, FakeCommandKeyReplayed(OWNER))) == Ok(
            CommandApplied(RerunKeyReplayed(existing_task_id=OWNER)),
        )
        assert answers.result_of(command_id, cast(Any, FakeSourceLive(SOURCE))) == Ok(
            CommandRefused(RerunSourceLive(source_task_id=SOURCE)),
        )
        assert answers.result_of(command_id, cast(Any, FakeNotRecorded())) == Ok(CommandNotRecorded())

    def test_a_read_error_is_the_error_of_the_read(self) -> None:
        match RERUN_ANSWERS.result_of(NEW, cast(Any, FakeReadHandleFailed("down", "WHEN_CAUSE_CLEARS"))):
            case Err(CommandReadHandleConnectFailed(message="down", retry=SendInRetry.WHEN_CAUSE_CLEARS)):
                pass
            case other:
                raise AssertionError(f"{other!r}")

    def test_a_refused_core_call_is_a_handle_error(self) -> None:
        refusal = TooManyPendingCalls("CoreHandle.rerun_command_result", 65_536)

        match RERUN_ANSWERS.result_of(NEW, refusal):
            case Err(CommandReadHandleConnectFailed(retry=SendInRetry.WHEN_CAUSE_CLEARS)):
                pass
            case other:
                raise AssertionError(f"{other!r}")


class TestPreparedRerun:
    @pytest.mark.usefixtures("fake_records")
    def test_the_failures_of_the_handle_end_the_rerun_before_any_statement(self) -> None:
        connection = _blocking_mock()
        app = _app()
        broker = app.get_broker()

        for answer, expected in [
            (FakeValidationFailedRecord("text of the mint"), RerunInValidationFailed),
            (FakeSendInHandleFailed("could not connect", "WHEN_CAUSE_CLEARS"), RerunInHandleConnectFailed),
            (TooManyPendingCalls("CoreHandle.prepare_rerun_in", 65_536), RerunInHandleConnectFailed),
        ]:
            setattr(broker, "prepare_rerun_in", lambda _command, _policy, answer=answer: answer)
            result = rerun_flow.rerun_in_blocking(
                broker,
                _transaction(connection),
                rerun_request(_command(), _policy(), NO_TRACE_CARRIER, {}),
            )
            assert isinstance(result, Err)
            assert isinstance(result.err_value, expected)
            assert result.err_value.transaction_after is CallerTransactionAfter.UNCHANGED
            assert connection.execute.call_count == 0


class _ChargeCode(str, Enum):
    TRANSIENT = "TRANSIENT"


def test_the_app_gives_the_declared_codes_of_every_registered_task() -> None:
    '''The rerun checks the stored retry list of its source against these.'''
    app = _app()

    @app.task(
        "charge",
        error_codes=_ChargeCode,
        retry_policy=RetryPolicy.fixed([1], retry_for=[_ChargeCode.TRANSIENT]),
    )
    def charge() -> Result[str, TaskError]:
        return Ok("charged")

    @app.task("refund")
    def refund() -> Result[str, TaskError]:
        return Ok("refunded")

    _ = (charge, refund)

    assert app.registered_task_codes() == {"charge": ("TRANSIENT",), "refund": ()}
