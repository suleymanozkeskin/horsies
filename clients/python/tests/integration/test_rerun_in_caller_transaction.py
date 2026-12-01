"""A rerun in the caller's transaction, through the Python API, against the
installed schema: SQLAlchemy (psycopg 3 under it) and psycopg 3 directly, in
the blocking and the async form, and SQLAlchemy over asyncpg in the async
form.

Each outcome of `rerun_task_in` / `rerun_task_in_async` and of
`command_result` is one test. The caller commits or rolls back; the rerun
never does. The sources are seeded in the schema of the suite database and
committed before the rerun starts.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from datetime import timedelta
from enum import Enum
from typing import Any, Final
from uuid import UUID, uuid4

import psycopg
import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from horsies import (
    AppTransaction,
    CallerTransactionAfter,
    CommandAnswerUnreadable,
    CommandApplied,
    CommandNotRecorded,
    CommandRefused,
    Err,
    InputDisposition,
    InstallationRecorded,
    Ok,
    Queued,
    RerunCommand,
    RerunEnqueued,
    RerunEnqueuePolicy,
    RerunInHandleConnectFailed,
    RerunInHorsiesSchemaMissing,
    RerunInputUnavailable,
    RerunInRefused,
    RerunInRetryCodeNotDeclared,
    RerunInStatementFailed,
    RerunInTaskNotRegistered,
    RerunInTransactionNotUsable,
    RerunInTransactionOnOtherDatabase,
    RerunKeyConflict,
    RerunKeyReplayed,
    RerunRetentionClassNotRegistered,
    RerunSourceAbsent,
    RerunSourceLive,
    SendInRetry,
    ServerSqlState,
    TransactionNotUsableReason,
)
from horsies.core.app import Horsies
from horsies.core.models.tasks import RetryPolicy, TaskError
from horsies.core.send_in.rerun_flow import RERUN_ANSWERS
from horsies.core.send_in.types import CommandId
from horsies.core.types.result import Result
from tests.integration.conftest import DB_URL
from tests.integration.rerun_in_support import DATABASE, suite_app
from tests.integration.task_history_harness import insert_live_task, prepare_move_storage
from tests.integration.terminal_writes import fail_running_task, task_failure
from tests.integration.test_send_in_caller_transaction import (
    ASYNC_DRIVERS,
    DRIVERS,
    UNREACHABLE_URL,
    AsyncDriver,
    Driver,
    RolledBack,
    async_transaction,
    blocking_transaction,
)
from tests.sqlalchemy_url import sqlalchemy_url

pytestmark = [pytest.mark.integration]

CLASS_DAYS: Final = 11
"""The retention period of the new task, in days: its class is registered."""

UNREGISTERED_DAYS: Final = 1234
"""A retention period whose class is not registered."""

WORKER: Final = "worker-rerun-in"
SOURCE_INPUT: Final = '{"k":"v"}'
MOVE_TASK_NAME: Final = "it.move"
"""The task name of the rows that `insert_live_task` writes."""


def _class_key(days: int) -> str:
    return f"standard_{days}d"


def _policy(days: int = CLASS_DAYS) -> RerunEnqueuePolicy:
    return RerunEnqueuePolicy(
        retention=timedelta(days=days),
        retain_rerun_input=True,
        reservation_window=timedelta(hours=24),
    )


def _command(source: UUID, *, key: str | None = None) -> RerunCommand:
    return RerunCommand(source_task_id=source, good_until=None, idempotency_key=key)


@pytest.fixture
def app() -> Iterator[Horsies]:
    horsies_app = suite_app()
    installed = asyncio.run(horsies_app.get_broker().ensure_schema_initialized())
    assert installed == Ok(None), installed
    yield horsies_app
    _ = horsies_app.get_broker().close()


async def _seed(
    *, failed: bool = True, retain: bool = True, task_options: str | None = None,
) -> UUID:
    '''A task row of the suite database, committed: a failed one that
    retained its input (`failed` and `retain`), a failed one that did not, or
    a live one.'''
    engine = create_async_engine(sqlalchemy_url(DB_URL))
    try:
        async with engine.begin() as connection:
            await prepare_move_storage(
                connection, _class_key(CLASS_DAYS), duration_days=CLASS_DAYS,
            )
            task_id = await insert_live_task(
                connection,
                class_key=_class_key(CLASS_DAYS),
                worker=WORKER,
                retain=retain,
                input_text=SOURCE_INPUT,
                task_options=task_options,
            )
            if failed:
                outcome = await fail_running_task(
                    connection,
                    task_id,
                    worker_id=WORKER,
                    failure=task_failure(
                        result_json='{"error":{"code":"BOOM"}}',
                        error_code="BOOM",
                        failed_reason="exploded",
                    ),
                )
                assert outcome == "APPLIED", outcome
    finally:
        await engine.dispose()
    return UUID(task_id)


def seed(**options: Any) -> UUID:
    '''`_seed` for a blocking test, which has no event loop.'''
    return asyncio.run(_seed(**options))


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
            raise AssertionError(f"the rerun was not queued: {other!r}")


def _refusal(result: Result[Any, Any]) -> RerunInRefused:
    match result:
        case Err(RerunInRefused() as refused):
            return refused
        case other:
            raise AssertionError(f"the rerun was not refused: {other!r}")


def _rerun(connection: Any, app: Horsies, command: RerunCommand, days: int = CLASS_DAYS) -> Any:
    return app.rerun_task_in(
        AppTransaction(connection, database=DATABASE), command, _policy(days),
    )


async def _execute(connection: Any, sql: str) -> None:
    '''Run `sql` on an async connection of either kind.'''
    match connection:
        case psycopg.AsyncConnection():
            _ = await connection.execute(sql)
        case _:
            _ = await connection.execute(text(sql))


@DRIVERS
def test_a_committed_rerun_is_its_task_with_its_lineage(app: Horsies, driver: Driver) -> None:
    source = seed()
    with blocking_transaction(driver) as connection:
        queued = _queued(_rerun(connection, app, _command(source)))
        before_commit = app.command_result(queued.command_id)
    assert before_commit == Ok(CommandNotRecorded())
    match app.command_result(queued.command_id):
        case Ok(
            CommandApplied(
                RerunEnqueued(
                    new_task_id=new_task_id,
                    source_task_id=source_task_id,
                    rerun_root_task_id=root,
                )
            )
        ):
            assert new_task_id == queued.command_id.value
            assert source_task_id == source
            assert root == source
        case other:
            raise AssertionError(f"the committed rerun gave {other!r}")
    assert _task_count(queued.command_id.value) == 1


@DRIVERS
def test_a_rolled_back_rerun_leaves_nothing(app: Horsies, driver: Driver) -> None:
    source = seed()
    queued: Queued[Any, Any] | None = None
    with pytest.raises(RolledBack):
        with blocking_transaction(driver) as connection:
            queued = _queued(_rerun(connection, app, _command(source)))
            raise RolledBack
    assert queued is not None
    assert app.command_result(queued.command_id) == Ok(CommandNotRecorded())
    assert _task_count(queued.command_id.value) == 0


@ASYNC_DRIVERS
@pytest.mark.asyncio
async def test_an_async_rerun_commits_with_the_callers_transaction(
    app: Horsies, driver: AsyncDriver,
) -> None:
    source = await _seed()
    async with async_transaction(driver) as connection:
        result = await app.rerun_task_in_async(
            AppTransaction(connection, database=DATABASE), _command(source), _policy(),
        )
        queued = _queued(result)
    match await app.command_result_async(queued.command_id):
        case Ok(CommandApplied(RerunEnqueued(new_task_id=new_task_id, source_task_id=found))):
            assert new_task_id == queued.command_id.value
            assert found == source
        case other:
            raise AssertionError(f"the committed async rerun gave {other!r}")


@DRIVERS
def test_a_live_source_is_refused_at_the_call_and_the_transaction_commits(
    app: Horsies, driver: Driver,
) -> None:
    source = seed(failed=False)
    with blocking_transaction(driver) as connection:
        refused = _refusal(_rerun(connection, app, _command(source)))
        assert refused.refusal == RerunSourceLive(source_task_id=source)
        assert refused.transaction_after is CallerTransactionAfter.USABLE_ANSWER_WRITTEN
        assert refused.retry is SendInRetry.WHEN_CAUSE_CLEARS
        # The transaction is usable after the refusal.
        _ = connection.execute(text("SELECT 1") if driver is Driver.SQLALCHEMY else "SELECT 1")
    assert app.command_result(refused.command_id) == Ok(CommandRefused(RerunSourceLive(source_task_id=source)))


@DRIVERS
def test_a_refusal_that_rolls_back_is_not_recorded(app: Horsies, driver: Driver) -> None:
    source = seed(failed=False)
    refused: RerunInRefused | None = None
    with pytest.raises(RolledBack):
        with blocking_transaction(driver) as connection:
            refused = _refusal(_rerun(connection, app, _command(source)))
            raise RolledBack
    assert refused is not None
    assert app.command_result(refused.command_id) == Ok(CommandNotRecorded())


@DRIVERS
def test_an_absent_source_is_refused_with_its_reason(app: Horsies, driver: Driver) -> None:
    _ = seed()  # registers the retention class of the policy
    absent = uuid4()
    with blocking_transaction(driver) as connection:
        refused = _refusal(_rerun(connection, app, _command(absent)))
    assert isinstance(refused.refusal, RerunSourceAbsent)
    assert refused.refusal.source_task_id == absent
    match app.command_result(refused.command_id):
        case Ok(CommandRefused(RerunSourceAbsent(source_task_id=found, reason=reason))):
            assert reason == refused.refusal.reason
            assert found == absent
        case other:
            raise AssertionError(f"the recorded absence gave {other!r}")


@DRIVERS
def test_input_that_was_not_retained_is_unavailable(app: Horsies, driver: Driver) -> None:
    source = seed(retain=False)
    with blocking_transaction(driver) as connection:
        refused = _refusal(_rerun(connection, app, _command(source)))
    assert refused.refusal == RerunInputUnavailable(
        source_task_id=source, disposition=InputDisposition.DECLINED_BY_POLICY,
    )
    assert app.command_result(refused.command_id) == Ok(
        CommandRefused(
            RerunInputUnavailable(
                source_task_id=source, disposition=InputDisposition.DECLINED_BY_POLICY,
            ),
        ),
    )


@DRIVERS
def test_a_repeated_key_with_the_same_command_replays_the_first_rerun(
    app: Horsies, driver: Driver,
) -> None:
    source = seed()
    key = f"rerun-{uuid4()}"
    with blocking_transaction(driver) as connection:
        first = _queued(_rerun(connection, app, _command(source, key=key)))
    with blocking_transaction(driver) as connection:
        second = _queued(_rerun(connection, app, _command(source, key=key)))
    match app.command_result(second.command_id):
        case Ok(CommandApplied(RerunKeyReplayed(existing_task_id=existing))):
            assert existing == first.command_id.value
        case other:
            raise AssertionError(f"the replay gave {other!r}")
    assert _task_count(second.command_id.value) == 0


@DRIVERS
def test_a_key_held_by_another_command_is_a_conflict(app: Horsies, driver: Driver) -> None:
    first_source = seed()
    second_source = seed()
    key = f"rerun-{uuid4()}"
    with blocking_transaction(driver) as connection:
        first = _queued(_rerun(connection, app, _command(first_source, key=key)))
    with blocking_transaction(driver) as connection:
        refused = _refusal(_rerun(connection, app, _command(second_source, key=key)))
    assert refused.refusal == RerunKeyConflict(
        source_task_id=second_source, owner_task_id=first.command_id.value,
    )
    assert refused.transaction_after is CallerTransactionAfter.USABLE_ANSWER_WRITTEN
    assert app.command_result(refused.command_id) == Ok(
        CommandRefused(
            RerunKeyConflict(
                source_task_id=second_source, owner_task_id=first.command_id.value,
            ),
        ),
    )


@DRIVERS
def test_a_class_that_is_not_registered_writes_nothing(app: Horsies, driver: Driver) -> None:
    source = seed()
    with blocking_transaction(driver) as connection:
        refused = _refusal(_rerun(connection, app, _command(source), days=UNREGISTERED_DAYS))
    assert refused.refusal == RerunRetentionClassNotRegistered(
        source_task_id=source,
        class_key=_class_key(UNREGISTERED_DAYS),
    )
    assert refused.transaction_after is CallerTransactionAfter.USABLE_NOTHING_WRITTEN
    assert refused.retry is SendInRetry.IN_NEW_TRANSACTION
    assert app.command_result(refused.command_id) == Ok(CommandNotRecorded())
    assert _task_count(refused.command_id.value) == 0


@DRIVERS
def test_another_installation_is_refused_and_the_transaction_stays_usable(
    app: Horsies, driver: Driver,
) -> None:
    source = seed()
    other = uuid4()
    with pytest.raises(RolledBack):
        with blocking_transaction(
            driver, f"UPDATE horsies_installation SET installation_id = '{other}'",
        ) as connection:
            match _rerun(connection, app, _command(source)):
                case Err(
                    RerunInTransactionOnOtherDatabase(
                        found=InstallationRecorded(installation_id=found),
                        transaction_after=CallerTransactionAfter.USABLE_NOTHING_WRITTEN,
                    )
                ):
                    assert found == other
                case result:
                    raise AssertionError(f"another installation gave {result!r}")
            raise RolledBack


@DRIVERS
def test_a_database_with_no_reachable_schema_is_schema_missing(
    app: Horsies, driver: Driver,
) -> None:
    source = seed()
    with pytest.raises(RolledBack):
        with blocking_transaction(driver, "SET LOCAL search_path TO pg_catalog") as connection:
            match _rerun(connection, app, _command(source)):
                case Err(
                    RerunInHorsiesSchemaMissing(
                        sql_state="42883",
                        transaction_after=CallerTransactionAfter.ABORTED,
                    )
                ):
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
    source = await _seed()
    result: Any = None
    with pytest.raises(RolledBack):
        async with async_transaction(driver) as connection:
            with pytest.raises(Exception):
                await _execute(connection, "SELECT 1 / 0")
            result = await app.rerun_task_in_async(
                AppTransaction(connection, database=DATABASE), _command(source), _policy(),
            )
            raise RolledBack
    match (driver, result):
        case (
            AsyncDriver.SQLALCHEMY_ASYNCPG,
            Err(
                RerunInStatementFailed(
                    sql_state=ServerSqlState(code="25P02"),
                    transaction_after=CallerTransactionAfter.ABORTED,
                    retry=SendInRetry.DRIVER_RULE,
                )
            ),
        ):
            pass
        case (
            AsyncDriver.SQLALCHEMY_PSYCOPG | AsyncDriver.PSYCOPG,
            Err(
                RerunInTransactionNotUsable(
                    reason=TransactionNotUsableReason.FAILED_TRANSACTION,
                )
            ),
        ):
            pass
        case other:
            raise AssertionError(f"a failed transaction gave {other!r}")


class ChargeCode(str, Enum):
    TRANSIENT = "TRANSIENT"


def _register_move_task(app: Horsies, *, declares_transient: bool) -> None:
    if declares_transient:

        @app.task(
            MOVE_TASK_NAME,
            error_codes=ChargeCode,
            retry_policy=RetryPolicy.fixed([1], retry_for=[ChargeCode.TRANSIENT]),
        )
        def declaring() -> Result[str, TaskError]:
            return Ok("moved")

        _ = declaring
    else:

        @app.task(MOVE_TASK_NAME)
        def not_declaring() -> Result[str, TaskError]:
            return Ok("moved")

        _ = not_declaring


RETRY_ON_TRANSIENT: Final = (
    '{"retry_policy":{"max_retries":1,"intervals_seconds":[1],'
    '"backoff_strategy":"fixed","jitter":true,"retry_for":["TRANSIENT"]}}'
)
"""Stored task options whose retry list names the custom code `TRANSIENT`."""


@DRIVERS
def test_a_stored_custom_retry_code_that_the_task_does_not_declare_is_an_error(
    app: Horsies, driver: Driver,
) -> None:
    _register_move_task(app, declares_transient=False)
    source = seed(task_options=RETRY_ON_TRANSIENT)
    with blocking_transaction(driver) as connection:
        match _rerun(connection, app, _command(source)):
            case Err(
                RerunInRetryCodeNotDeclared(
                    task_name="it.move",
                    retry_code="TRANSIENT",
                    transaction_after=CallerTransactionAfter.USABLE_NOTHING_WRITTEN,
                    retry=SendInRetry.NEVER,
                )
            ):
                pass
            case result:
                raise AssertionError(f"an undeclared code gave {result!r}")


@DRIVERS
def test_a_stored_custom_retry_code_of_an_unregistered_task_is_an_error(
    app: Horsies, driver: Driver,
) -> None:
    source = seed(task_options=RETRY_ON_TRANSIENT)
    with blocking_transaction(driver) as connection:
        match _rerun(connection, app, _command(source)):
            case Err(RerunInTaskNotRegistered(task_name="it.move")):
                pass
            case result:
                raise AssertionError(f"an unregistered task gave {result!r}")


@DRIVERS
def test_a_stored_custom_retry_code_that_the_task_declares_is_queued(
    app: Horsies, driver: Driver,
) -> None:
    _register_move_task(app, declares_transient=True)
    source = seed(task_options=RETRY_ON_TRANSIENT)
    with blocking_transaction(driver) as connection:
        _ = _queued(_rerun(connection, app, _command(source)))


def test_a_rerun_id_reads_the_rerun_and_never_the_answer_of_a_task_send(app: Horsies) -> None:
    @app.task(f"rerun_in.receipt.{uuid4().hex[:8]}")
    def receipt(*, order_id: int) -> Result[int, TaskError]:
        return Ok(order_id)

    source = seed()
    with blocking_transaction(Driver.PSYCOPG) as connection:
        sent = _queued(
            receipt.send_in(AppTransaction(connection, database=DATABASE), order_id=1),
        )
        rerun = _queued(_rerun(connection, app, _command(source)))
    assert isinstance(app.command_result(sent.command_id), Ok)
    # The id of a task send, read as the id of a rerun: its task is no rerun.
    as_rerun = CommandId(sent.command_id.value, RERUN_ANSWERS)
    match app.command_result(as_rerun):
        case Err(CommandAnswerUnreadable(command_id=command_id)):
            assert command_id == sent.command_id.value
        case other:
            raise AssertionError(f"a send id read as a rerun gave {other!r}")
    match app.command_result(rerun.command_id):
        case Ok(CommandApplied(RerunEnqueued())):
            pass
        case other:
            raise AssertionError(f"the rerun id gave {other!r}")


def test_a_rerun_command_id_text_round_trips(app: Horsies) -> None:
    source = seed()
    with blocking_transaction(Driver.PSYCOPG) as connection:
        queued = _queued(_rerun(connection, app, _command(source)))
    assert app.parse_rerun_command_id(str(queued.command_id)) == Ok(queued.command_id)


def test_an_app_whose_handle_cannot_reach_the_database_is_handle_connect_failed() -> None:
    unreachable = suite_app(database_url=UNREACHABLE_URL)
    with blocking_transaction(Driver.PSYCOPG) as connection:
        result = _rerun(connection, unreachable, _command(UUID(int=0)))
    match result:
        case Err(RerunInHandleConnectFailed(transaction_after=CallerTransactionAfter.UNCHANGED)):
            pass
        case other:
            raise AssertionError(f"an unreachable handle gave {other!r}")
