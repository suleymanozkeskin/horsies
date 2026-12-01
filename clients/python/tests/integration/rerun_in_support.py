"""Shared setup of the integration suites of a rerun in the caller's
transaction.

The app declares the app database `core` on the suite database. Its handle
installs the schema of the suite database and reads its installation id. A
suite that runs the caller's transaction in a disposable schema
(`terminalization_schema_fixture`) gives that schema the installation id of
the handle (`adopt_installation`) and the family row of the Python client
(`record_python_family`): the statements of the rerun check both.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final
from uuid import UUID

import psycopg
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from horsies import (
    AppTransaction,
    RerunCommand,
    RerunEnqueuePolicy,
    RerunInError,
    RerunInRefused,
    RerunQueued,
    RerunRefused,
    SameAsHorsiesDatabase,
)
from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.tracing import NoTracing, OtelTracing
from horsies.core.types.result import Err, Ok, Result
from tests.session_database import base_database_url

DATABASE: Final = "core"
"""The name of the app database that every app of these suites declares."""


def suite_app(
    *, tracing: OtelTracing | NoTracing | None = None, database_url: str | None = None,
) -> Horsies:
    '''An app that declares the app database `core`, on the suite database or
    on `database_url`, with `tracing` (the config default when `None`).'''
    database = PostgresConfig(
        database_url=SecretStr(base_database_url() if database_url is None else database_url),
    )
    match tracing:
        case None:
            config = AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=database,
                app_databases={DATABASE: SameAsHorsiesDatabase()},
            )
        case OtelTracing() | NoTracing():
            config = AppConfig(
                database_outage_tolerance=OutageTolerance.none(),
                idempotency_key_horizon=timedelta(days=1),
                database=database,
                app_databases={DATABASE: SameAsHorsiesDatabase()},
                tracing=tracing,
            )
    return Horsies(config)


async def install_handle_schema(app: Horsies) -> UUID:
    '''Install the schema of the suite database through the handle of `app`
    (once per handle) and give the installation id that the handle reads.'''
    installed = await app.get_broker().ensure_schema_initialized()
    assert installed == Ok(None), installed
    with psycopg.connect(base_database_url()) as connection:
        row = connection.execute("SELECT installation_id FROM horsies_installation").fetchone()
    assert row is not None, "the suite database holds no installation row"
    return UUID(str(row[0]))


async def adopt_installation(connection: AsyncConnection, installation_id: UUID) -> None:
    '''Give the schema of `connection` the installation `installation_id`.'''
    _ = await connection.execute(
        text("UPDATE horsies_installation SET installation_id = CAST(:id AS uuid)"),
        {"id": str(installation_id)},
    )


async def record_python_family(connection: AsyncConnection) -> None:
    '''Record the Python client family in the schema of `connection`, as the
    install of a Python handle does.'''
    _ = await connection.execute(
        text(
            "INSERT INTO horsies_client_family (only_row, family, recorded_at) "
            "VALUES (TRUE, 'PYTHON', now())"
        )
    )


def transaction_of(connection: AsyncConnection) -> AppTransaction[AsyncConnection]:
    '''The open transaction of `connection` on the app database `core`.'''
    return AppTransaction(connection, database=DATABASE)


async def rerun(
    app: Horsies,
    connection: AsyncConnection,
    command: RerunCommand,
    policy: RerunEnqueuePolicy,
) -> Result[RerunQueued, RerunInError]:
    '''One async rerun of `command` in the transaction of `connection`.'''
    return await app.rerun_task_in_async(transaction_of(connection), command, policy)


def queued_task_id(result: Result[RerunQueued, RerunInError]) -> UUID:
    '''The id of the new task of a queued rerun; any other result fails the
    test.'''
    match result:
        case Ok(queued):
            return queued.command_id.value
        case other:
            raise AssertionError(f"the rerun was not queued: {other!r}")


def refusal_of(result: Result[RerunQueued, RerunInError]) -> RerunRefused:
    '''The refusal of a rerun that the statements refused at the call; any
    other result fails the test.'''
    match result:
        case Err(RerunInRefused(refusal=refusal)):
            return refusal
        case other:
            raise AssertionError(f"the rerun was not refused: {other!r}")


_RECORDED_ANSWER_SQL: Final = text(
    "SELECT source, answer, subject_task_id, answer_detail, rerun_of_task_id, "
    "rerun_root_task_id FROM horsies_rerun_command_result(CAST(:id AS uuid))"
)


async def recorded_answer(connection: AsyncConnection, command_id: UUID) -> Any:
    '''The row that `horsies_rerun_command_result` gives for `command_id` in
    the transaction of `connection`: `source` is `ANSWER`, `TASK` or
    `NOT_RECORDED`.'''
    return (await connection.execute(_RECORDED_ANSWER_SQL, {"id": str(command_id)})).one()
