"""The key horizon of a keyed send, through the app's send path, against the
installed schema.

The app declares a horizon of 2 s; one task declares 4 s; a key can carry its
own. The terminal move of a task (the administrative cancel of a PENDING
task) starts the horizon on the database clock. Inside the horizon a repeat
of the same command returns the first task; after it, the key is free and the
same send starts a new task.
"""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from typing import Final
from uuid import UUID, uuid4

import pytest
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from horsies import IdempotencyKey
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.queues import QueueMode
from horsies.core.models.task_send_types import TaskSendValidationFailed
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Err, Ok, Result
from tests.broker_resources_support import current_resources
from tests.integration.conftest import DB_URL
from tests.integration.terminal_writes import cancel_live_task

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

APP_HORIZON: Final = timedelta(seconds=2)
TASK_HORIZON: Final = timedelta(seconds=4)
KEY_HORIZON: Final = timedelta(seconds=2)
SECONDS_AFTER_END_INSIDE_APP: Final = 1.0
SECONDS_AFTER_END_PAST_APP: Final = 3.0
SECONDS_AFTER_END_PAST_TASK: Final = 5.0


def _app(broker: PostgresBroker) -> Horsies:
    """An app on the test broker with a key horizon of 2 s."""
    app = Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=APP_HORIZON,
            queue_mode=QueueMode.DEFAULT,
            database=PostgresConfig(database_url=SecretStr(DB_URL)),
        )
    )
    app._broker = broker  # pyright: ignore[reportPrivateUsage]
    broker.app = app
    return app


async def _cancel(engine: AsyncEngine, task_id: UUID) -> None:
    """End the PENDING task: the move starts the horizon of its key."""
    async with engine.begin() as connection:
        outcome = await cancel_live_task(connection, str(task_id), include_running=False)
    assert outcome == 'APPLIED'


async def _stored_window(engine: AsyncEngine, task_id: UUID) -> timedelta:
    """The reservation window that the key of `task_id` stores."""
    async with engine.connect() as connection:
        window = (
            await connection.execute(
                text(
                    'SELECT reservation_window FROM horsies_key_reservations '
                    'WHERE task_id = CAST(:task_id AS uuid)'
                ),
                {'task_id': str(task_id)},
            )
        ).scalar_one()
    assert isinstance(window, timedelta)
    return window


async def _at(ended: float, seconds_after_end: float) -> None:
    """Sleep until `seconds_after_end` after the monotonic instant `ended`."""
    await asyncio.sleep(max(0.0, ended + seconds_after_end - time.monotonic()))


async def test_each_level_holds_its_key_for_its_horizon(broker: PostgresBroker) -> None:
    app = _app(broker)
    engine = current_resources(broker).engine

    @app.task('key_horizon.app_level')
    def app_level(*, value: int) -> Result[int, TaskError]:
        return Ok(value)

    @app.task('key_horizon.task_level', idempotency_key_horizon=TASK_HORIZON)
    def task_level(*, value: int) -> Result[int, TaskError]:
        return Ok(value)

    app_key = f'app-{uuid4()}'
    task_key = f'task-{uuid4()}'
    override_key = IdempotencyKey(f'key-{uuid4()}', horizon=KEY_HORIZON)

    async def send_app() -> UUID:
        match await app_level.with_options(idempotency_key=app_key).send_async(value=1):
            case Ok(handle):
                return handle.task_id
            case Err(error):
                raise AssertionError(f'the app-level send was refused: {error}')

    async def send_task() -> UUID:
        match await task_level.with_options(idempotency_key=task_key).send_async(value=1):
            case Ok(handle):
                return handle.task_id
            case Err(error):
                raise AssertionError(f'the task-level send was refused: {error}')

    async def send_override() -> UUID:
        match await task_level.with_options(idempotency_key=override_key).send_async(value=2):
            case Ok(handle):
                return handle.task_id
            case Err(error):
                raise AssertionError(f'the key-level send was refused: {error}')

    first_app = await send_app()
    first_task = await send_task()
    first_override = await send_override()
    assert await _stored_window(engine, first_app) == APP_HORIZON
    assert await _stored_window(engine, first_task) == TASK_HORIZON
    assert await _stored_window(engine, first_override) == KEY_HORIZON
    for task_id in (first_app, first_task, first_override):
        await _cancel(engine, task_id)
    ended = time.monotonic()

    await _at(ended, SECONDS_AFTER_END_INSIDE_APP)
    assert await send_app() == first_app, 'inside the app horizon the key replays'

    await _at(ended, SECONDS_AFTER_END_PAST_APP)
    second_app = await send_app()
    assert second_app != first_app, 'past the app horizon the key starts a new task'
    assert await send_task() == first_task, 'inside the task horizon the key replays'
    second_override = await send_override()
    assert second_override != first_override, (
        'the key horizon replaces the task horizon: past it the key starts a new task'
    )

    await _at(ended, SECONDS_AFTER_END_PAST_TASK)
    second_task = await send_task()
    assert second_task != first_task, 'past the task horizon the key starts a new task'


async def test_a_key_horizon_above_the_class_period_writes_nothing(
    broker: PostgresBroker,
) -> None:
    app = _app(broker)
    engine = current_resources(broker).engine

    @app.task('key_horizon.capped')
    def capped(*, value: int) -> Result[int, TaskError]:
        return Ok(value)

    key = f'capped-{uuid4()}'
    over_default = IdempotencyKey(key, horizon=timedelta(days=31))
    async with engine.connect() as connection:
        reservations_before = (
            await connection.execute(
                text('SELECT count(*) FROM horsies_key_reservations'),
            )
        ).scalar_one()
    refused = await capped.with_options(idempotency_key=over_default).send_async(value=1)
    match refused:
        case Err(TaskSendValidationFailed() as error):
            assert 'standard_30d' in error.message, error.message
        case other:
            raise AssertionError(f'a 31-day horizon on the 30-day class gave {other}')
    async with engine.connect() as connection:
        tasks = (
            await connection.execute(
                text(
                    'SELECT count(*) FROM horsies_tasks '
                    "WHERE task_name = 'key_horizon.capped'"
                ),
            )
        ).scalar_one()
        reservations = (
            await connection.execute(
                text('SELECT count(*) FROM horsies_key_reservations'),
            )
        ).scalar_one()
    assert tasks == 0
    assert reservations == reservations_before

    kept_forever = await capped.with_options(
        idempotency_key=over_default, retention=None,
    ).send_async(value=1)
    match kept_forever:
        case Ok(handle):
            assert await _stored_window(engine, handle.task_id) == timedelta(days=31)
        case Err(error):
            raise AssertionError(f'a record kept forever takes 31 days: {error}')
