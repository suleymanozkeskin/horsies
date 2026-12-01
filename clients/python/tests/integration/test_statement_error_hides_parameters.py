"""A failed enqueue statement does not show the task's arguments.

When the enqueue statement fails (here: a lock timeout while another session
holds the table lock), the send returns ``ENQUEUE_FAILED`` whose message
names the cause and the statement, and neither the message nor the
exception text holds the bound values. The send on the core names the
statement by its name (``enqueue_task``).
"""

from __future__ import annotations
from datetime import timedelta

from typing import Any, Final

import pytest
from pydantic import SecretStr
from sqlalchemy import make_url, text
from sqlalchemy.ext.asyncio import create_async_engine

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import QueueMode
from horsies.core.models.task_send_types import TaskSendEnqueueFailed
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Ok, Result, is_err
from tests.integration.isolated_database import (
    MakeDatabase,
    make_database,
)
from tests.sqlalchemy_url import sqlalchemy_url
from tests.schema_install_support import install_schema_of

__all__ = ['make_database']

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

ARGUMENT_MARKER = 'bound-value-marker-5d1e'
LOCK_TIMEOUT_MS = 200

CORE_STATEMENT: Final = 'statement `enqueue_task` was refused'
"""How the send on the core names its refused statement."""


def _with_lock_timeout(url: str) -> str:
    # Percent-encoded: the psycopg URL parser does not read '+' as a space.
    assert make_url(url).query == {}
    return f'{url}?options=-c%20lock_timeout%3D{LOCK_TIMEOUT_MS}'


def _secret_task(app: Horsies) -> Any:
    @app.task(name='hide_parameters_secret_task')
    def secret_task(*, secret: str) -> Result[str, TaskError]:
        return Ok(secret)

    return secret_task


async def test_failed_enqueue_hides_the_task_arguments(
    make_database: MakeDatabase,
) -> None:
    url = await make_database()
    config = PostgresConfig(database_url=SecretStr(_with_lock_timeout(url)))
    app = Horsies(AppConfig(database_outage_tolerance=OutageTolerance.none(), idempotency_key_horizon=timedelta(days=1), queue_mode=QueueMode.DEFAULT, database=config))
    broker = PostgresBroker(config)
    app._broker = broker  # pyright: ignore[reportPrivateUsage]
    broker.app = app
    secret_task = _secret_task(app)
    lock_engine = create_async_engine(sqlalchemy_url(url))
    try:
        initialized = await install_schema_of(broker)
        assert initialized.is_ok(), initialized
        async with lock_engine.begin() as lock_connection:
            await lock_connection.execute(
                text('LOCK TABLE horsies_tasks IN ACCESS EXCLUSIVE MODE'),
            )
            sent = await secret_task.send_async(secret=ARGUMENT_MARKER)
    finally:
        await lock_engine.dispose()
        await broker.close_async()

    assert is_err(sent), sent
    error = sent.err_value
    assert isinstance(error, TaskSendEnqueueFailed)
    assert 'canceling statement due to lock timeout' in error.message
    assert CORE_STATEMENT in error.message
    assert ARGUMENT_MARKER not in error.message
    assert isinstance(error.cause, BaseException)
    assert ARGUMENT_MARKER not in str(error.cause)
