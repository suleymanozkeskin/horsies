"""App instance with an ``async def`` task, whose children can fail to create
the task loop at boot.

Its child start hook is ``loop_creation_budget.fail_loop_creation_on_demand``.
The app has an async task, so each child creates its task loop at boot.
"""

from __future__ import annotations
from datetime import timedelta

import asyncio
import os

from pydantic import SecretStr

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import QueueMode
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Ok, Result

from tests.e2e.helpers.env import e2e_database_url
from tests.e2e.tasks.profiles import E2E_WORKER_PROFILES
from tests.e2e.tasks.loop_creation_budget import fail_loop_creation_on_demand

DB_URL = e2e_database_url()

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(
        database_url=SecretStr(DB_URL),
        pool_size=5,
        max_overflow=5,
    ),
    worker_profiles=E2E_WORKER_PROFILES,
)

app = Horsies(config)
broker = PostgresBroker(config.database)
app._broker = broker  # pyright: ignore[reportPrivateUsage]
broker.app = app

app.on_child_start(fail_loop_creation_on_demand)


@app.task(name='e2e_loop_boot_healthcheck')
def healthcheck() -> Result[str, TaskError]:
    return Ok('ready')


@app.task(name='e2e_loop_boot_async_pid')
async def async_pid() -> Result[int, TaskError]:
    """Runs on the task loop that its child created at boot."""
    await asyncio.sleep(0)
    return Ok(os.getpid())


app.discover_tasks(['tests.e2e.tasks.instance_task_loop_boot'])
