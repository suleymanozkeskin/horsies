"""App instance with only ``def`` tasks and the loop creation failure hook.

The app has no async task, so its children create no task loop at boot, and
the hook's budget stays unused.
"""

from __future__ import annotations
from datetime import timedelta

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


@app.task(name='e2e_loop_boot_sync_only_healthcheck')
def healthcheck() -> Result[str, TaskError]:
    return Ok('ready')


app.discover_tasks(['tests.e2e.tasks.instance_task_loop_boot_sync_only'])
