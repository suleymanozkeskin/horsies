"""App instance with a prefetch buffer: more claimed tasks than free children."""

from __future__ import annotations
from datetime import timedelta

import os
import time

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import QueueMode
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Ok, Result

from tests.e2e.helpers.env import e2e_database_url
from tests.e2e.tasks.profiles import E2E_WORKER_PROFILES, preload_profiles

DB_URL = e2e_database_url()

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    prefetch_buffer=3,
    claim_lease_ms=60_000,
    database=PostgresConfig(database_url=DB_URL, pool_size=5, max_overflow=5),
    worker_profiles={**E2E_WORKER_PROFILES, **preload_profiles()},
)

app = Horsies(config)
broker = PostgresBroker(config.database)
app._broker = broker
broker.app = app


@app.task(name='e2e_isolation_prefetch_healthcheck')
def healthcheck() -> Result[str, TaskError]:
    return Ok('ready')


@app.task(name='e2e_isolation_prefetch_sleep')
def sleep_task(*, seconds: float) -> Result[str, TaskError]:
    time.sleep(seconds)
    return Ok(str(os.getpid()))


@app.task(name='e2e_isolation_prefetch_timeout_1s', timeout_ms=1_000)
def timeout_1s(*, seconds: float) -> Result[str, TaskError]:
    time.sleep(seconds)
    return Ok(str(os.getpid()))


@app.task(name='e2e_isolation_prefetch_timeout_2s', timeout_ms=2_000)
def timeout_2s(*, seconds: float) -> Result[str, TaskError]:
    time.sleep(seconds)
    return Ok(str(os.getpid()))
