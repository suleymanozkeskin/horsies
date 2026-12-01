"""App instance mapping a queue to a retention duration.

The mapping is the subject: a worker booted from this module must route
a task sent on the mapped queue into the class of the mapped period, and
that can only happen if the period's class reaches the registrar and the
resolved key reaches the enqueue.

Maintenance intervals sit at their floors so a booted worker's first
ticks land inside a test's patience rather than a production cadence.
"""

from __future__ import annotations

import os
from datetime import timedelta

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import QueueMode
from horsies.core.models.recovery import RecoveryConfig
from horsies.core.models.retention import RetentionConfig
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Ok, Result

from tests.e2e.helpers.env import e2e_database_url
from tests.e2e.tasks.profiles import E2E_WORKER_PROFILES

DB_URL = e2e_database_url()

MAPPED_QUEUE = 'default'
MAPPED_DURATION = timedelta(days=7)
PERIOD_CLASS_KEY = 'standard_7d'

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(
        database_url=DB_URL,
        pool_size=5,
        max_overflow=5,
    ),
    recovery=RecoveryConfig(check_interval_ms=1_000),
    retention=RetentionConfig(
        partition_maintenance_interval_seconds=60,
        retention_sweep_interval_seconds=30,
        queue_retention={MAPPED_QUEUE: MAPPED_DURATION},
    ),
    worker_profiles=E2E_WORKER_PROFILES,
)

app = Horsies(config)
broker = PostgresBroker(config.database)
app._broker = broker
broker.app = app


@app.task(name='e2e_queue_retention_task')
def mapped_task(*, x: int) -> Result[int, TaskError]:
    return Ok(x * 2)


app.discover_tasks(
    [
        'tests.e2e.tasks.instance_queue_retention',
    ]
)
