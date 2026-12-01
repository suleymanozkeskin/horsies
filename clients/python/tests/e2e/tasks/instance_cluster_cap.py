"""App instance with cluster_wide_cap for e2e tests."""

from __future__ import annotations
from datetime import timedelta

import os

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.cluster_cap import ClusterCap
from horsies.core.models.queues import QueueMode

from tests.e2e.helpers.env import e2e_database_url
from tests.e2e.tasks.profiles import E2E_WORKER_PROFILES

DB_URL = e2e_database_url()

# Cluster-wide cap of 2: only 2 tasks can be RUNNING across all workers
CLUSTER_WIDE_CAP = 2

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    cluster_wide_cap=ClusterCap(tasks=CLUSTER_WIDE_CAP),
    database=PostgresConfig(
        database_url=DB_URL,
        pool_size=5,
        max_overflow=5,
    ),
    worker_profiles=E2E_WORKER_PROFILES,
)

app = Horsies(config)
broker = PostgresBroker(config.database)
app._broker = broker
broker.app = app

# Import tasks to register them in current process
from tests.e2e.tasks import basic  # noqa: F401

# Also register for worker subprocess discovery
app.discover_tasks(
    [
        'tests.e2e.tasks.basic',
    ]
)

# Local tasks bound to THIS app's broker
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Err, Ok, Result


@app.task(name='e2e_cluster_cap_healthcheck')
def healthcheck() -> Result[str, TaskError]:
    return Ok('ready')


@app.task(name='e2e_cluster_cap_slow')
def slow_task(*, duration_ms: int) -> Result[str, TaskError]:
    """Task that sleeps for specified duration."""
    import time

    time.sleep(duration_ms / 1000)
    return Ok(f'slept_{duration_ms}')


@app.task(name='e2e_cluster_cap_fail')
def fail_task() -> Result[str, TaskError]:
    """Task that always fails, for cap-leak testing."""
    return Err(TaskError(code='DELIBERATE_FAIL', message='always fails'))
