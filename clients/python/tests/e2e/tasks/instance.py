"""Default-mode app instance for e2e tests."""

from __future__ import annotations
from datetime import timedelta

import os

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import QueueMode
from horsies.core.models.recovery import RecoveryConfig

from tests.e2e.helpers.env import e2e_database_url
from tests.e2e.tasks.profiles import E2E_WORKER_PROFILES

DB_URL = e2e_database_url()

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(
        database_url=DB_URL,
        pool_size=5,
        max_overflow=5,
    ),
    worker_profiles=E2E_WORKER_PROFILES,
    # A task that no worker registers fails at its first claim, with no wait
    # for a capable worker (test_worker_resolution_error).
    recovery=RecoveryConfig(no_capable_worker_grace_ms=0),
)

app = Horsies(config)
broker = PostgresBroker(config.database)
app._broker = broker
broker.app = app

# Import tasks to register them in current process
from tests.e2e.tasks import basic  # noqa: F401
from tests.e2e.tasks import retry  # noqa: F401
from tests.e2e.tasks import workflows  # noqa: F401

# Also register for worker subprocess discovery
app.discover_tasks(
    [
        'tests.e2e.tasks.basic',
        'tests.e2e.tasks.retry',
        'tests.e2e.tasks.workflows',
        'tests.e2e.tasks.async_tasks',
        'tests.e2e.tasks.shared_async_tasks',
        'tests.e2e.tasks.shared_thread_tasks',
        'tests.e2e.tasks.fencing_tasks',
        'tests.e2e.tasks.cancel_tasks',
    ]
)
