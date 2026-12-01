"""Custom-queue app instance for e2e tests."""

from __future__ import annotations
from datetime import timedelta

import os

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import QueueMode, CustomQueueConfig

from tests.e2e.helpers.env import e2e_database_url
from tests.e2e.tasks.profiles import E2E_WORKER_PROFILES

DB_URL = e2e_database_url()

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.CUSTOM,
    custom_queues=[
        CustomQueueConfig(name='high', priority=1, max_concurrency=5),
        CustomQueueConfig(name='normal', priority=50, max_concurrency=10),
        CustomQueueConfig(name='low', priority=100, max_concurrency=20),
    ],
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
from tests.e2e.tasks import queues_custom  # noqa: F401

# Also register for worker subprocess discovery
app.discover_tasks(['tests.e2e.tasks.queues_custom'])
