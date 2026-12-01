'''PgBouncer-mode app instance for e2e smoke tests.'''

from __future__ import annotations
from datetime import timedelta

import os

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig, SessionDatabaseSeparate
from horsies.core.models.queues import QueueMode

from tests.e2e.tasks.profiles import E2E_WORKER_PROFILES


DB_URL = os.environ["HORSIES_TEST_DATABASE_URL_TRANSACTION"]
SESSION_DB_URL = os.environ["HORSIES_TEST_DATABASE_URL"]

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(
        database_url=DB_URL,
        session_database=SessionDatabaseSeparate(url=SESSION_DB_URL),
        pgbouncer_transaction_mode=True,
        pool_size=5,
        max_overflow=5,
    ),
    worker_profiles=E2E_WORKER_PROFILES,
)

app = Horsies(config)
broker = app.get_broker()

app.discover_tasks(
    [
        "tests.e2e.tasks.pgbouncer_tasks",
        "tests.e2e.tasks.pgbouncer_workflows",
    ]
)
