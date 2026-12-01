"""Repro app instance for the app-owned-connection accumulation finding.

A horsies worker started against this instance runs task code that checks out
an app-owned engine connection (see ``repro_db``). The repro driver
(``run_repro``) measures whether those connections accumulate across worker
children and fail to shrink after the task burst completes.

Mirrors the structure of tests/e2e/tasks/instance.py: define the app + broker,
then import the task module and register it for child-process discovery.
"""

from __future__ import annotations
from datetime import timedelta

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import QueueMode
from horsies.core.models.worker_profile import IsolatedChildren, WorkerProfile
from tests.session_database import base_database_url

_DB_URL = base_database_url()

# The driver starts the worker with --profile=REPRO_PROFILE.
PROCESSES = 4
REPRO_PROFILE = 'repro'

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(
        database_url=_DB_URL,
        pool_size=5,
        max_overflow=5,
    ),
    worker_profiles={
        REPRO_PROFILE: WorkerProfile(isolated=IsolatedChildren(count=PROCESSES)),
    },
)

app = Horsies(config)
broker = PostgresBroker(config.database)
app._broker = broker
broker.app = app

# Register tasks in the client process and for worker-subprocess discovery.
from tests.spike.conn_accum import repro_tasks  # noqa: E402,F401

app.discover_tasks(['tests.spike.conn_accum.repro_tasks'])
