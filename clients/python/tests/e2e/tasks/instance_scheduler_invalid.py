"""Scheduler instance with invalid schedule (nonexistent task) for e2e tests.

This instance is intentionally misconfigured to test scheduler fail-fast behavior.
The scheduler should fail to start because the scheduled task doesn't exist.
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
from horsies.core.models.schedule import (
    ScheduleConfig,
    TaskSchedule,
    IntervalSchedule,
)

from tests.e2e.helpers.env import e2e_database_url
from tests.e2e.tasks.profiles import E2E_WORKER_PROFILES

DB_URL = e2e_database_url()

# Schedule config referencing a task that does NOT exist
schedule_config = ScheduleConfig(
    enabled=True,
    schedules=[
        TaskSchedule(
            name='invalid_schedule_nonexistent_task',
            task_name='this_task_does_not_exist_anywhere',  # <-- Nonexistent!
            pattern=IntervalSchedule(every=timedelta(seconds=5)),
            timezone='UTC',
        ),
    ],
    check_interval_seconds=1,
)

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    database=PostgresConfig(
        database_url=DB_URL,
        pool_size=5,
        max_overflow=5,
    ),
    schedule=schedule_config,
    worker_profiles=E2E_WORKER_PROFILES,
)

app = Horsies(config)
broker = PostgresBroker(config.database)
app._broker = broker
broker.app = app

# NOTE: We intentionally do NOT register any tasks here.
# The scheduler should fail at startup because 'this_task_does_not_exist_anywhere'
# is not in the task registry.
