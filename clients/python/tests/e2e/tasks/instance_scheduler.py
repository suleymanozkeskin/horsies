"""Scheduler-enabled app instance for e2e tests (Layer 3)."""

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
    CronSchedule,
    CronEvery,
    EveryDay,
)

from tests.e2e.helpers.env import e2e_database_url
from tests.e2e.tasks.profiles import E2E_WORKER_PROFILES

DB_URL = e2e_database_url()

# Schedule config with a short interval for testing
# Note: Schedules are defined dynamically in tests, but we need at least
# one valid schedule for the scheduler to start properly.
schedule_config = ScheduleConfig(
    enabled=True,
    schedules=[
        TaskSchedule(
            name='e2e_scheduled_simple_interval',
            task_name='e2e_scheduled_simple',
            pattern=IntervalSchedule(every=timedelta(seconds=2)),
            timezone='UTC',
            catch_up_missed=False,
        ),
        TaskSchedule(
            name='e2e_disabled_schedule',
            task_name='e2e_scheduled_simple',
            pattern=IntervalSchedule(every=timedelta(seconds=1)),
            enabled=False,
        ),
        TaskSchedule(
            name='e2e_schedule_with_args',
            task_name='e2e_scheduled_with_args',
            pattern=IntervalSchedule(every=timedelta(seconds=2)),
            kwargs={'value': 42},
        ),
        TaskSchedule(
            name='e2e_schedule_catch_up',
            task_name='e2e_catch_up_task',
            pattern=IntervalSchedule(every=timedelta(seconds=1)),
            catch_up_missed=True,
        ),
        TaskSchedule(
            name='e2e_schedule_cron_every_minute',
            task_name='e2e_cron_task',
            pattern=CronSchedule(
                minute=[CronEvery()],
                hour=[CronEvery()],
                month=[CronEvery()],
                day=EveryDay(),
            ),
            timezone='UTC',
            catch_up_missed=False,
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

# Import tasks to register them in current process
from tests.e2e.tasks import scheduler as scheduler_tasks  # noqa: F401, E402

# Also register for worker subprocess discovery
app.discover_tasks(['tests.e2e.tasks.scheduler'])
