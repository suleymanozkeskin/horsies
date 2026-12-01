"""App instance for e2e retry precedence and exception-name collision tests."""

from __future__ import annotations
from datetime import timedelta

import os
from enum import Enum

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import QueueMode
from horsies.core.models.tasks import RetryPolicy, TaskError
from horsies.core.types.result import Ok, Result

from tests.e2e.helpers.env import e2e_database_url
from tests.e2e.tasks.profiles import E2E_WORKER_PROFILES

DB_URL = e2e_database_url()

config = AppConfig(
    database_outage_tolerance=OutageTolerance.none(),
    idempotency_key_horizon=timedelta(days=1),
    queue_mode=QueueMode.DEFAULT,
    exception_mapper={
        ValueError: 'GLOBAL_VALUE_ERROR',
    },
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


class PrecedenceCode(str, Enum):
    """The codes that the mappers of this app give."""

    GLOBAL_VALUE_ERROR = 'GLOBAL_VALUE_ERROR'
    TASK_VALUE_ERROR = 'TASK_VALUE_ERROR'


@app.task(name='e2e_retry_precedence_healthcheck')
def healthcheck() -> Result[str, TaskError]:
    return Ok('ready')


@app.task(
    name='e2e_retry_precedence_task_mapper_wins_no_retry',
    error_codes=PrecedenceCode,
    retry_policy=RetryPolicy.fixed([1], retry_for=[PrecedenceCode.GLOBAL_VALUE_ERROR]),
    exception_mapper={ValueError: 'TASK_VALUE_ERROR'},
)
def task_mapper_wins_no_retry_task() -> Result[str, TaskError]:
    raise ValueError('task mapper should win over global mapper')


@app.task(
    name='e2e_retry_precedence_task_mapper_wins_retry',
    error_codes=PrecedenceCode,
    retry_policy=RetryPolicy.fixed([1], retry_for=[PrecedenceCode.TASK_VALUE_ERROR]),
    exception_mapper={ValueError: 'TASK_VALUE_ERROR'},
)
def task_mapper_wins_retry_task() -> Result[str, TaskError]:
    raise ValueError('task mapper should win and retry should trigger')


@app.task(
    name='e2e_retry_precedence_global_mapper_retry',
    error_codes=PrecedenceCode,
    retry_policy=RetryPolicy.fixed([1], retry_for=[PrecedenceCode.GLOBAL_VALUE_ERROR]),
)
def global_mapper_retry_task() -> Result[str, TaskError]:
    raise ValueError('global mapper should trigger retry')


# Name intentionally collides with built-in ValueError to prove matching is class-based.
ValueErrorClone = type('ValueError', (Exception,), {})


@app.task(
    name='e2e_retry_precedence_exception_name_collision',
    error_codes=PrecedenceCode,
    retry_policy=RetryPolicy.fixed([1], retry_for=[PrecedenceCode.GLOBAL_VALUE_ERROR]),
)
def exception_name_collision_task() -> Result[str, TaskError]:
    raise ValueErrorClone('same name as ValueError, different class object')


# Register local tasks for worker subprocess discovery
app.discover_tasks(['tests.e2e.tasks.instance_retry_precedence'])
