"""`enqueue_async` refuses task options whose retry_policy is malformed.

The live table has no CHECK on `max_retries`, and the retry path reads the
policy only after a failure. Enqueue validates the policy as `RetryPolicy`,
refuses a malformed one with `INVALID_TASK_OPTIONS`, and writes nothing.
"""

from __future__ import annotations

import json
import uuid
from typing import Any
from datetime import datetime, timezone

import pytest
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from horsies.core.brokers.enqueue_task import SendKind
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.brokers.result_types import DatabaseErrorCode, DatabaseResult
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.tasks import MAX_RETRY_ATTEMPTS
from horsies.core.types.result import Err, is_err, is_ok
from tests.integration.isolated_database import (
    MakeDatabase,
    make_database,
)
from tests.sqlalchemy_url import sqlalchemy_url
from tests.schema_install_support import app_on

__all__ = ['make_database']

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def _enqueue(broker: PostgresBroker, task_options: str) -> DatabaseResult[str]:
    return await broker.enqueue_async(
        'retry.limit.task',
        task_id=uuid.uuid4(),
        send_kind=SendKind.FIRST,
        sent_at=datetime.now(timezone.utc),
        input_json='{}',
        task_options=task_options,
    )


async def _stored_limits(url: str) -> list[int]:
    engine = create_async_engine(sqlalchemy_url(url))
    try:
        async with engine.connect() as connection:
            return list(
                (
                    await connection.execute(
                        text(
                            'SELECT max_retries FROM horsies_tasks '
                            'ORDER BY max_retries'
                        )
                    )
                ).scalars()
            )
    finally:
        await engine.dispose()


def _options(**fields: Any) -> str:
    """Task options with a valid exponential policy, `fields` replaced."""
    policy: dict[str, Any] = {
        'max_retries': 3,
        'intervals_seconds': [5],
        'backoff_strategy': 'exponential',
        'jitter': True,
        'retry_for': ['TRANSIENT'],
    }
    policy.update(fields)
    return json.dumps({'retry_policy': policy})


@pytest.mark.parametrize(
    'task_options',
    [
        _options(max_retries=-1),
        _options(max_retries=MAX_RETRY_ATTEMPTS + 1),
        _options(max_retries=True),
        _options(max_retries='3'),
        _options(intervals_seconds=[5, 10]),
        _options(retry_for=[]),
        _options(surprise=1),
        '{"retry_policy": {"max_retries": 3}}',
        '{"retry_policy": [3]}',
    ],
    ids=[
        'negative',
        'above_bound',
        'boolean',
        'string',
        'exponential_with_two_intervals',
        'no_retry_codes',
        'unknown_field',
        'partial_policy',
        'not_an_object',
    ],
)
async def test_a_malformed_policy_is_refused_without_a_row(
    make_database: MakeDatabase, task_options: str
) -> None:
    url = await make_database()
    installing_app = app_on(PostgresConfig(database_url=SecretStr(url)))
    broker = installing_app.get_broker()
    try:
        installed = await installing_app.install_schema_async()
        assert is_ok(installed), installed
        outcome = await _enqueue(broker, task_options)
    finally:
        await broker.close_async()

    assert isinstance(outcome, Err), outcome
    assert outcome.err_value.code == DatabaseErrorCode.INVALID_TASK_OPTIONS
    assert outcome.err_value.retryable is False
    assert await _stored_limits(url) == []


async def test_valid_policies_store_their_limits(make_database: MakeDatabase) -> None:
    url = await make_database()
    installing_app = app_on(PostgresConfig(database_url=SecretStr(url)))
    broker = installing_app.get_broker()
    try:
        installed = await installing_app.install_schema_async()
        assert is_ok(installed), installed
        for task_options in (
            '{"retry_policy": null}',
            _options(max_retries=1),
            _options(max_retries=MAX_RETRY_ATTEMPTS),
        ):
            outcome = await _enqueue(broker, task_options)
            assert not is_err(outcome), outcome
    finally:
        await broker.close_async()

    assert await _stored_limits(url) == [0, 1, MAX_RETRY_ATTEMPTS]
