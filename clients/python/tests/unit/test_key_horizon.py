"""The key horizon: its bound at each level, its resolution, the cap at the
task definition, and the horizon that a send's payload carries."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Final

import pytest
from pydantic import SecretStr

from horsies import IdempotencyKey
from horsies._catalog.worker_manifest import KEY_HORIZON_MICROS_MAX
from horsies._core import SentKey, key_horizon_refusal, key_horizon_text
from horsies.core.app import Horsies
from horsies.core.errors import ConfigurationError, HorsiesErrorCode
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.key_horizon import (
    KEY_HORIZON_MAX,
    TaskKeyHorizon,
    check_key_horizon,
    key_horizon_micros,
    resolve_key_horizon,
)
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.queues import CustomQueueConfig, QueueMode
from horsies.core.models.retention import RetentionConfig
from horsies.core.models.task_send_types import TaskSendPayload
from horsies.core.task_decorator import _keyed_send  # pyright: ignore[reportPrivateUsage]
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Ok, Result

pytestmark = [pytest.mark.unit]

DATABASE: Final = PostgresConfig(database_url=SecretStr('postgresql://u:p@127.0.0.1:1/none'))
ONE_MICROSECOND: Final = timedelta(microseconds=1)


def _config(**overrides: Any) -> AppConfig:
    fields: dict[str, Any] = {
        'database': DATABASE,
        'database_outage_tolerance': OutageTolerance.none(),
        'idempotency_key_horizon': timedelta(days=1),
    }
    return AppConfig(**{**fields, **overrides})


def _payload(**fields: Any) -> TaskSendPayload:
    return TaskSendPayload(
        task_name='receipt',
        queue='default',
        priority=100,
        input_json='{}',
        sent_at=datetime.now(timezone.utc),
        good_until=None,
        enqueue_delay_seconds=None,
        task_options=None,
        **fields,
    )


class TestTheAppLevel:
    def test_the_field_is_required(self) -> None:
        with pytest.raises(Exception, match='idempotency_key_horizon'):
            AppConfig(database=DATABASE, database_outage_tolerance=OutageTolerance.none())  # pyright: ignore[reportCallIssue]

    @pytest.mark.parametrize('horizon', [ONE_MICROSECOND, timedelta(days=1), KEY_HORIZON_MAX])
    def test_a_horizon_inside_the_bound_is_kept(self, horizon: timedelta) -> None:
        assert _config(idempotency_key_horizon=horizon).idempotency_key_horizon == horizon

    @pytest.mark.parametrize(
        'horizon',
        [timedelta(0), -ONE_MICROSECOND, KEY_HORIZON_MAX + ONE_MICROSECOND],
        ids=['zero', 'negative', 'past-1825-days'],
    )
    def test_a_horizon_outside_the_bound_is_key_horizon_invalid(self, horizon: timedelta) -> None:
        with pytest.raises(ConfigurationError) as refused:
            _config(idempotency_key_horizon=horizon)
        assert refused.value.code is HorsiesErrorCode.KEY_HORIZON_INVALID
        assert 'AppConfig.idempotency_key_horizon' in refused.value.message

    def test_a_number_is_not_coerced(self) -> None:
        with pytest.raises(Exception, match='idempotency_key_horizon'):
            _config(idempotency_key_horizon=86_400)

    def test_the_bound_is_the_core_s(self) -> None:
        assert KEY_HORIZON_MAX == timedelta(days=1825)
        assert KEY_HORIZON_MAX // ONE_MICROSECOND == KEY_HORIZON_MICROS_MAX


class TestTheKeyLevel:
    def test_a_key_keeps_its_text_and_horizon(self) -> None:
        key = IdempotencyKey('receipt:42', horizon=timedelta(days=3))
        assert key.key == 'receipt:42'
        assert key.horizon == timedelta(days=3)
        assert IdempotencyKey('receipt:42').horizon is None
        assert key == IdempotencyKey('receipt:42', horizon=timedelta(days=3))

    @pytest.mark.parametrize('horizon', [timedelta(0), KEY_HORIZON_MAX + ONE_MICROSECOND])
    def test_a_key_horizon_outside_the_bound_is_key_horizon_invalid(
        self, horizon: timedelta,
    ) -> None:
        with pytest.raises(ConfigurationError) as refused:
            IdempotencyKey('receipt:42', horizon=horizon)
        assert refused.value.code is HorsiesErrorCode.KEY_HORIZON_INVALID

    def test_the_core_key_refuses_a_horizon_outside_the_bound(self) -> None:
        with pytest.raises(ValueError):
            SentKey(key='k', horizon_micros=0)
        with pytest.raises(ValueError):
            SentKey(key='k', horizon_micros=KEY_HORIZON_MICROS_MAX + 1)
        keyed = SentKey(key='k', horizon_micros=KEY_HORIZON_MICROS_MAX)
        assert (keyed.key, keyed.horizon_micros) == ('k', KEY_HORIZON_MICROS_MAX)


class TestTheResolution:
    def test_the_app_level_holds_with_no_other(self) -> None:
        assert resolve_key_horizon(timedelta(days=1), None, None) == timedelta(days=1)

    def test_the_task_level_replaces_the_app_level(self) -> None:
        assert resolve_key_horizon(timedelta(days=1), timedelta(days=7), None) == timedelta(days=7)

    def test_the_key_level_replaces_both(self) -> None:
        assert resolve_key_horizon(
            timedelta(days=1), timedelta(days=7), timedelta(days=3),
        ) == timedelta(days=3)
        assert resolve_key_horizon(timedelta(days=1), None, timedelta(days=3)) == timedelta(days=3)

    def test_the_microseconds_are_exact(self) -> None:
        assert key_horizon_micros(timedelta(seconds=1, microseconds=500_000)) == 1_500_000
        with pytest.raises(AssertionError):
            key_horizon_micros(timedelta(0))
        with pytest.raises(ConfigurationError):
            check_key_horizon(1, field='x')


class TestThePayload:
    def test_a_keyed_payload_gives_the_core_its_key_and_horizon(self) -> None:
        keyed = _keyed_send(_payload(idempotency_key='k', idempotency_key_horizon_micros=2_000_000))
        assert keyed is not None
        assert (keyed.key, keyed.horizon_micros) == ('k', 2_000_000)
        assert _keyed_send(_payload()) is None

    def test_a_payload_with_one_of_the_two_fields_is_a_defect(self) -> None:
        with pytest.raises(AssertionError, match='together'):
            _keyed_send(_payload(idempotency_key='k'))
        with pytest.raises(AssertionError, match='together'):
            _keyed_send(_payload(idempotency_key_horizon_micros=1))


class TestTheCapAtTheTaskDefinition:
    def test_a_task_horizon_at_its_queue_period_is_kept(self) -> None:
        app = Horsies(_config())

        @app.task('receipt', idempotency_key_horizon=timedelta(days=30))
        def receipt(*, order_id: int) -> Result[int, TaskError]:
            return Ok(order_id)

        assert receipt.idempotency_key_horizon == timedelta(days=30)
        assert app.key_horizons() == {'receipt': TaskKeyHorizon(timedelta(days=30), 'task')}

    def test_a_task_horizon_above_its_queue_period_is_refused(self) -> None:
        app = Horsies(_config())
        with pytest.raises(ConfigurationError) as refused:

            @app.task('receipt', idempotency_key_horizon=timedelta(days=31))
            def receipt(*, order_id: int) -> Result[int, TaskError]:
                return Ok(order_id)

        assert refused.value.code is HorsiesErrorCode.KEY_HORIZON_ABOVE_RETENTION
        assert "task 'receipt'" in refused.value.message
        assert refused.value.notes == ['the horizon is declared at the task level']

    def test_a_task_horizon_outside_the_bound_is_key_horizon_invalid(self) -> None:
        app = Horsies(_config())
        with pytest.raises(ConfigurationError) as refused:

            @app.task('receipt', idempotency_key_horizon=timedelta(0))
            def receipt(*, order_id: int) -> Result[int, TaskError]:
                return Ok(order_id)

        assert refused.value.code is HorsiesErrorCode.KEY_HORIZON_INVALID

    def test_the_app_horizon_is_checked_against_each_task_queue(self) -> None:
        queues = [CustomQueueConfig(name='audit'), CustomQueueConfig(name='mail')]
        app = Horsies(
            _config(
                queue_mode=QueueMode.CUSTOM,
                custom_queues=queues,
                idempotency_key_horizon=timedelta(days=90),
                retention=RetentionConfig(queue_retention={'audit': None}),
            ),
        )

        @app.task('archive', queue='audit')
        def archive(*, order_id: int) -> Result[int, TaskError]:
            return Ok(order_id)

        assert archive.idempotency_key_horizon is None
        assert app.key_horizons() == {'archive': TaskKeyHorizon(timedelta(days=90), 'app')}
        with pytest.raises(ConfigurationError) as refused:

            @app.task('notify', queue='mail')
            def notify(*, order_id: int) -> Result[int, TaskError]:
                return Ok(order_id)

        assert refused.value.code is HorsiesErrorCode.KEY_HORIZON_ABOVE_RETENTION
        assert refused.value.notes == ['the horizon is declared at the app level']


class TestTheCoreRule:
    def test_the_core_refuses_above_the_period_and_names_the_class(self) -> None:
        day = 86_400_000_000
        assert key_horizon_refusal('t', 30 * day, 'standard_30d') is None
        refusal = key_horizon_refusal('t', 30 * day + 1, 'standard_30d')
        assert refusal is not None and 'standard_30d' in refusal
        assert key_horizon_refusal('t', KEY_HORIZON_MICROS_MAX, None) is None
        with pytest.raises(ValueError):
            key_horizon_refusal('t', day, 'not-a-class')

    def test_the_text_is_the_largest_whole_unit(self) -> None:
        assert key_horizon_text(7 * 86_400_000_000) == '7 d'
        assert key_horizon_text(36 * 3_600_000_000) == '36 h'
        assert key_horizon_text(1_500) == '1500 µs'
