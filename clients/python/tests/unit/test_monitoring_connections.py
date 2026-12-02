"""The connections of the broker of the ``web`` and ``metrics`` commands: the
pools of the ``MONITORING`` profile, which connect to the first host that
answers when the URL sets no ``target_session_attrs``. Every library broker
keeps the ``PRODUCER`` profile, which asks for a server that takes writes."""

from __future__ import annotations

from datetime import timedelta
from unittest.mock import patch

import pytest
from pydantic import SecretStr

from horsies import Horsies
from horsies.core.brokers.postgres import MonitoringCommandBroker, PostgresBroker
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance


def _app() -> Horsies:
    return Horsies(
        config=AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(
                database_url=SecretStr('postgresql://user:pass@localhost/db'),
            ),
        ),
    )


@pytest.mark.unit
class TestMonitoringConnections:
    def test_the_profiles_of_the_two_broker_classes(self) -> None:
        assert PostgresBroker._CORE_POOL_PROFILE == 'PRODUCER'  # pyright: ignore[reportPrivateUsage]
        assert MonitoringCommandBroker._CORE_POOL_PROFILE == 'MONITORING'  # pyright: ignore[reportPrivateUsage]

    def test_a_library_app_builds_a_producer_broker(self) -> None:
        app = _app()
        with (
            patch('horsies.core.app.PostgresBroker') as library,
            patch('horsies.core.app.MonitoringCommandBroker') as monitoring,
        ):
            app.get_broker()
        library.assert_called_once()
        monitoring.assert_not_called()

    def test_a_monitoring_command_app_builds_a_monitoring_broker(self) -> None:
        app = _app()
        assert app._use_monitoring_connections() == 'SET'  # pyright: ignore[reportPrivateUsage]
        with (
            patch('horsies.core.app.PostgresBroker') as library,
            patch('horsies.core.app.MonitoringCommandBroker') as monitoring,
        ):
            app.get_broker()
        monitoring.assert_called_once()
        library.assert_not_called()

    def test_a_broker_built_before_the_command_keeps_its_connections(self) -> None:
        app = _app()
        with patch('horsies.core.app.PostgresBroker') as library:
            built = app.get_broker()
            assert app._use_monitoring_connections() == 'BROKER_ALREADY_BUILT'  # pyright: ignore[reportPrivateUsage]
            assert app.get_broker() is built
        library.assert_called_once()
