"""Tests for the lookup of a registered graph workflow builder."""

from __future__ import annotations

from datetime import timedelta

import pytest
from pydantic import SecretStr

from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.queues import QueueMode
from horsies.core.models.workflow import GraphWorkflowSpec, NoGraphOutput
from horsies.core.workflows.registry import (
    BuilderFound,
    BuilderNotRegistered,
    find_builder,
)


def _make_app() -> Horsies:
    return Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            queue_mode=QueueMode.DEFAULT,
            database=PostgresConfig(database_url=SecretStr('postgresql://u@127.0.0.1:1/unused')),
        ),
    )


@pytest.mark.unit
class TestWorkflowRegistry:
    """Tests for the lookup of a builder by its registered name."""

    def test_find_builder_returns_the_registered_builder(self) -> None:
        app = _make_app()

        @app.graph_workflow_builder('tests.workflow_a')
        def workflow_a() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[])

        found = find_builder(app, 'tests.workflow_a')

        assert isinstance(found, BuilderFound)
        assert found.builder is workflow_a

    def test_find_builder_reports_a_name_that_is_not_registered(self) -> None:
        app = _make_app()

        found = find_builder(app, 'tests.workflow_b')

        assert found == BuilderNotRegistered(name='tests.workflow_b')

    def test_find_builder_does_not_find_a_builder_of_another_app(self) -> None:
        registering_app = _make_app()
        other_app = _make_app()

        @registering_app.graph_workflow_builder('tests.workflow_c')
        def workflow_c() -> GraphWorkflowSpec[NoGraphOutput]:
            return registering_app.graph_workflow(nodes=[])

        found = find_builder(other_app, 'tests.workflow_c')

        assert found == BuilderNotRegistered(name='tests.workflow_c')
