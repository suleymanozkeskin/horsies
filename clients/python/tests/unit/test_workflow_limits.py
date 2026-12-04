"""Unit tests for the workflow node limit and the nesting findings of check."""

from __future__ import annotations
from datetime import timedelta

from typing import Any
from unittest import mock

import pytest

from pydantic import SecretStr

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.errors import HorsiesErrorCode, WorkflowValidationError
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import CustomQueueConfig, QueueMode
from horsies.core.models.workflow import (
    NoGraphOutput,
    TaskNode,
    GraphWorkflowSpec,
)
from horsies.core.models.workflow.limits import (
    MAX_SUBWORKFLOW_DEPTH,
    MAX_WORKFLOW_NODES,
)
from horsies._catalog.workflow_bounds import MAX_CHECK_SUBWORKFLOW_BUILDS
from horsies.core.models.workflow.nesting_check import (
    BuildGranted,
    BuildRefusedAgain,
    BuildRefusedFirst,
    ChildBuildBudget,
    ChildStart,
    NestingPath,
    NestingStep,
    StopWithFinding,
    WalkChild,
    decide_nesting,
)

pytestmark = pytest.mark.unit

QUEUE = 'work'
LEVEL_WHERE_THE_NESTING_ENDS = 3


def _app() -> Horsies:
    return Horsies(
        config=AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(
                database_url=SecretStr('postgresql://user:pass@localhost/db'),
            ),
            queue_mode=QueueMode.CUSTOM,
            custom_queues=[CustomQueueConfig(name=QUEUE, priority=10)],
        ),
    )


def _task_fn() -> Any:
    return mock.MagicMock(task_name='leaf_task', queue=QUEUE)


def _wide_spec(node_count: int) -> GraphWorkflowSpec[Any]:
    fn = _task_fn()
    return GraphWorkflowSpec(
        name='wide',
        nodes=[TaskNode(function=fn, node_id=f'node_{index}') for index in range(node_count)],
    )


class TestNodeLimit:
    def test_a_spec_with_the_limit_of_nodes_builds(self) -> None:
        spec = _wide_spec(MAX_WORKFLOW_NODES)

        assert len(spec.nodes) == MAX_WORKFLOW_NODES

    def test_a_spec_over_the_limit_raises_hrs_038(self) -> None:
        with pytest.raises(WorkflowValidationError) as caught:
            _wide_spec(MAX_WORKFLOW_NODES + 1)

        assert caught.value.code == HorsiesErrorCode.WORKFLOW_TOO_MANY_NODES


class TestNestingFindingsInCheck:
    def test_a_nesting_past_the_depth_limit_is_reported_once(self) -> None:
        app = _app()

        @app.graph_workflow_builder('deeper')
        def deeper(*, level: int = 0) -> GraphWorkflowSpec[NoGraphOutput]:
            child = deeper.node()(level=level + 1)
            return app.graph_workflow(nodes=[child])

        errors = app.check(live=False).refusals

        assert [error.code for error in errors] == [
            HorsiesErrorCode.WORKFLOW_SUBWORKFLOW_DEPTH_LIMIT
        ]

    def test_a_subworkflow_that_includes_itself_with_the_same_kwargs_is_reported(
        self,
    ) -> None:
        app = _app()

        @app.graph_workflow_builder('same')
        def same(*, level: int = 0) -> GraphWorkflowSpec[NoGraphOutput]:
            child = same.node()(level=level)
            return app.graph_workflow(nodes=[child])

        errors = app.check(live=False).refusals

        assert [error.code for error in errors] == [
            HorsiesErrorCode.WORKFLOW_SUBWORKFLOW_SELF_NESTING
        ]

    def test_a_nesting_that_ends_before_the_limit_passes(self) -> None:
        app = _app()

        @app.graph_workflow_builder('ends')
        def ends(*, level: int = 0) -> GraphWorkflowSpec[NoGraphOutput]:
            if level >= LEVEL_WHERE_THE_NESTING_ENDS:
                leaf = TaskNode(function=_task_fn(), node_id='leaf')
                return app.graph_workflow(nodes=[leaf])
            child = ends.node()(level=level + 1)
            return app.graph_workflow(nodes=[child])

        @app.graph_workflow_builder('ends_root')
        def root() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[ends.node()(level=0)])

        assert app.check(live=False).refusals == []


class TestNestingBehindADependency:
    """Results at run time can end a nesting behind a node with waits_for."""

    def test_a_self_nesting_behind_a_dependency_passes(self) -> None:
        app = _app()

        @app.graph_workflow_builder('gated')
        def gated(*, level: int = 0) -> GraphWorkflowSpec[NoGraphOutput]:
            gate = TaskNode(function=_task_fn(), node_id='gate')
            child = gated.node(waits_for=[gate])(level=level)
            return app.graph_workflow(nodes=[gate, child])

        @app.graph_workflow_builder('gated_root')
        def root() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[gated.node()(level=0)])

        assert app.check(live=False).refusals == []

    def test_a_nesting_past_the_limit_behind_dependencies_passes(self) -> None:
        app = _app()

        @app.graph_workflow_builder('gated_deeper')
        def gated_deeper(*, level: int = 0) -> GraphWorkflowSpec[NoGraphOutput]:
            gate = TaskNode(function=_task_fn(), node_id='gate')
            child = gated_deeper.node(waits_for=[gate])(level=level + 1)
            return app.graph_workflow(nodes=[gate, child])

        @app.graph_workflow_builder('gated_deeper_root')
        def root() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(nodes=[gated_deeper.node()(level=0)])

        assert app.check(live=False).refusals == []

    def test_a_dependency_before_a_self_nesting_does_not_hide_it(self) -> None:
        """Once the builder starts, nothing between its two occurrences waits."""
        app = _app()

        @app.graph_workflow_builder('same_after_gate')
        def same(*, level: int = 0) -> GraphWorkflowSpec[NoGraphOutput]:
            child = same.node()(level=level)
            return app.graph_workflow(nodes=[child])

        @app.graph_workflow_builder('same_after_gate_root')
        def root() -> GraphWorkflowSpec[NoGraphOutput]:
            gate = TaskNode(function=_task_fn(), node_id='gate')
            child = same.node(waits_for=[gate])(level=0)
            return app.graph_workflow(nodes=[gate, child])

        errors = app.check(live=False).refusals

        # The check walks each registered builder as a root: `same` reports its
        # own nesting, and `same_after_gate_root` reports the same nesting.
        assert [error.code for error in errors] == [
            HorsiesErrorCode.WORKFLOW_SUBWORKFLOW_SELF_NESTING,
            HorsiesErrorCode.WORKFLOW_SUBWORKFLOW_SELF_NESTING,
        ]

    def test_a_dependency_before_a_nesting_past_the_limit_hides_it(self) -> None:
        """The depth that the chain reaches depends on the result of the gate."""
        app = _app()

        @app.graph_workflow_builder('deeper_after_gate')
        def deeper(*, level: int = 0) -> GraphWorkflowSpec[NoGraphOutput]:
            child = deeper.node()(level=level + 1)
            return app.graph_workflow(nodes=[child])

        @app.graph_workflow_builder('deeper_after_gate_root')
        def root() -> GraphWorkflowSpec[NoGraphOutput]:
            gate = TaskNode(function=_task_fn(), node_id='gate')
            child = deeper.node(waits_for=[gate])(level=0)
            return app.graph_workflow(nodes=[gate, child])

        errors = app.check(live=False).refusals

        # Only `deeper` reports, as the root of its own walk. The root that
        # waits on a gate before `deeper` adds no finding.
        assert [error.code for error in errors] == [
            HorsiesErrorCode.WORKFLOW_SUBWORKFLOW_DEPTH_LIMIT
        ]


def _chain(length: int) -> NestingPath:
    return tuple(
        NestingStep(
            builder_name='tests.limits.chain.v1',
            kwargs_signature=str(level),
            start=ChildStart.WITH_ITS_WORKFLOW,
        )
        for level in range(length)
    )


def _next_step(level: int) -> NestingStep:
    return NestingStep(
        builder_name='tests.limits.chain.v1',
        kwargs_signature=str(level),
        start=ChildStart.WITH_ITS_WORKFLOW,
    )


class TestNestingDecisionAtTheLimit:
    """The check walks a child at the depth that the engine still starts."""

    def test_a_child_at_the_limit_is_walked(self) -> None:
        decision = decide_nesting(
            _chain(MAX_SUBWORKFLOW_DEPTH - 1),
            'node',
            _next_step(MAX_SUBWORKFLOW_DEPTH - 1),
        )

        assert isinstance(decision, WalkChild)
        assert len(decision.path) == MAX_SUBWORKFLOW_DEPTH

    def test_a_child_past_the_limit_is_reported(self) -> None:
        decision = decide_nesting(
            _chain(MAX_SUBWORKFLOW_DEPTH),
            'node',
            _next_step(MAX_SUBWORKFLOW_DEPTH),
        )

        assert isinstance(decision, StopWithFinding)
        assert decision.finding.code == HorsiesErrorCode.WORKFLOW_SUBWORKFLOW_DEPTH_LIMIT


_SMALL_BUILD_BOUND = 5


class TestChildBuildBudget:
    """The walk of one root spec builds at most its bound of children."""

    def test_the_check_bound_is_the_nodes_of_a_spec_times_the_depth_limit(self) -> None:
        assert MAX_CHECK_SUBWORKFLOW_BUILDS == MAX_WORKFLOW_NODES * MAX_SUBWORKFLOW_DEPTH

    def test_the_builds_up_to_the_bound_are_granted(self) -> None:
        budget = ChildBuildBudget(_SMALL_BUILD_BOUND)

        decisions = [budget.take('node') for _ in range(_SMALL_BUILD_BOUND)]

        assert all(isinstance(decision, BuildGranted) for decision in decisions)

    def test_the_first_build_past_the_bound_gives_the_finding(self) -> None:
        budget = ChildBuildBudget(_SMALL_BUILD_BOUND)
        for _ in range(_SMALL_BUILD_BOUND):
            budget.take('node')

        decision = budget.take('node')

        assert isinstance(decision, BuildRefusedFirst)
        assert decision.finding.code == HorsiesErrorCode.WORKFLOW_CHECK_BUILD_LIMIT

    def test_a_later_build_past_the_bound_gives_no_second_finding(self) -> None:
        budget = ChildBuildBudget(_SMALL_BUILD_BOUND)
        for _ in range(_SMALL_BUILD_BOUND + 1):
            budget.take('node')

        assert isinstance(budget.take('node'), BuildRefusedAgain)
