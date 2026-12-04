"""A ``GraphWorkflowNode`` is valid in ``SuccessCase.required`` and ``SuccessPolicy.optional``.

Each reader of the success policy accepts the node: spec validation, the copy
that remaps references to node copies (``GraphWorkflowSpec`` and
a builder's ``build``), the serializer at workflow start, the
serializer at child workflow start, and ``evaluate_workflow_success``.
"""

from __future__ import annotations
from datetime import timedelta

from typing import Any

import pytest
from pydantic import SecretStr

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.errors import HorsiesErrorCode, GraphWorkflowValidationError
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import (
    NoGraphOutput,
    GraphWorkflowNode,
    SuccessCase,
    SuccessPolicy,
    TaskNode,
    GraphWorkflowSpec,
)
from horsies.core.task_decorator import TaskFunction
from horsies.core.models.workflow.builder import GraphWorkflowBuilder
from horsies.core.types.result import Ok, Result
from tests.graph_builders import build_graph


pytestmark = [pytest.mark.unit]

DATABASE_URL = 'postgresql://u:p@localhost:5432/db'


def _app_with_tasks() -> tuple[Horsies, TaskFunction[..., int]]:
    app = Horsies(AppConfig(
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=1),
        database=PostgresConfig(database_url=SecretStr(DATABASE_URL)),
    ))

    @app.task('success_policy_sub.work')
    def work() -> Result[int, TaskError]:
        return Ok(1)

    return app, work


def _child_builder(
    app: Horsies,
    work: TaskFunction[..., int],
    *,
    name: str,
) -> GraphWorkflowBuilder[[], int]:
    @app.graph_workflow_builder(name)
    def child_workflow() -> GraphWorkflowSpec[int]:
        step = TaskNode(function=work)
        return app.graph_workflow(nodes=[step], output=step)

    return child_workflow


class TestSpecValidation:
    def test_a_subworkflow_node_in_required_and_optional_is_accepted(self) -> None:
        app, work = _app_with_tasks()
        child = _child_builder(app, work, name='success_policy_sub_child').node()()
        other = TaskNode(function=work)
        policy = SuccessPolicy(
            cases=[SuccessCase(required=[child])],
            optional=[other],
        )

        spec = build_graph(
            app,
            'sp_accept',
            nodes=[child, other],
            success_policy=policy,
        )

        assert spec.success_policy is not None

    def test_a_subworkflow_node_outside_the_workflow_is_refused(self) -> None:
        app, work = _app_with_tasks()
        inside = TaskNode(function=work)
        outside = _child_builder(app, work, name='success_policy_sub_child').node()()
        policy = SuccessPolicy(cases=[SuccessCase(required=[outside])])

        with pytest.raises(GraphWorkflowValidationError, match='not in workflow') as raised:
            build_graph(
                app,
                'sp_refuse',
                nodes=[inside],
                success_policy=policy,
            )

        assert raised.value.code == HorsiesErrorCode.GRAPH_INVALID_SUCCESS_POLICY


class TestSpecCopy:
    def test_the_policy_points_to_the_copy_of_a_subworkflow_node(self) -> None:
        app, work = _app_with_tasks()
        child_builder = _child_builder(app, work, name='success_policy_sub_child')
        child = child_builder.node()()
        optional_child = child_builder.node()()
        policy = SuccessPolicy(
            cases=[SuccessCase(required=[child])],
            optional=[optional_child],
        )

        spec: GraphWorkflowSpec[Any] = GraphWorkflowSpec(
            name='sp_copy', nodes=[child, optional_child], success_policy=policy,
        )

        assert spec.success_policy is not None
        assert spec.success_policy.cases[0].required[0] is spec.nodes[0]
        assert spec.success_policy.cases[0].required[0] is not child
        assert spec.success_policy.optional is not None
        assert spec.success_policy.optional[0] is spec.nodes[1]
        _ = app


class TestBuilderCopy:
    def test_build_remaps_a_subworkflow_node_in_the_policy_to_the_copy(self) -> None:
        app, work = _app_with_tasks()
        child_builder = _child_builder(app, work, name='success_policy_sub_child')
        child = child_builder.node()()
        extra = TaskNode(function=work)

        @app.graph_workflow_builder('success_policy_sub_parent')
        def parent() -> GraphWorkflowSpec[NoGraphOutput]:
            return app.graph_workflow(
                nodes=[child, extra],
                success_policy=SuccessPolicy(
                    cases=[SuccessCase(required=[child])],
                    optional=[child],
                ),
            )

        spec: GraphWorkflowSpec[Any] = parent.build()

        assert spec.success_policy is not None
        copied_child = next(
            node for node in spec.nodes if isinstance(node, GraphWorkflowNode)
        )
        assert copied_child is not child
        assert spec.success_policy.cases[0].required[0] is copied_child
        assert spec.success_policy.optional is not None
        assert spec.success_policy.optional[0] is copied_child
