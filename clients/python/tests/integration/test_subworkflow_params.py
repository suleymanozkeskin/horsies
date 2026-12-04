"""The params choice that a workflow start stores on a sub-workflow node.

``horsies_graph_nodes.child_input_given`` is ``GIVEN`` when the node
definition was given inputs for the child builder (its ``kwargs``),
``NOT_GIVEN`` when it was given none, and NULL on a task node. ``args_from``
does not count: the engine injects those values. The workflow start and the
child workflow start write it from the node definition.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from typing import Any

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.models.outcome import Failed, Succeeded, TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import GraphWorkflowBuilder, GraphWorkflowNode, GraphWorkflowSpec, TaskNode
from horsies.core.types.result import Ok, Result

from tests.graph_builders import build_graph
from tests.integration.conftest import start_ok

pytestmark = [pytest.mark.integration]


def _task(app: Horsies, prefix: str) -> Any:
    @app.task(name=f'{prefix}_{uuid.uuid4().hex[:8]}')
    def fn(*, value: int) -> Result[int, TaskError]:
        return Ok(value)

    return fn


def _child_with_param(app: Horsies) -> GraphWorkflowBuilder[..., int]:
    child_fn = _task(app, 'params_child_value')
    suffix = uuid.uuid4().hex[:8]

    @app.graph_workflow_builder(f'params_child_value_{suffix}')
    def child_with_param(*, value: int) -> GraphWorkflowSpec[int]:
        node = TaskNode(function=child_fn, kwargs={'value': value})
        return app.graph_workflow(nodes=[node], output=node)

    return child_with_param


def _child_with_result(app: Horsies) -> GraphWorkflowBuilder[..., int]:
    child_fn = _task(app, 'params_child_result')
    suffix = uuid.uuid4().hex[:8]

    @app.graph_workflow_builder(f'params_child_result_{suffix}')
    def child_with_result(*, value: TaskOutcome[int, TaskError]) -> GraphWorkflowSpec[int]:
        match value:
            case Succeeded(value=succeeded_value):
                node = TaskNode(function=child_fn, kwargs={'value': succeeded_value})
                return app.graph_workflow(nodes=[node], output=node)
            case Failed(error=error):
                raise AssertionError(f'the builder got a failed upstream: {error!r}')

    return child_with_result


type _ChildNodes = Callable[[Any], list[TaskNode[Any] | GraphWorkflowNode[Any]]]


def _static_child(
    app: Horsies, nodes: _ChildNodes | None = None,
) -> GraphWorkflowBuilder[..., int]:
    child_fn = _task(app, 'params_child_static')
    suffix = uuid.uuid4().hex[:8]

    @app.graph_workflow_builder(f'params_child_static_{suffix}')
    def static_child() -> GraphWorkflowSpec[int]:
        match nodes:
            case None:
                node = TaskNode(function=child_fn, kwargs={'value': 1})
                return app.graph_workflow(nodes=[node], output=node)
            case build_nodes:
                spec_nodes = build_nodes(child_fn)
                return app.graph_workflow(nodes=spec_nodes, output=spec_nodes[-1])

    return static_child


async def _params(session: AsyncSession, workflow_id: str) -> dict[int, str | None]:
    rows = (
        await session.execute(
            text("""
                SELECT node_index, child_input_given FROM horsies_graph_nodes
                WHERE run_id = :wf
            """),
            {'wf': workflow_id},
        )
    ).fetchall()
    return {row.node_index: row.child_input_given for row in rows}


@pytest.mark.asyncio(loop_scope='function')
class TestSubWorkflowParams:
    async def test_the_start_stores_the_choice_of_each_node(
        self,
        clean_workflow_tables: None,
        app: Horsies,
        broker: PostgresBroker,
        session: AsyncSession,
    ) -> None:
        producer = TaskNode(function=_task(app, 'params_producer'), kwargs={'value': 1})
        given = _child_with_param(app).node()(value=2)
        not_given = _static_child(app).node()()
        injected = _child_with_result(app).node(
            waits_for=[producer],
            args_from={'value': producer},
        )()
        spec = build_graph(
            app,
            f'params_{uuid.uuid4().hex[:6]}',
            nodes=[producer, given, not_given, injected],
        )
        handle = await start_ok(spec, broker)

        assert await _params(session, str(handle.workflow_id)) == {
            0: None,
            1: 'GIVEN',
            2: 'NOT_GIVEN',
            3: 'NOT_GIVEN',
        }

    async def test_the_child_start_stores_the_choice_of_each_child_node(
        self,
        clean_workflow_tables: None,
        app: Horsies,
        broker: PostgresBroker,
        session: AsyncSession,
    ) -> None:
        grandchild = _child_with_param(app)

        def child_nodes(child_fn: Any) -> list[TaskNode[Any] | GraphWorkflowNode[Any]]:
            root = TaskNode(function=child_fn, kwargs={'value': 1})
            nested = grandchild.node(waits_for=[root])(value=3)
            return [root, nested]

        parent = _static_child(app, child_nodes).node()()
        spec = build_graph(
            app,
            f'params_parent_{uuid.uuid4().hex[:6]}',
            nodes=[parent],
        )
        handle = await start_ok(spec, broker)
        child_id = (
            await session.execute(
                text('SELECT id FROM horsies_runs WHERE parent_run_id = :p'),
                {'p': handle.workflow_id},
            )
        ).scalar_one()

        assert await _params(session, str(handle.workflow_id)) == {0: 'NOT_GIVEN'}
        assert await _params(session, str(child_id)) == {0: None, 1: 'GIVEN'}
