"""Container kwargs on a workflow node reach the database through the real start."""

from __future__ import annotations

import dataclasses
from typing import Any

import pytest
import pytest_asyncio
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from horsies import JsonValue
from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.codec.json_io import loads_json
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import (
    GraphWorkflowBuilder,
    GraphWorkflowNode,
    GraphWorkflowSpec,
    OnError,
    TaskNode,
)
from horsies.core.types.result import Ok, Result
from tests.graph_builders import build_graph

from .conftest import start_ok


class _Item(BaseModel):
    n: int


@dataclasses.dataclass
class _Point:
    x: int


_ROWS: list[tuple[str, Any, Any, Any]] = [
    ('list_int', list[int], [1, 2], [1, 2]),
    ('dict_int', dict[str, int], {'a': 1}, {'a': 1}),
    ('json_list', JsonValue, [1, 'a', None], [1, 'a', None]),
    ('json_dict', JsonValue, {'a': [1]}, {'a': [1]}),
    ('list_model', list[_Item], [_Item(n=1)], [{'n': 1}]),
    ('list_dataclass', list[_Point], [_Point(x=1)], [{'x': 1}]),
    ('dict_of_list', dict[str, list[int]], {'a': [1]}, {'a': [1]}),
]


def _task(app: Horsies, name: str, annotation: Any) -> Any:
    def take(*, value: Any) -> Result[int, TaskError]:
        return Ok(1)

    take.__annotations__ = {
        'value': annotation,
        'return': Result[int, TaskError],
    }
    return app.task(name=name)(take)


def _stored(value: object) -> object:
    return loads_json(value).unwrap() if isinstance(value, str) else value


async def _node_kwargs(
    session: AsyncSession,
    workflow_id: str,
    task_index: int,
) -> object:
    row = (
        await session.execute(
            text("""
                SELECT input FROM horsies_graph_nodes
                WHERE run_id = :wf_id AND node_index = :idx
            """),
            {'wf_id': workflow_id, 'idx': task_index},
        )
    ).fetchone()
    assert row is not None
    return _stored(row[0])


async def _enqueued_kwargs(
    session: AsyncSession,
    workflow_id: str,
    task_index: int,
) -> object:
    row = (
        await session.execute(
            text("""
                SELECT t.input FROM horsies_tasks t
                JOIN horsies_graph_nodes wt ON wt.task_id = t.id
                WHERE wt.run_id = :wf_id AND wt.node_index = :idx
            """),
            {'wf_id': workflow_id, 'idx': task_index},
        )
    ).fetchone()
    assert row is not None
    stored = _stored(row[0])
    assert isinstance(stored, dict)
    return {
        key: value for key, value in stored.items() if key != '__h_graph_meta__'
    }


def _register_child_workflow(app: Horsies) -> GraphWorkflowBuilder[..., int]:
    """Register the child graph and the grandchild graph it nests."""

    @app.task(name='container_kwargs_grandchild_task')
    def grandchild_task(*, values: list[int]) -> Result[int, TaskError]:
        return Ok(len(values))

    @app.task(name='container_kwargs_child_task')
    def child_task(*, values: list[int]) -> Result[int, TaskError]:
        return Ok(len(values))

    @app.graph_workflow_builder('container_kwargs_grandchild')
    def grandchild_workflow(*, values: list[int]) -> GraphWorkflowSpec[int]:
        node = TaskNode(function=grandchild_task, kwargs={'values': values})
        return app.graph_workflow(
            nodes=[node],
            output=node,
            on_error=OnError.FAIL,
        )

    @app.graph_workflow_builder('container_kwargs_child')
    def child_workflow(*, values: list[int]) -> GraphWorkflowSpec[int]:
        node = TaskNode(function=child_task, kwargs={'values': values})
        nested: GraphWorkflowNode[int] = grandchild_workflow.node()(values=values)
        return app.graph_workflow(
            nodes=[node, nested],
            output=node,
            on_error=OnError.FAIL,
        )

    return child_workflow


@pytest.mark.integration
@pytest.mark.asyncio(loop_scope='function')
class TestContainerKwargsAtStart:
    @pytest_asyncio.fixture
    async def setup(
        self,
        session: AsyncSession,
        broker: PostgresBroker,
        app: Horsies,
    ) -> tuple[AsyncSession, PostgresBroker, Horsies]:
        await session.execute(
            text('TRUNCATE horsies_graph_nodes, horsies_runs, horsies_tasks CASCADE'),
        )
        await session.commit()
        return session, broker, app

    @pytest.mark.parametrize(
        ('label', 'annotation', 'value', 'wire'),
        _ROWS,
        ids=[row[0] for row in _ROWS],
    )
    async def test_a_root_task_node_stores_its_kwargs(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
        label: str,
        annotation: Any,
        value: Any,
        wire: Any,
    ) -> None:
        session, broker, app = setup
        node: TaskNode[int] = TaskNode(
            function=_task(app, f'container_{label}', annotation),
            kwargs={'value': value},
        )
        spec = build_graph(
            app,
            f'container_{label}',
            nodes=[node],
            output=node,
        )

        handle = await start_ok(spec, broker)

        assert await _node_kwargs(session, str(handle.workflow_id), 0) == {'value': wire}
        assert await _enqueued_kwargs(session, str(handle.workflow_id), 0) == {'value': wire}

    async def test_a_sub_workflow_node_and_its_children_store_their_kwargs(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """The three start paths: a root sub node, a child task node and a child
        sub node."""
        session, broker, app = setup
        child_workflow = _register_child_workflow(app)
        node: GraphWorkflowNode[int] = child_workflow.node()(values=[1, 2])
        spec = build_graph(
            app,
            'container_parent',
            nodes=[node],
            output=node,
        )

        handle = await start_ok(spec, broker)

        assert await _node_kwargs(session, str(handle.workflow_id), 0) == {'values': [1, 2]}
        child_row = (
            await session.execute(
                text("""
                    SELECT child_run_id FROM horsies_graph_nodes
                    WHERE run_id = :wf_id AND node_index = 0
                """),
                {'wf_id': handle.workflow_id},
            )
        ).fetchone()
        assert child_row is not None and child_row[0] is not None
        child_id = child_row[0]

        assert await _node_kwargs(session, child_id, 0) == {'values': [1, 2]}
        assert await _enqueued_kwargs(session, child_id, 0) == {'values': [1, 2]}
        assert await _node_kwargs(session, child_id, 1) == {'values': [1, 2]}
