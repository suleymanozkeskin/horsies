"""Integration tests for GraphWorkflowNode (child graph) behavior."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Annotated, Any

import pytest
import pytest_asyncio
from pydantic import Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from horsies.core.app import Horsies
from horsies.core.brokers.postgres import PostgresBroker
from horsies.core.codec.json_io import loads_json
from horsies.core.codec.typed import (
    decode_task_result,
)
from horsies.core.errors import GraphWorkflowValidationError
from horsies.core.models.outcome import Failed, Succeeded, TaskOutcome
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import (
    GraphWorkflowBuilder,
    GraphWorkflowNode,
    GraphWorkflowSpec,
    TaskNode,
    OnError,
)
from horsies.core.types.result import Ok, Result

from tests.graph_builders import build_graph

from .conftest import finish_task, make_simple_task, start_ok


# =============================================================================
# Helpers
# =============================================================================


def _workflow(
    app: Horsies,
    *,
    name: str,
    tasks: list[Any],
    **kwargs: Any,
) -> Any:
    return build_graph(app, name, nodes=tasks, **kwargs)


def _decode_task_result(
    value: Any,
    ok_type: Any = Any,
) -> TaskOutcome[Any, TaskError] | None:
    """Decode a stored task-result JSON column into a TaskOutcome.

    Strict-serde phase 7: replaces the legacy ``task_result_from_json``
    helper. The wire is the ``__h_task_result__`` envelope; ``ok_type``
    selects the typed decode path for the ok slot (defaults to ``Any``
    when the test only inspects discriminator / error fields).
    """
    if isinstance(value, str):
        return decode_task_result(loads_json(value).unwrap(), ok_type)
    return None


def _extract_outcome_value(
    value: TaskOutcome[int, TaskError],
    default: int = 0,
) -> int:
    """The int of a succeeded outcome for builder paths, or ``default``
    for a failed one.

    The engine passes the typed ``TaskOutcome`` straight to
    the builder for args_from kwargs.
    """
    match value:
        case Succeeded(value=succeeded_value):
            return succeeded_value
        case Failed():
            return default


# =============================================================================
# Child graph builders
# =============================================================================


@dataclass(frozen=True)
class _Children:
    """The child graph builders that a test registers on its app."""

    param: GraphWorkflowBuilder[..., int]
    constrained: GraphWorkflowBuilder[..., int]
    start: GraphWorkflowBuilder[..., int]
    collision: GraphWorkflowBuilder[..., int]
    middle: GraphWorkflowBuilder[..., int]


def _register_children(app: Horsies) -> _Children:
    """Register the child graphs of these tests on ``app``."""

    @app.task(name='param_child_task')
    def param_child_task(*, value: int) -> Result[int, TaskError]:
        return Ok(value)

    @app.task(name='constrained_child_task')
    def constrained_child_task(*, value: int) -> Result[int, TaskError]:
        return Ok(value)

    @app.task(name='sub_child_task')
    def start_child_task() -> Result[int, TaskError]:
        return Ok(1)

    @app.task(name='collision_child_inner_task')
    def collision_child_task() -> Result[int, TaskError]:
        return Ok(42)

    @app.graph_workflow_builder('param_child_workflow')
    def param_child_workflow(
        *,
        value: TaskOutcome[int, TaskError],
    ) -> GraphWorkflowSpec[int]:
        """Child graph that uses builder parameters."""
        raw_value = _extract_outcome_value(value)
        node = TaskNode(function=param_child_task, kwargs={'value': raw_value})
        return app.graph_workflow(
            nodes=[node],
            output=node,
            on_error=OnError.FAIL,
        )

    @app.graph_workflow_builder('constrained_child_workflow')
    def constrained_child_workflow(
        *,
        value: TaskOutcome[Annotated[int, Field(gt=0)], TaskError],
    ) -> GraphWorkflowSpec[int]:
        """Child graph whose builder declares a constraint on its input."""
        raw_value = _extract_outcome_value(value)
        node = TaskNode(function=constrained_child_task, kwargs={'value': raw_value})
        return app.graph_workflow(
            nodes=[node],
            output=node,
            on_error=OnError.FAIL,
        )

    @app.graph_workflow_builder('child_workflow_start')
    def start_child_workflow() -> GraphWorkflowSpec[int]:
        node = TaskNode(function=start_child_task)
        return app.graph_workflow(
            nodes=[node],
            output=node,
            on_error=OnError.FAIL,
        )

    @app.graph_workflow_builder('collision_shared_name')
    def collision_child_workflow() -> GraphWorkflowSpec[int]:
        """Child graph whose name deliberately collides with a task name.

        Used to prove that GraphWorkflowNode OkT resolution goes through the
        unique builder name (-> ``int``), not the ambiguous ``task_name``
        that also matches a registered task returning ``str``.
        """
        node = TaskNode(function=collision_child_task)
        return app.graph_workflow(
            nodes=[node],
            output=node,
            on_error=OnError.FAIL,
        )

    @app.graph_workflow_builder('middle_workflow')
    def middle_workflow() -> GraphWorkflowSpec[int]:
        """Intermediate graph containing a GraphWorkflowNode for 3-level nesting."""
        node_child: GraphWorkflowNode[int] = start_child_workflow.node()()
        return app.graph_workflow(
            nodes=[node_child],
            output=node_child,
            on_error=OnError.FAIL,
        )

    return _Children(
        param=param_child_workflow,
        constrained=constrained_child_workflow,
        start=start_child_workflow,
        collision=collision_child_workflow,
        middle=middle_workflow,
    )


# =============================================================================
# TestSubworkflowIntegration
# =============================================================================


@pytest.mark.integration
@pytest.mark.asyncio(loop_scope='function')
class TestSubworkflowIntegration:
    """Integration tests for subworkflow start and summaries."""

    @pytest_asyncio.fixture
    async def setup(
        self,
        session: AsyncSession,
        broker: PostgresBroker,
        app: Horsies,
    ) -> tuple[AsyncSession, PostgresBroker, Horsies]:
        await session.execute(text('TRUNCATE horsies_graph_nodes, horsies_runs, horsies_tasks CASCADE'))
        await session.commit()
        return session, broker, app

    async def _get_workflow_task_row(
        self,
        session: AsyncSession,
        workflow_id: str,
        task_index: int,
    ) -> tuple[Any, ...] | None:
        res = await session.execute(
            text("""
                SELECT status, child_run_id, result
                FROM horsies_graph_nodes
                WHERE run_id = :wf_id AND node_index = :idx
            """),
            {'wf_id': workflow_id, 'idx': task_index},
        )
        row = res.fetchone()
        if row is None:
            return None
        return tuple(row)

    async def _complete_child_workflow(
        self,
        session: AsyncSession,
        broker: PostgresBroker,
        parent_workflow_id: str,
        parent_task_index: int,
        child_result: Result[Any, TaskError],
    ) -> str:
        """Complete a child workflow's first task and return the child workflow ID."""
        row = await self._get_workflow_task_row(session, parent_workflow_id, parent_task_index)
        assert row is not None
        _, child_id, _ = row
        assert isinstance(child_id, str)

        await finish_task(session, broker, child_id, 0, child_result)
        return child_id

    # -----------------------------------------------------------------
    # Existing happy-path tests
    # -----------------------------------------------------------------


    async def test_child_graph_okt_resolves_by_builder_name_not_colliding_task_name(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """A task whose name collides with the child workflow's ``.name``
        must NOT hijack the GraphWorkflowNode's OkT resolution.

        The persisted ``task_name`` for the child graph row equals the
        builder's name (``collision_shared_name``). A task is also
        registered under that exact name returning ``str``. Pre-fix,
        ``result_for`` resolved OkT via the task registry first → wrong
        ``str`` decode. With builder-name routing, it resolves
        via the builder → the graph's ``int`` output.
        """
        session, broker, app = setup

        # Register a task whose name collides with the child workflow's name.
        @app.task(name='collision_shared_name')
        def colliding_task() -> Result[str, TaskError]:
            return Ok('i-am-a-string-task')

        children = _register_children(app)
        node_child: GraphWorkflowNode[int] = children.collision.node()()
        spec = _workflow(
            app,
            name='parent_collision_workflow',
            tasks=[node_child],
            output=node_child,
        )

        handle = await start_ok(spec, broker)

        # Sanity: the persisted child graph row's task_name collides with
        # the registered task name, and child_builder_name is the builder name.
        row = await session.execute(
            text(
                'SELECT task_name, child_builder_name, node_kind '
                'FROM horsies_graph_nodes '
                'WHERE run_id = :wf_id AND node_index = 0'
            ),
            {'wf_id': handle.workflow_id},
        )
        meta = row.fetchone()
        assert meta is not None
        assert meta[0] == 'collision_shared_name'  # collides with the task
        assert meta[1] == 'collision_shared_name'  # builder name
        assert meta[2] == 'CHILD_GRAPH'

        # Complete the child workflow's inner task (returns int 42).
        await self._complete_child_workflow(
            session, broker, str(handle.workflow_id), 0, Ok(42),
        )

        # result_for must decode via the builder's output type (int),
        # not the colliding task's str type.
        decoded = await asyncio.to_thread(handle.result_for, node_child.key())
        assert decoded == Ok(Succeeded(42)), f'expected Ok(Succeeded(42)), got {decoded!r}'

    async def test_builder_refuses_a_value_outside_its_constraint(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """The value of `args_from` is held to the type that the builder
        declares, so the child never starts."""
        session, broker, app = setup
        children = _register_children(app)

        producer_task = make_simple_task(app, 'sub_constrained_producer')

        node_a: TaskNode[int] = TaskNode(function=producer_task, kwargs={'value': 7})
        node_child: GraphWorkflowNode[int] = children.constrained.node(
            waits_for=[node_a],
            args_from={'value': node_a},
        )()
        spec = _workflow(app, 
            name='parent_workflow_constrained',
            tasks=[node_a, node_child],
            output=node_child,
        )

        handle = await start_ok(spec, broker)
        await finish_task(
            session, broker, str(handle.workflow_id), 0, Ok(-1)
        )

        row = await self._get_workflow_task_row(session, str(handle.workflow_id), 1)
        assert row is not None
        status, child_id, result_json = row
        assert status == 'FAILED'
        assert child_id is None
        match _decode_task_result(result_json):
            case Failed(error=error):
                assert 'does not fit the type' in (error.message or '')
            case decoded:
                pytest.fail(f'expected a failed outcome, got {decoded!r}')


    async def test_depth_tracking_in_nested_workflows(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Child workflows have correct depth values."""
        session, broker, app = setup

        children = _register_children(app)
        node_child: GraphWorkflowNode[int] = children.start.node()()

        spec = _workflow(app, 
            name='parent_depth_test',
            tasks=[node_child],
            output=node_child,
        )

        handle = await start_ok(spec, broker)

        # Check parent depth
        parent_depth = await session.execute(
            text('SELECT depth FROM horsies_runs WHERE id = :wf_id'),
            {'wf_id': handle.workflow_id},
        )
        assert parent_depth.scalar_one() == 0

        # Check child depth
        row = await self._get_workflow_task_row(session, str(handle.workflow_id), 0)
        assert row is not None
        child_id = row[1]
        assert isinstance(child_id, str)

        child_depth = await session.execute(
            text('SELECT depth FROM horsies_runs WHERE id = :wf_id'),
            {'wf_id': child_id},
        )
        assert child_depth.scalar_one() == 1


    async def test_root_workflow_id_propagation(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Root workflow ID is correctly set for child workflows."""
        session, broker, app = setup

        children = _register_children(app)
        node_child: GraphWorkflowNode[int] = children.start.node()()

        spec = _workflow(app, 
            name='parent_root_id_test',
            tasks=[node_child],
            output=node_child,
        )

        handle = await start_ok(spec, broker)

        # Get child workflow ID
        row = await self._get_workflow_task_row(session, str(handle.workflow_id), 0)
        assert row is not None
        child_id = row[1]
        assert isinstance(child_id, str)

        # Check root_workflow_id
        child_row = await session.execute(
            text('SELECT root_run_id FROM horsies_runs WHERE id = :wf_id'),
            {'wf_id': child_id},
        )
        root_id = child_row.scalar_one()
        assert root_id == str(handle.workflow_id)

    # -----------------------------------------------------------------
    # New: error / non-happy paths
    # -----------------------------------------------------------------


    async def test_deeply_nested_depth_and_root_id(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """3-level nesting: parent(0) → middle(1) → child(2), depth and root_workflow_id propagate."""
        session, broker, app = setup

        children = _register_children(app)
        node_middle: GraphWorkflowNode[int] = children.middle.node()()

        spec = _workflow(app, 
            name='parent_deep_nest',
            tasks=[node_middle],
            output=node_middle,
        )

        handle = await start_ok(spec, broker)

        # Parent depth = 0
        parent_depth_row = await session.execute(
            text('SELECT depth FROM horsies_runs WHERE id = :wf_id'),
            {'wf_id': handle.workflow_id},
        )
        assert parent_depth_row.scalar_one() == 0

        # Middle workflow: depth = 1
        row = await self._get_workflow_task_row(session, str(handle.workflow_id), 0)
        assert row is not None
        middle_id = row[1]
        assert isinstance(middle_id, str)

        middle_depth_row = await session.execute(
            text('SELECT depth, root_run_id FROM horsies_runs WHERE id = :wf_id'),
            {'wf_id': middle_id},
        )
        middle_info = middle_depth_row.fetchone()
        assert middle_info is not None
        assert middle_info[0] == 1
        assert middle_info[1] == str(handle.workflow_id)

        # Grandchild workflow: depth = 2, same root
        grandchild_row = await session.execute(
            text("""
                SELECT child_run_id FROM horsies_graph_nodes
                WHERE run_id = :wf_id AND node_index = 0
            """),
            {'wf_id': middle_id},
        )
        grandchild_id_row = grandchild_row.fetchone()
        assert grandchild_id_row is not None
        grandchild_id = grandchild_id_row[0]
        assert isinstance(grandchild_id, str)

        grandchild_depth_row = await session.execute(
            text('SELECT depth, root_run_id FROM horsies_runs WHERE id = :wf_id'),
            {'wf_id': grandchild_id},
        )
        grandchild_info = grandchild_depth_row.fetchone()
        assert grandchild_info is not None
        assert grandchild_info[0] == 2
        assert grandchild_info[1] == str(handle.workflow_id)


# =============================================================================
# TestSubworkflowValidation
# =============================================================================


@pytest.mark.integration
class TestSubworkflowValidation:
    """Tests for child graph validation during spec creation."""

    def test_args_from_without_waits_for_rejected(self, app: Horsies) -> None:
        """args_from referencing a node not in waits_for raises GRAPH_INVALID_ARGS_FROM."""
        task_a_fn = make_simple_task(app, 'args_from_no_dep_a')

        node_a: TaskNode[int] = TaskNode(function=task_a_fn, kwargs={'value': 1})
        children = _register_children(app)
        node_child: GraphWorkflowNode[int] = children.param.node(
            # waits_for is empty, but args_from references node_a
            args_from={'value': node_a},
        )()

        with pytest.raises(GraphWorkflowValidationError) as exc:
            _workflow(app, 
                name='args_from_no_dep',
                tasks=[node_a, node_child],
                output=node_child,
            )

        assert 'args_from' in str(exc.value).lower()


# =============================================================================
# TestSubworkflowRecovery
# =============================================================================


# =============================================================================
# GraphWorkflowNode.kwargs typed serde — strict-serde phase 6+ integration
# =============================================================================


from pydantic import BaseModel  # noqa: E402


class _TypedPayload(BaseModel):
    """Pydantic payload used to verify typed kwargs round-trip through DB."""

    stream_id: str
    count: int


class TypedKwargsCapture:
    """Holds the payload that the child builder received.

    Set by the builder each time the engine builds the child, so an
    integration test can assert the kwargs survived the lifecycle.py -> DB ->
    enqueue_subworkflow_task round-trip as a typed instance.
    """

    received_payload: '_TypedPayload | None' = None


def _register_typed_kwargs_child(app: Horsies) -> GraphWorkflowBuilder[..., int]:
    """Register the child graph whose builder takes a typed Pydantic kwarg."""

    @app.task(name='typed_kwargs_child_task')
    def child_task(*, count: int) -> Result[int, TaskError]:
        return Ok(count)

    @app.graph_workflow_builder('typed_kwargs_child_workflow')
    def typed_kwargs_child_workflow(*, payload: _TypedPayload) -> GraphWorkflowSpec[int]:
        TypedKwargsCapture.received_payload = payload
        node = TaskNode(function=child_task, kwargs={'count': payload.count})
        return app.graph_workflow(
            nodes=[node],
            output=node,
            on_error=OnError.FAIL,
        )

    return typed_kwargs_child_workflow


@pytest.mark.integration
@pytest.mark.asyncio(loop_scope='function')
class TestSubworkflowKwargsTypedSerde:
    """GraphWorkflowNode.kwargs survive DB persistence with typed shape."""

    @pytest_asyncio.fixture
    async def setup(
        self,
        session: AsyncSession,
        broker: PostgresBroker,
        app: Horsies,
    ) -> tuple[AsyncSession, PostgresBroker, Horsies]:
        await session.execute(
            text(
                'TRUNCATE horsies_graph_nodes, horsies_runs, '
                'horsies_tasks CASCADE',
            ),
        )
        await session.commit()
        TypedKwargsCapture.received_payload = None
        return session, broker, app

    async def test_typed_pydantic_kwarg_round_trips_to_the_builder(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """Typed Pydantic kwarg flows producer → DB → engine decode → child builder.

        Pre-fix the child's builder received a raw ``dict``
        because lifecycle.py wrote kwargs via untyped ``dumps_json`` and
        engine.py read them back as raw. Now ``encode_subworkflow_kwargs``
        / ``decode_builder_inputs`` route the value through
        ``encode_value(payload, _TypedPayload)`` and back, so the child
        sees the model instance.
        """
        session, broker, app = setup
        original_payload = _TypedPayload(stream_id='stream-abc', count=7)

        typed_child = _register_typed_kwargs_child(app)
        node_child: GraphWorkflowNode[int] = typed_child.node()(payload=original_payload)

        spec = _workflow(
            app,
            name='parent_typed_kwargs',
            tasks=[node_child],
            output=node_child,
        )

        await start_ok(spec, broker)

        # The builder fires at enqueue_subworkflow_task time and captured
        # the received value.
        assert TypedKwargsCapture.received_payload is not None
        assert isinstance(
            TypedKwargsCapture.received_payload, _TypedPayload,
        )
        assert TypedKwargsCapture.received_payload == original_payload

    async def test_kwargs_persisted_as_pydantic_dump_not_dict_passthrough(
        self,
        setup: tuple[AsyncSession, PostgresBroker, Horsies],
    ) -> None:
        """The persisted ``kwargs`` JSON column holds the Pydantic dump
        of the payload (i.e. the typed encode actually fired)."""
        session, broker, app = setup
        original_payload = _TypedPayload(stream_id='stream-xyz', count=42)

        typed_child = _register_typed_kwargs_child(app)
        node_child: GraphWorkflowNode[int] = typed_child.node()(payload=original_payload)

        spec = _workflow(
            app,
            name='parent_typed_kwargs_persistence',
            tasks=[node_child],
            output=node_child,
        )

        handle = await start_ok(spec, broker)

        res = await session.execute(
            text(
                'SELECT input FROM horsies_graph_nodes '
                'WHERE run_id = :wf_id AND node_index = 0',
            ),
            {'wf_id': handle.workflow_id},
        )
        row = res.fetchone()
        assert row is not None
        input_json = row[0]
        parsed = loads_json(input_json).unwrap()
        assert isinstance(parsed, dict)
        # The Pydantic model is dumped under its declared shape.
        assert parsed == {
            'payload': {
                'stream_id': 'stream-xyz',
                'count': 42,
            },
        }
