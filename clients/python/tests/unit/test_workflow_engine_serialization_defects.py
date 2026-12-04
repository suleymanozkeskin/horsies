"""A value that the workflow engine built and that does not serialize raises.

The engine serializes only values that it built in the process: kwargs,
results, errors and summaries. It builds some of them from values that it
parsed from stored rows, and a parsed JSON value serializes again. So a
serialization failure is a defect. Each writer raises ``SerializationError``
with the subject in the message, before the statement that would store the
value: no ``'null'`` text and no NULL goes into a result or error column.

The child workflow start also encodes the kwargs of each child node. Spec
construction in a builder encoded and decoded every one of them, so
an encode refusal there is a defect too, and raises in the same way.
"""

from __future__ import annotations
from datetime import timedelta

# pyright: reportPrivateUsage=false

from typing import Any

import pytest
from pydantic import BaseModel, SecretStr

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.codec.json_value import JsonValue
from horsies.core.errors import HorsiesErrorCode, GraphWorkflowValidationError
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.tasks import (
    TaskError,
)
from horsies.core.models.workflow import (
    GraphWorkflowNode,
    GraphWorkflowSpec,
    TaskNode,
)
from horsies.core.models.workflow.builder import GraphWorkflowBuilder
from horsies.core.task_decorator import TaskFunction
from horsies.core.types.result import Ok, Result
from tests.graph_builders import build_graph


pytestmark = [pytest.mark.unit]

LONE_SURROGATE_TEXT = f'name{chr(0xdc80)}'
DATABASE_URL = 'postgresql://u:p@localhost:5432/db'


def _real_app() -> Horsies:
    return Horsies(AppConfig(
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=1),
        database=PostgresConfig(database_url=SecretStr(DATABASE_URL)),
    ))


def _register_note_task(app: Horsies) -> TaskFunction[..., int]:
    @app.task('surrogate.note')
    def note(*, text: str, labels: dict[str, int]) -> Result[int, TaskError]:
        return Ok(len(text) + len(labels))
    return note


class TestSpecConstructionRefusesALoneSurrogate:
    """Spec construction encodes every kwarg, so it refuses a lone surrogate.

    The value does not reach the workflow start transaction or a child start,
    where a failure to serialize is a defect.
    """

    @pytest.mark.parametrize(
        ('kwargs', 'subject'),
        [
            ({'text': LONE_SURROGATE_TEXT, 'labels': {}}, 'a string'),
            ({'text': 'ok', 'labels': {LONE_SURROGATE_TEXT: 1}}, 'a dict key'),
        ],
        ids=['string', 'key'],
    )
    def test_a_task_node_kwarg_is_hrs_031(
        self,
        kwargs: dict[str, Any],
        subject: str,
    ) -> None:
        app = _real_app()
        note = _register_note_task(app)

        with pytest.raises(GraphWorkflowValidationError) as raised:
            _ = build_graph(
                app,
                'surrogate-task-node',
                nodes=[TaskNode(function=note, kwargs=kwargs)],
            )

        assert raised.value.code is HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE
        assert raised.value.code.value == 'HRS-031'
        assert (
            f'{subject} holds a lone surrogate' in ' '.join(raised.value.notes)
        )

    def test_a_child_node_kwarg_is_hrs_031(self) -> None:
        app = _real_app()

        def child_graph(*, text: str = '') -> Any:
            raise AssertionError('spec construction refuses before this')

        child_builder: GraphWorkflowBuilder[..., Any] = GraphWorkflowBuilder(
            name='surrogate-child', function=child_graph,
        )

        with pytest.raises(GraphWorkflowValidationError) as raised:
            _ = build_graph(
                app,
                'surrogate-sub-node',
                nodes=[GraphWorkflowNode(
                    builder=child_builder,
                    kwargs={'text': LONE_SURROGATE_TEXT},
                )],
            )

        assert raised.value.code is HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE


class TestDictKeyWithoutAJsonForm:
    """Registration refuses these types in a task signature, so `.send()` and
    a schedule cannot reach this. Registration of a builder refuses `Any` too,
    so a value with a key without a JSON form cannot reach a child node."""

    def test_an_any_builder_input_is_hrs_031(self) -> None:
        app = _real_app()

        with pytest.raises(GraphWorkflowValidationError) as raised:

            @app.graph_workflow_builder('no-json-key-child')
            def child_graph(*, labels: Any = None) -> GraphWorkflowSpec[int]:
                raise AssertionError('registration refuses before this')

        assert raised.value.code is HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE
        assert 'banned type `Any`' in ' '.join(raised.value.notes)


class _Linked(BaseModel):
    """A self-referencing model: registration accepts it in a task signature."""

    next: _Linked | None = None


class TestValueThatHoldsItself:
    """Before, the raw `ValueError` left `app.graph_workflow()`."""

    def test_a_task_node_kwarg_is_hrs_031(self) -> None:
        app = _real_app()

        @app.task('circular.linked')
        def linked(*, x: _Linked) -> Result[int, TaskError]:
            return Ok(1)

        node = _Linked()
        node.next = node

        with pytest.raises(GraphWorkflowValidationError) as raised:
            _ = build_graph(
                app,
                'circular-task-node',
                nodes=[TaskNode(function=linked, kwargs={'x': node})],
            )

        assert raised.value.code is HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE
        assert 'Circular reference detected (id repeated)' in ' '.join(
            raised.value.notes,
        )

    def test_an_any_builder_input_is_hrs_031(self) -> None:
        """Registration of a builder refuses `Any`, so a value that holds
        itself cannot reach a child node through it."""
        app = _real_app()

        with pytest.raises(GraphWorkflowValidationError) as raised:

            @app.graph_workflow_builder('circular-child')
            def child_graph(*, labels: Any = None) -> GraphWorkflowSpec[int]:
                raise AssertionError('registration refuses before this')

        assert raised.value.code is HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE
        assert 'banned type `Any`' in ' '.join(raised.value.notes)


class TestValueThatIsTooDeep:
    def test_a_task_node_kwarg_is_hrs_031(self) -> None:
        """Before, the raw `ValueError` left `app.graph_workflow()`."""
        app = _real_app()

        @app.task('deep.linked')
        def linked(*, x: _Linked) -> Result[int, TaskError]:
            return Ok(1)

        node = _Linked()
        for _ in range(299):
            node = _Linked(next=node)

        with pytest.raises(GraphWorkflowValidationError) as raised:
            _ = build_graph(
                app,
                'deep-task-node',
                nodes=[TaskNode(function=linked, kwargs={'x': node})],
            )

        assert raised.value.code is HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE
        assert 'Maximum serialization depth exceeded' in ' '.join(
            raised.value.notes,
        )


class TestValuePastTheDepthBound:
    def test_a_task_node_kwarg_is_hrs_031(self) -> None:
        """Before, `RecursionError` left `app.graph_workflow()`."""
        app = _real_app()

        @app.task('cycle.json_value')
        def holds_json(*, x: JsonValue) -> Result[int, TaskError]:
            return Ok(1)

        value: list[object] = []
        value.append(value)

        with pytest.raises(GraphWorkflowValidationError) as raised:
            _ = build_graph(
                app,
                'cycle-task-node',
                nodes=[TaskNode(function=holds_json, kwargs={'x': value})],
            )

        assert raised.value.code is HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE
        assert 'nested deeper than' in ' '.join(raised.value.notes)


class TestBytesThatAreNotUtf8:
    """Registration refuses `bytes` in a task signature, so `.send()` and a
    schedule cannot reach this. Registration of a builder refuses `bytes` too."""

    def test_a_bytes_builder_input_is_hrs_031(self) -> None:
        app = _real_app()

        with pytest.raises(GraphWorkflowValidationError) as raised:

            @app.graph_workflow_builder('not-utf8-child')
            def child_graph(*, payload: bytes = b'') -> GraphWorkflowSpec[int]:
                raise AssertionError('registration refuses before this')

        assert raised.value.code is HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE
        assert 'banned type `bytes`' in ' '.join(raised.value.notes)
