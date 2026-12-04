"""The wire form of node kwargs: what a workflow start stores."""

from __future__ import annotations
from datetime import timedelta

import dataclasses
from typing import Any

import pytest
from pydantic import BaseModel

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies import AppConfig, Horsies, JsonValue, Ok, PostgresConfig, Result, TaskError
from horsies.core.errors import HorsiesErrorCode, GraphWorkflowValidationError
from horsies.core.models.workflow import (
    GraphWorkflowNode,
    TaskNode,
    GraphWorkflowSpec,
)
from horsies.core.models.workflow.builder import GraphWorkflowBuilder
from horsies.core.models.workflow.nodes import stored_kwargs
from tests.graph_builders import build_graph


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
    ('tuple', tuple[int, str], (1, 'a'), [1, 'a']),
]


def _app() -> Horsies:
    return Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(database_url='postgresql://u:p@localhost/x'),
        ),
    )


def _task(app: Horsies, name: str, annotation: Any) -> Any:
    def take(*, value: Any) -> Result[int, TaskError]:
        return Ok(1)

    take.__annotations__ = {
        'value': annotation,
        'return': Result[int, TaskError],
    }
    return app.task(name=name)(take)


def _child(name: str, function: Any) -> GraphWorkflowBuilder[..., Any]:
    """A child builder with no app: registration checks are not run."""
    return GraphWorkflowBuilder(name=name, function=function)


def _with_hint(annotation: Any) -> Any:
    def child_graph(*, value: Any) -> Any:
        raise AssertionError('the start of the parent does not build the child')

    child_graph.__annotations__ = {'value': annotation}
    return child_graph


def _with_opaque_params(**params):  # type: ignore[no-untyped-def]  # noqa: ANN003, ANN202
    raise AssertionError('the start of the parent does not build the child')


def _with_no_hint(*, value):  # type: ignore[no-untyped-def]  # noqa: ANN002, ANN202
    raise AssertionError('the start of the parent does not build the child')


@pytest.mark.unit
class TestWireForm:
    @pytest.mark.parametrize(
        ('label', 'annotation', 'value', 'wire'),
        _ROWS,
        ids=[row[0] for row in _ROWS],
    )
    def test_a_task_node_stores_its_wire_form(
        self, label: str, annotation: Any, value: Any, wire: Any,
    ) -> None:
        app = _app()
        node = TaskNode(function=_task(app, label, annotation), kwargs={'value': value})
        spec = build_graph(app, label, nodes=[node])

        assert stored_kwargs(spec.nodes[0]) == {'value': wire}

    @pytest.mark.parametrize(
        ('label', 'annotation', 'value', 'wire'),
        _ROWS,
        ids=[row[0] for row in _ROWS],
    )
    def test_a_graph_workflow_node_stores_its_wire_form(
        self, label: str, annotation: Any, value: Any, wire: Any,
    ) -> None:
        app = _app()
        node = GraphWorkflowNode(
            builder=_child(f'child_{label}', _with_hint(annotation)),
            kwargs={'value': value},
        )
        spec = build_graph(app, label, nodes=[node])

        assert spec.nodes[0].wire_kwargs == {'value': wire}

    def test_a_node_of_an_earlier_spec_keeps_its_wire_form(self) -> None:
        app = _app()
        node = TaskNode(function=_task(app, 'reused', list[int]), kwargs={'value': [1, 2]})
        first = build_graph(app, 'first', nodes=[node])
        second = build_graph(app, 'second', nodes=list(first.nodes))

        assert second.nodes[0].kwargs['value'] == (1, 2)
        assert stored_kwargs(second.nodes[0]) == {'value': [1, 2]}

    def test_a_later_change_to_the_source_does_not_reach_the_wire(self) -> None:
        app = _app()
        values = [1, 2]
        node = TaskNode(function=_task(app, 'detached', list[int]), kwargs={'value': values})
        spec = build_graph(app, 'detached', nodes=[node])

        values.append(3)

        assert stored_kwargs(spec.nodes[0]) == {'value': [1, 2]}

    def test_a_node_that_no_spec_took_is_a_defect(self) -> None:
        app = _app()
        node = TaskNode(function=_task(app, 'no_spec', list[int]), kwargs={'value': [1]})

        with pytest.raises(AssertionError, match='did not pass through a GraphWorkflowSpec'):
            stored_kwargs(node)

    def test_a_task_node_with_no_hints_takes_no_kwarg(self) -> None:
        def scaffold(value):  # type: ignore[no-untyped-def]  # noqa: ANN001, ANN202
            return value

        scaffold.task_name = 'scaffold'  # type: ignore[attr-defined]
        node = TaskNode(function=scaffold, kwargs={'value': [1, 2]})

        with pytest.raises(GraphWorkflowValidationError) as caught:
            GraphWorkflowSpec(name='s', nodes=[node])

        assert caught.value.code == HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE

    def test_a_target_with_hints_that_do_not_resolve_takes_no_kwarg(self) -> None:
        def scaffold(*, value: 'NotDefinedHere') -> None:  # type: ignore[name-defined]  # noqa: F821
            _ = value

        scaffold.task_name = 'scaffold'  # type: ignore[attr-defined]
        node = TaskNode(function=scaffold, kwargs={'value': 1})

        with pytest.raises(GraphWorkflowValidationError, match='no readable hints') as caught:
            GraphWorkflowSpec(name='s', nodes=[node])

        assert caught.value.code == HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE

    def test_a_node_with_no_kwargs_has_an_empty_form(self) -> None:
        def scaffold(*, value=None):  # type: ignore[no-untyped-def]  # noqa: ANN001, ANN202
            return value

        scaffold.task_name = 'scaffold'  # type: ignore[attr-defined]
        spec = GraphWorkflowSpec(name='s', nodes=[TaskNode(function=scaffold)])

        assert stored_kwargs(spec.nodes[0]) == {}

    def test_the_wire_form_stays_out_of_the_repr_and_the_compare(self) -> None:
        app = _app()
        task = _task(app, 'compared', list[int])
        spec = build_graph(
            app,
            'compared',
            nodes=[TaskNode(function=task, kwargs={'value': [1]})],
        )

        assert 'wire_kwargs' not in repr(spec.nodes[0])


@pytest.mark.unit
class TestBuilderWithoutHints:
    def test_opaque_params_take_no_kwarg(self) -> None:
        app = _app()
        node = GraphWorkflowNode(
            builder=_child('opaque_params', _with_opaque_params),
            kwargs={'values': [1, 2]},
        )

        with pytest.raises(GraphWorkflowValidationError) as caught:
            build_graph(app, 'o', nodes=[node])

        assert caught.value.code == HorsiesErrorCode.GRAPH_UNKNOWN_INPUT

    def test_a_named_parameter_with_no_hint_is_refused_at_the_spec(self) -> None:
        app = _app()
        node = GraphWorkflowNode(
            builder=_child('no_hint', _with_no_hint),
            kwargs={'value': 1},
        )

        with pytest.raises(GraphWorkflowValidationError) as caught:
            build_graph(app, 'h', nodes=[node])

        assert caught.value.code == HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE
