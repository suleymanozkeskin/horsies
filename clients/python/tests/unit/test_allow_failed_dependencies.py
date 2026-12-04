"""``allow_failed_dependencies=``: the ``AllowFailed`` values, the copy of a
spec, the spec checks of ``ONLY``, the node row and the spec data.

``AllowFailed.NONE`` is the default. ``AllowFailed.ONLY([...])`` names nodes:
equality and repr read them by label, a spec copy names the copies, and the
node row holds their indexes, ascending and each once.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any, Literal, assert_never

import pytest
from pydantic import SecretStr

import horsies
from horsies import (
    AllowFailed,
    AllowFailedAll,
    AllowFailedDependencies,
    AllowFailedNone,
    AllowFailedOnly,
    GraphWorkflowSpec,
    TaskNode,
)
from horsies.core.app import Horsies
from horsies.core.codec.json_io import SerializationError
from horsies.core.errors import (
    HorsiesErrorCode,
    MultipleValidationErrors,
    GraphWorkflowValidationError,
)
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.queues import QueueMode
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Err, Ok, Result
from horsies.core.workflows.child_build import (
    NodeRow,
    ToleranceAll,
    ToleranceNone,
    ToleranceOnly,
)
from horsies.core.workflows.spec_data import workflow_spec_json
from horsies.core.workflows.start_tree import top_node_rows
from tests.graph_builders import build_graph

pytestmark = [pytest.mark.unit]

APP = Horsies(
    AppConfig(
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=1),
        queue_mode=QueueMode.DEFAULT,
        database=PostgresConfig(database_url=SecretStr('postgresql://u@127.0.0.1:1/unused')),
    ),
)


@APP.task(name='allow_failed.value')
def value_task(*, value: int) -> Result[int, TaskError]:
    return Ok(value)


@APP.task(name='allow_failed.plain')
def plain_task(*, upstream: int) -> Result[int, TaskError]:
    """Takes a plain value, not a ``TaskOutcome``."""
    return Ok(upstream)


@APP.graph_workflow_builder('allow_failed.child')
def allow_failed_child() -> GraphWorkflowSpec[int]:
    """A child with one task node."""
    node = TaskNode(function=value_task, kwargs={'value': 1})
    return APP.graph_workflow(nodes=[node], output=node)


def _node(node_id: str, value: int) -> TaskNode[int, Any]:
    return TaskNode(function=value_task, kwargs={'value': value}, node_id=node_id)


def _joined(
    tolerance: AllowFailedDependencies, *waits_for: TaskNode[int, Any],
) -> TaskNode[int, Any]:
    return TaskNode(
        function=value_task,
        kwargs={'value': 0},
        node_id='joined',
        waits_for=list(waits_for),
        allow_failed_dependencies=tolerance,
    )


def _refusal_codes(name: str, nodes: list[TaskNode[int, Any]]) -> list[HorsiesErrorCode | None]:
    """The codes that the spec checks give for ``nodes``; empty when the
    spec builds."""
    try:
        _ = build_graph(APP, name, nodes=nodes)
    except MultipleValidationErrors as refused:
        return [error.code for error in refused.report.refusals]
    except GraphWorkflowValidationError as refused:
        return [refused.code]
    return []


def _rows(spec: GraphWorkflowSpec[Any]) -> tuple[NodeRow, ...]:
    return top_node_rows(APP.get_broker(), spec)


def _row_of(rows: tuple[NodeRow, ...], node_id: str) -> NodeRow:
    return next(row for row in rows if row.node_id == node_id)


def _spec_nodes(text: str) -> list[dict[str, Any]]:
    nodes: list[dict[str, Any]] = json.loads(text)['nodes']
    return nodes


class TestValues:
    def test_none_and_all_are_the_value_classes(self) -> None:
        assert AllowFailed.NONE == AllowFailedNone()
        assert AllowFailed.ALL == AllowFailedAll()

    def test_only_keeps_the_nodes_in_the_given_order(self) -> None:
        first, second = _node('first', 1), _node('second', 2)

        only = AllowFailed.ONLY([second, first])

        assert only.nodes == (second, first)

    def test_only_is_equal_when_it_names_the_same_nodes(self) -> None:
        assert AllowFailed.ONLY([_node('first', 1)]) == AllowFailed.ONLY([_node('first', 2)])
        assert AllowFailed.ONLY([_node('first', 1)]) != AllowFailed.ONLY([_node('other', 1)])

    def test_only_repr_names_the_nodes_by_label(self) -> None:
        only = AllowFailed.ONLY([_node('first', 1)])

        assert repr(only) == 'AllowFailedOnly(nodes=["allow_failed.value[node_id=\'first\']"])'

    def test_only_is_not_hashable(self) -> None:
        with pytest.raises(TypeError):
            hash(AllowFailed.ONLY([_node('first', 1)]))

    def test_a_task_node_tolerates_no_failure_by_default(self) -> None:
        assert TaskNode(function=value_task, kwargs={'value': 1}).allow_failed_dependencies == (
            AllowFailed.NONE
        )
        assert value_task.node()(value=1).allow_failed_dependencies == AllowFailed.NONE

    def test_a_child_graph_node_tolerates_no_failure_by_default(self) -> None:
        assert allow_failed_child.node()().allow_failed_dependencies == AllowFailed.NONE

    def test_the_node_factories_pass_the_tolerance(self) -> None:
        assert value_task.node(allow_failed_dependencies=AllowFailed.ALL)(
            value=1,
        ).allow_failed_dependencies == AllowFailed.ALL
        assert allow_failed_child.node(
            allow_failed_dependencies=AllowFailed.ALL,
        )().allow_failed_dependencies == AllowFailed.ALL

    def test_the_package_exports_the_names(self) -> None:
        for name in (
            'AllowFailed',
            'AllowFailedNone',
            'AllowFailedAll',
            'AllowFailedOnly',
            'AllowFailedDependencies',
        ):
            assert name in horsies.__all__


class TestSpecCopy:
    def test_only_names_the_copies_of_its_nodes(self) -> None:
        first, second = _node('first', 1), _node('second', 2)
        joined = _joined(AllowFailed.ONLY([first]), first, second)

        spec = build_graph(APP, 'allow_failed.copy', nodes=[first, second, joined])

        copied_joined = next(node for node in spec.nodes if node.node_id == 'joined')
        copied_first = next(node for node in spec.nodes if node.node_id == 'first')
        match copied_joined.allow_failed_dependencies:
            case AllowFailedOnly(nodes=(listed,)):
                assert listed is copied_first
                assert listed is not first
            case other:
                raise AssertionError(f'unexpected tolerance {other!r}')

    def test_the_caller_node_keeps_its_own_list(self) -> None:
        first = _node('first', 1)
        joined = _joined(AllowFailed.ONLY([first]), first)

        _ = build_graph(APP, 'allow_failed.caller', nodes=[first, joined])

        match joined.allow_failed_dependencies:
            case AllowFailedOnly(nodes=(listed,)):
                assert listed is first
            case other:
                raise AssertionError(f'unexpected tolerance {other!r}')


class TestOnlyChecks:
    def test_only_on_join_all_with_listed_dependencies_builds(self) -> None:
        first, second = _node('first', 1), _node('second', 2)

        codes = _refusal_codes(
            'allow_failed.check_valid',
            [first, second, _joined(AllowFailed.ONLY([first]), first, second)],
        )

        assert codes == []

    @pytest.mark.parametrize('join', ['any', 'quorum'])
    def test_only_on_another_join_than_all_is_refused(
        self, join: Literal['any', 'quorum'],
    ) -> None:
        first, second = _node('first', 1), _node('second', 2)
        joined = TaskNode(
            function=value_task,
            kwargs={'value': 0},
            node_id='joined',
            waits_for=[first, second],
            join=join,
            min_success=1 if join == 'quorum' else None,
            allow_failed_dependencies=AllowFailed.ONLY([first]),
        )

        codes = _refusal_codes(f'allow_failed.check_join_{join}', [first, second, joined])

        assert codes == [HorsiesErrorCode.GRAPH_ALLOW_FAILED_ONLY_REQUIRES_JOIN_ALL]

    def test_only_listing_a_node_that_is_not_a_dependency_is_refused(self) -> None:
        first, second = _node('first', 1), _node('second', 2)
        joined = _joined(AllowFailed.ONLY([first, second]), first)

        codes = _refusal_codes('allow_failed.check_not_dependency', [first, second, joined])

        assert codes == [HorsiesErrorCode.GRAPH_ALLOW_FAILED_ONLY_NOT_A_DEPENDENCY]

    def test_only_listing_a_node_outside_the_spec_is_refused(self) -> None:
        first, outside = _node('first', 1), _node('outside', 2)
        joined = _joined(AllowFailed.ONLY([outside]), first)

        codes = _refusal_codes('allow_failed.check_outside', [first, joined])

        assert codes == [HorsiesErrorCode.GRAPH_ALLOW_FAILED_ONLY_NOT_A_DEPENDENCY]

    def test_an_empty_only_list_is_refused(self) -> None:
        first = _node('first', 1)

        codes = _refusal_codes(
            'allow_failed.check_empty', [first, _joined(AllowFailed.ONLY([]), first)],
        )

        assert codes == [HorsiesErrorCode.GRAPH_ALLOW_FAILED_ONLY_EMPTY]

    def test_a_tolerated_edge_into_a_plain_parameter_is_refused(self) -> None:
        first = _node('first', 1)
        joined = TaskNode(
            function=plain_task,
            node_id='joined',
            waits_for=[first],
            args_from={'upstream': first},
            allow_failed_dependencies=AllowFailed.ONLY([first]),
        )

        codes = _refusal_codes('allow_failed.check_plain_edge', [first, joined])

        assert codes == [HorsiesErrorCode.GRAPH_ARGS_FROM_TYPE_MISMATCH]


class TestNodeRow:
    def test_none_is_the_none_row_tolerance(self) -> None:
        first = _node('first', 1)
        spec = build_graph(
            APP, 'allow_failed.row_none', nodes=[first, _joined(AllowFailed.NONE, first)],
        )

        assert _row_of(_rows(spec), 'joined').allow_failed_dependencies == ToleranceNone()

    def test_all_is_the_all_row_tolerance(self) -> None:
        first = _node('first', 1)
        spec = build_graph(
            APP, 'allow_failed.row_all', nodes=[first, _joined(AllowFailed.ALL, first)],
        )

        assert _row_of(_rows(spec), 'joined').allow_failed_dependencies == ToleranceAll()

    def test_only_holds_the_indexes_ascending_and_each_once(self) -> None:
        first, second, third = _node('first', 1), _node('second', 2), _node('third', 3)
        joined = _joined(AllowFailed.ONLY([third, first, third]), first, second, third)

        spec = build_graph(APP, 'allow_failed.row_only', nodes=[first, second, third, joined])

        assert _row_of(_rows(spec), 'joined').allow_failed_dependencies == ToleranceOnly(
            dependencies=(0, 2),
        )


class TestSpecData:
    def test_none_and_all_cross_as_false_and_true(self) -> None:
        first, second = _node('first', 1), _node('second', 2)
        spec = build_graph(
            APP,
            'allow_failed.wire',
            nodes=[
                first,
                second,
                TaskNode(
                    function=value_task,
                    kwargs={'value': 0},
                    node_id='tolerant',
                    waits_for=[first],
                    allow_failed_dependencies=AllowFailed.ALL,
                ),
                TaskNode(
                    function=value_task,
                    kwargs={'value': 0},
                    node_id='strict',
                    waits_for=[second],
                    allow_failed_dependencies=AllowFailed.NONE,
                ),
            ],
        )

        match workflow_spec_json(spec, _rows(spec)):
            case Ok(ok_value=text):
                by_id = {node['node_id']: node for node in _spec_nodes(text)}
                assert by_id['tolerant']['allow_failed_dependencies'] is True
                assert by_id['strict']['allow_failed_dependencies'] is False
            case Err(err_value=refused):
                raise AssertionError(f'the spec data does not encode: {refused}')
            case _ as unreachable:
                assert_never(unreachable)

    def test_only_is_refused_by_this_spec_data_version(self) -> None:
        first = _node('first', 1)
        spec = build_graph(
            APP,
            'allow_failed.wire_only',
            nodes=[first, _joined(AllowFailed.ONLY([first]), first)],
        )

        match workflow_spec_json(spec, _rows(spec)):
            case Err(err_value=refused):
                assert isinstance(refused, SerializationError)
                assert 'node 1 (allow_failed.value)' in str(refused)
                assert 'AllowFailed.ONLY' in str(refused)
            case Ok(ok_value=text):
                raise AssertionError(f'ONLY crossed as {text}')
            case _ as unreachable:
                assert_never(unreachable)
