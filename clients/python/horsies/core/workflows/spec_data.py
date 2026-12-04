"""A built workflow spec as the data that the core takes.

The DSL builds and checks a ``GraphWorkflowSpec``; the node rows of the spec
(``child_build.NodeRow``) hold what each node row stores, with the queue and
priority of each task node bound and its deadline merged into its task
options. ``workflow_spec_data`` turns the spec and its rows into
``GraphWorkflowSpecData`` (``horsies._catalog.workflow_spec``), which crosses to
the core as JSON text, written by ``dumps_json`` as every stored form is.
Pure: no I/O.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, assert_never

from horsies._catalog.workflow_spec import (
    MANIFEST_VERSION,
    SpecDefinitionKey,
    SpecDefinitionKeyKeyed,
    SpecJoin,
    SpecJoinAll,
    SpecJoinAny,
    SpecJoinQuorum,
    SpecNode,
    SpecNodeBody,
    SpecNodeBodySubWorkflow,
    SpecNodeBodyTask,
    SpecOnError,
    SpecOutput,
    SpecOutputNode,
    SpecOutputNoOutput,
    SpecSuccessCase,
    SpecSuccessPolicy,
    SpecSuccessPolicyCases,
    SpecSuccessPolicyNoPolicy,
    SpecSubWorkflowParams,
    SpecTaskOptions,
    SpecTaskOptionsEncoded,
    SpecTaskOptionsNoOptions,
    GraphWorkflowSpecData,
    dump_graph_workflow_spec_data,
)
from horsies.core.codec.json_io import SerdeResult, SerializationError
from horsies.core.models.workflow.enums import OnError
from horsies.core.types.result import Err
from horsies.core.workflows.child_build import (
    ChildGraphNodeKind,
    NodeRow,
    TaskNodeKind,
    ToleranceAll,
    ToleranceNone,
    ToleranceOnly,
)
from horsies.core.workflows.sql import SubWorkflowParams

if TYPE_CHECKING:
    from horsies.core.models.workflow import GraphWorkflowSpec


def _definition_key(spec: GraphWorkflowSpec[Any]) -> SpecDefinitionKey:
    """The key slot of the spec data: the registered name of the builder that
    built ``spec``, which is the spec name. Pure."""
    return SpecDefinitionKeyKeyed(key=spec.name)


def _on_error(spec: GraphWorkflowSpec[Any]) -> SpecOnError:
    match spec.on_error:
        case OnError.FAIL:
            return 'FAIL'
        case OnError.PAUSE:
            return 'PAUSE'
        case _ as unreachable:
            assert_never(unreachable)


def _output(spec: GraphWorkflowSpec[Any]) -> SpecOutput:
    if spec.output is None or spec.output.index is None:
        return SpecOutputNoOutput()
    return SpecOutputNode(index=spec.output.index)


def _success_policy(spec: GraphWorkflowSpec[Any]) -> SpecSuccessPolicy:
    """The policy in the index form that the workflow row stores
    (``start_tree.success_policy_text``)."""
    policy = spec.success_policy
    if policy is None:
        return SpecSuccessPolicyNoPolicy()
    return SpecSuccessPolicyCases(
        cases=tuple(
            SpecSuccessCase(
                required=tuple(node.index for node in case.required if node.index is not None),
            )
            for case in policy.cases
        ),
        optional=tuple(
            node.index for node in (policy.optional or ()) if node.index is not None
        ),
    )


def _join(row: NodeRow) -> SpecJoin:
    match (row.join_type, row.min_success):
        case ('all', None):
            return SpecJoinAll()
        case ('any', None):
            return SpecJoinAny()
        case ('quorum', int() as min_success):
            return SpecJoinQuorum(min_success=min_success)
        case (join_type, min_success):
            raise AssertionError(
                f'node {row.task_index} ({row.task_name}) reached the spec data with '
                f'join {join_type!r} and min_success {min_success!r}; spec validation refuses '
                'every other pair',
            )


def _task_options(row: NodeRow) -> SpecTaskOptions:
    match row.task_options:
        case None:
            return SpecTaskOptionsNoOptions()
        case text:
            return SpecTaskOptionsEncoded(json=text)


def _params(params: SubWorkflowParams) -> SpecSubWorkflowParams:
    match params:
        case SubWorkflowParams.GIVEN:
            return 'GIVEN'
        case SubWorkflowParams.NOT_GIVEN:
            return 'NOT_GIVEN'
        case _ as unreachable:
            assert_never(unreachable)


def _body(row: NodeRow) -> SpecNodeBody:
    match row.kind:
        case TaskNodeKind():
            return SpecNodeBodyTask(
                queue=row.queue_name,
                priority=row.priority,
                task_options=_task_options(row),
            )
        case ChildGraphNodeKind(builder_name=builder_name, params=params):
            return SpecNodeBodySubWorkflow(
                definition_key=builder_name,
                params=_params(params),
            )
        case _ as unreachable:
            assert_never(unreachable)


def _carried_tolerance(row: NodeRow) -> bool:
    """The tolerance slot of a node: ``False`` for ``NONE``, ``True`` for
    ``ALL``. Pure. ``workflow_spec_json`` refuses an ``ONLY`` row before the
    spec data is built."""
    match row.allow_failed_dependencies:
        case ToleranceNone():
            return False
        case ToleranceAll():
            return True
        case ToleranceOnly():
            raise AssertionError(
                f'node {row.task_index} ({row.task_name}) reached the spec data with '
                'AllowFailed.ONLY; workflow_spec_json refuses it first',
            )
        case _ as unreachable:
            assert_never(unreachable)


def _first_only_row(rows: Sequence[NodeRow]) -> NodeRow | None:
    """The first row with an ``ONLY`` tolerance, or ``None``. Pure."""
    for row in rows:
        match row.allow_failed_dependencies:
            case ToleranceOnly():
                return row
            case ToleranceNone() | ToleranceAll():
                pass
            case _ as unreachable:
                assert_never(unreachable)
    return None


def _node(row: NodeRow) -> SpecNode:
    assert row.node_id is not None, (
        f'node {row.task_index} ({row.task_name}) reached the spec data without a node id; '
        'a GraphWorkflowSpec assigns one to every node'
    )
    return SpecNode(
        index=row.task_index,
        node_id=row.node_id,
        task_name=row.task_name,
        input_json=row.input_json,
        dependencies=row.dependencies,
        args_from=dict(row.args_from),
        workflow_context_from=row.graph_context_from or (),
        allow_failed_dependencies=_carried_tolerance(row),
        join=_join(row),
        body=_body(row),
    )


def _queue_classes(rows: Sequence[NodeRow]) -> dict[str, str]:
    """The stored retention class key of each queue of the task rows. Each
    task row carries the class of its queue, so two rows on one queue carry
    the same class."""
    classes: dict[str, str] = {}
    for row in rows:
        match row.kind:
            case TaskNodeKind(facts=facts):
                classes[row.queue_name] = facts.retention_class_key
            case ChildGraphNodeKind():
                continue
            case _ as unreachable:
                assert_never(unreachable)
    return classes


def workflow_spec_data(spec: GraphWorkflowSpec[Any], rows: Sequence[NodeRow]) -> GraphWorkflowSpecData:
    """The spec data of ``spec`` with its node rows ``rows`` in index order.

    The rows come from ``start_tree.top_node_rows`` for a start and from
    ``child_build.child_node_rows`` for a built child. Pure.
    """
    return GraphWorkflowSpecData(
        data_version=MANIFEST_VERSION,
        name=spec.name,
        definition_key=_definition_key(spec),
        on_error=_on_error(spec),
        output=_output(spec),
        success_policy=_success_policy(spec),
        queue_classes=_queue_classes(rows),
        nodes=tuple(_node(row) for row in rows),
    )


def workflow_spec_json(
    spec: GraphWorkflowSpec[Any], rows: Sequence[NodeRow],
) -> SerdeResult[str]:
    """The JSON text of ``workflow_spec_data(spec, rows)``. Pure.

    Err (``SerializationError``):
    - a node has ``AllowFailed.ONLY``, which this spec data version does not
      carry;
    - a text of the spec (its name, a key, a task name, a queue name) holds
      a lone surrogate, which UTF-8 cannot encode.
    """
    match _first_only_row(rows):
        case None:
            return dump_graph_workflow_spec_data(workflow_spec_data(spec, rows))
        case row:
            return Err(
                SerializationError(
                    f'node {row.task_index} ({row.task_name}) of workflow {spec.name!r} '
                    'has allow_failed_dependencies=AllowFailed.ONLY, which spec data '
                    f'version {MANIFEST_VERSION} does not carry',
                ),
            )
