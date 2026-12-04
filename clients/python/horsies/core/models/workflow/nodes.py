"""DAG node types and success policy models."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, fields
from datetime import datetime
from typing import (
    TYPE_CHECKING,
    Any,
    Generic,
    Literal,
    assert_never,
    cast,
)

from horsies.core.errors import HorsiesErrorCode, GraphWorkflowValidationError

from .allow_failed import AllowFailed, AllowFailedDependencies
from .enums import (
    CodeT_co,
    OkT_co,
)

if TYPE_CHECKING:
    from horsies.core.task_decorator import (
        AsyncRuntimeTaskFunction,
        AsyncTaskFunction,
        RuntimeTaskFunction,
        TaskFunction,
    )
    from .builder import GraphWorkflowBuilder


# =============================================================================
# Node comparison and display
# =============================================================================

_LINK_FIELD_NAMES: frozenset[str] = frozenset(
    {'waits_for', 'args_from', 'graph_context_from'},
)
"""The fields that hold other nodes. Equality and repr read them by label, never by value."""


def node_label(node: AnyNode) -> str:
    """A short name for a linked node: its target name and its node id. Pure."""
    return f'{node_target_name(node)}[node_id={node.node_id!r}]'


def _link_labels(links: Sequence[AnyNode] | None) -> tuple[str, ...] | None:
    match links:
        case None:
            return None
        case _:
            return tuple(node_label(link) for link in links)


def _args_from_labels(args_from: Mapping[str, AnyNode]) -> tuple[tuple[str, str], ...]:
    return tuple(sorted((name, node_label(source)) for name, source in args_from.items()))


def _node_links_signature(node: AnyNode) -> tuple[Any, ...]:
    """The links of a node as labels, in one level. Cost is linear in the link count."""
    return (
        _link_labels(node.waits_for),
        _args_from_labels(node.args_from),
        _link_labels(node.graph_context_from),
    )


def _node_value_fields(node: AnyNode) -> dict[str, Any]:
    """Own (non-link) fields that take part in equality."""
    return {
        node_field.name: getattr(node, node_field.name)
        for node_field in fields(node)
        if node_field.compare and node_field.name not in _LINK_FIELD_NAMES
    }


def _nodes_equal(left: AnyNode, right: AnyNode) -> bool:
    """Equal when own fields are equal and the links name the same nodes.

    A linked node is compared by target name and `node_id`, not by value. A value
    comparison walks every path of the graph and grows with the chain length twice
    per link kind. Pure.
    """
    return _node_value_fields(left) == _node_value_fields(right) and (
        _node_links_signature(left) == _node_links_signature(right)
    )


def _node_repr(node: AnyNode) -> str:
    """The repr of a node: own fields by value, linked nodes by label. Pure."""
    parts = [
        f'{node_field.name}={getattr(node, node_field.name)!r}'
        for node_field in fields(node)
        if node_field.repr and node_field.name not in _LINK_FIELD_NAMES
    ]
    waits_for, args_from, context_from = _node_links_signature(node)
    parts.append(f'waits_for={list(waits_for)!r}')
    parts.append(f'args_from={dict(args_from)!r}')
    parts.append(
        f'graph_context_from={None if context_from is None else list(context_from)!r}',
    )
    return f'{type(node).__name__}({", ".join(parts)})'


# =============================================================================
# NodeKey (typed, stable id)
# =============================================================================


@dataclass(frozen=True)
class NodeKey(Generic[OkT_co, CodeT_co]):
    """Typed stable identifier for a TaskNode: its value type and the type
    of its custom codes."""

    node_id: str


# =============================================================================
# TaskNode
# =============================================================================


@dataclass(eq=False, repr=False)
class TaskNode(Generic[OkT_co, CodeT_co]):
    """
    A node in the workflow DAG representing a single task execution.

    Generic parameter OkT represents the success type of the task's Result.
    This enables type-safe access to results via GraphContext.result_for(node).

    Example:
        ```python
        fetch = TaskNode(function=fetch_data, kwargs={"url": "https://example.com"})
        process = TaskNode(
            function=process_data,
            waits_for=[fetch],           # wait for fetch to be terminal
            args_from={"raw": fetch},     # inject fetch's TaskOutcome as 'raw' kwarg
            allow_failed_dependencies=AllowFailed.ALL,  # run even if fetch failed
        )
        ```
    """

    function: (
        TaskFunction[Any, OkT_co, CodeT_co]
        | AsyncTaskFunction[Any, OkT_co, CodeT_co]
        | RuntimeTaskFunction[Any, OkT_co, CodeT_co]
        | AsyncRuntimeTaskFunction[Any, OkT_co, CodeT_co]
    )
    """
    - The task to run: a `def` task or an `async def` task, with or without a
      first `runtime: TaskRuntime` parameter
    """
    args: tuple[Any, ...] = field(default_factory=tuple, init=False)
    """
    Internal compatibility slot for positional args.
    Workflow nodes are kwargs-only; this field is not accepted in constructors.
    """
    kwargs: Mapping[str, Any] = field(default_factory=lambda: {})
    """
    - The values as given
    - A spec replaces them with a frozen snapshot for inspection, where a list is a
      tuple and a dict is a mappingproxy. It does not fit the declared types, so code
      that uses the values reads `wire_kwargs`
    """
    waits_for: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]] = field(
        default_factory=lambda: [],
    )
    """
    - List of TaskNodes or GraphWorkflowNodes that this task waits for
    - The node with the dependencies will wait for all dependencies to be terminal (COMPLETED/FAILED/SKIPPED)
    """

    args_from: Mapping[str, TaskNode[Any, Any] | GraphWorkflowNode[Any]] = field(
        default_factory=lambda: {},
    )
    """
    - Data flow: inject dependency TaskOutcomes as kwargs (keyword-only)
    - Example: args_from={"validated": validate_node, "transformed": transform_node}
    - Task receives: def my_task(validated: TaskOutcome[A, E], transformed: TaskOutcome[B, E])
    """

    graph_context_from: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]] | None = None
    """
    - Optional context: subset of dependencies to include in GraphContext
    - Only injected if task declares `graph_context: GraphContext | None` parameter

    """
    # Queue/priority overrides (if None, use task decorator defaults)
    queue: str | None = None
    """
    - Queue overrides (if None, use task decorator defaults)
    """
    priority: int | None = None
    """
    - Priority overrides (if None, use task decorator defaults)
    """

    allow_failed_dependencies: AllowFailedDependencies = AllowFailed.NONE
    """
    - AllowFailed.NONE (default): the task is SKIPPED when a dependency fails
    - AllowFailed.ALL: the task runs when dependencies failed (receives Failed outcomes)
    - AllowFailed.ONLY([a, b]): the task runs when only listed dependencies failed;
      a failure of another dependency skips it (join='all' only)
    """

    join: Literal['all', 'any', 'quorum'] = 'all'
    """
    - Dependency join semantics
    - "all": task runs when ALL dependencies are terminal (default)
    - "any": task runs when ANY dependency succeeds (COMPLETED)
    - "quorum": task runs when at least min_success dependencies succeed
    """
    min_success: int | None = None
    """
    - Required for join="quorum"
    - Minimum number of dependencies that must succeed
    """

    good_until: datetime | None = None
    """
    - Task expiry deadline (task skipped if not claimed by this time)
    """

    # Assigned during GraphWorkflowSpec construction
    index: int | None = field(default=None, repr=False)
    """
    - Assigned during GraphWorkflowSpec construction
    - Index of the task in the workflow
    """

    node_id: str | None = field(default=None, repr=False)
    """
    Optional stable identifier for this task within the workflow.
    If None, auto-assigned as '{node_id_from_text(workflow_name)}:{index}'.
    Must be unique within the workflow.
    Must match pattern: [A-Za-z0-9_\\-:.]+
    """

    _node_id_auto_derived: bool = field(
        default=False, init=False, repr=False, compare=False,
    )
    """
    Internal flag: True when node_id was auto-derived by _collect_node_id_errors.
    Used by _isolate_inputs to distinguish stale auto-derived values from
    user-provided explicit node_ids on node reuse across specs.
    Cleared automatically when node_id is set externally via __setattr__.
    """

    wire_kwargs: Mapping[str, Any] | None = field(
        default=None, init=False, repr=False, compare=False,
    )
    """
    - Set by GraphWorkflowSpec, which proved that a reader gets these values back
    - The start paths store this form. `kwargs` holds frozen containers, which
      strict validation does not accept
    - None until a spec takes the node
    """

    _frozen: bool = field(default=False, init=False, repr=False, compare=False)
    """Set by GraphWorkflowSpec._freeze_graph() to make this node immutable."""

    def __eq__(self, other: object) -> bool:
        if other.__class__ is not self.__class__:
            return NotImplemented
        return _nodes_equal(self, cast('TaskNode[Any, Any]', other))

    def __repr__(self) -> str:
        return _node_repr(self)

    def __setattr__(self, name: str, value: Any) -> None:
        """Frozen guard + clear _node_id_auto_derived when node_id is set."""
        if getattr(self, '_frozen', False):
            raise AttributeError(
                f"Cannot set '{name}' on frozen {type(self).__name__}. "
                f"Nodes are immutable after GraphWorkflowSpec construction.",
            )
        if name == 'node_id':
            object.__setattr__(self, '_node_id_auto_derived', False)
        object.__setattr__(self, name, value)

    def __delattr__(self, name: str) -> None:
        if getattr(self, '_frozen', False):
            raise AttributeError(
                f"Cannot delete '{name}' on frozen {type(self).__name__}.",
            )
        object.__delattr__(self, name)

    @property
    def task_name(self) -> str:
        """The task name of the wrapped function."""
        return self.function.task_name

    def key(self) -> NodeKey[OkT_co, CodeT_co]:
        """Return a typed NodeKey for this task node."""
        if self.node_id is None:
            raise GraphWorkflowValidationError(
                'TaskNode node_id is not set. Ensure GraphWorkflowSpec assigns node_id '
                'or provide an explicit node_id.',
                code=HorsiesErrorCode.GRAPH_INVALID_NODE_ID,
                help_text='set node_id on the node, or read its key after a GraphWorkflowSpec holds it',
            )
        return NodeKey(self.node_id)


# =============================================================================
# GraphWorkflowNode
# =============================================================================


@dataclass(eq=False, repr=False)
class GraphWorkflowNode(Generic[OkT_co]):
    """
    A node that runs the graph workflow of a registered builder as a child run.

    The generic parameter OkT is the output type of the child: the ``T`` of
    the builder's ``GraphWorkflowSpec[T]``.

    When the child run ends:
    - COMPLETED: the node gets Succeeded(output), a TaskOutcome[OkT, TaskError]
    - FAILED: the node gets Failed(ChildRunFailure) with its ChildRunSummary

    Example:
        pipeline = data_pipeline.node(node_id="pipeline")(source_url="https://...")
        # Downstream: args_from={"data": pipeline} -> TaskOutcome[ProcessedData, TaskError]
    """

    builder: GraphWorkflowBuilder[..., OkT_co]
    """
    - The registered builder whose graph the child run executes
    - The child is built when the node becomes ready, from the node inputs
    """

    args: tuple[Any, ...] = field(default_factory=tuple, init=False)
    """
    Internal compatibility slot for positional args.
    Workflow nodes are kwargs-only; this field is not accepted in constructors.
    """

    kwargs: Mapping[str, Any] = field(default_factory=lambda: {})
    """
    - The inputs of the builder: keyword arguments of its function
    - Use with args_from to inject upstream results as parameters
    - A spec replaces them with a frozen snapshot for inspection, where a list is a
      tuple and a dict is a mappingproxy. It does not fit the declared types, so code
      that uses the values reads `wire_kwargs`
    """

    waits_for: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]] = field(
        default_factory=lambda: [],
    )
    """
    - Nodes this subworkflow waits for before starting
    - Waits for all to be terminal (COMPLETED/FAILED/SKIPPED)
    - Same semantics as TaskNode.waits_for
    """

    args_from: Mapping[str, TaskNode[Any, Any] | GraphWorkflowNode[Any]] = field(
        default_factory=lambda: {},
    )
    """
    - Maps kwarg names to upstream nodes for data injection
    - Injected as TaskOutcome into the inputs of the builder
    - Example: args_from={"input_data": fetch_node} → kwargs["input_data"] = TaskOutcome[T, E]
    """

    graph_context_from: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]] | None = None
    """
    - Optional context: subset of dependencies to include in GraphContext
    - For GraphWorkflowNodes: access via ctx.summary_for(node) → ChildRunSummary
    """

    join: Literal['all', 'any', 'quorum'] = 'all'
    """
    - "all": start when ALL dependencies are terminal (default)
    - "any": start when ANY dependency succeeds (COMPLETED)
    - "quorum": start when min_success dependencies succeed
    """

    min_success: int | None = None
    """
    - Required for join="quorum": minimum dependencies that must succeed
    """

    allow_failed_dependencies: AllowFailedDependencies = AllowFailed.NONE
    """
    - AllowFailed.NONE (default): SKIPPED if any dependency failed
    - AllowFailed.ALL: starts regardless, failed deps passed as Failed(task_error) via args_from
    - AllowFailed.ONLY([a, b]): starts when only listed dependencies failed (join='all' only)
    """

    index: int | None = field(default=None, repr=False)
    """
    - Auto-assigned during GraphWorkflowSpec construction
    """

    node_id: str | None = field(default=None, repr=False)
    """
    Optional stable identifier for this subworkflow within the parent workflow.
    If None, auto-assigned as '{node_id_from_text(workflow_name)}:{index}'.
    Must be unique within the workflow.
    Must match pattern: [A-Za-z0-9_\\-:.]+
    """

    _node_id_auto_derived: bool = field(
        default=False, init=False, repr=False, compare=False,
    )
    """
    Internal flag: True when node_id was auto-derived by _collect_node_id_errors.
    Used by _isolate_inputs to distinguish stale auto-derived values from
    user-provided explicit node_ids on node reuse across specs.
    Cleared automatically when node_id is set externally via __setattr__.
    """

    wire_kwargs: Mapping[str, Any] | None = field(
        default=None, init=False, repr=False, compare=False,
    )
    """
    - Set by GraphWorkflowSpec, which proved that a reader gets these values back
    - The start paths store this form. `kwargs` holds frozen containers, which
      strict validation does not accept
    - None until a spec takes the node
    """

    _frozen: bool = field(default=False, init=False, repr=False, compare=False)
    """Set by GraphWorkflowSpec._freeze_graph() to make this node immutable."""

    def __eq__(self, other: object) -> bool:
        if other.__class__ is not self.__class__:
            return NotImplemented
        return _nodes_equal(self, cast('GraphWorkflowNode[Any]', other))

    def __repr__(self) -> str:
        return _node_repr(self)

    def __setattr__(self, name: str, value: Any) -> None:
        """Frozen guard + clear _node_id_auto_derived when node_id is set."""
        if getattr(self, '_frozen', False):
            raise AttributeError(
                f"Cannot set '{name}' on frozen {type(self).__name__}. "
                f"Nodes are immutable after GraphWorkflowSpec construction.",
            )
        if name == 'node_id':
            object.__setattr__(self, '_node_id_auto_derived', False)
        object.__setattr__(self, name, value)

    def __delattr__(self, name: str) -> None:
        if getattr(self, '_frozen', False):
            raise AttributeError(
                f"Cannot delete '{name}' on frozen {type(self).__name__}.",
            )
        object.__delattr__(self, name)

    @property
    def builder_name(self) -> str:
        """The registered name of the child builder."""
        return self.builder.name

    def key(self) -> NodeKey[OkT_co]:
        """Return a typed NodeKey for this subworkflow node."""
        if self.node_id is None:
            raise GraphWorkflowValidationError(
                'GraphWorkflowNode node_id is not set. Ensure GraphWorkflowSpec assigns node_id '
                'or provide an explicit node_id.',
                code=HorsiesErrorCode.GRAPH_INVALID_NODE_ID,
                help_text='set node_id on the node, or read its key after a GraphWorkflowSpec holds it',
            )
        return NodeKey(self.node_id)


AnyNode = TaskNode[Any, Any] | GraphWorkflowNode[Any]
"""
Type alias for any node type
"""


def node_target_name(node: AnyNode) -> str:
    """The task name of a task node, or the builder name of a child graph node. Pure."""
    match node:
        case TaskNode():
            return node.task_name
        case GraphWorkflowNode():
            return node.builder_name
        case _ as unreachable:
            assert_never(unreachable)


def stored_kwargs(node: AnyNode) -> dict[str, Any]:
    """The kwargs that a workflow start writes: the form that `GraphWorkflowSpec` proved.

    A start reads its nodes from a spec, and a spec sets the form on each node, so a
    node without it is a defect.
    """
    assert node.wire_kwargs is not None, (
        f'node {node_target_name(node)!r} did not pass through a GraphWorkflowSpec'
    )
    return dict(node.wire_kwargs)


# =============================================================================
# Success Policy
# =============================================================================


@dataclass
class SuccessCase:
    """
    A single success scenario for a workflow.

    The case is satisfied when ALL required tasks are COMPLETED.

    Example:
        # Workflow succeeds if either (A and B) or (C) completes
        SuccessPolicy(cases=[
            SuccessCase(required=[task_a, task_b]),
            SuccessCase(required=[task_c]),
        ])
    """

    required: Sequence[AnyNode]
    """
    - All nodes in this list must be COMPLETED for the case to be satisfied
    - A node is a TaskNode or a GraphWorkflowNode
    """

    _frozen: bool = field(default=False, init=False, repr=False, compare=False)
    """Set by GraphWorkflowSpec._freeze_graph() to make this case immutable."""

    def __setattr__(self, name: str, value: Any) -> None:
        if getattr(self, '_frozen', False):
            raise AttributeError(
                f"Cannot set '{name}' on frozen {type(self).__name__}. "
                f"Immutable after GraphWorkflowSpec construction.",
            )
        object.__setattr__(self, name, value)

    def __delattr__(self, name: str) -> None:
        if getattr(self, '_frozen', False):
            raise AttributeError(
                f"Cannot delete '{name}' on frozen {type(self).__name__}.",
            )
        object.__delattr__(self, name)


@dataclass
class SuccessPolicy:
    """
    Custom success criteria: workflow COMPLETED if ANY SuccessCase is satisfied.

    Without a success_policy, default behavior is: any task failure → workflow FAILED.
    With a success_policy, workflow is COMPLETED if at least one case has all
    its required tasks COMPLETED, regardless of other task failures.

    Example:
        # "Succeed if primary path completes, even if fallback fails"
        success_policy = SuccessPolicy(
            cases=[SuccessCase(required=[primary_task])],
            optional=[fallback_task],  # declarative: no runtime effect
        )
    """

    cases: Sequence[SuccessCase]
    """
    - List of success scenarios
    - Workflow succeeds if ANY case is fully satisfied (all required COMPLETED)
    """

    optional: Sequence[AnyNode] | None = None
    """
    - Declarative: records which nodes (TaskNode or GraphWorkflowNode) may fail.
    - It has no runtime effect. A node that no case requires does not change the
      result, with or without this field. Spec validation checks that each node
      is in the workflow.
    """

    _frozen: bool = field(default=False, init=False, repr=False, compare=False)
    """Set by GraphWorkflowSpec._freeze_graph() to make this policy immutable."""

    def __setattr__(self, name: str, value: Any) -> None:
        if getattr(self, '_frozen', False):
            raise AttributeError(
                f"Cannot set '{name}' on frozen {type(self).__name__}. "
                f"Immutable after GraphWorkflowSpec construction.",
            )
        object.__setattr__(self, name, value)

    def __delattr__(self, name: str) -> None:
        if getattr(self, '_frozen', False):
            raise AttributeError(
                f"Cannot delete '{name}' on frozen {type(self).__name__}.",
            )
        object.__delattr__(self, name)
