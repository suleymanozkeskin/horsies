"""GraphWorkflowSpec: validated DAG specification."""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import copy as copy_module
import inspect
from collections import deque
from collections.abc import Mapping as MappingABC, Sequence
from datetime import datetime, timezone
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Final,
    Generic,
    assert_never,
    cast,
)


from horsies.core.codec.kwargs import (
    NoRuntimeParameter,
    TakesRuntime,
    resolve_builder_hints,
    resolve_hints_and_sig,
    resolve_producer_kwarg_binding,
    task_runtime_parameter,
    underlying_task_fn,
)
from horsies.core.codec.typed import (
    EncodeRefused,
    FieldsLost,
    ReadBackRefused,
    encode_and_read_back,
)
from horsies.core.errors import (
    HorsiesErrorCode,
    SourceLocation,
    ValidationReport,
    GraphWorkflowValidationError,
    raise_collected,
)
from horsies.core.types.result import Err, Ok, is_err
from horsies.core.utils.loop_runner import (
    async_context_message,
    in_running_event_loop,
)

from .allow_failed import (
    AllowFailedAll,
    AllowFailedDependencies,
    AllowFailedNone,
    AllowFailedOnly,
)
from .build_scope import BuildScope, InBuilder, OutsideBuilder, current_build_scope
from .enums import OutT, OnError
from .limits import MAX_GRAPH_NODES
from .nodes import (
    TaskNode,
    GraphWorkflowNode,
    AnyNode,
    SuccessCase,
    SuccessPolicy,
    node_target_name,
)
from .typing_utils import (
    NODE_ID_PATTERN,
    node_id_from_text,
    _task_accepts_graph_context,
    _get_signature,
    _signature_accepts_kwargs,
    _valid_kwarg_names,
    _resolved_type_hints,
    _extract_outcome_error_type,
    _extract_outcome_ok_type,
    _resolve_source_node_ok_type,
    _is_ok_type_compatible,
    _without_annotated,
    _format_type_name,
)


TASK_NODE_PRIORITY_MIN: Final[int] = 1
"""The highest priority a workflow task node can have."""
TASK_NODE_PRIORITY_MAX: Final[int] = 100
"""The lowest priority a workflow task node can have.

The task row stores the priority under ``CHECK (priority BETWEEN 1 AND 100)``.
"""


def _task_node_option_errors(node: TaskNode[Any, Any]) -> list[GraphWorkflowValidationError]:
    """Return the errors for one task node's priority and good_until.

    ``None`` in either field is accepted: a ``None`` priority takes the queue
    priority, and a ``None`` good_until sets no deadline. The timezone rule is
    the rule of the enqueue fingerprint and of ``TaskOptions``: a datetime
    with ``tzinfo is None`` is naive.
    """
    errors: list[GraphWorkflowValidationError] = []
    priority = node.priority
    if priority is not None and not (
        TASK_NODE_PRIORITY_MIN <= priority <= TASK_NODE_PRIORITY_MAX
    ):
        errors.append(
            GraphWorkflowValidationError(
                message='task node priority is outside 1..100',
                code=HorsiesErrorCode.GRAPH_INVALID_PRIORITY,
                notes=[f"node '{node.task_name}' sets priority={priority}"],
                help_text=(
                    'set a priority from 1 (highest) to 100 (lowest), '
                    'or omit it to use the queue priority'
                ),
            )
        )
    good_until = node.good_until
    if good_until is not None and good_until.tzinfo is None:
        errors.append(
            GraphWorkflowValidationError(
                message='task node good_until is a naive datetime',
                code=HorsiesErrorCode.GRAPH_NAIVE_GOOD_UNTIL,
                notes=[
                    f"node '{node.task_name}' sets good_until="
                    f'{good_until.isoformat()} with no tzinfo',
                ],
                help_text=(
                    'pass a timezone-aware datetime, for example '
                    'datetime.now(timezone.utc) + timedelta(hours=1)'
                ),
            )
        )
    return errors


def unique_node_refs(
    refs: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]],
) -> list[TaskNode[Any, Any] | GraphWorkflowNode[Any]]:
    """Return node refs de-duplicated by identity, preserving first-seen order."""
    seen: set[int] = set()
    unique: list[TaskNode[Any, Any] | GraphWorkflowNode[Any]] = []
    for ref in refs:
        ref_id = id(ref)
        if ref_id in seen:
            continue
        seen.add(ref_id)
        unique.append(ref)
    return unique

if TYPE_CHECKING:
    from horsies.core.brokers.postgres import PostgresBroker
    from horsies.core.models.workflow.handle import GraphWorkflowHandle
    from horsies.core.types.result import Result
    from horsies.core.workflows.start_types import (
        WorkflowStartResult,
        WorkflowStartResendable,
        RunStartValidationFailed,
    )


def _kwargs_target_hints(
    node: TaskNode[Any, Any] | GraphWorkflowNode[Any],
    task_fn: Callable[..., Any],
) -> tuple[dict[str, Any], inspect.Signature] | None:
    """The hints that `node.kwargs` bind against.

    A builder whose hints do not resolve is refused at registration, so None
    for a `GraphWorkflowNode` means a name went missing after it.
    """
    match node:
        case TaskNode():
            return resolve_hints_and_sig(task_fn)
        case GraphWorkflowNode():
            match resolve_builder_hints(node.builder):
                case Ok(ok_value=resolved):
                    return resolved
                case Err():
                    return None
                case _ as unreachable:
                    assert_never(unreachable)
        case _ as unreachable:
            assert_never(unreachable)


def _builder_type_hints(node: GraphWorkflowNode[Any]) -> dict[str, Any]:
    """The hints of the inputs of a child builder, with `Annotated` removed:
    the wiring check compares types only."""
    match resolve_builder_hints(node.builder):
        case Ok(ok_value=(hints, _)):
            return {name: _without_annotated(hint) for name, hint in hints.items()}
        case Err():
            return {}
        case _ as unreachable:
            assert_never(unreachable)


def _kwargs_target_callable(
    node: TaskNode[Any, Any] | GraphWorkflowNode[Any],
) -> Callable[..., Any]:
    """Return the callable whose signature ``node.kwargs`` bind against.

    ``TaskNode``: resolves through ``underlying_task_fn(node.function)`` so the
    bound callable matches the one ``@app.task`` strict-serde validation
    ran against at registration.

    ``GraphWorkflowNode``: the function of its builder.
    """
    match node:
        case TaskNode():
            return underlying_task_fn(node.function)
        case GraphWorkflowNode():
            return cast('Callable[..., Any]', node.builder.function)
        case _ as unreachable:
            assert_never(unreachable)


def spec_build_scope(spec: GraphWorkflowSpec[Any]) -> BuildScope:
    """The builder call that built ``spec``, or ``OutsideBuilder``. Pure read."""
    return spec._build_scope


def require_built_by_builder(spec: GraphWorkflowSpec[Any]) -> InBuilder:
    """The builder call that built ``spec``. Pure.

    Raises:
        GraphWorkflowValidationError: HRS-030, ``spec`` was constructed outside a
            registered builder; no start takes it.
    """
    match spec._build_scope:
        case InBuilder() as scope:
            return scope
        case OutsideBuilder():
            raise GraphWorkflowValidationError(
                message=f"workflow spec '{spec.name}' was not built by a registered builder",
                code=HorsiesErrorCode.GRAPH_SPEC_OUTSIDE_BUILDER,
                notes=[
                    'every graph comes from a registered builder; '
                    'a spec constructed outside one cannot start',
                ],
                help_text=(
                    'register the function with @app.graph_workflow_builder("name") '
                    'and build the spec with builder.build(**inputs)'
                ),
            )
        case _ as unreachable:
            assert_never(unreachable)


# =============================================================================
# GraphWorkflowSpec
# =============================================================================



def _copied_tolerance(
    tolerance: AllowFailedDependencies,
    old_to_new: MappingABC[int, TaskNode[Any, Any] | GraphWorkflowNode[Any]],
) -> AllowFailedDependencies:
    """The tolerance of a copied node. An ``ONLY`` list names the copies of
    its nodes; a listed node outside the spec stays as given, for the
    validator to report. Pure."""
    match tolerance:
        case AllowFailedNone() | AllowFailedAll():
            return tolerance
        case AllowFailedOnly(nodes=nodes):
            return AllowFailedOnly(
                nodes=tuple(old_to_new.get(id(node), node) for node in nodes),
            )
        case _ as unreachable:
            assert_never(unreachable)


def _allow_failed_only_errors(
    node: TaskNode[Any, Any] | GraphWorkflowNode[Any],
    listed: tuple[AnyNode, ...],
) -> list[GraphWorkflowValidationError]:
    """The refusals of an ``AllowFailed.ONLY(listed)`` on ``node``. Pure.

    Outcomes, each one refusal:
        HRS-042: ``listed`` is empty.
        HRS-040: the join of ``node`` is not ``'all'``.
        HRS-041: a listed node is not in ``node.waits_for``; one refusal for
            each such node.
    An empty list means the tolerance is valid.
    """
    name = node_target_name(node)
    errors: list[GraphWorkflowValidationError] = []
    if not listed:
        errors.append(
            GraphWorkflowValidationError(
                f"node '{name}' has allow_failed_dependencies=AllowFailed.ONLY([]), "
                'which tolerates no dependency',
                code=HorsiesErrorCode.GRAPH_ALLOW_FAILED_ONLY_EMPTY,
                help_text='list the dependencies whose failure the node tolerates, or use AllowFailed.NONE',
            ),
        )
    if node.join != 'all':
        errors.append(
            GraphWorkflowValidationError(
                f"node '{name}' has allow_failed_dependencies=AllowFailed.ONLY(...) "
                f"and join='{node.join}'",
                code=HorsiesErrorCode.GRAPH_ALLOW_FAILED_ONLY_REQUIRES_JOIN_ALL,
                help_text="use join='all', or AllowFailed.ALL or AllowFailed.NONE",
            ),
        )
    dependencies = {id(dependency) for dependency in node.waits_for}
    for listed_node in listed:
        if id(listed_node) in dependencies:
            continue
        errors.append(
            GraphWorkflowValidationError(
                f"node '{name}' lists '{node_target_name(listed_node)}' in "
                'AllowFailed.ONLY, which is not one of its dependencies',
                code=HorsiesErrorCode.GRAPH_ALLOW_FAILED_ONLY_NOT_A_DEPENDENCY,
                help_text='list only nodes that are in waits_for of the node',
            ),
        )
    return errors


@dataclass
class GraphWorkflowSpec(Generic[OutT]):
    """
    Specification for a workflow DAG. Built by a registered builder through
    ``app.graph_workflow(...)``; ``builder.build(**inputs)`` gives it.

    Validates the DAG on construction (cycles, dependency refs, args_from, etc.)
    to catch configuration errors early, before execution.

    Example:
        @app.graph_workflow_builder("my_pipeline")
        def my_pipeline(*, url: str) -> GraphWorkflowSpec[Report]:
            ...
            return app.graph_workflow(nodes=[fetch, process, persist], output=persist)

        spec = my_pipeline.build(url="https://example.com")
        result = await spec.start_async()  # WorkflowStartResult
        handle = result.ok_value              # GraphWorkflowHandle
    """

    name: str
    """
    The registered name of the builder (used in logs, DB, registry).
    Can contain any characters including spaces. When auto-generating
    node_ids, the name is passed through node_id_from_text() to ensure validity.
    """

    nodes: Sequence[TaskNode[Any, Any] | GraphWorkflowNode[Any]]
    """
    - All nodes in the DAG (order determines index assignment)
    - Root nodes (empty waits_for) start immediately
    """

    on_error: OnError = OnError.FAIL
    """
    - FAIL (default): on task failure, mark workflow as will-fail, skip dependent tasks
    - PAUSE: on task failure, pause workflow for manual intervention (resume/cancel)
    """

    output: TaskNode[OutT, Any] | GraphWorkflowNode[OutT] | None = None
    """
    - Explicit output node: GraphWorkflowHandle.get() returns this node's result
    - If None: get() returns NoGraphOutput; results() gives the node values
    """

    success_policy: SuccessPolicy | None = None
    """
    - Custom success criteria: workflow COMPLETED if any SuccessCase is satisfied
    - If None (default): any task failure → workflow FAILED
    """

    broker: PostgresBroker | None = field(default=None, repr=False)
    """
    - Database broker for start()/start_async()
    - Set automatically by app.graph_workflow()
    """

    resend_on_transient_error: bool = False
    """
    - When True, start()/start_async() automatically retry transient
      infra failures (ENQUEUE_FAILED with retryable=True) up to 3 times
      with exponential backoff.
    - Set automatically by app.graph_workflow() from AppConfig.resend_on_transient_error.
    """

    _frozen: bool = field(default=False, init=False, repr=False, compare=False)
    """Set after successful construction to make the spec immutable."""

    _build_scope: BuildScope = field(
        default_factory=current_build_scope, init=False, repr=False, compare=False,
    )
    """The builder call that ran when the spec was constructed: the builder
    name and the token of the call, or ``OutsideBuilder``."""

    def __setattr__(self, name: str, value: Any) -> None:
        if getattr(self, '_frozen', False):
            raise AttributeError(
                f"Cannot set '{name}' on frozen {type(self).__name__}. "
                f"GraphWorkflowSpec is immutable after construction.",
            )
        object.__setattr__(self, name, value)

    def __delattr__(self, name: str) -> None:
        if getattr(self, '_frozen', False):
            raise AttributeError(
                f"Cannot delete '{name}' on frozen {type(self).__name__}.",
            )
        object.__delattr__(self, name)

    def __post_init__(self) -> None:
        """Validate DAG structure on construction.

        Phase-gated: node_id errors gate the rest (downstream needs valid IDs).
        All other validations run and collect errors together.
        """
        if not self.nodes:
            raise GraphWorkflowValidationError(
                'GraphWorkflowSpec has no nodes',
                code=HorsiesErrorCode.GRAPH_NO_NODES,
                help_text='add at least one TaskNode or GraphWorkflowNode to nodes',
            )
        if len(self.nodes) > MAX_GRAPH_NODES:
            raise GraphWorkflowValidationError(
                f'GraphWorkflowSpec has {len(self.nodes)} nodes, more than the limit of {MAX_GRAPH_NODES}',
                code=HorsiesErrorCode.GRAPH_TOO_MANY_NODES,
                help_text='split the nodes into GraphWorkflowNodes; each child workflow has its own limit',
            )

        originals = self._isolate_inputs()
        self._assign_indices()

        # Gate 1: node_id assignment — if any ID errors, skip remaining validation
        node_id_errors = self._collect_node_id_errors()

        if node_id_errors:
            report = ValidationReport('workflow')
            for error in node_id_errors:
                report.add(error)
            raise_collected(report)
            return

        # Gate 2: collect all remaining validation errors
        report = ValidationReport('workflow')
        for error in self._collect_dag_errors():
            report.add(error)
        for error in self._collect_args_from_errors():
            report.add(error)
        for error in self._collect_graph_context_from_errors():
            report.add(error)
        for error in self._collect_positional_args_not_supported_errors():
            report.add(error)
        for error in self._collect_task_node_option_errors():
            report.add(error)
        for error in self._collect_from_node_marker_kwargs_errors():
            report.add(error)
        for error in self._collect_kwargs_args_from_overlap_errors():
            report.add(error)
        for error in self._collect_invalid_kwargs_errors():
            report.add(error)
        for error in self._collect_args_from_type_errors():
            report.add(error)
        for error in self._collect_missing_required_param_errors():
            report.add(error)
        for error in self._collect_output_errors():
            report.add(error)
        for error in self._collect_success_policy_errors():
            report.add(error)
        for error in self._collect_join_semantics_errors():
            report.add(error)
        for error in self._collect_allow_failed_only_errors():
            report.add(error)

        raise_collected(report)

        # Only if all validation passed: propagation, registration.
        self._snapshot_kwargs_values()

        # Propagate to originals so task-body injection can use
        # ctx.result_for(original_node) — the original module-scope node
        # objects need node_id assigned for GraphContext lookups.
        # Gated behind validation: invalid specs must not mutate caller nodes.
        # Skip frozen originals — they already carry valid stamps from a
        # prior spec construction (e.g. nodes=list(old_spec.nodes)).
        for orig, copy in zip(originals, self.nodes):
            if getattr(orig, '_frozen', False):
                continue
            orig.index = copy.index
            orig.node_id = copy.node_id
            orig._node_id_auto_derived = copy._node_id_auto_derived

        # Phase B: freeze copies in-place (after back-propagation).
        self._freeze_graph()

    def _isolate_inputs(self) -> list[TaskNode[Any, Any] | GraphWorkflowNode[Any]]:
        """Copy input node graph so each spec has independent nodes.

        Uses copy.copy() for shallow copies — callables (function) and
        builders are shared, not copied.
        index is always reset. node_id is only reset when _node_id_auto_derived
        is True (stale auto-derived value from a previous spec). User-provided
        and attribute-name-derived node_ids are preserved.
        kwargs dict is cloned so the spec's copy is independent.
        Cross-references are remapped so the copied graph is self-consistent.
        Refs pointing outside the task list are preserved as-is for validator detection.

        Returns the original task list (for propagation of stamps back to
        originals — needed for task-body GraphContext injection).
        """
        originals = list(self.nodes)
        old_to_new: dict[int, TaskNode[Any, Any] | GraphWorkflowNode[Any]] = {}
        copied_tasks: list[TaskNode[Any, Any] | GraphWorkflowNode[Any]] = []

        for node in self.nodes:
            node_copy = copy_module.copy(node)
            src_is_frozen = bool(getattr(node, '_frozen', False))
            # Ensure copy is mutable (source may be frozen from a prior spec).
            object.__setattr__(node_copy, '_frozen', False)
            node_copy.index = None
            node_copy.kwargs = dict(node_copy.kwargs)
            # Only reset node_id when it was auto-derived by a previous spec.
            # User-provided and attribute-name-derived node_ids are preserved.
            #
            # For frozen-source reuse (nodes=list(old_spec.nodes)), preserve
            # auto-derived node_id as-is so condition closures that captured
            # earlier node objects still resolve via ctx.result_for(...).
            if node_copy._node_id_auto_derived and not src_is_frozen:
                node_copy.node_id = None
                node_copy._node_id_auto_derived = False
            old_to_new[id(node)] = node_copy
            copied_tasks.append(node_copy)

        for node_copy in copied_tasks:
            node_copy.waits_for = unique_node_refs([
                old_to_new.get(id(ref), ref) for ref in node_copy.waits_for
            ])
            node_copy.args_from = {
                k: old_to_new.get(id(v), v)
                for k, v in node_copy.args_from.items()
            }
            if node_copy.graph_context_from is not None:
                # Dedupe for symmetry with waits_for. Downstream validators
                # already tolerate duplicates via set(id(...)), so this is
                # cosmetic — guards against future readers expecting uniqueness.
                node_copy.graph_context_from = unique_node_refs([
                    old_to_new.get(id(ref), ref)
                    for ref in node_copy.graph_context_from
                ])
            node_copy.allow_failed_dependencies = _copied_tolerance(
                node_copy.allow_failed_dependencies, old_to_new,
            )

        self.nodes = copied_tasks

        if self.output is not None:
            self.output = old_to_new.get(id(self.output), self.output)

        if self.success_policy is not None:
            new_cases: list[SuccessCase] = []
            for case in self.success_policy.cases:
                new_cases.append(SuccessCase(
                    required=[
                        old_to_new.get(id(t), t)
                        for t in case.required
                    ],
                ))
            new_optional: list[AnyNode] | None = None
            if self.success_policy.optional is not None:
                new_optional = [
                    old_to_new.get(id(t), t)
                    for t in self.success_policy.optional
                ]
            self.success_policy = SuccessPolicy(
                cases=new_cases,
                optional=new_optional,
            )

        return originals

    def _snapshot_kwargs_values(self) -> None:
        """Snapshot kwargs values via strict-serde round-trip.

        Strict-serde (phase 7) replaces the legacy
        ``dumps_json -> loads_json -> rehydrate_value`` pipeline with
        ``encode_value`` / ``decode_value`` bound against the node's
        kwarg-target signature:

        - ``TaskNode``: binds against ``node.function`` (the user task).
        - ``GraphWorkflowNode``: binds against the function of its builder,
          whose parameters are all keyword-only builder inputs.

        Producer-side rules apply (see
        ``codec.kwargs.resolve_producer_kwarg_binding``): engine-injected
        names (``graph_context`` / ``graph_metadata``) and TaskOutcome-typed
        kwargs (engine-populated via ``args_from``) fail closed here as
        workflow validation errors, with per-key context preserved.

        Runs after structural validators so validation-specific errors
        (for example raw from_node markers) preserve their current
        semantics/codes.
        """
        report = ValidationReport('workflow')
        snapshotted_by_index: list[tuple[int, dict[str, Any], dict[str, Any]]] = []

        for i, node in enumerate(self.nodes):
            if node.wire_kwargs is not None:
                # A node from an earlier spec: its kwargs are proved and frozen.
                continue
            if not node.kwargs:
                snapshotted_by_index.append((i, {}, {}))
                continue
            task_fn = _kwargs_target_callable(node)
            resolved = _kwargs_target_hints(node, task_fn)
            if resolved is None:
                report.add(GraphWorkflowValidationError(
                    message='TaskNode/GraphWorkflowNode target has no readable hints',
                    code=HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE,
                    notes=[f"node '{node_target_name(node)}' has kwargs"],
                    help_text='declare the types of the parameters of its callable',
                ))
                continue
            hints, sig = resolved
            snapshotted: dict[str, Any] = {}
            wire: dict[str, Any] = {}
            for key, value in node.kwargs.items():
                binding = resolve_producer_kwarg_binding(
                    task_fn, key, hints, sig,
                )
                if binding.kind == 'error':
                    report.add(GraphWorkflowValidationError(
                        message=(
                            'TaskNode/GraphWorkflowNode kwarg failed strict '
                            'binding'
                        ),
                        code=HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE,
                        notes=[
                            f"node '{node_target_name(node)}' kwargs[{key!r}]",
                            binding.error_message or '',
                        ],
                        help_text=(
                            'every kwarg must bind to a declared, typed '
                            'parameter on the node\'s callable; '
                            'graph_context / graph_metadata / TaskOutcome-'
                            'typed kwargs are engine-populated'
                        ),
                    ))
                    continue
                match encode_and_read_back(value, binding.annotation):
                    case Ok(ok_value=read_back):
                        decoded = read_back.decoded
                        wire[key] = read_back.encoded
                    case Err(err_value=EncodeRefused(cause=cause)):
                        report.add(GraphWorkflowValidationError(
                            message=(
                                'TaskNode/GraphWorkflowNode kwarg value failed '
                                'strict encode'
                            ),
                            code=HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE,
                            notes=[
                                f"node '{node_target_name(node)}' kwargs[{key!r}]",
                                f'codec error: {cause}',
                            ],
                            help_text=(
                                'ensure the value matches its declared '
                                'parameter type'
                            ),
                        ))
                        continue
                    case Err(err_value=ReadBackRefused(cause=cause)):
                        report.add(GraphWorkflowValidationError(
                            message=(
                                'TaskNode/GraphWorkflowNode kwarg value failed '
                                'strict decode after encode'
                            ),
                            code=HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE,
                            notes=[
                                f"node '{node_target_name(node)}' kwargs[{key!r}]",
                                f'codec error: {cause}',
                            ],
                            help_text=(
                                'pass a value that decodes back to its declared '
                                'type; a value built past validation does not'
                            ),
                        ))
                        continue
                    case Err(err_value=FieldsLost(detail=detail)):
                        report.add(GraphWorkflowValidationError(
                            message=(
                                'TaskNode/GraphWorkflowNode kwarg value loses data '
                                'on the wire'
                            ),
                            code=HorsiesErrorCode.GRAPH_INPUT_NOT_SERIALIZABLE,
                            notes=[
                                f"node '{node_target_name(node)}' kwargs[{key!r}]",
                                detail,
                            ],
                            help_text=(
                                'pass an instance of the declared type, or '
                                'declare the field on that type'
                            ),
                        ))
                        continue
                    case _ as unreachable:
                        assert_never(unreachable)
                snapshotted[key] = decoded
            snapshotted_by_index.append((i, snapshotted, wire))

        raise_collected(report)

        for i, snapshotted, wire in snapshotted_by_index:
            self.nodes[i].kwargs = snapshotted
            self.nodes[i].wire_kwargs = wire

    def _freeze_graph(self) -> None:
        """Freeze all nodes and containers in-place after validation.

        Converts mutable containers to immutable forms and sets _frozen
        on each node, success-policy object, and self. Uses
        object.__setattr__ to bypass the frozen guard (this IS the
        construction step that sets it).
        """
        for node in self.nodes:
            frozen_kwargs = {
                k: self._deep_freeze_value(v) for k, v in node.kwargs.items()
            }
            object.__setattr__(node, 'kwargs', MappingProxyType(frozen_kwargs))
            object.__setattr__(node, 'waits_for', tuple(node.waits_for))
            object.__setattr__(node, 'args_from', MappingProxyType(dict(node.args_from)))
            if node.graph_context_from is not None:
                object.__setattr__(
                    node, 'graph_context_from', tuple(node.graph_context_from),
                )
            object.__setattr__(node, '_frozen', True)

        if self.success_policy is not None:
            for case in self.success_policy.cases:
                object.__setattr__(case, 'required', tuple(case.required))
                object.__setattr__(case, '_frozen', True)
            object.__setattr__(
                self.success_policy, 'cases', tuple(self.success_policy.cases),
            )
            if self.success_policy.optional is not None:
                object.__setattr__(
                    self.success_policy, 'optional',
                    tuple(self.success_policy.optional),
                )
            object.__setattr__(self.success_policy, '_frozen', True)

        object.__setattr__(self, 'nodes', tuple(self.nodes))
        object.__setattr__(self, '_frozen', True)

    @classmethod
    def _deep_freeze_value(cls, value: Any) -> Any:
        """Recursively freeze container values used inside kwargs snapshots."""
        if isinstance(value, MappingABC):
            mapping = cast('MappingABC[Any, Any]', value)
            frozen: dict[Any, Any] = {}
            for k, v in mapping.items():
                frozen[k] = cls._deep_freeze_value(v)
            return MappingProxyType(frozen)
        if isinstance(value, list):
            values = cast('list[Any]', value)
            return tuple(cls._deep_freeze_value(v) for v in values)
        if isinstance(value, tuple):
            values = cast('tuple[Any, ...]', value)
            return tuple(cls._deep_freeze_value(v) for v in values)
        if isinstance(value, set):
            values = cast('set[Any]', value)
            return frozenset(cls._deep_freeze_value(v) for v in values)
        if isinstance(value, frozenset):
            values = cast('frozenset[Any]', value)
            return frozenset(cls._deep_freeze_value(v) for v in values)
        return value

    def _assign_indices(self) -> None:
        """Assign index to each TaskNode based on list position."""
        for i, task in enumerate(self.nodes):
            task.index = i

    def _collect_node_id_errors(self) -> list[GraphWorkflowValidationError]:
        """Assign node_id to each TaskNode if missing and validate uniqueness.

        Returns all node_id errors instead of raising on first.

        node_id source:
        - User provides workflow NAME (e.g., "My Pipeline")
        - node_id is either:
          a) Derived from workflow name: node_id_from_text(name) + ":" + index
          b) Explicitly provided by user on TaskNode
        - Errors must distinguish between (a) and (b) so users know what to fix
        """
        errors: list[GraphWorkflowValidationError] = []
        seen_ids: set[str] = set()
        for task in self.nodes:
            # Track whether node_id comes from workflow name or was explicitly set
            node_id_from_workflow_name = task.node_id is None
            if node_id_from_workflow_name:
                if task.index is None:
                    errors.append(
                        GraphWorkflowValidationError(
                            message='TaskNode index is not set before assigning node_id',
                            code=HorsiesErrorCode.GRAPH_INVALID_NODE_ID,
                            help_text='please report this bug',
                        )
                    )
                    continue
                task.node_id = f'{node_id_from_text(self.name)}:{task.index}'
                task._node_id_auto_derived = True

            node_id = task.node_id
            if node_id is None or not node_id.strip():
                errors.append(
                    GraphWorkflowValidationError(
                        message='TaskNode node_id must be a non-empty string',
                        code=HorsiesErrorCode.GRAPH_INVALID_NODE_ID,
                        help_text='set node_id to a non-empty string, or omit it to use a generated id',
                    )
                )
                continue
            if len(node_id) > 128:
                if node_id_from_workflow_name:
                    errors.append(
                        GraphWorkflowValidationError(
                            message='workflow name too long',
                            code=HorsiesErrorCode.GRAPH_INVALID_NODE_ID,
                            notes=[
                                f"workflow name: '{self.name}'",
                                f'derived node_id would be {len(node_id)} characters (max 128)',
                            ],
                            help_text='use a shorter workflow name',
                        )
                    )
                else:
                    errors.append(
                        GraphWorkflowValidationError(
                            message='TaskNode node_id exceeds 128 characters',
                            code=HorsiesErrorCode.GRAPH_INVALID_NODE_ID,
                            notes=[
                                f"node_id '{node_id}' has {len(node_id)} characters"
                            ],
                            help_text='use a shorter node_id (max 128 characters)',
                        )
                    )
                continue
            if NODE_ID_PATTERN.match(node_id) is None:
                if node_id_from_workflow_name:
                    # This should never happen since node_id_from_text() sanitizes the name
                    errors.append(
                        GraphWorkflowValidationError(
                            message='workflow name produced invalid characters (internal error)',
                            code=HorsiesErrorCode.GRAPH_INVALID_NODE_ID,
                            notes=[
                                f"workflow name: '{self.name}'",
                                f"derived node_id: '{node_id}'",
                                'node_id_from_text() failed to sanitize the name',
                            ],
                            help_text='please report this bug',
                        )
                    )
                else:
                    errors.append(
                        GraphWorkflowValidationError(
                            message='TaskNode node_id contains invalid characters',
                            code=HorsiesErrorCode.GRAPH_INVALID_NODE_ID,
                            notes=[f"node_id '{node_id}'"],
                            help_text='node_id must match pattern: [A-Za-z0-9_\\-:.]+',
                        )
                    )
                continue
            if node_id in seen_ids:
                errors.append(
                    GraphWorkflowValidationError(
                        message=f"duplicate node_id '{node_id}'",
                        code=HorsiesErrorCode.GRAPH_DUPLICATE_NODE_ID,
                        help_text='each TaskNode must have a unique node_id within the workflow',
                    )
                )
            seen_ids.add(node_id)
        return errors

    def _collect_dag_errors(self) -> list[GraphWorkflowValidationError]:
        """Validate DAG structure. Returns all errors found."""
        errors: list[GraphWorkflowValidationError] = []

        # 1. Check for roots (tasks with no dependencies)
        roots = [t for t in self.nodes if not t.waits_for]
        if not roots:
            errors.append(
                GraphWorkflowValidationError(
                    message='no root tasks found',
                    code=HorsiesErrorCode.GRAPH_NO_ROOT_NODES,
                    notes=[
                        'all tasks have dependencies, creating an impossible start condition',
                    ],
                    help_text='at least one task must have empty waits_for list',
                )
            )

        # 2. Validate dependency references exist in workflow
        task_ids = set(id(t) for t in self.nodes)
        for task in self.nodes:
            for dep in task.waits_for:
                if id(dep) not in task_ids:
                    errors.append(
                        GraphWorkflowValidationError(
                            message='dependency references task not in workflow',
                            code=HorsiesErrorCode.GRAPH_INVALID_DEPENDENCY,
                            notes=[
                                f"task '{node_target_name(task)}' waits for a TaskNode not in this workflow",
                            ],
                            help_text='ensure all dependencies are included in the workflow nodes list',
                        )
                    )

        # 3. Cycle detection (Kahn's algorithm) over valid dependencies only.
        # Identity-set per task collapses duplicate waits_for refs to one edge,
        # so the algorithm is robust independent of unique_node_refs upstream
        # and avoids recomputing dep indices on every outer visit.
        dep_indices_by_task: dict[int, set[int]] = {}
        for task in self.nodes:
            if task.index is None:
                continue
            dep_ids: set[int] = set()
            dep_indices: set[int] = set()
            for dep in task.waits_for:
                dep_key = id(dep)
                if dep_key in dep_ids:
                    continue
                dep_ids.add(dep_key)
                if dep_key in task_ids and dep.index is not None:
                    dep_indices.add(dep.index)
            dep_indices_by_task[id(task)] = dep_indices

        in_degree: dict[int, int] = {
            task.index: len(dep_indices_by_task[id(task)])
            for task in self.nodes
            if task.index is not None
        }

        # Dependents in task order, so the visit order is the same as a scan of
        # self.nodes for each removed node, at O(nodes + edges) in place of
        # O(nodes squared).
        dependents_by_index: dict[int, list[int]] = {}
        for task in self.nodes:
            task_idx = task.index
            if task_idx is None:
                continue
            for dep_idx in dep_indices_by_task[id(task)]:
                dependents_by_index.setdefault(dep_idx, []).append(task_idx)

        queue = deque(idx for idx, deg in in_degree.items() if deg == 0)
        visited = 0

        while queue:
            node_idx = queue.popleft()
            visited += 1
            for task_idx in dependents_by_index.get(node_idx, ()):
                in_degree[task_idx] -= 1
                if in_degree[task_idx] == 0:
                    queue.append(task_idx)

        if visited != len(self.nodes):
            cycle_nodes = [
                node_target_name(t)
                for t in self.nodes
                if t.index is not None and in_degree.get(t.index, 0) > 0
            ]
            errors.append(
                GraphWorkflowValidationError(
                    message='cycle detected in workflow DAG',
                    code=HorsiesErrorCode.GRAPH_CYCLE_DETECTED,
                    notes=[
                        f'nodes involved: {cycle_nodes}',
                        'workflows must be acyclic directed graphs (DAG)',
                    ],
                    help_text='remove circular dependencies between tasks',
                )
            )

        return errors

    def _collect_args_from_errors(self) -> list[GraphWorkflowValidationError]:
        """Validate args_from references are valid dependencies. Returns all errors."""
        errors: list[GraphWorkflowValidationError] = []
        for task in self.nodes:
            deps_ids = set(id(d) for d in task.waits_for)
            for kwarg_name, source_node in task.args_from.items():
                if id(source_node) not in deps_ids:
                    errors.append(
                        GraphWorkflowValidationError(
                            message='args_from references task not in waits_for',
                            code=HorsiesErrorCode.GRAPH_INVALID_ARGS_FROM,
                            notes=[
                                f"task '{node_target_name(task)}' args_from['{kwarg_name}'] references '{node_target_name(source_node)}'",
                                f"'{node_target_name(source_node)}' must be in waits_for to inject its result",
                            ],
                            help_text=f"add '{node_target_name(source_node)}' to waits_for list",
                        )
                    )
        return errors

    def _collect_graph_context_from_errors(self) -> list[GraphWorkflowValidationError]:
        """Validate graph_context_from references are valid dependencies. Returns all errors."""
        errors: list[GraphWorkflowValidationError] = []
        for node in self.nodes:
            if node.graph_context_from is None:
                continue
            deps_ids = set(id(d) for d in node.waits_for)
            for ctx_node in node.graph_context_from:
                if id(ctx_node) not in deps_ids:
                    errors.append(
                        GraphWorkflowValidationError(
                            message='graph_context_from references task not in waits_for',
                            code=HorsiesErrorCode.GRAPH_INVALID_CONTEXT_FROM,
                            notes=[
                                f"node '{node_target_name(node)}' references '{node_target_name(ctx_node)}'",
                                f"'{node_target_name(ctx_node)}' must be in waits_for to use in graph_context_from",
                            ],
                            help_text=f"add '{node_target_name(ctx_node)}' to waits_for list",
                        )
                    )

            # Only check function parameter for TaskNode (GraphWorkflowNode has no function)
            if isinstance(node, GraphWorkflowNode):
                continue

            task = node
            if not _task_accepts_graph_context(task.function):
                # Get the original function for accurate source location
                original_function = getattr(task.function, '_original_function', task.function)
                function_location = SourceLocation.from_function(original_function)

                errors.append(
                    GraphWorkflowValidationError(
                        message='graph_context_from declared but function missing graph_context param',
                        code=HorsiesErrorCode.GRAPH_CONTEXT_PARAMETER_MISSING,
                        location=function_location,  # May be None for non-function callables
                        notes=[
                            f"workflow '{self.name}'\n"
                            f"TaskNode '{node_target_name(task)}' declares graph_context_from=[...]\n"
                            f"but function '{node_target_name(task)}' has no graph_context parameter",
                        ],
                        help_text=(
                            'either:\n'
                            '  1. add `graph_context: GraphContext | None` param to the function above if needs context\n'
                            '  2. remove `graph_context_from` from the TaskNode definition if this was a mistake'
                        ),
                    )
                )
        return errors

    def _collect_positional_args_not_supported_errors(
        self,
    ) -> list[GraphWorkflowValidationError]:
        """Reject positional args on workflow nodes."""
        errors: list[GraphWorkflowValidationError] = []
        for node in self.nodes:
            if not node.args:
                continue
            errors.append(
                GraphWorkflowValidationError(
                    message='positional args are not supported for workflow nodes',
                    code=HorsiesErrorCode.GRAPH_POSITIONAL_INPUT_NOT_SUPPORTED,
                    notes=[
                        f"node '{node_target_name(node)}' sets args=(...)",
                        'workflow node inputs must be provided via kwargs and/or args_from',
                    ],
                    help_text='remove args=... and pass static values via kwargs=...',
                )
            )
        return errors

    def _collect_task_node_option_errors(self) -> list[GraphWorkflowValidationError]:
        """Reject a task node priority outside 1..100 and a naive good_until.

        Checks every ``TaskNode``, root or not. A ``GraphWorkflowNode`` has
        neither field.
        """
        errors: list[GraphWorkflowValidationError] = []
        for node in self.nodes:
            match node:
                case GraphWorkflowNode():
                    pass
                case TaskNode():
                    errors.extend(_task_node_option_errors(node))
                case _ as unreachable:
                    assert_never(unreachable)
        return errors

    def _collect_from_node_marker_kwargs_errors(
        self,
    ) -> list[GraphWorkflowValidationError]:
        """Reject raw from_node() markers in kwargs.

        from_node() markers are intended for `.node()()` calls where they are
        translated into args_from mappings. If users place markers directly in
        TaskNode/GraphWorkflowNode kwargs, that conversion never runs.
        """
        from horsies.core.task_decorator import FromNodeMarker

        errors: list[GraphWorkflowValidationError] = []
        for node in self.nodes:
            marker_keys = [
                key
                for key, value in node.kwargs.items()
                if isinstance(value, FromNodeMarker)
            ]
            if not marker_keys:
                continue

            errors.append(
                GraphWorkflowValidationError(
                    message='from_node() markers are not allowed in kwargs',
                    code=HorsiesErrorCode.GRAPH_INVALID_ARGS_FROM,
                    notes=[
                        f"node '{node_target_name(node)}' has from_node() marker value(s) in kwargs: {sorted(marker_keys)}",
                        'from_node() markers must be translated to args_from mappings',
                    ],
                    help_text=(
                        'use .node()(..., key=from_node(upstream)) so conversion runs, '
                        'or use explicit args_from={...}'
                    ),
                )
            )

        return errors

    def _collect_kwargs_args_from_overlap_errors(self) -> list[GraphWorkflowValidationError]:
        """Reject nodes where kwargs and args_from share any key."""
        errors: list[GraphWorkflowValidationError] = []
        for node in self.nodes:
            overlap = set(node.kwargs.keys()) & set(node.args_from.keys())
            if not overlap:
                continue
            errors.append(
                GraphWorkflowValidationError(
                    message='kwargs and args_from keys must be disjoint',
                    code=HorsiesErrorCode.GRAPH_INPUT_ARGS_FROM_OVERLAP,
                    notes=[
                        f"node '{node_target_name(node)}' has overlapping key(s): {sorted(overlap)}",
                        'args_from would silently overwrite the static kwarg value at runtime',
                    ],
                    help_text='remove the overlapping key from either kwargs or args_from',
                ),
            )
        return errors

    def _collect_invalid_kwargs_errors(self) -> list[GraphWorkflowValidationError]:
        """Validate kwargs/args_from keys match function parameter names."""
        errors: list[GraphWorkflowValidationError] = []
        for node in self.nodes:
            if not node.kwargs and not node.args_from:
                continue

            sig = _get_signature(_kwargs_target_callable(node))
            if sig is None:
                continue  # Can't validate (uninspectable)

            valid_names = _valid_kwarg_names(sig, exclude=set[str]())

            invalid_kwargs = set(node.kwargs.keys()) - valid_names
            invalid_args_from = set(node.args_from.keys()) - valid_names
            if not invalid_kwargs and not invalid_args_from:
                continue

            notes: list[str] = []
            if invalid_kwargs:
                notes.append(
                    f"node '{node_target_name(node)}' has unknown kwargs: {sorted(invalid_kwargs)}"
                )
            if invalid_args_from:
                notes.append(
                    f"node '{node_target_name(node)}' has unknown args_from keys: {sorted(invalid_args_from)}"
                )
            notes.append(f"valid parameters: {sorted(valid_names)}")
            if _signature_accepts_kwargs(sig):
                notes.append(
                    'a catch-all parameter has no declared type, '
                    'so it takes nothing from a node',
                )

            errors.append(
                GraphWorkflowValidationError(
                    message='invalid kwarg key(s) for callable signature',
                    code=HorsiesErrorCode.GRAPH_UNKNOWN_INPUT,
                    notes=notes,
                    help_text='each key must name a declared parameter',
                )
            )
        return errors

    def _collect_args_from_type_errors(self) -> list[GraphWorkflowValidationError]:
        """
        Validate args_from source result types against callable parameter annotations.

        args_from always injects TaskOutcome values, so target params should be
        annotated as TaskOutcome[OkT, TaskError] (or Optional/Union containing it).
        """
        errors: list[GraphWorkflowValidationError] = []
        for node in self.nodes:
            if not node.args_from:
                continue
            # Overlapping keys are skipped per-key below (not whole-node) so a
            # single bad overlap does not mask type errors on the other keys.
            overlap_keys = set(node.kwargs.keys()) & set(node.args_from.keys())

            # Non-dependency sources are skipped per-key below (not whole-node)
            # so one bad source does not mask type errors on the other keys.
            deps_ids = {id(dep) for dep in node.waits_for}

            function = _kwargs_target_callable(node)
            sig = _get_signature(function)
            if sig is None:
                continue

            match node:
                case TaskNode():
                    hints = _resolved_type_hints(node.function)
                case GraphWorkflowNode():
                    hints = _builder_type_hints(node)
                case _ as unreachable:
                    assert_never(unreachable)

            for kwarg_name, source_node in node.args_from.items():
                if kwarg_name in overlap_keys:
                    continue  # Covered by GRAPH_INPUT_ARGS_FROM_OVERLAP.
                if id(source_node) not in deps_ids:
                    continue  # Covered by GRAPH_INVALID_ARGS_FROM.

                param = sig.parameters.get(kwarg_name)
                if param is None:
                    continue  # Covered by GRAPH_UNKNOWN_INPUT.

                annotation = hints.get(kwarg_name)
                if annotation is None and param.annotation is not inspect.Parameter.empty:
                    annotation = param.annotation
                expected_ok = _extract_outcome_ok_type(annotation)
                if expected_ok is None:
                    errors.append(
                        GraphWorkflowValidationError(
                            message='args_from target parameter must be annotated as TaskOutcome[OkT, TaskError]',
                            code=HorsiesErrorCode.GRAPH_ARGS_FROM_TYPE_MISMATCH,
                            notes=[
                                f"node '{node_target_name(node)}' args_from['{kwarg_name}'] targets parameter '{kwarg_name}'",
                                f"parameter annotation is {_format_type_name(annotation)}",
                                'args_from injects TaskOutcome values, not raw payloads',
                            ],
                            help_text=(
                                f"annotate '{kwarg_name}' as TaskOutcome[ExpectedType, TaskError]"
                            ),
                        )
                    )
                    continue

                source_ok = _resolve_source_node_ok_type(source_node)
                if source_ok is None:
                    errors.append(
                        GraphWorkflowValidationError(
                            message='unable to resolve args_from source output type',
                            code=HorsiesErrorCode.GRAPH_ARGS_FROM_TYPE_MISMATCH,
                            notes=[
                                f"node '{node_target_name(node)}' args_from['{kwarg_name}'] references source '{node_target_name(source_node)}'",
                                'source output type could not be inferred from the task return annotation '
                                'or the builder return annotation',
                            ],
                            help_text=(
                                "ensure source task returns Result[ConcreteType, TaskError] "
                                'or the source builder returns GraphWorkflowSpec[ConcreteType]'
                            ),
                        )
                    )
                    continue

                if (
                    isinstance(source_node, GraphWorkflowNode)
                    and _without_annotated(source_ok) is Any
                ):
                    errors.append(
                        GraphWorkflowValidationError(
                            message='args_from source declares no output type',
                            code=HorsiesErrorCode.GRAPH_ARGS_FROM_TYPE_MISMATCH,
                            notes=[
                                f"node '{node_target_name(node)}' args_from['{kwarg_name}'] references source '{node_target_name(source_node)}'",
                                'the source builder returns GraphWorkflowSpec[Any]',
                            ],
                            help_text='return GraphWorkflowSpec[ConcreteType] from the builder, so the value can be decoded and checked',
                        )
                    )
                    continue

                if not _is_ok_type_compatible(source_ok, expected_ok):
                    errors.append(
                        GraphWorkflowValidationError(
                            message='args_from source type does not match target parameter type',
                            code=HorsiesErrorCode.GRAPH_ARGS_FROM_TYPE_MISMATCH,
                            notes=[
                                f"node '{node_target_name(node)}' args_from['{kwarg_name}'] receives from '{node_target_name(source_node)}'",
                                f'source ok type: {_format_type_name(source_ok)}',
                                f"target expects TaskOutcome[{_format_type_name(expected_ok)}, TaskError]",
                            ],
                            help_text='fix args_from wiring or update the target parameter type annotation',
                        )
                    )
                    continue

                code_error = _args_from_code_type_error(
                    node_target_name(node), kwarg_name, source_node, annotation,
                )
                if code_error is not None:
                    errors.append(code_error)

        return errors

    def _collect_missing_required_param_errors(self) -> list[GraphWorkflowValidationError]:
        """Validate required parameters are provided via kwargs/args_from."""
        errors: list[GraphWorkflowValidationError] = []
        for node in self.nodes:
            # Get the function to inspect (TaskNode vs GraphWorkflowNode)
            if isinstance(node, TaskNode):
                function = node.function
                # The worker passes the TaskRuntime to the first parameter of
                # a task that takes it, on each run.
                match task_runtime_parameter(function):
                    case TakesRuntime():
                        args_provided: list[object] = [object()]
                    case NoRuntimeParameter():
                        args_provided = []
                    case _ as unreachable:
                        assert_never(unreachable)
                injected_kwargs: set[str] = set()
            else:
                function = _kwargs_target_callable(node)
                args_provided = []
                injected_kwargs = set()

            sig = _get_signature(function)
            if sig is None:
                continue  # Can't validate

            provided_kwargs = set(node.kwargs.keys()) | set(node.args_from.keys())

            # Auto-injected workflow context for TaskNode when graph_context_from is set
            if isinstance(node, TaskNode):
                if node.graph_context_from is not None and 'graph_context' in sig.parameters:
                    injected_kwargs.add('graph_context')
                # GraphMetadata is auto-injected if declared
                if 'graph_metadata' in sig.parameters:
                    injected_kwargs.add('graph_metadata')

            provided_kwargs |= injected_kwargs

            missing: list[str] = []
            consumed_positional = 0

            for param in sig.parameters.values():
                if param.kind in (
                    inspect.Parameter.VAR_POSITIONAL,
                    inspect.Parameter.VAR_KEYWORD,
                ):
                    continue  # *args/**kwargs do not require values
                if param.default is not inspect.Parameter.empty:
                    continue  # optional

                if param.kind == inspect.Parameter.POSITIONAL_ONLY:
                    if consumed_positional < len(args_provided):
                        consumed_positional += 1
                        continue
                    missing.append(param.name)
                elif param.kind == inspect.Parameter.POSITIONAL_OR_KEYWORD:
                    if consumed_positional < len(args_provided):
                        consumed_positional += 1
                        continue
                    if param.name in provided_kwargs:
                        continue
                    missing.append(param.name)
                elif param.kind == inspect.Parameter.KEYWORD_ONLY:
                    if param.name in provided_kwargs:
                        continue
                    missing.append(param.name)

            if not missing:
                continue

            target = 'task function' if isinstance(node, TaskNode) else 'graph workflow builder'
            errors.append(
                GraphWorkflowValidationError(
                    message=f'missing required parameters for {target}',
                    code=HorsiesErrorCode.GRAPH_MISSING_REQUIRED_INPUT,
                    notes=[
                        f"node '{node_target_name(node)}' missing required parameter(s): {sorted(missing)}",
                    ],
                    help_text='provide required params via kwargs=... or args_from',
                )
            )
        return errors

    def _collect_output_errors(self) -> list[GraphWorkflowValidationError]:
        """Validate output task is in the workflow. Returns all errors."""
        errors: list[GraphWorkflowValidationError] = []
        if self.output is None:
            return errors
        task_ids = set(id(t) for t in self.nodes)
        if id(self.output) not in task_ids:
            errors.append(
                GraphWorkflowValidationError(
                    f"Output task '{node_target_name(self.output)}' is not in workflow",
                    code=HorsiesErrorCode.GRAPH_INVALID_OUTPUT,
                    notes=[
                        f"output task: '{node_target_name(self.output)}'",
                        f"workflow nodes: {[node_target_name(t) for t in self.nodes]}",
                    ],
                    help_text='add the output task to the nodes list, or change output to a task already in the workflow',
                )
            )
        elif (
            isinstance(self.output, GraphWorkflowNode)
            and _without_annotated(_resolve_source_node_ok_type(self.output)) is Any
        ):
            errors.append(
                GraphWorkflowValidationError(
                    f"Output node '{node_target_name(self.output)}' declares no output type",
                    code=HorsiesErrorCode.GRAPH_OUTPUT_TYPE_MISMATCH,
                    notes=[
                        f"output node: '{node_target_name(self.output)}'",
                        'its child builder returns GraphWorkflowSpec[Any]',
                    ],
                    help_text='return GraphWorkflowSpec[ConcreteType] from the child builder, so the output can be decoded',
                )
            )
        return errors

    def _collect_success_policy_errors(self) -> list[GraphWorkflowValidationError]:
        """Validate success policy references are valid workflow tasks. Returns all errors."""
        errors: list[GraphWorkflowValidationError] = []
        if self.success_policy is None:
            return errors

        # Validate cases list is not empty
        if not self.success_policy.cases:
            errors.append(
                GraphWorkflowValidationError(
                    'SuccessPolicy must have at least one SuccessCase',
                    code=HorsiesErrorCode.GRAPH_INVALID_SUCCESS_POLICY,
                    help_text='add at least one SuccessCase to the cases list',
                )
            )
            return errors

        task_ids = set(id(t) for t in self.nodes)

        # Validate each success case
        for i, case in enumerate(self.success_policy.cases):
            if not case.required:
                errors.append(
                    GraphWorkflowValidationError(
                        f'SuccessCase[{i}] has no required tasks',
                        code=HorsiesErrorCode.GRAPH_INVALID_SUCCESS_POLICY,
                        notes=[f'case index: {i}'],
                        help_text='add at least one task to the required list',
                    )
                )
            for task in case.required:
                if id(task) not in task_ids:
                    errors.append(
                        GraphWorkflowValidationError(
                            f"SuccessCase[{i}] required task '{node_target_name(task)}' is not in workflow",
                            code=HorsiesErrorCode.GRAPH_INVALID_SUCCESS_POLICY,
                            notes=[
                                f'case index: {i}',
                                f"task: '{node_target_name(task)}'",
                            ],
                            help_text='add the task to the workflow nodes list',
                        )
                    )

        # Validate optional tasks
        if self.success_policy.optional:
            for task in self.success_policy.optional:
                if id(task) not in task_ids:
                    errors.append(
                        GraphWorkflowValidationError(
                            f"SuccessPolicy optional task '{node_target_name(task)}' is not in workflow",
                            code=HorsiesErrorCode.GRAPH_INVALID_SUCCESS_POLICY,
                            notes=[f"task: '{node_target_name(task)}'"],
                            help_text='add the task to the workflow nodes list',
                        )
                    )

        return errors

    def _collect_join_semantics_errors(self) -> list[GraphWorkflowValidationError]:
        """Validate join and min_success settings. Returns all errors."""
        errors: list[GraphWorkflowValidationError] = []
        for task in self.nodes:
            if task.join == 'quorum':
                if task.min_success is None:
                    errors.append(
                        GraphWorkflowValidationError(
                            f"Task '{node_target_name(task)}' has join='quorum' but min_success is not set",
                            code=HorsiesErrorCode.GRAPH_INVALID_JOIN,
                            help_text='set min_success to the number of dependencies that must succeed',
                        )
                    )
                elif task.min_success < 1:
                    errors.append(
                        GraphWorkflowValidationError(
                            f"Task '{node_target_name(task)}' min_success must be >= 1, got {task.min_success}",
                            code=HorsiesErrorCode.GRAPH_INVALID_JOIN,
                            help_text='set min_success to 1 or more',
                        )
                    )
                else:
                    dep_count = len(task.waits_for)
                    if task.min_success > dep_count:
                        errors.append(
                            GraphWorkflowValidationError(
                                f"Task '{node_target_name(task)}' min_success ({task.min_success}) exceeds "
                                f'dependency count ({dep_count})',
                                code=HorsiesErrorCode.GRAPH_INVALID_JOIN,
                                help_text='add nodes to waits_for, or set min_success to at most their number',
                            )
                        )
            elif task.join in ('all', 'any'):
                if task.min_success is not None:
                    errors.append(
                        GraphWorkflowValidationError(
                            f"Task '{node_target_name(task)}' has min_success set but join='{task.join}' "
                            "(min_success is only used with join='quorum')",
                            code=HorsiesErrorCode.GRAPH_INVALID_JOIN,
                            help_text="remove min_success, or use join='quorum'",
                        )
                    )

            # args_from with a non-'all' join: a source dep may not be
            # terminal when the node becomes ready, in which case its kwarg
            # is simply not injected. That partial-injection pattern is
            # supported only when the target parameter declares a default;
            # otherwise the task crashes with a TypeError depending on
            # completion order.
            if task.join in ('any', 'quorum') and task.args_from:
                errors.extend(self._collect_args_from_default_errors(task))
        return errors

    def _collect_allow_failed_only_errors(self) -> list[GraphWorkflowValidationError]:
        """The refusals of each ``AllowFailed.ONLY`` node of the spec
        (HRS-040, HRS-041, HRS-042). ``NONE`` and ``ALL`` give none."""
        errors: list[GraphWorkflowValidationError] = []
        for node in self.nodes:
            match node.allow_failed_dependencies:
                case AllowFailedNone() | AllowFailedAll():
                    continue
                case AllowFailedOnly(nodes=listed):
                    errors.extend(_allow_failed_only_errors(node, listed))
                case _ as unreachable:
                    assert_never(unreachable)
        return errors

    def _collect_args_from_default_errors(
        self,
        task: 'TaskNode[Any, Any] | GraphWorkflowNode[Any]',
    ) -> list[GraphWorkflowValidationError]:
        """Require defaults on args_from targets of non-'all' join nodes."""
        errors: list[GraphWorkflowValidationError] = []
        sig = _get_signature(_kwargs_target_callable(task))
        if sig is None:
            return errors

        for kwarg_name in task.args_from:
            param = sig.parameters.get(kwarg_name)
            if param is None:
                continue  # Covered by the args_from reference validators.
            if param.default is inspect.Parameter.empty:
                errors.append(
                    GraphWorkflowValidationError(
                        f"Task '{node_target_name(task)}' has join='{task.join}' and "
                        f"args_from['{kwarg_name}'], but parameter "
                        f"'{kwarg_name}' has no default. With "
                        f"join='{task.join}' the source may not be terminal "
                        f'when the node becomes ready, so the kwarg may not '
                        f'be injected.',
                        code=HorsiesErrorCode.GRAPH_INVALID_JOIN,
                        help_text=(
                            f"give '{kwarg_name}' a default (e.g. "
                            f"TaskOutcome[..., TaskError] | None = None) or "
                            f"use join='all'"
                        ),
                    )
                )
        return errors

    def start(self, workflow_id: str | None = None) -> WorkflowStartResult[GraphWorkflowHandle[OutT]]:
        """Start workflow execution: ``start_workflow``, a blocking call of the
        core on the calling thread with the GIL released.

        Args:
            workflow_id: Optional custom workflow ID. Auto-generated if not provided.

        Returns:
            ``Ok(GraphWorkflowHandle)`` on success,
            ``Err(RunStartError)`` on failure. On a thread that runs an
            event loop: ``Err(ASYNC_CONTEXT)``, nothing written; use
            ``start_async()`` there.
        """
        if self.broker is None:
            import uuid as _uuid

            from horsies.core.workflows.start_types import (
                RunStartDatabaseNotConfigured,
            )
            from horsies.core.types.result import Err as _Err

            return _Err(RunStartDatabaseNotConfigured(
                message='GraphWorkflowSpec requires a broker. Use app.graph_workflow() or set broker.',
                workflow_name=self.name,
                workflow_id=workflow_id or str(_uuid.uuid4()),
            ))

        if in_running_event_loop():
            return self._async_context_start_err(workflow_id, 'start')

        # Import here to avoid circular imports
        from horsies.core.workflows.engine import start_workflow
        workflow_sent_at = datetime.now(timezone.utc)
        return start_workflow(
            self,
            self.broker,
            workflow_id,
            workflow_sent_at,
            resend_on_transient_error=self.resend_on_transient_error,
        )

    async def start_async(
        self, workflow_id: str | None = None,
    ) -> WorkflowStartResult[GraphWorkflowHandle[OutT]]:
        """Start workflow execution (async).

        Args:
            workflow_id: Optional custom workflow ID. Auto-generated if not provided.

        Returns:
            ``Ok(GraphWorkflowHandle)`` on success,
            ``Err(RunStartError)`` on failure.
        """
        if self.broker is None:
            import uuid as _uuid

            from horsies.core.workflows.start_types import (
                RunStartDatabaseNotConfigured,
            )
            from horsies.core.types.result import Err as _Err

            return _Err(RunStartDatabaseNotConfigured(
                message='GraphWorkflowSpec requires a broker. Use app.graph_workflow() or set broker.',
                workflow_name=self.name,
                workflow_id=workflow_id or str(_uuid.uuid4()),
            ))

        # Import here to avoid circular imports
        from horsies.core.workflows.engine import start_workflow_async
        workflow_sent_at = datetime.now(timezone.utc)
        return await start_workflow_async(
            self,
            self.broker,
            workflow_id,
            workflow_sent_at,
            resend_on_transient_error=self.resend_on_transient_error,
        )

    def _async_context_start_err(
        self, workflow_id: str | None, operation: str,
    ) -> 'WorkflowStartResult[GraphWorkflowHandle[OutT]]':
        """Refuse a sync start called inside a running event loop.

        Nothing was written. The message names the async form of
        ``operation`` (``start`` or ``resend_start``).
        """
        import uuid as _uuid

        from horsies.core.workflows.start_types import RunStartAsyncContext
        from horsies.core.types.result import Err as _Err

        return _Err(RunStartAsyncContext(
            message=async_context_message(
                f'GraphWorkflowSpec.{operation}() of workflow {self.name!r}',
                f'spec.{operation}_async(...)',
            ),
            workflow_name=self.name,
            workflow_id=workflow_id or str(_uuid.uuid4()),
        ))

    def _validate_start_retry(
        self, error: 'WorkflowStartResendable',
    ) -> 'Result[str, RunStartValidationFailed]':
        """Check that a retryable start error belongs to this workflow.

        The parameter type admits ``RunStartEnqueueFailed``,
        ``RunStartAsyncContext`` and
        ``RunStartReleaseLineNotYetAdvanced``; each carries the id of its start. Another variant, passed by a caller
        without a type checker, fails an assertion that names it. Refused: an
        error of another workflow. Returns ``Ok(workflow_id)``.
        """
        from horsies.core.types.error_detail import NoCause
        from horsies.core.workflows.start_types import (
            RunStartAsyncContext,
            RunStartEnqueueFailed,
            RunStartReleaseLineNotYetAdvanced,
            RunStartValidationFailed,
        )
        from horsies.core.types.result import Ok as _Ok, Err as _Err

        match error:
            case (
                RunStartEnqueueFailed()
                | RunStartAsyncContext()
                | RunStartReleaseLineNotYetAdvanced()
            ):
                pass
            case _ as refused:
                assert_never(refused)
        if error.workflow_name != self.name:
            return _Err(RunStartValidationFailed(
                message=(
                    f'cross-workflow retry: error is for {error.workflow_name!r} '
                    f'but this workflow is {self.name!r}'
                ),
                workflow_name=self.name,
                workflow_id=error.workflow_id,
                cause=NoCause(),
            ))
        return _Ok(error.workflow_id)

    def resend_start(
        self, error: 'WorkflowStartResendable',
    ) -> 'WorkflowStartResult[GraphWorkflowHandle[OutT]]':
        """Retry a failed workflow start using the stored workflow_id.

        Idempotent by workflow_id and start command. The retry builds the
        spec again: a workflow that the failed attempt committed with the
        same start command comes back as the existing handle. A spec that
        changed since the failed start (another deploy, a value computed
        from the clock) is another start command and returns
        ``RunStartCommandConflict``.

        Accepts ``ENQUEUE_FAILED``, ``ASYNC_CONTEXT`` and
        ``RELEASE_LINE_NOT_YET_ADVANCED`` errors
        (``WorkflowStartResendable``). The start runs as in ``start()``.

        Args:
            error: The retryable error from a previous ``start()`` call.

        Returns:
            ``Ok(GraphWorkflowHandle)`` on success,
            ``Err(RunStartError)`` on failure. On a thread that runs an
            event loop, a valid retry returns ``Err(ASYNC_CONTEXT)`` and
            writes nothing; use ``resend_start_async()`` there.
        """
        v = self._validate_start_retry(error)
        if is_err(v):
            return v
        if in_running_event_loop():
            return self._async_context_start_err(v.ok_value, 'resend_start')
        return self.start(workflow_id=v.ok_value)

    async def resend_start_async(
        self, error: 'WorkflowStartResendable',
    ) -> 'WorkflowStartResult[GraphWorkflowHandle[OutT]]':
        """Async variant of ``resend_start()``.

        It completes the start of an ``ASYNC_CONTEXT`` error with the error's
        id.

        Args:
            error: The retryable error from a previous ``start()`` or
                ``start_async()`` call.

        Returns:
            ``Ok(GraphWorkflowHandle)`` on success,
            ``Err(RunStartError)`` on failure.
        """
        v = self._validate_start_retry(error)
        if is_err(v):
            return v
        return await self.start_async(workflow_id=v.ok_value)


def _args_from_code_type_error(
    node_name: str,
    kwarg_name: str,
    source_node: TaskNode[Any, Any] | GraphWorkflowNode[Any],
    annotation: object,
) -> GraphWorkflowValidationError | None:
    """The refusal of an ``args_from`` target that declares custom codes
    that its source does not give, or None. Pure.

    A target ``TaskOutcome[T, TaskError[E]]`` reads the custom code of a
    failed source as a member of ``E``. So its source is a task that returns
    ``Result[..., TaskError[E]]``, with the same ``E``. A target with
    ``TaskError`` reads the code as text from any source.
    """
    from horsies.core.models.tasks import EnumCodes, TextCodes, custom_code_type_of

    match custom_code_type_of(_extract_outcome_error_type(annotation)):
        case EnumCodes(code_type=target_codes):
            pass
        case _:
            return None
    source_codes: object = (
        getattr(source_node.function, 'task_code_type', TextCodes())
        if isinstance(source_node, TaskNode)
        else TextCodes()
    )
    if source_codes == EnumCodes(code_type=target_codes):
        return None
    return GraphWorkflowValidationError(
        message='args_from source custom codes do not match target parameter type',
        code=HorsiesErrorCode.GRAPH_ARGS_FROM_TYPE_MISMATCH,
        notes=[
            f"node '{node_name}' args_from['{kwarg_name}'] receives from '{node_target_name(source_node)}'",
            f'target expects TaskOutcome[..., TaskError[{target_codes.__name__}]]',
            'the source task does not return Result[..., '
            f'TaskError[{target_codes.__name__}]]',
        ],
        help_text=(
            'declare the same code Enum on the source task, or annotate the '
            'target with TaskError to read the codes as text'
        ),
    )
