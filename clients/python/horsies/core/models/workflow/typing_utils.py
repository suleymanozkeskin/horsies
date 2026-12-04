"""Type inspection helpers for workflow validation."""

# pyright: reportUnusedFunction=false

from __future__ import annotations

import inspect
import re
from dataclasses import dataclass
from types import UnionType
from typing import (
    TYPE_CHECKING,
    Any,
    TypeVar,
    Callable,
    Union,
    assert_never,
    get_args,
    get_origin,
    get_type_hints,
)

from horsies.core.errors import (
    HorsiesErrorCode,
    GraphWorkflowValidationError,
)

from .no_output import NoGraphOutput
from .nodes import TaskNode, GraphWorkflowNode

if TYPE_CHECKING:
    from horsies.core.models.tasks import CustomCodeType
    from .builder import GraphWorkflowBuilder
    from .spec import GraphWorkflowSpec


NODE_ID_PATTERN = re.compile(r'^[A-Za-z0-9_\-:.]+$')


def node_id_from_text(value: str) -> str:
    """
    Convert a string to a valid node_id by replacing invalid characters.

    Spaces become underscores, other invalid characters are removed.
    Result matches NODE_ID_PATTERN: [A-Za-z0-9_\\-:.]+

    Example:
        node_id_from_text("My Workflow Name")  # "My_Workflow_Name"
        node_id_from_text("task:v2.0")         # "task:v2.0" (unchanged)
    """
    result = value.replace(' ', '_')
    result = re.sub(r'[^A-Za-z0-9_\-:.]', '', result)
    return result or '_'


def _get_inspect_target(function: Callable[..., Any]) -> Callable[..., Any]:
    """Return underlying function for introspection when wrappers expose _original_function."""
    inspect_target: Callable[..., Any] = function
    original = getattr(function, '_original_function', None)
    if callable(original):
        inspect_target = original
    return inspect_target


def _task_accepts_graph_context(function: Callable[..., Any]) -> bool:
    inspect_target: Callable[..., Any] = _get_inspect_target(function)
    try:
        sig = inspect.signature(inspect_target)
    except (TypeError, ValueError):
        return False
    return 'graph_context' in sig.parameters


def _get_signature(function: Callable[..., Any]) -> inspect.Signature | None:
    """Return an inspectable signature for a callable, or None if unavailable."""
    inspect_target: Callable[..., Any] = _get_inspect_target(function)
    try:
        return inspect.signature(inspect_target)
    except (TypeError, ValueError):
        return None


def _signature_accepts_kwargs(sig: inspect.Signature) -> bool:
    """Return True if the signature allows **kwargs."""
    return any(
        param.kind == inspect.Parameter.VAR_KEYWORD
        for param in sig.parameters.values()
    )


def _valid_kwarg_names(
    sig: inspect.Signature, *, exclude: set[str] | None = None
) -> set[str]:
    """
    Return names that are valid to pass by keyword.

    Excludes positional-only params and *args/**kwargs.
    """
    names = {
        param.name
        for param in sig.parameters.values()
        if param.kind
        in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }
    if exclude:
        names -= exclude
    return names


def _hint_source(target: Callable[..., Any]) -> Callable[..., Any]:
    """The object whose annotations describe a call of ``target``. Pure.

    A function, a method, a builtin or a class is its own source. Any other
    callable (an instance of a class with ``__call__``) has its bound
    ``__call__`` as the source: ``get_type_hints`` of such an instance raises
    ``TypeError`` on Python 3.13 and returns ``{}`` on Python 3.14.
    """
    match bool(inspect.isroutine(target) or inspect.isclass(target)):
        case True:
            return target
        case False:
            return target.__call__


def _resolved_type_hints(function: Callable[..., Any]) -> dict[str, Any]:
    """Return resolved type hints for a callable, or {} when unavailable."""
    inspect_target: Callable[..., Any] = _get_inspect_target(function)
    try:
        return get_type_hints(_hint_source(inspect_target))
    except Exception:
        return {}


def _extract_outcome_ok_type(annotation: Any) -> Any | None:
    """Extract the T of an args_from slot: TaskOutcome[T, E], including
    Optional/Union wrappers."""
    if annotation is None:
        return None

    from horsies.core.models.outcome import TaskOutcome

    origin = get_origin(annotation)
    if origin is TaskOutcome:
        args = get_args(annotation)
        if len(args) == 2:
            return args[0]
        return None

    if origin in (Union, UnionType):
        extracted = [_extract_outcome_ok_type(member) for member in get_args(annotation)]
        non_none = [value for value in extracted if value is not None]
        if len(non_none) == 1:
            return non_none[0]
        return None

    return None


def _extract_outcome_error_type(annotation: Any) -> Any | None:
    """Extract the E of an args_from slot: TaskOutcome[T, E], including
    Optional/Union wrappers."""
    if annotation is None:
        return None

    from horsies.core.models.outcome import TaskOutcome

    origin = get_origin(annotation)
    if origin is TaskOutcome:
        args = get_args(annotation)
        if len(args) == 2:
            return args[1]
        return None

    if origin in (Union, UnionType):
        extracted = [_extract_outcome_error_type(member) for member in get_args(annotation)]
        non_none = [value for value in extracted if value is not None]
        if len(non_none) == 1:
            return non_none[0]
        return None

    return None


def _extract_return_ok_type(annotation: Any) -> Any | None:
    """Extract the T of a task return annotation: Result[T, E]."""
    from horsies.core.types.result import (
        NotAResultAnnotation,
        ResultTypeArguments,
        result_type_arguments,
    )

    match result_type_arguments(annotation):
        case ResultTypeArguments(ok_type=ok_type):
            return ok_type
        case NotAResultAnnotation():
            return None
        case _ as unreachable:
            assert_never(unreachable)


def _normalize_resolved_ok_type(value: Any | None) -> Any | None:
    """Normalize unresolved generic/typevar outputs to None."""
    if value is None:
        return None
    if isinstance(value, TypeVar):
        return None
    return value


def _resolve_task_fn_ok_type(function: Callable[..., Any]) -> Any | None:
    """
    Resolve the ok type of the Result that a task function wrapper returns.

    Prefers explicit wrapper metadata (task_ok_type), then falls back to
    return-type annotations.
    """
    explicit_ok = getattr(function, 'task_ok_type', None)
    normalized = _normalize_resolved_ok_type(explicit_ok)
    if normalized is not None:
        return normalized

    hints = _resolved_type_hints(function)
    ok_from_hints = _extract_return_ok_type(hints.get('return'))
    normalized = _normalize_resolved_ok_type(ok_from_hints)
    if normalized is not None:
        return normalized

    sig = _get_signature(function)
    if sig is None or sig.return_annotation is inspect.Parameter.empty:
        return None
    ok_from_sig = _extract_return_ok_type(sig.return_annotation)
    return _normalize_resolved_ok_type(ok_from_sig)


@dataclass(frozen=True, slots=True)
class DeclaredOutput:
    """The builder function declares ``-> GraphWorkflowSpec[T]``: ``output_type`` is ``T``."""

    output_type: Any


@dataclass(frozen=True, slots=True)
class OutputNotDeclared:
    """The output type of the builder is not known: ``reason`` says why."""

    reason: str


type BuilderOutputDeclaration = DeclaredOutput | OutputNotDeclared
"""What the return annotation of a builder function declares."""


def builder_output_declaration(
    builder: GraphWorkflowBuilder[..., Any],
) -> BuilderOutputDeclaration:
    """The output type that the function of ``builder`` declares in its
    return annotation ``GraphWorkflowSpec[T]``. Pure apart from the name
    lookup of the annotation.

    Outcomes:
        DeclaredOutput: the annotation is ``GraphWorkflowSpec[T]`` and ``T``
            resolves (``Any`` included).
        OutputNotDeclared: no return annotation; a name in it does not
            resolve; it is not ``GraphWorkflowSpec[T]``; or ``T`` is a
            ``TypeVar``.
    """
    from .spec import GraphWorkflowSpec

    function = inspect.unwrap(builder.function)
    try:
        hints = get_type_hints(
            function,
            localns={'GraphWorkflowSpec': GraphWorkflowSpec},
            include_extras=False,
        )
    except (NameError, TypeError, ValueError) as error:
        return OutputNotDeclared(reason=f'the return annotation does not resolve: {error}')
    annotation = hints.get('return')
    if annotation is None:
        return OutputNotDeclared(reason='the function has no return annotation')
    if get_origin(annotation) is not GraphWorkflowSpec:
        return OutputNotDeclared(
            reason=f'the return annotation {_format_type_name(annotation)} is not GraphWorkflowSpec[T]',
        )
    arguments = get_args(annotation)
    if len(arguments) != 1 or isinstance(arguments[0], TypeVar):
        return OutputNotDeclared(
            reason='the return annotation does not name the output type T of GraphWorkflowSpec[T]',
        )
    return DeclaredOutput(output_type=arguments[0])


def builder_output_ok_type(builder: GraphWorkflowBuilder[..., Any]) -> Any | None:
    """The declared output type of ``builder``, or None when it is not
    declared (``OutputNotDeclared``). Pure apart from the name lookup."""
    match builder_output_declaration(builder):
        case DeclaredOutput(output_type=output_type):
            return _normalize_resolved_ok_type(output_type)
        case OutputNotDeclared():
            return None
        case _ as unreachable:
            assert_never(unreachable)


def resolve_source_ok_type(
    app: Any | None,
    task_name: str,
    *,
    child_builder_name: str | None = None,
) -> Any | None:
    """Resolve the source OkT for a persisted node — unambiguously.

    The caller supplies the source kind, so resolution never guesses
    across namespaces:

    - ``child_builder_name`` given: the source is a ``GraphWorkflowNode``;
      the output type is the one that the builder registered on ``app``
      under that name declares. ``task_name`` is ignored on this path.
    - ``child_builder_name`` is ``None``: the source is a ``TaskNode``;
      resolve via the task registry (``app.tasks[task_name].task_ok_type``).

    Returns ``None`` when ``app`` is ``None``, the source is not registered
    in the relevant registry, or it declares no output type.
    """
    from horsies.core.workflows.registry import BuilderFound, BuilderNotRegistered, find_builder

    if app is None:
        return None
    if child_builder_name is not None:
        match find_builder(app, child_builder_name):
            case BuilderFound(builder=builder):
                return builder_output_ok_type(builder)
            case BuilderNotRegistered():
                return None
            case _ as unreachable:
                assert_never(unreachable)
    source_task = app.tasks.get(task_name)
    if source_task is None:
        return None
    return _normalize_resolved_ok_type(getattr(source_task, 'task_ok_type', None))


def resolve_source_code_type(
    app: Any | None,
    task_name: str,
    *,
    child_builder_name: str | None = None,
) -> CustomCodeType:
    """The custom code type of the source of a persisted node. Pure apart
    from the registry lookup.

    A TaskNode source has the code type of its registered task
    (``task_code_type``): ``EnumCodes(E)`` for a task that returns
    ``TaskError[E]``. A GraphWorkflowNode source (``child_builder_name``
    given), a task that this process does not register, and a task that
    returns ``TaskError`` give ``TextCodes()``: a child run holds the
    codes of many tasks, and an unknown task has no declared ``Enum``.
    """
    from horsies.core.models.tasks import EnumCodes, TextCodes

    if child_builder_name is not None or app is None:
        return TextCodes()
    source_task = app.tasks.get(task_name)
    match getattr(source_task, 'task_code_type', None):
        case EnumCodes() as enum_codes:
            return enum_codes
        case _:
            return TextCodes()


def _resolve_source_node_ok_type(node: TaskNode[Any, Any] | GraphWorkflowNode[Any]) -> Any | None:
    """Resolve output ok-type for TaskNode/GraphWorkflowNode source used in args_from."""
    match node:
        case TaskNode():
            return _resolve_task_fn_ok_type(node.function)
        case GraphWorkflowNode():
            return builder_output_ok_type(node.builder)
        case _ as unreachable:
            assert_never(unreachable)


def validate_builder_output_match(
    builder: GraphWorkflowBuilder[..., Any],
    spec: GraphWorkflowSpec[Any],
) -> None:
    """Check that the output of ``spec`` has the type that ``builder`` declares.

    The declared type is the ``T`` of the return annotation
    ``GraphWorkflowSpec[T]`` of the builder function. Pure apart from the
    name lookup of the annotations.

    Outcomes:
        - returns: the output matches; or ``spec`` has an output and either
          side is unresolvable or ``Any``.
        - raises ``GraphWorkflowValidationError`` (HRS-025): ``spec`` has no
          output and the builder does not declare ``GraphWorkflowSpec[NoGraphOutput]``
          (an undeclared type and ``Any`` are refused too); or both sides
          resolve and do not match.
    """
    declaration = builder_output_declaration(builder)
    if spec.output is None:
        match declaration:
            case DeclaredOutput(output_type=declared) if declared is NoGraphOutput:
                return
            case DeclaredOutput(output_type=declared):
                declared_text = f'GraphWorkflowSpec[{_format_type_name(declared)}]'
            case OutputNotDeclared(reason=reason):
                declared_text = f'no output type ({reason})'
            case _ as unreachable:
                assert_never(unreachable)
        raise GraphWorkflowValidationError(
            code=HorsiesErrorCode.GRAPH_OUTPUT_TYPE_MISMATCH,
            message=(
                f"graph workflow builder '{builder.name}' declares {declared_text} "
                'but its spec has no output'
            ),
            notes=[
                f'declared: {declared_text}',
                'actual output type: NoGraphOutput',
            ],
            help_text=(
                'pass output= a node that produces the declared type, or '
                'declare -> GraphWorkflowSpec[NoGraphOutput] for a graph with '
                'no output'
            ),
        )

    match declaration:
        case DeclaredOutput(output_type=declared):
            declared_ok = _normalize_resolved_ok_type(declared)
        case OutputNotDeclared():
            return
        case _ as unreachable:
            assert_never(unreachable)
    if declared_ok is None or declared_ok is Any:
        return

    actual_ok = _resolve_source_node_ok_type(spec.output)
    if actual_ok is None or actual_ok is Any:
        return

    if not _is_ok_type_compatible(actual_ok, declared_ok):
        raise GraphWorkflowValidationError(
            code=HorsiesErrorCode.GRAPH_OUTPUT_TYPE_MISMATCH,
            message=(
                f"graph workflow builder '{builder.name}' declares GraphWorkflowSpec"
                f'[{_format_type_name(declared_ok)}] but its output produces '
                f'{_format_type_name(actual_ok)}'
            ),
            notes=[
                f'declared output type: {_format_type_name(declared_ok)}',
                f'actual output type: {_format_type_name(actual_ok)}',
            ],
            help_text=(
                'change the return annotation to the output type, or pass '
                'output= a node that produces the declared type'
            ),
        )


def _format_type_name(annotation: Any | None) -> str:
    """Stable display for type annotations in validation notes."""
    if annotation is None:
        return 'unknown'
    if annotation is Any:
        return 'Any'
    if annotation is type(None):
        return 'None'
    # Plain classes: use qualname (e.g. 'AggregatedReport' not '<class ...>')
    if isinstance(annotation, type):
        return annotation.__qualname__
    # Generic aliases, unions, etc.: repr is fine
    return repr(annotation)


def _without_annotated(annotation: Any) -> Any:
    """Return `annotation` with `Annotated` removed at every depth.

    `get_type_hints` removes it at every depth, so a small function holds the
    annotation for it. An annotation that does not resolve, such as an
    unresolved forward reference, is returned as it is: the compare then
    refuses it, as it does for any unknown type.
    """

    def holder() -> None: ...

    holder.__annotations__ = {'return': annotation}
    try:
        return get_type_hints(holder)['return']
    except (NameError, TypeError):
        return annotation


def _is_ok_type_compatible(source_ok: Any, expected_ok: Any) -> bool:
    """
    Return True if the ok type of a source outcome can be injected into the expected type.

    This compares types only. `Annotated` metadata is removed from both sides,
    at every depth. A constraint on the target is enforced on the value at run
    time, see `conform_to_target`.

    Rules:
      - Any on either side is treated as compatible
      - Exact match is compatible
      - source subclass of expected is compatible for concrete classes, but
        bool is not compatible with int: strict validation refuses it
      - Union expected accepts if any branch is compatible
      - Union source is compatible only if all branches are compatible
    """
    return _plain_types_compatible(
        _without_annotated(source_ok),
        _without_annotated(expected_ok),
    )


def _plain_types_compatible(source_ok: Any, expected_ok: Any) -> bool:
    """`_is_ok_type_compatible` on types that hold no `Annotated`."""
    if source_ok is Any or expected_ok is Any:
        return True
    if source_ok == expected_ok:
        return True

    expected_origin = get_origin(expected_ok)
    if expected_origin in (Union, UnionType):
        return any(
            _plain_types_compatible(source_ok, branch)
            for branch in get_args(expected_ok)
        )

    source_origin = get_origin(source_ok)
    if source_origin in (Union, UnionType):
        return all(
            _plain_types_compatible(branch, expected_ok)
            for branch in get_args(source_ok)
        )

    if source_ok is bool and expected_ok is int:
        return False

    if isinstance(source_ok, type) and isinstance(expected_ok, type):
        try:
            return issubclass(source_ok, expected_ok)
        except TypeError:
            return False

    return False
