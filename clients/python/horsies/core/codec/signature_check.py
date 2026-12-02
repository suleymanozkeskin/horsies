"""Strict signature validator for @app.task and app.check().

Enforces the closed allow list from `ignored-content/design/strict-serde.md` §2
on every task signature parameter and return annotation. Fails at task
registration time — loud, recoverable in seconds — instead of at runtime.

Phase 1a deliverable: validator only; no wiring into the @app.task decorator
yet. Phase 1c attaches it to `create_task_wrapper`.
"""

from __future__ import annotations

import collections.abc
import dataclasses
import datetime
import decimal
import enum
import inspect
import math
import pathlib
import types
import uuid
from typing import (
    Annotated,
    Any,
    Callable,
    Literal,
    TypeVar,
    Union,
    Unpack,
    assert_never,
    cast,
    get_args,
    get_origin,
    get_type_hints,
    is_typeddict,
)

from pydantic import BaseModel
from pydantic.fields import FieldInfo

from horsies.core.codec.json_value import JsonValue
from horsies.core.codec.kwargs import (
    NoRuntimeParameter,
    TakesRuntime,
    is_engine_filled,
    resolve_build_with_hints,
    runtime_parameter_of,
)
from horsies.core.codec.typed import dataclass_wire_fields
from horsies.core.codec.wire_shape import (
    parameter_default_refusal,
    shape_refusals,
)
from horsies.core.models.outcome import TaskOutcome
from horsies.core.models.tasks import NotATaskErrorType, TaskError, custom_code_type_of
from horsies.core.task_runtime import TaskRuntime
from horsies.core.models.workflow.no_output import NoWorkflowOutput
from horsies.core.models.workflow.context import (
    SubWorkflowSummary,
    WorkflowContext,
    WorkflowMetadata,
)
from horsies.core.types.result import (
    Err,
    NotAResultAnnotation,
    Ok,
    ResultTypeArguments,
    result_type_arguments,
)


__all__ = [
    'INTERNAL_CODEC_TYPES',
    'SignatureRefusal',
    'SignatureValidationError',
    'check_build_with_signature',
    'check_task_signature',
]


_DOCS_URL = 'https://suleymanozkeskin.github.io/horsies/internals/serialization/'

_SCHEMA_HOOK = '__get_pydantic_core_schema__'

_UNREADABLE_SERIALIZER_SETTINGS: dict[str, tuple[str, ...]] = {
    'ser_json_temporal': ('seconds', 'milliseconds'),
    'ser_json_timedelta': ('float',),
}
"""The serializer settings of a model or dataclass config, with the values that
write a number for a date, a time or a duration. The strict read-back refuses a
number at those positions, so no value of the type can come back. The default
value of each setting, `'iso8601'`, writes the text that the read accepts."""

INTERNAL_CODEC_TYPES: frozenset[type] = frozenset({
    NoWorkflowOutput,
    TaskError,
    WorkflowContext,
    WorkflowMetadata,
    SubWorkflowSummary,
})

@dataclasses.dataclass(frozen=True)
class SignatureRefusal:
    """One refused position, split for the report that shows it.

    Attributes:
        headline: The subject, the position and the banned type.
        reason: Why the type is refused.
        fix: What to use instead.
    """

    headline: str
    reason: str
    fix: str

    @property
    def help_text(self) -> str:
        """The fix and the page that lists each refused shape."""
        return f'{self.fix}\nsee {_DOCS_URL}'


class SignatureValidationError(Exception):
    """Raised when a task signature contains a banned type.

    Message shape (one error per offending position) names: task, position,
    banned type, why, the documented fix, and a docs URL.

    Attributes:
        detail: The same parts, for a caller that reports them separately.
    """

    def __init__(self, detail: SignatureRefusal) -> None:
        super().__init__(
            f'{detail.headline}\n'
            f'        {detail.reason}\n'
            f'        Fix: {detail.fix}\n'
            f'        See: {_DOCS_URL}',
        )
        self.detail = detail


@dataclasses.dataclass(frozen=True)
class _Rejection:
    """Structured rejection raised by classifier walks."""

    banned: str
    reason: str
    fix: str


class _RejectedError(Exception):
    """Internal signal; converted to SignatureValidationError at entry."""

    def __init__(self, rejection: _Rejection) -> None:
        self.rejection = rejection
        super().__init__(rejection.reason)


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


def check_task_signature(
    function: Callable[..., Any],
    *,
    task_name: str,
) -> None:
    """Validate that `function`'s signature uses only allow-list types.

    Args:
        function: Task function being registered. Pre-decoration is not handled
            here — `create_task_wrapper` already rejects pre-decorated fns.
        task_name: Registered name; used in error messages.

    The first parameter may take the `TaskRuntime` of the run: positional,
    annotated exactly `TaskRuntime`, with no default. The worker passes it on
    each run, so it is not part of the wire contract and the keyword-only
    rule does not apply to it. `TaskRuntime` in any other place is refused.

    Raises:
        SignatureValidationError: with task, position, banned type, fix,
            docs URL. Fails fast — one error per call; further positions
            are not inspected after the first rejection.
    """
    hints = get_type_hints(function, include_extras=True)
    sig = inspect.signature(function)
    runtime = runtime_parameter_of(sig, hints)

    for param_name, param in sig.parameters.items():
        match runtime:
            case TakesRuntime(name=runtime_name) if runtime_name == param_name:
                _check_runtime_default(param, task_name=task_name)
                continue
            case TakesRuntime() | NoRuntimeParameter():
                pass
            case _ as unreachable:
                assert_never(unreachable)
        # Variadic and positional-only params rejected for v1.
        # Strict-serde rejects positional args at every producer; only
        # kwargs reach the wire. A positional-only param (`def f(x, /)`)
        # would register cleanly but could never be invoked through the
        # queue, since `encode_kwargs_read_back` binds against named parameters
        # only. `**kwargs` defeats producer-side signature binding for
        # the same reason — every wire kwarg name must correspond to a
        # declared parameter, with no catch-all.
        if param.kind is inspect.Parameter.VAR_POSITIONAL:
            raise SignatureValidationError(_refusal(
                task_name=task_name,
                position=f"parameter '*{param_name}'",
                banned='*args (VAR_POSITIONAL)',
                reason='variadic positional params have no wire support in v1',
                fix='accept named kwargs only: `def f(items: list[T]) -> ...`',
            ))
        if param.kind is inspect.Parameter.VAR_KEYWORD:
            raise SignatureValidationError(_refusal(
                task_name=task_name,
                position=f"parameter '**{param_name}'",
                banned='**kwargs (VAR_KEYWORD)',
                reason='catch-all kwargs defeat producer-side signature binding',
                fix='declare each accepted kwarg as a named parameter',
            ))
        if param.kind in (
            inspect.Parameter.POSITIONAL_ONLY,
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
        ) and _mentions_task_runtime(hints.get(param_name)):
            raise SignatureValidationError(_runtime_place_refusal(
                task_name=task_name,
                param_name=param_name,
                annot=hints.get(param_name),
            ))
        if param.kind is inspect.Parameter.POSITIONAL_ONLY:
            raise SignatureValidationError(_refusal(
                task_name=task_name,
                position=f"parameter '{param_name}' (positional-only)",
                banned='positional-only parameter (`def f(x, /)`)',
                reason='strict-serde rejects positional args; positional-only params cannot be bound by keyword',
                fix=(
                    'remove the `/` from the signature so the parameter is '
                    'keyword-bindable; only a first parameter '
                    '`runtime: TaskRuntime` comes before the `*`'
                ),
            ))
        if param.kind is inspect.Parameter.POSITIONAL_OR_KEYWORD:
            raise SignatureValidationError(_refusal(
                task_name=task_name,
                position=f"parameter '{param_name}'",
                banned='positionally-bindable parameter',
                reason='task parameters must be keyword-only; the queue transmits arguments by name and rejects positional args at send time',
                fix=(
                    "add a bare `*,` before the first parameter so every "
                    "parameter is keyword-only: "
                    "`def f(*, x: YourType) -> ...`; only a first parameter "
                    "`runtime: TaskRuntime` comes before the `*`"
                ),
            ))

        annot = hints.get(param_name)
        if annot is None:
            # Reject missing annotations here. The earlier "deferred to an
            # existing TASK_PARAM_NO_TYPE check" comment was wrong — that
            # error code does not exist (errors.py defines TASK_NO_RETURN_TYPE
            # only). Without this gate, untyped params (incl. `*args` /
            # `**kwargs`) silently passed the strict validator.
            raise SignatureValidationError(_refusal(
                task_name=task_name,
                position=f"parameter '{param_name}'",
                banned='<no annotation>',
                reason='parameter has no type annotation',
                fix=(
                    f"add an explicit type annotation: "
                    f"`{param_name}: YourType` "
                    f"(use `JsonValue` for raw JSON)"
                ),
            ))

        try:
            _check_parameter(param_name, annot, param.default)
        except _RejectedError as err:
            raise SignatureValidationError(_refusal(
                task_name=task_name,
                position=f"parameter '{param_name}'",
                banned=err.rejection.banned,
                reason=err.rejection.reason,
                fix=err.rejection.fix,
            )) from None

    return_hint = hints.get('return')
    if return_hint is None:
        # Existing TASK_NO_RETURN_TYPE check (HRS-100, raised by
        # `create_task_wrapper`) covers this.
        return
    _validate_return_annotation(return_hint, task_name=task_name)


def check_build_with_signature(workflow_def: Any, *, workflow_name: str) -> None:
    """Hold the `build_with` of a `SubWorkflowNode` target to the task rules.

    The kwargs of a `SubWorkflowNode` are stored and read back, so they cross the
    wire like task kwargs. A top-level `build_with` crosses no wire, so a
    non-JSON parameter is valid there and this does not run on it.

    It checks types. `cls` and `app` are supplied by the engine, `*args` and
    `**params` take nothing from a node, and a parameter may be positional or
    keyword, because the engine binds it by keyword.

    Args:
        workflow_def: The child `WorkflowDefinition` class.
        workflow_name: The name for the refusal text.

    Raises:
        SignatureValidationError: a parameter uses a banned type, or the hints do
            not resolve.
    """
    match resolve_build_with_hints(workflow_def):
        case Err(err_value=cause):
            raise SignatureValidationError(_refusal(
                task_name=workflow_name,
                position='build_with signature',
                banned='a name that does not resolve',
                reason=f'its hints do not resolve, so no kwarg can be checked: {cause}',
                fix='import the name at run time, not under TYPE_CHECKING',
                subject='subworkflow',
            ))
        case Ok(ok_value=(hints, sig)):
            # `WorkflowDefinition` always calls the function as
            # `original_fn(klass, app, ...)`, so the first two parameters are
            # the engine's, and their names are free.
            for name in list(sig.parameters)[2:]:
                parameter = sig.parameters[name]
                if parameter.kind in (
                    inspect.Parameter.VAR_POSITIONAL,
                    inspect.Parameter.VAR_KEYWORD,
                ):
                    continue
                annot = hints.get(name)
                if annot is None:
                    continue
                try:
                    _check_parameter(name, annot, parameter.default)
                except _RejectedError as err:
                    raise SignatureValidationError(_refusal(
                        task_name=workflow_name,
                        position=f"build_with parameter '{name}'",
                        banned=err.rejection.banned,
                        reason=err.rejection.reason,
                        fix=err.rejection.fix,
                        subject='subworkflow',
                    )) from None
        case _ as unreachable:
            assert_never(unreachable)


_RUNTIME_FIX: str = (
    'declare it as the first parameter, before the `*`, annotated exactly '
    '`TaskRuntime` and with no default: '
    '`def f(runtime: TaskRuntime, *, x: YourType) -> ...`'
)
"""The one form of the runtime parameter, for each refusal of another form."""

_RUNTIME_HINT_DEPTH_BOUND: int = 32
"""The deepest nesting of a hint that the runtime search walks. A deeper hint
is not searched further; the allow-list walk refuses it on its own terms."""


def _check_runtime_default(param: inspect.Parameter, *, task_name: str) -> None:
    """Refuse a default on the parameter that takes the `TaskRuntime`.

    The worker passes the runtime on each run, so a default is never used by
    a worker, and a direct call with no runtime would run with no fencing
    token.

    Raises:
        SignatureValidationError: the parameter has a default.
    """
    if param.default is inspect.Parameter.empty:
        return
    raise SignatureValidationError(_refusal(
        task_name=task_name,
        position=f"parameter '{param.name}'",
        banned=f'TaskRuntime with a default of type {type(param.default).__name__}',
        reason='the worker passes the TaskRuntime on each run; the parameter takes no default',
        fix=f'remove the default; a test passes `TaskRuntime.for_test(...)`. {_RUNTIME_FIX}',
    ))


def _mentions_task_runtime(annot: object, depth: int = 0) -> bool:
    """Whether `annot` is `TaskRuntime` or holds it in its type arguments
    (for example `TaskRuntime | None`). Pure."""
    if annot is TaskRuntime:
        return True
    if depth >= _RUNTIME_HINT_DEPTH_BOUND:
        return False
    return any(_mentions_task_runtime(arg, depth + 1) for arg in get_args(annot))


def _runtime_place_refusal(
    *,
    task_name: str,
    param_name: str,
    annot: object,
) -> SignatureRefusal:
    """The refusal of a positional parameter that names `TaskRuntime` in a
    form other than the first parameter annotated exactly `TaskRuntime`."""
    return _refusal(
        task_name=task_name,
        position=f"parameter '{param_name}'",
        banned=f'TaskRuntime parameter of the form {annot!r}',
        reason=(
            'the worker passes the TaskRuntime to the first parameter only, '
            'and a run always has one, so the annotation is exactly '
            '`TaskRuntime`'
        ),
        fix=_RUNTIME_FIX,
    )


def _check_parameter(name: str, annot: object, default: object) -> None:
    """Apply the allow-list, the wire shape and the default rule to one parameter."""
    slot = _outcome_slot(annot)
    if slot is not None:
        _check_outcome_args(slot)
        ok_type = get_args(slot)[0]
        _classify(ok_type, json_value_allowed_position=True)
        _reject_wire_shape(ok_type)
        if default is not inspect.Parameter.empty and default is not None:
            raise _RejectedError(_Rejection(
                banned=f'default of type {type(default).__name__}',
                reason='only the engine fills this parameter, so its default must be None',
                fix='remove the default, or write `= None`',
            ))
        return
    _classify(annot, json_value_allowed_position=True)
    if is_engine_filled(name, annot):
        return
    _reject_wire_shape(annot)
    if default is inspect.Parameter.empty:
        return
    refusal = parameter_default_refusal(annot, default)
    if refusal is not None:
        raise _RejectedError(_Rejection(
            banned=refusal.subject,
            reason=refusal.reason,
            fix=refusal.fix,
        ))


def _outcome_slot(annot: object) -> object | None:
    """Return the `TaskOutcome[T, E]` of an `args_from` slot, or None.

    A slot is `TaskOutcome[T, E]` or `TaskOutcome[T, E] | None`, also in
    `Annotated`. The engine fills it with the outcome of the source, so it
    fits nowhere else.
    """
    if get_origin(annot) is Annotated:
        annot = get_args(annot)[0]
    if get_origin(annot) is TaskOutcome:
        return annot
    if get_origin(annot) is Union or get_origin(annot) is types.UnionType:
        members = [item for item in get_args(annot) if item is not type(None)]
        if len(members) == 1 and get_origin(members[0]) is TaskOutcome:
            return cast(object, members[0])
    return None


def _check_outcome_args(slot: object) -> None:
    args = get_args(slot)
    if len(args) != 2:
        raise _RejectedError(_Rejection(
            banned=repr(slot),
            reason='TaskOutcome must have exactly 2 type parameters',
            fix='use TaskOutcome[YourType, TaskError]',
        ))
    if isinstance(custom_code_type_of(args[1]), NotATaskErrorType):
        raise _RejectedError(_Rejection(
            banned=f'TaskOutcome[..., {args[1]!r}]',
            reason=(
                'TaskOutcome error parameter must be TaskError or '
                f'TaskError[YourCodeEnum], got {args[1]!r}'
            ),
            fix='use TaskOutcome[YourType, TaskError]',
        ))


def _reject_wire_shape(annot: object) -> None:
    """Raise on the first refusal of the definition check."""
    refusals = shape_refusals(annot, internal_types=INTERNAL_CODEC_TYPES)
    if refusals:
        first = refusals[0]
        raise _RejectedError(_Rejection(
            banned=first.subject,
            reason=first.reason,
            fix=first.fix,
        ))


def _reject_schema_hook(item: object) -> None:
    """Refuse an object that writes its own core schema.

    A hook replaces the node of the type, so no schema rule can see what it does:
    it could accept a str as an int. This reads the hook as pydantic reads it, on
    the object, and judges the owner. A hook from pydantic is a known form, and a
    library type in `INTERNAL_CODEC_TYPES` keeps its own.
    """
    if isinstance(item, type) and item in INTERNAL_CODEC_TYPES:
        return
    hook = getattr(item, _SCHEMA_HOOK, None)
    if hook is None:
        return
    module = getattr(hook, '__module__', None) or getattr(
        getattr(hook, '__func__', None), '__module__', '',
    )
    if str(module).split('.')[0] == 'pydantic':
        return
    raise _RejectedError(_Rejection(
        banned=f'{_SCHEMA_HOOK} of {getattr(item, "__name__", type(item).__name__)}',
        reason='a schema hook replaces the check of the declared type',
        fix='use a type from the allow list, or AfterValidator and BeforeValidator',
    ))


def _validate_return_annotation(
    annot: object,
    *,
    task_name: str,
) -> None:
    """Return must be `Result[OkT, TaskError]`. ErrT enforced; OkT walked."""
    match result_type_arguments(annot):
        case NotAResultAnnotation():
            raise SignatureValidationError(_refusal(
                task_name=task_name,
                position='return type',
                banned=repr(annot),
                reason='task return type must be Result[OkT, TaskError]',
                fix='change return type to `-> Result[YourType, TaskError]`',
            ))
        case ResultTypeArguments(ok_type=ok_type, err_type=err_type):
            pass
        case _ as unreachable:
            assert_never(unreachable)
    if isinstance(custom_code_type_of(err_type), NotATaskErrorType):
        raise SignatureValidationError(_refusal(
            task_name=task_name,
            position='return type',
            banned=f'Result[..., {err_type!r}]',
            reason=(
                'Result error parameter must be TaskError or '
                f'TaskError[YourCodeEnum], got {err_type!r}'
            ),
            fix='change return type to `-> Result[YourType, TaskError]`',
        ))
    try:
        _classify(ok_type, json_value_allowed_position=True)
        _reject_wire_shape(ok_type)
    except _RejectedError as err:
        raise SignatureValidationError(_refusal(
            task_name=task_name,
            position='return Result ok slot',
            banned=err.rejection.banned,
            reason=err.rejection.reason,
            fix=err.rejection.fix,
        )) from None


# ---------------------------------------------------------------------------
# Classifier
# ---------------------------------------------------------------------------


def _classify(
    annot: object,
    *,
    json_value_allowed_position: bool,
    visited: frozenset[type] = frozenset(),
) -> None:
    """Classify `annot` per §2; raise `_RejectedError` if banned.

    Args:
        annot: The annotation to classify.
        json_value_allowed_position: True at task boundary positions (param,
            return ok slot) and inside BaseModel/dataclass fields. False
            when classifying generic parameters of a user type — JsonValue
            is rejected there.
        visited: BaseModel / dataclass classes already in the active walk
            path. Used by `_walk_model_fields` / `_walk_dataclass_fields`
            to break recursive-model cycles (e.g. `class Node: child: Node`)
            instead of blowing the Python stack at @app.task time.
    """
    _reject_schema_hook(annot)

    if annot is JsonValue:
        if not json_value_allowed_position:
            raise _RejectedError(_Rejection(
                banned='JsonValue',
                reason='JsonValue may not appear as a generic parameter of a user type',
                fix='use JsonValue only at task boundary positions or inside BaseModel/dataclass fields',
            ))
        return

    if annot is type(None):
        return

    if annot is bool or annot is int or annot is float or annot is str:
        return

    if (
        annot is datetime.datetime
        or annot is datetime.date
        or annot is datetime.time
    ):
        return

    if annot is uuid.UUID:
        return

    if annot is decimal.Decimal:
        return

    if annot is bytes:
        raise _RejectedError(_Rejection(
            banned='bytes',
            reason='bytes round-trip is unsafe (encode/decode are not inverses through JSON)',
            fix='wrap a model with explicit base64-encoded fields, or pass str',
        ))

    if annot is Any:
        raise _RejectedError(_Rejection(
            banned='Any',
            reason='Any is not a concrete type',
            fix='use a concrete type, or `JsonValue` for raw JSON data',
        ))

    if annot is object:
        raise _RejectedError(_Rejection(
            banned='object',
            reason='object is not a concrete type',
            fix='use a concrete type, or `JsonValue` for raw JSON data',
        ))

    if isinstance(annot, TypeVar):
        raise _RejectedError(_Rejection(
            banned=f'TypeVar {annot!r}',
            reason='TypeVar has no concrete type for the decoder',
            fix='define a wrapper task per concrete instantiation',
        ))

    if annot is TaskRuntime:
        raise _RejectedError(_Rejection(
            banned='TaskRuntime',
            reason=(
                'TaskRuntime is not a wire type: the worker passes it to the '
                'first parameter of a task on each run'
            ),
            fix=_RUNTIME_FIX,
        ))

    # Class-based checks (use isinstance for issubclass safety).
    if isinstance(annot, type):
        annot_cls: type[Any] = annot
        if annot_cls in INTERNAL_CODEC_TYPES:
            return

        if issubclass(annot_cls, enum.Enum):
            # Member values must be JSON-native scalars: anything else
            # encodes through mode='json' coercion (tuple → list, ...) and
            # then fails enum-by-value decode on the consumer — exactly the
            # deferred runtime failure this validator exists to prevent.
            for member in annot_cls:
                value = member.value
                # bool is an int subclass and is fine; non-finite floats are
                # not JSON-native (the codec encodes them to None, so decode
                # can never reconstruct the member by value).
                is_json_native_scalar = isinstance(
                    value, (str, int, float)
                ) and not (
                    isinstance(value, float) and not math.isfinite(value)
                )
                if value is not None and not is_json_native_scalar:
                    raise _RejectedError(_Rejection(
                        banned=(
                            f'Enum {annot_cls.__name__} '
                            f'(member {member.name!r} has value {value!r})'
                        ),
                        reason=(
                            'enum member values must be JSON-native scalars '
                            '(str/int/finite float/bool/None) to round-trip '
                            'by value'
                        ),
                        fix='use str or int member values',
                    ))
            return

        if is_typeddict(annot_cls):
            raise _RejectedError(_Rejection(
                banned=f'TypedDict {annot_cls.__name__}',
                reason='TypedDict is runtime-weak (just a dict at runtime)',
                fix='use a Pydantic BaseModel or @dataclass for structured fields',
            ))

        if annot_cls is BaseModel:
            raise _RejectedError(_Rejection(
                banned='BaseModel (bare)',
                reason='bare BaseModel has no schema to validate against',
                fix='use a concrete BaseModel subclass',
            ))

        if issubclass(annot_cls, BaseModel):
            # Pydantic v2 generics: `Box[int]` is itself a ModelMetaclass
            # instance, so it hits this branch (not the tail generic-alias
            # branch). Pull the substituted args via Pydantic's metadata
            # and classify each at non-boundary position, so §3's
            # "JsonValue may not appear as a generic parameter of a user
            # type" still fires — otherwise the substituted field annotation
            # would reach `_walk_model_fields` already concretized to
            # JsonValue (boundary position) and get silently accepted.
            #
            # Defense-in-depth: even if a future Pydantic resolves the
            # alias to its underlying `None | bool | ... | list[JsonValue]
            # | dict[str, JsonValue]` union, that union still descends
            # into `_classify_union` at non-boundary position and lands
            # on "mixed union types are rejected" (the union has a non-
            # primitive member). Probe verified both rejection paths.
            generic_meta = getattr(annot_cls, '__pydantic_generic_metadata__', None)
            if generic_meta is not None:
                for arg in generic_meta.get('args', ()):
                    _classify(
                        arg,
                        json_value_allowed_position=False,
                        visited=visited,
                    )
            _walk_model_fields(annot_cls, visited=visited)
            return

        if dataclasses.is_dataclass(annot_cls):
            _walk_dataclass_fields(annot_cls, visited=visited)
            return

        if issubclass(annot_cls, pathlib.PurePath):
            raise _RejectedError(_Rejection(
                banned=annot_cls.__name__,
                reason="pathlib paths are filesystem-local; semantics don't survive process boundaries",
                fix='pass str and convert at the boundary if path semantics matter',
            ))

        if annot_cls is list or annot_cls is dict or annot_cls is tuple:
            raise _RejectedError(_Rejection(
                banned=f'bare {annot_cls.__name__}',
                reason="unparameterized containers don't tell the decoder what's inside",
                fix=f'use {annot_cls.__name__}[T] with a concrete element type',
            ))

        if annot_cls is set or annot_cls is frozenset:
            raise _RejectedError(_Rejection(
                banned=annot_cls.__name__,
                reason="JSON arrays don't preserve set semantics (order, uniqueness)",
                fix='use list[T] and convert at the boundary if set membership matters',
            ))

    origin = get_origin(annot)
    args = get_args(annot)

    # `_check_parameter` takes a whole TaskOutcome. Below that, only the
    # engine could fill it, and it does not.
    if origin is TaskOutcome:
        raise _RejectedError(_Rejection(
            banned=repr(cast(object, annot)),
            reason='TaskOutcome fits only as a whole parameter, or with `| None`',
            fix='declare the parameter as TaskOutcome[YourType, TaskError]',
        ))

    # Annotated[T, meta...]
    if origin is not None and hasattr(cast(object, annot), '__metadata__'):
        underlying = args[0]
        metadata = args[1:]
        for item in metadata:
            _reject_schema_hook(item)
        underlying_origin = get_origin(underlying)
        if underlying_origin is Union or underlying_origin is types.UnionType:
            discriminator = _find_discriminator(metadata)
            if discriminator is not None:
                for branch in get_args(underlying):
                    _classify(
                        branch,
                        json_value_allowed_position=False,
                        visited=visited,
                    )
                return
            _classify_union(
                get_args(underlying),
                json_value_allowed_position=json_value_allowed_position,
                visited=visited,
            )
            return
        _classify(
            underlying,
            json_value_allowed_position=json_value_allowed_position,
            visited=visited,
        )
        return

    if origin is Literal:
        for member in args:
            if member is None:
                continue
            if isinstance(member, (bool, int, str)):
                continue
            if isinstance(member, enum.Enum):
                continue
            raise _RejectedError(_Rejection(
                banned=f'Literal member {member!r}',
                reason=f'Literal member {member!r} is not a primitive or Enum',
                fix='Literal members must be None, bool, int, str, or Enum members',
            ))
        return

    if origin is list:
        if not args:
            raise _RejectedError(_Rejection(
                banned='bare list',
                reason='unparameterized list is rejected',
                fix='use list[T] with a concrete element type',
            ))
        for arg in args:
            _classify(
                arg,
                json_value_allowed_position=json_value_allowed_position,
                visited=visited,
            )
        return

    if origin is dict:
        if len(args) != 2:
            raise _RejectedError(_Rejection(
                banned='bare dict',
                reason='unparameterized dict is rejected',
                fix='use dict[str, V] with a concrete value type',
            ))
        key_t, val_t = args
        if key_t is not str:
            raise _RejectedError(_Rejection(
                banned=f'dict[{key_t!r}, _]',
                reason=f'dict key type must be str, got {key_t!r}',
                fix='JSON requires string keys; use dict[str, V]',
            ))
        _classify(
            val_t,
            json_value_allowed_position=json_value_allowed_position,
            visited=visited,
        )
        return

    if origin is tuple:
        if not args:
            raise _RejectedError(_Rejection(
                banned='bare tuple',
                reason='unparameterized tuple is rejected',
                fix='use tuple[T, ...] or tuple[T1, T2, ...] with concrete element types',
            ))
        for arg in args:
            if arg is Ellipsis:
                continue
            if _is_unpacked_tuple_item(arg):
                raise _RejectedError(_Rejection(
                    banned=f'unpacked item {arg!r} inside a tuple',
                    reason=(
                        'pydantic stores an unpacked `*tuple[...]` item as a '
                        'nested array (`[1, [true, false]]`), not as the flat '
                        'array of a tuple with a rest item'
                    ),
                    fix=(
                        'use tuple[T, ...] or tuple[T1, T2, ...]; '
                        'for a fixed head and a variable tail, use a '
                        'dataclass or BaseModel with a tuple[T, ...] field'
                    ),
                ))
            _classify(
                arg,
                json_value_allowed_position=json_value_allowed_position,
                visited=visited,
            )
        return

    if origin is Union or origin is types.UnionType:
        _classify_union(
            args,
            json_value_allowed_position=json_value_allowed_position,
            visited=visited,
        )
        return

    if origin is set or origin is frozenset:
        raise _RejectedError(_Rejection(
            banned=f'{cast(type, origin).__name__}[...]',
            reason="JSON arrays don't preserve set semantics",
            fix='use list[T] and convert at the boundary',
        ))

    if origin is cast(object, collections.abc.Callable):
        raise _RejectedError(_Rejection(
            banned='Callable',
            reason='callables are not serializable as data',
            fix='refactor the task to take serializable inputs',
        ))

    # Generic BaseModel: MyGeneric[int] etc.
    #
    # Pydantic v2 creates a concrete subclass for each parameterization
    # (so `Box[int]` is itself a ModelMetaclass instance and is usually
    # caught by the `isinstance(annot, type)` branch above). This tail
    # branch handles edge cases where `annot` isn't recognized as a type
    # but `get_origin(annot)` still returns a BaseModel subclass.
    #
    # Walk via the *parameterized* form (`annot` would have resolved
    # field annotations if reachable here) — but `_walk_model_fields`
    # uses `model_cls.model_fields[...].annotation`, which Pydantic
    # resolves under generic substitution, so passing `origin` works
    # for the unparameterized walk path and never sees raw TypeVars.
    if origin is not None and isinstance(origin, type) and issubclass(origin, BaseModel):
        for arg in args:
            _classify(arg, json_value_allowed_position=False, visited=visited)
        target = annot if isinstance(annot, type) and issubclass(annot, BaseModel) else origin
        _walk_model_fields(target, visited=visited)
        return

    raise _RejectedError(_Rejection(
        banned=repr(cast(object, annot)),
        reason='unrecognized type',
        fix='use a type from the allow list (primitives, datetime, BaseModel/dataclass, parameterized containers, JsonValue, ...) — see strict-serde docs',
    ))


def _classify_union(
    args: tuple[object, ...],
    *,
    json_value_allowed_position: bool,
    visited: frozenset[type] = frozenset(),
) -> None:
    """Apply the syntactic union rules from §2."""
    non_none = [a for a in args if a is not type(None)]

    if not non_none:
        return

    if len(non_none) == 1:
        _classify(
            non_none[0],
            json_value_allowed_position=json_value_allowed_position,
            visited=visited,
        )
        return

    all_primitives = all(
        a is bool or a is int or a is float or a is str
        for a in non_none
    )
    if all_primitives:
        return

    has_model_or_dataclass = any(
        (isinstance(a, type) and issubclass(a, BaseModel))
        or (isinstance(a, type) and dataclasses.is_dataclass(a))
        for a in non_none
    )
    if has_model_or_dataclass:
        raise _RejectedError(_Rejection(
            banned=f'Union {tuple(non_none)!r}',
            reason='BaseModel/dataclass unions require a discriminator',
            fix="use Annotated[Union[...], Field(discriminator='your_tag_field')]",
        ))

    raise _RejectedError(_Rejection(
        banned=f'Union {tuple(non_none)!r}',
        reason='mixed union types are rejected',
        fix='union members must be drawn from {None, bool, int, float, str}, or use a discriminated union',
    ))


# ---------------------------------------------------------------------------
# Recursive walks
# ---------------------------------------------------------------------------


def _walk_model_fields(
    model_cls: type[BaseModel],
    *,
    visited: frozenset[type] = frozenset(),
) -> None:
    """Recurse into a BaseModel subclass's field annotations.

    Skips walks for `INTERNAL_CODEC_TYPES` members (they have hand-maintained
    schemas that legitimately use Any).

    Uses `model_cls.model_fields[...].annotation` rather than
    `typing.get_type_hints(model_cls)` so that Pydantic's generic
    substitution is honored — for `Box[int]`, `model_fields['value'].annotation`
    is the concrete `int`, while `get_type_hints` would return the
    unresolved `TypeVar`.

    `visited` breaks cycles on self-referential models (`class Node:
    child: Node`). Without it the walk recurses forever and the
    @app.task decorator surfaces a RecursionError instead of a
    SignatureValidationError.
    """
    if model_cls in INTERNAL_CODEC_TYPES:
        return
    if model_cls in visited:
        return
    next_visited = visited | {model_cls}
    _reject_unreadable_serializer_settings(model_cls, model_cls.model_config)
    for field_name, field_info in model_cls.model_fields.items():
        if field_name.startswith('_'):
            continue
        field_type = field_info.annotation
        if field_type is None:
            continue
        try:
            for item in field_info.metadata:
                _reject_schema_hook(item)
            _classify(
                field_type,
                json_value_allowed_position=True,
                visited=next_visited,
            )
        except _RejectedError as err:
            raise _RejectedError(_Rejection(
                banned=err.rejection.banned,
                reason=f"in BaseModel field '{model_cls.__name__}.{field_name}': {err.rejection.reason}",
                fix=err.rejection.fix,
            )) from None
    for field_name, computed_info in model_cls.model_computed_fields.items():
        try:
            _classify(
                computed_info.return_type,
                json_value_allowed_position=True,
                visited=next_visited,
            )
        except _RejectedError as err:
            raise _RejectedError(_Rejection(
                banned=err.rejection.banned,
                reason=f"in BaseModel computed field '{model_cls.__name__}.{field_name}': {err.rejection.reason}",
                fix=err.rejection.fix,
            )) from None


def _walk_dataclass_fields(
    dc: type,
    *,
    visited: frozenset[type] = frozenset(),
) -> None:
    """Recurse into a dataclass's field annotations.

    `visited` breaks cycles on self-referential dataclasses (same risk as
    BaseModel — without it the walk would blow the Python stack and
    surface a RecursionError at task registration).
    """
    if dc in INTERNAL_CODEC_TYPES:
        return
    if dc in visited:
        return
    next_visited = visited | {dc}
    hints: dict[str, object] = get_type_hints(dc, include_extras=True)
    wire_fields = {field.name for field in dataclass_wire_fields(dc)}
    _reject_unreadable_serializer_settings(
        dc, getattr(dc, '__pydantic_config__', None),
    )
    for field in dataclass_wire_fields(dc):
        if not field.init:
            raise _RejectedError(_Rejection(
                banned=f'{dc.__name__}.{field.name} (init=False)',
                reason=(
                    f"dataclass field '{dc.__name__}.{field.name}' has init=False, "
                    'so it is written to the wire but the constructor of the reader '
                    'does not take it, and the reader gets the default'
                ),
                fix='give the field to the constructor, or compute the value in a property',
            ))
    for field_name, field_type in hints.items():
        # A name with a leading `_` is a real wire field in a dataclass. `fields`
        # leaves out `ClassVar` and `KW_ONLY`, and also `InitVar`, which the walk
        # must keep: an `InitVar` does not cross the wire.
        is_init_var = isinstance(field_type, dataclasses.InitVar)
        if field_name not in wire_fields and not is_init_var:
            continue
        try:
            _classify(
                field_type,
                json_value_allowed_position=True,
                visited=next_visited,
            )
        except _RejectedError as err:
            raise _RejectedError(_Rejection(
                banned=err.rejection.banned,
                reason=f"in dataclass field '{dc.__name__}.{field_name}': {err.rejection.reason}",
                fix=err.rejection.fix,
            )) from None


def _reject_unreadable_serializer_settings(
    owner: type,
    config: object,
) -> None:
    """Refuse a config whose serializer writes a form that the read cannot read.

    `config` is `model_config` of a model, or `__pydantic_config__` of a
    dataclass. A missing config or a setting at its default passes.
    """
    if not isinstance(config, dict):
        return
    settings = cast('dict[str, object]', config)
    for setting, refused_values in _UNREADABLE_SERIALIZER_SETTINGS.items():
        value = settings.get(setting)
        if isinstance(value, str) and value in refused_values:
            raise _RejectedError(_Rejection(
                banned=f"{owner.__name__} config {setting}='{value}'",
                reason=(
                    f"config setting '{setting}' writes a number for a date, a "
                    'time or a duration, and the strict read refuses a number there, '
                    'so no value of this type can be read back'
                ),
                fix=f"remove '{setting}' or set it to 'iso8601'",
            ))


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _is_unpacked_tuple_item(arg: object) -> bool:
    """True when `arg` is `*tuple[...]` or `Unpack[...]` inside a tuple."""
    if get_origin(arg) is Unpack:
        return True
    return getattr(arg, '__unpacked__', False) is True


def _find_discriminator(metadata: tuple[object, ...]) -> str | None:
    """Look up a Pydantic Field(discriminator=...) inside Annotated metadata."""
    for m in metadata:
        if isinstance(m, FieldInfo):
            discriminator = getattr(m, 'discriminator', None)
            if isinstance(discriminator, str):
                return discriminator
    return None


def _refusal(
    *,
    task_name: str,
    position: str,
    banned: str,
    reason: str,
    fix: str,
    subject: str = 'task',
) -> SignatureRefusal:
    """Build the refusal of one position."""
    return SignatureRefusal(
        headline=f"{subject} '{task_name}' {position} uses banned type `{banned}`.",
        reason=reason,
        fix=fix,
    )
