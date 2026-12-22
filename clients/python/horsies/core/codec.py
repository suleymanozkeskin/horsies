"""Strict JSON wire codec, type inspection, and ValueCodec adapter."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import base64
import dataclasses
import enum
import inspect
import json
import math
import types
import typing
import uuid
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Final, Literal, Never, Protocol, TypeIs, cast, get_args, get_origin, runtime_checkable

import horsies._core as _core
from horsies._catalog.defaults import MAX_VALUE_JSON_DEPTH
from horsies._class_markers import error_code_mark_of, error_code_of
from horsies._outcomes import Completed, Err, NodeNotEnded, NotCompleted, Ok
from horsies._reasons import (
    AnyCode,
    BuiltInCode,
    CallName,
    CallerTransactionCode,
    CancelCause,
    Cancelled,
    DeadlineCause,
    DeployCode,
    InvalidCallCode,
    ReasonCode,
    ReturnedDeclaredError,
    FailedOutcome,
    FailedOutcomeReturned,
    FailedOutcomeWithCause,
    ReturnedOutcome,
    TransientCode,
    WorkflowFailureCause,
    ChildStepReleased,
    DeadlinePassed,
    EndJoinNotMet,
    HorsiesDefect,
    NodeSkipped,
    ReasonSubject,
    RunEndReason,
    SystemFailure,
)
from horsies.core.end_kind import run_end_kind_of
from horsies.core.codec_failures import (
    BytesNotJson,
    CoreRefusedValue,
    DatetimeNotTimezoneAware,
    DecodeFailure,
    EncodeFailure,
    MemberMissing,
    MemberNotInType,
    NestingTooDeep,
    NoUnionBranch,
    NumberNotFinite,
    ObjectKeyNotText,
    TextNotUtf8,
    TypeCannotCrossWire,
    ValueRefused,
    WrongJsonKind,
    decode_failure_of_encode,
)
from horsies._runs import StepEndKind
from horsies._runs import (
    ChangeToken,
    DurableRunRef,
    EncodedError,
    EncodedValue,
    FeedPosition,
    GraphRunRef,
    PageCursor,
    QuarantineId,
    TaskRunId,
    TaskRunRef,
    WorkerId,
    WorkflowRunId,
)

if TYPE_CHECKING:
    from horsies._app import CodecContext, ValueCodec

_END_SUBJECT: Final[ReasonSubject] = ReasonSubject(call=CallName.WAIT, target=None)

MAX_ENCODE_DEPTH: Final[int] = MAX_VALUE_JSON_DEPTH
"""The most levels of arrays and objects in a value that user code builds (the outermost is level 1): `MAX_VALUE_JSON_DEPTH` of the core."""

MAX_STORED_JSON_DEPTH: Final[int] = 300
"""The most levels of a stored JSON text: `STORED_JSON_NESTING_MAXIMUM`, the core `MAX_JSON_DEPTH` (core/src/core/codec/strict_read.rs)."""

_BUILTIN_CODE_VALUES: Final[frozenset[str]] = frozenset(c.value for c in BuiltInCode)
_WORKFLOW_FAILURE_VALUES: Final[frozenset[str]] = frozenset(c.value for c in WorkflowFailureCause)
_CANCEL_CAUSE_VALUES: Final[frozenset[str]] = frozenset(c.value for c in CancelCause)
_DEADLINE_CAUSE_VALUES: Final[frozenset[str]] = frozenset(c.value for c in DeadlineCause)

def make_encoded_value(raw: bytes, subject: str = 'codec.decode') -> EncodedValue:
    """Wrap raw UTF-8 JSON bytes as an `EncodedValue`. Bytes that are not UTF-8 are a defect naming `subject` and the
    byte offset of the first invalid sequence."""
    try:
        text = raw.decode('utf-8')
    except UnicodeDecodeError as err:
        raise HorsiesDefect(subject, f'the stored bytes are not UTF-8: byte {err.start} does not start a valid sequence') from err
    return EncodedValue(text=text, size_bytes=len(raw))


class NodeBindingPlaceholder:
    """Internal marker placed into graph node inputs by `node.value()`, `node.outcome()`, `values_of`, `outcomes_of`."""

    __slots__ = ('kind', 'node_id', 'node_ids', 'builder_id')
    kind: str
    node_id: str | None
    node_ids: tuple[str, ...]
    builder_id: int

    def __init__(
        self,
        *,
        kind: str,
        builder_id: int,
        node_id: str | None = None,
        node_ids: tuple[str, ...] = (),
    ) -> None:
        self.kind = kind
        self.builder_id = builder_id
        self.node_id = node_id
        self.node_ids = node_ids

    def _reject_direct_use(self, op: str) -> Never:
        from horsies.core.graph_mistake import GraphBuildMistake, GraphBuildMistakeCode

        raise GraphBuildMistake(
            'GraphBuilder',
            GraphBuildMistakeCode.NODE_VALUE_USED_OUTSIDE_INPUT,
            f'graph placeholder used in {op} outside a node input',
        )

    def __bool__(self) -> bool:
        self._reject_direct_use('bool()')

    def __len__(self) -> int:
        self._reject_direct_use('len()')

    def __iter__(self) -> Never:
        self._reject_direct_use('iteration')

    # SAFETY: the operand of an operator that a graph placeholder refuses: the method never reads it and always raises through `_reject_direct_use`.
    def __getitem__(self, _key: object) -> Never:
        self._reject_direct_use('indexing')

    def __getattr__(self, name: str) -> Never:
        if name.startswith('__') and name.endswith('__'):
            raise AttributeError(name)
        self._reject_direct_use(f'attribute access .{name}')

    # SAFETY: the operand of an operator that a graph placeholder refuses: the method never reads it and always raises through `_reject_direct_use`.
    def __add__(self, _other: object) -> Never:
        self._reject_direct_use('addition')

    def __int__(self) -> int:
        self._reject_direct_use('int()')

    def __float__(self) -> float:
        self._reject_direct_use('float()')


class _PydanticModel(Protocol):
    """The part of a pydantic model class that the codec uses."""

    # SAFETY: the codec reads the keys of `model_fields` and, through `_pydantic_input_keys`, the alias of each field info.
    model_fields: ClassVar[Mapping[str, object]]
    # SAFETY: pydantic's `ConfigDict` is a `TypedDict`; the codec reads two of its booleans (`_pydantic_input_keys`).
    model_config: ClassVar[Mapping[str, object]]

    @classmethod
    # SAFETY: mirrors `pydantic.BaseModel.model_validate`, which takes any input and validates it itself.
    def model_validate(cls, obj: object) -> object: ...


class _ParsedId(Protocol):
    """The part of an id class (`TaskRunId`, `FeedPosition`, ...) that the decoder uses."""

    @staticmethod
    def parse(text: str) -> Ok[object] | Err[object]: ...


def _is_pydantic_model_class(tp: object) -> TypeIs[type[_PydanticModel]]:
    if not isinstance(tp, type):
        return False
    return hasattr(tp, 'model_validate') and hasattr(tp, 'model_fields')


def _is_pydantic_model_instance(val: object) -> TypeIs[_PydanticModel]:
    return not isinstance(val, type) and _is_pydantic_model_class(type(val))


@runtime_checkable
class _PydanticFieldAlias(Protocol):
    """The part of a pydantic `FieldInfo` that the strict decode reads."""

    # SAFETY: pydantic types it `str | AliasPath | AliasChoices | None`; `_validation_alias_keys` reads each kind.
    validation_alias: object


@runtime_checkable
class _PydanticAliasPath(Protocol):
    """The part of a pydantic `AliasPath` that the strict decode reads: its steps (keys and list positions)."""

    # SAFETY: pydantic types it `list[int | str]`.
    path: Sequence[object]


@runtime_checkable
class _PydanticAliasChoices(Protocol):
    """The part of a pydantic `AliasChoices` that the strict decode reads: its choices (texts and paths)."""

    # SAFETY: pydantic types it `list[str | AliasPath]`.
    choices: Sequence[object]


def _pydantic_input_keys(tp: type[_PydanticModel]) -> frozenset[str]:
    """The top-level keys that the model reads from an input: the name of each field without an alias; for a field with a
    validation alias, its alias keys (when the model reads by alias, the pydantic default) and its name (when the model
    reads by name: `validate_by_name` or `populate_by_name`)."""
    reads_by_name = tp.model_config.get('validate_by_name') is True or tp.model_config.get('populate_by_name') is True
    reads_by_alias = tp.model_config.get('validate_by_alias') is not False
    keys: set[str] = set()
    for name, info in tp.model_fields.items():
        if not isinstance(info, _PydanticFieldAlias):
            raise HorsiesDefect('codec.decode', f'{tp.__name__}.{name}: model_fields holds a {type(info).__name__} with no validation_alias')
        alias_keys = _validation_alias_keys(info.validation_alias)
        if not alias_keys or reads_by_name:
            keys.add(name)
        if reads_by_alias:
            keys.update(alias_keys)
    return frozenset(keys)


# SAFETY: `alias` is the `validation_alias` of a pydantic field (`str`, `AliasPath`, `AliasChoices` or `None` in pydantic); the match takes each of those and raises `HorsiesDefect` for any other.
def _validation_alias_keys(alias: object) -> tuple[str, ...]:
    """The top-level keys of a pydantic validation alias: a text, the first step of an `AliasPath` when it is a key,
    each choice of `AliasChoices`. `None`: the field has no validation alias."""
    match alias:
        case None:
            return ()
        case str():
            return (alias,)
        case _PydanticAliasPath(path=[str() as first, *_]):
            return (first,)
        case _PydanticAliasPath():
            return ()
        case _PydanticAliasChoices(choices=choices):
            return tuple(key for choice in choices for key in _validation_alias_keys(choice))
        case _:
            raise HorsiesDefect('codec.decode', f'a validation alias of a kind that pydantic does not make: {alias!r}')


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks. `mapping` has type parameters as keys and type expressions as values.
def _substitute_type_params(tp: object, mapping: Mapping[object, object]) -> object:
    """Substitute PEP 695 type parameters inside a type expression."""
    if tp in mapping:
        return mapping[tp]
    if isinstance(tp, typing.TypeAliasType):
        return _substitute_type_params(tp.__value__, mapping)
    origin = get_origin(tp)
    args = get_args(tp)
    if origin is not None and args:
        sub_args = tuple(_substitute_type_params(a, mapping) for a in args)
        if isinstance(origin, typing.TypeAliasType):
            return _expand_generic_alias(origin, sub_args)
        if origin is typing.Union or origin is types.UnionType:
            return _join_union(sub_args)
        if origin is Annotated:
            return sub_args[0]
        try:
            return origin[sub_args[0] if len(sub_args) == 1 else sub_args]
        except TypeError:
            return tp
    return tp


def _expand_generic_alias(alias: typing.TypeAliasType, args: tuple[object, ...]) -> object:
    """Expand a parameterized PEP 695 `TypeAliasType` (e.g. `TaskResult[int, MyErr]`)."""
    params = getattr(alias, '__type_params__', ())
    # SAFETY: keys are type parameters and values are type expressions; the standard library has no type for either.
    mapping: dict[object, object] = {}
    no_default = getattr(typing, 'NoDefault', object())
    for idx, param in enumerate(params):
        if idx < len(args):
            mapping[param] = args[idx]
        else:
            default = getattr(param, '__default__', no_default)
            mapping[param] = object if default is no_default else default
    return _substitute_type_params(alias.__value__, mapping)


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks.
def unwrap_type(tp: object) -> object:
    """Unwrap `TypeAliasType` (plain or parameterized) and `Annotated` layers until the underlying type."""
    seen: set[int] = set()
    current = tp
    while id(current) not in seen:
        seen.add(id(current))
        if isinstance(current, typing.NewType):
            current = current.__supertype__
            continue
        if isinstance(current, typing.TypeAliasType):
            current = _expand_generic_alias(current, ())
            continue
        origin = get_origin(current)
        if isinstance(origin, typing.TypeAliasType):
            current = _expand_generic_alias(origin, get_args(current))
            continue
        if origin in (Annotated, typing.Required, typing.NotRequired):
            args = get_args(current)
            if args:
                current = args[0]
                continue
        break
    return current


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks.
def is_never_type(tp: object) -> bool:
    unwrapped = unwrap_type(tp)
    return unwrapped is Never or unwrapped is typing.NoReturn


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks.
def is_none_type(tp: object) -> bool:
    unwrapped = unwrap_type(tp)
    return unwrapped is None or unwrapped is type(None)


# SAFETY: `value` is a user value of any type: the function checks its type with `isinstance` and returns `Err(TypeCannotCrossWire)` for a type that has no wire form.
def encode_value(value: object) -> Ok[bytes] | Err[EncodeFailure]:
    """Encode a supported Python value into strict canonical UTF-8 JSON bytes.

    Failure: `Err(EncodeFailure)` names why the value cannot cross the wire. Nothing is encoded and no state changes.
    A graph placeholder in `value` is a `GraphBuildMistake` (a defect).
    """
    if isinstance(value, EncodedValue):
        return Ok(value.text.encode('utf-8'))
    native = to_json_native(value, depth=0)
    if isinstance(native, Err):
        return native
    try:
        return Ok(_core.encode_user_value(native.value))
    except (TypeError, ValueError) as err:
        return Err(CoreRefusedValue(str(err)))


# SAFETY: `value` is a user value of any type: the function checks its type with `isinstance` and returns `Err(TypeCannotCrossWire)` for a type that has no wire form.
def to_json_native(value: object, *, depth: int = 0) -> Ok[object] | Err[EncodeFailure]:
    """Convert a supported Python value into JSON-native objects (`None|bool|int|float|str|list|dict`)."""
    if depth > MAX_ENCODE_DEPTH:
        return Err(NestingTooDeep(MAX_ENCODE_DEPTH))
    if isinstance(value, NodeBindingPlaceholder):
        value._reject_direct_use('serialization')
    if value is None or isinstance(value, (bool, int, str)):
        return Ok(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            return Err(NumberNotFinite('float'))
        return Ok(value)
    if isinstance(value, EncodedValue):
        native_text: object = json.loads(value.text)
        return Ok(native_text)
    if isinstance(value, bytes):
        return Ok(base64.b64encode(value).decode('ascii'))
    if isinstance(value, uuid.UUID):
        return Ok(str(value))
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            return Err(DatetimeNotTimezoneAware())
        return Ok(value.astimezone(timezone.utc).isoformat())
    if isinstance(value, (date, time)):
        return Ok(value.isoformat())
    if isinstance(value, Decimal):
        if not value.is_finite():
            return Err(NumberNotFinite('Decimal'))
        return Ok(str(value))
    if isinstance(value, timedelta):
        return Ok((value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds)
    if isinstance(value, enum.Enum):
        return to_json_native(value.value, depth=depth + 1)
    return _convert_compound_to_json(value, depth=depth)


def _native_items(items: Sequence[object], *, depth: int) -> Ok[list[object]] | Err[EncodeFailure]:
    out: list[object] = []
    for index, item in enumerate(items):
        native = to_json_native(item, depth=depth + 1)
        if isinstance(native, Err):
            return Err(_under(native.error, f'[{index}]'))
        out.append(native.value)
    return Ok(out)


# SAFETY: the values are user values of any type, as in `to_json_native`, which checks each one; the result holds JSON-native values.
def _native_fields(fields: Mapping[str, object], *, depth: int) -> Ok[dict[str, object]] | Err[EncodeFailure]:
    # SAFETY: the values are JSON-native values (`None`, `bool`, `int`, `float`, `str`, `list`, `dict`) that `to_json_native` made.
    out: dict[str, object] = {}
    for name, item in fields.items():
        native = to_json_native(item, depth=depth + 1)
        if isinstance(native, Err):
            return Err(_under(native.error, name))
        out[name] = native.value
    return Ok(out)


def _under(failure: EncodeFailure, parent: str) -> EncodeFailure:
    """`failure` seen from the parent member `parent`: only a member path grows; every other failure is unchanged."""
    return failure.under(parent) if isinstance(failure, MemberNotInType) else failure


# SAFETY: `present` maps the member names of a value to the member values; the function reads only the names.
def _undeclared_members(declared: Sequence[str], present: Mapping[str, object]) -> list[str]:
    return [name for name in present if name not in declared]


# SAFETY: `value` is a user value of any type: the function checks its type with `isinstance` and returns `Err(TypeCannotCrossWire)` for a type that has no wire form.
def _convert_compound_to_json(value: object, *, depth: int) -> Ok[object] | Err[EncodeFailure]:
    if isinstance(value, (TaskRunId, WorkflowRunId, QuarantineId, WorkerId, FeedPosition, ChangeToken, PageCursor)):
        return Ok(value.to_text())
    if depth >= MAX_ENCODE_DEPTH:
        return Err(NestingTooDeep(MAX_ENCODE_DEPTH))
    if isinstance(value, TaskRunRef):
        # SAFETY: `isinstance(value, TaskRunRef)` above; the type arguments only exist at run time and the code reads only `id` and `task_name`.
        ref = cast('TaskRunRef[object, object, object]', value)
        return Ok({'id': ref.id.to_text(), 'task_name': ref._task_name})
    if isinstance(value, (DurableRunRef, GraphRunRef)):
        # SAFETY: `isinstance(value, (DurableRunRef, GraphRunRef))` above; the type arguments only exist at run time and the code reads only `id`, `workflow_name` and `workflow_version`.
        wf_ref = cast('DurableRunRef[object, object, object]', value)
        return Ok(
            {
                'id': wf_ref.id.to_text(),
                'workflow_name': wf_ref._workflow_name,
                'workflow_version': wf_ref._workflow_version,
            }
        )
    if isinstance(value, (list, tuple, frozenset, set)):
        seq = (
            # SAFETY: the `isinstance(value, (list, tuple, frozenset, set))` above; a set is copied to a list first, and the elements go to `to_json_native`, which accepts any object.
            cast('Sequence[object]', list(cast('set[object] | frozenset[object]', value)))
            if isinstance(value, (frozenset, set))
            # SAFETY: the `isinstance` check above: a `list` or `tuple` is a sequence; the elements go to `to_json_native`, which accepts any object.
            else cast('Sequence[object]', value)
        )
        return _native_items(seq, depth=depth)
    if isinstance(value, Mapping):
        # SAFETY: `isinstance(value, Mapping)` above; every key is checked to be a `str` before use.
        mapping = cast('Mapping[object, object]', value)
        # SAFETY: the values are user values of any type; `_native_fields` converts each one.
        text_keyed: dict[str, object] = {}
        for k, v in mapping.items():
            if not isinstance(k, str):
                return Err(ObjectKeyNotText(type(k).__name__))
            text_keyed[k] = v
        return _native_fields(text_keyed, depth=depth)
    if isinstance(value, Completed):
        # SAFETY: `isinstance(value, Completed)` above; the payload type is unknown here and checked by `to_json_native`.
        inner = to_json_native(cast('Completed[object]', value).value, depth=depth + 1)
        if isinstance(inner, Err):
            return inner
        return Ok({'kind': 'ok', 'value': inner.value})
    if isinstance(value, NodeNotEnded):
        return Ok({'kind': 'not_ended', 'node_id': value.node})
    if isinstance(value, NotCompleted):
        # SAFETY: `isinstance(value, NotCompleted)` above; its reason type is checked inside `_not_completed_to_json`.
        return _not_completed_to_json(cast('NotCompleted[RunEndReason]', value).reason, depth=depth + 1)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        names = [f.name for f in dataclasses.fields(value)]
        # SAFETY: an instance `__dict__` maps member names (text) to values.
        extra = _undeclared_members(names, cast('Mapping[str, object]', getattr(value, '__dict__', {})))
        if extra:
            return Err(MemberNotInType(extra[0]))
        # kein-slop: ignore[no-dynamic-getattr] -- each field is read by the name that `dataclasses.fields` returned
        return _native_fields({name: getattr(value, name) for name in names}, depth=depth)
    if _is_pydantic_model_instance(value):
        fields_dict = type(value).model_fields
        # SAFETY: `model_extra` of a pydantic model instance maps the names of its extra members (text) to their values, or is `None` when the model keeps none.
        extra_members = cast('Mapping[str, object] | None', getattr(value, 'model_extra', None)) or {}
        extra = [*extra_members, *_undeclared_members([*fields_dict, *extra_members], vars(value))]
        if extra:
            return Err(MemberNotInType(extra[0]))
        # kein-slop: ignore[no-dynamic-getattr] -- each field is read by the name that the model declares in `model_fields`
        return _native_fields({name: getattr(value, name) for name in fields_dict}, depth=depth)
    return Err(TypeCannotCrossWire(type(value).__name__))


_RUN_END_REASON_TYPES: Final = (
    NodeSkipped,
    Cancelled,
    DeadlinePassed,
    ChildStepReleased,
    SystemFailure,
    EndJoinNotMet,
    FailedOutcomeReturned,
)


# SAFETY: `reason` is the reason carried by a `NotCompleted` value (possibly an invalid value in untyped callers or tests); non-`RunEndReason` values return `Err(TypeCannotCrossWire)`.
def _not_completed_to_json(reason: object, *, depth: int) -> Ok[object] | Err[EncodeFailure]:
    if not isinstance(reason, _RUN_END_REASON_TYPES):
        return Err(TypeCannotCrossWire(type(reason).__name__))
    # SAFETY: the `isinstance` check above proved that `reason` is one of the 7 `RunEndReason` classes.
    known = cast('RunEndReason', reason)
    return _known_not_completed_to_json(known, depth=depth)


def _known_not_completed_to_json(reason: RunEndReason, *, depth: int) -> Ok[object] | Err[EncodeFailure]:
    if isinstance(reason, NodeSkipped):
        return Ok({'kind': 'skipped', 'code': 'NODE_SKIPPED', 'node_id': reason.node})
    if isinstance(reason, Cancelled):
        ended_at = to_json_native(reason.ended_at, depth=depth)
        if isinstance(ended_at, Err):
            return ended_at
        return Ok(
            {
                'kind': 'cancelled',
                'code': 'STEP_CANCELLED',
                'ended_at': ended_at.value,
                'cancel_cause': reason.code.value,
                'deadline_cause': None,
            }
        )
    if isinstance(reason, DeadlinePassed):
        ended_at = to_json_native(reason.ended_at, depth=depth)
        if isinstance(ended_at, Err):
            return ended_at
        return Ok(
            {
                'kind': 'cancelled',
                'code': 'STEP_CANCELLED',
                'ended_at': ended_at.value,
                'cancel_cause': None,
                'deadline_cause': reason.code.value,
            }
        )
    if isinstance(reason, ChildStepReleased):
        released_at = to_json_native(reason.released_at, depth=depth)
        if isinstance(released_at, Err):
            return released_at
        return Ok(
            {
                'kind': 'released',
                'code': 'CHILD_STEP_RELEASED',
                'child_run': str(reason.child._uuid),
                'released_at': released_at.value,
            }
        )
    if isinstance(reason, SystemFailure):
        ended_at = to_json_native(reason.ended_at, depth=depth)
        if isinstance(ended_at, Err):
            return ended_at
        return Ok(
            {
                'kind': 'err',
                'code': reason.code.value,
                'message': reason.detail,
                'data': None,
                'ended_at': ended_at.value,
            }
        )
    if isinstance(reason, EndJoinNotMet):
        ended_at = to_json_native(reason.ended_at, depth=depth)
        if isinstance(ended_at, Err):
            return ended_at
        return Ok(
            {
                'kind': 'err',
                'code': WorkflowFailureCause.END_JOIN_NOT_MET.value,
                'message': reason.detail,
                'data': {
                    'not_completed_node_ids': list(reason.not_completed),
                    'total_not_completed': reason.total,
                },
                'ended_at': ended_at.value,
            }
        )
    ended_at = to_json_native(reason.ended_at, depth=depth)
    if isinstance(ended_at, Err):
        return ended_at
    return Ok(
        {
            'kind': 'err',
            'code': BuiltInCode.FAILED_OUTCOME_RETURNED.value,
            'message': reason.detail,
            'data': _returned_outcome_envelope(reason.cause),
            'ended_at': ended_at.value,
        }
    )


def parse_json_bytes(raw: bytes) -> Ok[object] | Err[BytesNotJson]:
    """Parse UTF-8 JSON bytes into Python primitives."""
    try:
        text = raw.decode('utf-8')
        return Ok(json.loads(text))
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as err:
        return Err(BytesNotJson(str(err)))


# SAFETY: the function reads only the class name of the value, for an error message.
def _found(value: object) -> str:
    return type(value).__name__


# SAFETY: `target_type` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks. The bytes are parsed to JSON and decoded by `decode_parsed`.
def decode_bytes(
    raw: bytes,
    target_type: object,
    *,
    error_map: Mapping[str, type] | None = None,
) -> Ok[object] | Err[DecodeFailure]:
    """Decode UTF-8 JSON bytes into `target_type`.

    Failure: `Err(DecodeFailure)` names why the bytes do not fit the type. A target type that the codec cannot
    decode at all is a `HorsiesDefect` (registration checks every declared type with `check_wire_type`).
    """
    unwrapped = unwrap_type(target_type)
    if unwrapped is EncodedValue:
        try:
            text = raw.decode('utf-8')
        except UnicodeDecodeError as err:
            return Err(TextNotUtf8(err.start))
        return Ok(EncodedValue(text=text, size_bytes=len(raw)))
    parsed = parse_json_bytes(raw)
    if isinstance(parsed, Err):
        return parsed
    return decode_parsed(parsed.value, unwrapped, error_map=error_map)


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `target_type` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks.
def decode_parsed(
    value: object,
    target_type: object,
    *,
    error_map: Mapping[str, type] | None = None,
) -> Ok[object] | Err[DecodeFailure]:
    """Decode an already-parsed JSON value into `target_type`."""
    tp = unwrap_type(target_type)
    if tp is Any or tp is object or isinstance(tp, typing.TypeVar):
        return Ok(value)
    if tp is EncodedValue:
        encoded = encode_value(value)
        if isinstance(encoded, Err):
            return Err(decode_failure_of_encode(encoded.error))
        return Ok(make_encoded_value(encoded.value))
    if is_none_type(tp):
        if value is not None:
            return Err(WrongJsonKind('None', _found(value)))
        return Ok(None)
    if is_never_type(tp):
        raise HorsiesDefect('codec.decode', 'a value is decoded into Never: the declared type has no value')

    origin = get_origin(tp)
    args = get_args(tp)

    if origin is Literal:
        return _decode_literal(value, args)
    if origin is typing.Union or origin is types.UnionType:
        return _decode_union(value, args, error_map=error_map)
    if origin is Completed:
        return _decode_completed_wrapper(value, args, error_map=error_map)

    hook_result = _try_decode_hook_input(value, tp, origin, args)
    if not isinstance(hook_result, _Sentinel):
        return hook_result

    if origin in (list, Sequence, typing.Sequence):
        return _decode_list(value, args[0] if args else object, error_map=error_map)
    if origin is tuple:
        return _decode_tuple(value, args, error_map=error_map)
    if origin in (frozenset, set):
        elem = args[0] if args else object
        items = _decode_list(value, elem, error_map=error_map)
        if isinstance(items, Err):
            return items
        return Ok(frozenset(items.value) if origin is frozenset else set(items.value))
    if origin in (dict, Mapping, typing.Mapping):
        return _decode_dict(value, args, error_map=error_map)
    if origin is TaskRunRef:
        return _decode_task_run_ref(value)
    if origin is DurableRunRef:
        return _decode_workflow_run_ref(value, DurableRunRef)
    if origin is GraphRunRef:
        return _decode_workflow_run_ref(value, GraphRunRef)
    if isinstance(origin, type) and dataclasses.is_dataclass(origin):
        # SAFETY: `__parameters__` of a generic class is a tuple of its type parameters (the `typing` contract); `getattr` gives `()` when absent.
        params = cast('tuple[object, ...]', getattr(origin, '__parameters__', ()))
        type_map = dict(zip(params, args, strict=False))
        return _decode_dataclass(value, origin, error_map=error_map, type_map=type_map)

    if isinstance(tp, type):
        return _decode_concrete_type(value, tp, error_map=error_map)
    raise HorsiesDefect('codec.decode', f'unsupported target type {tp!r}: registration did not check it')


class _Sentinel:
    pass


_NOT_HANDLED: Final[_Sentinel] = _Sentinel()


# SAFETY: `value` is parsed JSON of unknown shape and `allowed` holds the Literal values: the function compares type and value and returns `Err(ValueRefused)` when none is equal.
def _decode_literal(value: object, allowed: tuple[object, ...]) -> Ok[object] | Err[DecodeFailure]:
    for item in allowed:
        if type(value) is type(item) and value == item:
            return Ok(value)
    return Err(ValueRefused('Literal', f'a {_found(value)} does not match Literal{allowed!r}'))


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `args` are type expressions of the Completed wrapper.
def _decode_completed_wrapper(
    value: object,
    args: tuple[object, ...],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[object] | Err[DecodeFailure]:
    if isinstance(value, dict):
        # SAFETY: `isinstance(value, dict)` above; every key read is a `str` literal and each value is checked before use.
        d = cast('dict[str, object]', value)
        if d.get('kind') == 'ok' and 'value' in d:
            inner_tp = args[0] if args else object
            inner = decode_parsed(d['value'], inner_tp, error_map=error_map)
            if isinstance(inner, Err):
                return inner
            return Ok(Completed(inner.value))
    # SAFETY: the cast only gives the value the type that `_found` takes; `_found` reads only its class name.
    return Err(WrongJsonKind('graph outcome ok object', _found(cast('object', value))))


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `members` are type expressions of the union; each member is tried through `decode_parsed`.
def _decode_union(
    value: object,
    members: tuple[object, ...],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[object] | Err[DecodeFailure]:
    raw_value: object = value
    # Fast-path for graph outcome / step outcome / run end JSON objects (`args_merge.rs`).
    if isinstance(value, dict):
        # SAFETY: `isinstance(value, dict)` above; every key read is a `str` literal and each value is checked before use.
        d = cast('dict[str, object]', value)
        graph_res = _try_decode_graph_outcome_union(d, members, error_map=error_map)
        if not isinstance(graph_res, _Sentinel):
            return graph_res

    if raw_value is None:
        for member in members:
            if is_none_type(member):
                return Ok(None)

    ordered = [m for m in members if not is_none_type(m) and not is_never_type(m)]
    tried: list[str] = []
    for member in ordered:
        decoded = decode_parsed(raw_value, member, error_map=error_map)
        if isinstance(decoded, Ok):
            return decoded
        tried.append(f'{member!r}: {decoded.error.message}')
    if raw_value is None:
        return Err(ValueRefused('union', f'None not allowed in union {members!r}'))
    return Err(NoUnionBranch(_found(raw_value), tuple(tried)))


# SAFETY: `value` is a user value of any type; the function gives its reason only when its class is exactly `NotCompleted`.
def _not_completed_reason(value: object) -> RunEndReason | None:
    """The reason of a `NotCompleted` value, else `None`."""
    if type(value) is NotCompleted:
        return value.reason
    return None


# SAFETY: `members` are type expressions of the union; `unwrap_type` and `get_origin`/`get_args` read their typing form and ignore a form they cannot read.
def _has_not_completed_member(members: tuple[object, ...], reason_cls: type) -> bool:
    """True when `members` names `NotCompleted` with `reason_cls` as its reason (or a bare `NotCompleted`)."""
    for member in members:
        unwrapped = unwrap_type(member)
        if unwrapped is NotCompleted:
            return True
        if get_origin(unwrapped) is not NotCompleted:
            continue
        args = get_args(unwrapped)
        if not args:
            return True
        reason = unwrap_type(args[0])
        if reason is reason_cls or get_origin(reason) is reason_cls:
            return True
        if isinstance(reason, type) and issubclass(reason, reason_cls):
            return True
    return False


# SAFETY: `d` is a JSON object from the core with fixed keys: each key is read with `.get` and checked with `isinstance` before use. `members` are type expressions of the union.
def _try_decode_graph_outcome_union(
    d: dict[str, object],
    members: tuple[object, ...],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[object] | Err[DecodeFailure] | _Sentinel:
    kind = d.get('kind')
    if not isinstance(kind, str):
        return _NOT_HANDLED
    has_ok_member = any(get_origin(unwrap_type(m)) is Completed for m in members)
    has_not_ended_member = any(unwrap_type(m) is NodeNotEnded for m in members)
    match kind:
        case 'not_ended' if has_not_ended_member:
            node_name = d.get('node_id')
            if not isinstance(node_name, str):
                return Err(MemberMissing('graph not_ended outcome', 'node_id'))
            return Ok(NodeNotEnded(node=node_name))
        case 'ok' if has_ok_member and 'value' in d:
            for m in members:
                u = unwrap_type(m)
                if get_origin(u) is Completed:
                    ok_args = get_args(u)
                    inner_tp = ok_args[0] if ok_args else object
                    inner = decode_parsed(d['value'], inner_tp, error_map=error_map)
                    if isinstance(inner, Err):
                        return inner
                    return Ok(Completed(inner.value))
            return _NOT_HANDLED
        case 'skipped' if _has_not_completed_member(members, NodeSkipped):
            node_name = d.get('node_id')
            if not isinstance(node_name, str):
                return Err(MemberMissing('graph skipped outcome', 'node_id'))
            return Ok(
                NotCompleted(
                    NodeSkipped(
                        node=node_name,
                        subject=_END_SUBJECT,
                        detail='the node never ran: its join could no longer hold',
                    )
                )
            )
        case 'cancelled':
            deadline_cause = _optional_text(d.get('deadline_cause'))
            cancel_cause = _optional_text(d.get('cancel_cause'))
            if deadline_cause is not None and not _has_not_completed_member(members, DeadlinePassed):
                return _NOT_HANDLED
            if cancel_cause is not None and not _has_not_completed_member(members, Cancelled):
                return _NOT_HANDLED
            if deadline_cause is None and cancel_cause is None and not (
                _has_not_completed_member(members, DeadlinePassed) or _has_not_completed_member(members, Cancelled)
            ):
                return _NOT_HANDLED
            return Ok(
                cancelled_ordeadline_passed_end(
                    'graph.node_outcome',
                    ended_at=_optional_instant(d.get('ended_at'), 'graph.node_outcome'),
                    cancel_cause=cancel_cause,
                    deadline_cause=deadline_cause,
                )
            )
        case 'err':
            result = _decode_graph_err_object(d, members, error_map=error_map)
            if isinstance(result, Ok):
                reason = _not_completed_reason(result.value)
                if reason is not None and not _has_not_completed_member(members, type(reason)):
                    return _NOT_HANDLED
            return result
        case 'released':
            decoded = _decode_released_node_outcome(d)
            if not _has_not_completed_member(members, ChildStepReleased):
                return _NOT_HANDLED
            return Ok(decoded)
        case _:
            return _NOT_HANDLED


# SAFETY: `d` is a JSON object from the core with fixed keys: each key is read with `.get` and checked with `isinstance` before use.
def _decode_released_node_outcome(d: dict[str, object]) -> NotCompleted[ChildStepReleased]:
    child_text = d.get('child_run')
    if not isinstance(child_text, str):
        raise HorsiesDefect(
            'graph.node_outcome',
            "core fact missing: the 'released' graph node outcome carries no child run id",
        )
    released_at = _optional_instant(d.get('released_at'), 'graph.node_outcome')
    if released_at is None:
        raise HorsiesDefect(
            'graph.node_outcome',
            "core fact missing: the 'released' graph node outcome carries no released_at instant",
        )
    return NotCompleted(
        ChildStepReleased(
            child=WorkflowRunId._from_uuid(uuid.UUID(child_text)),
            released_at=released_at,
            subject=_END_SUBJECT,
            detail='the parent run ended and released the child run of this step',
        )
    )


# SAFETY: `d` is a JSON object from the core with fixed keys: each key is read with `.get` and checked with `isinstance` before use. `members` are type expressions of the union.
def _decode_graph_err_object(
    d: dict[str, object],
    members: tuple[object, ...],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[object] | Err[DecodeFailure]:
    code = d.get('code')
    if not isinstance(code, str):
        return Err(MemberMissing('graph error outcome', 'code'))
    raw_msg = d.get('message')
    msg = raw_msg if isinstance(raw_msg, str) else None
    raw_data = d.get('data')
    data_bytes: bytes | None = None
    if raw_data is not None:
        encoded = encode_value(raw_data)
        if isinstance(encoded, Err):
            return Err(decode_failure_of_encode(encoded.error))
        data_bytes = encoded.value
    combined_map: dict[str, type] = {}
    if error_map:
        combined_map.update(error_map)
    for m in members:
        combined_map.update(extract_error_classes(m))
    return decode_error_outcome(
        code,
        msg,
        data_bytes,
        combined_map,
        ended_at=_optional_instant(d.get('ended_at'), 'graph.node_outcome'),
    )


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `elem_type` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks.
def _decode_list(
    value: object,
    elem_type: object,
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[list[object]] | Err[DecodeFailure]:
    if not isinstance(value, list):
        return Err(WrongJsonKind('list', _found(value)))
    # SAFETY: `isinstance(value, list)` above; the elements go to `decode_parsed`, which accepts any parsed JSON.
    raw_list = cast('list[object]', value)
    return _decode_items(raw_list, [elem_type] * len(raw_list), error_map=error_map)


def _decode_items(
    items: Sequence[object],
    types_of_items: Sequence[object],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[list[object]] | Err[DecodeFailure]:
    out: list[object] = []
    for item, item_tp in zip(items, types_of_items, strict=True):
        decoded = decode_parsed(item, item_tp, error_map=error_map)
        if isinstance(decoded, Err):
            return decoded
        out.append(decoded.value)
    return Ok(out)


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `args` are type expressions of the tuple.
def _decode_tuple(
    value: object,
    args: tuple[object, ...],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, list):
        return Err(WrongJsonKind('list for tuple', _found(value)))
    # SAFETY: `isinstance(value, list)` above; the elements go to `decode_parsed`, which accepts any parsed JSON.
    raw_list = cast('list[object]', value)
    if not args:
        return Ok(tuple(raw_list))
    if len(args) == 2 and args[1] is Ellipsis:
        same = _decode_items(raw_list, [args[0]] * len(raw_list), error_map=error_map)
        if isinstance(same, Err):
            return same
        return Ok(tuple(same.value))
    if len(raw_list) != len(args):
        return Err(ValueRefused('tuple', f'expected tuple of length {len(args)}, got {len(raw_list)}'))
    each = _decode_items(raw_list, args, error_map=error_map)
    if isinstance(each, Err):
        return each
    return Ok(tuple(each.value))


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `args` are type expressions of the key and value.
def _decode_dict(
    value: object,
    args: tuple[object, ...],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, dict):
        return Err(WrongJsonKind('dict', _found(value)))
    # SAFETY: `isinstance(value, dict)` above; keys and values go to `decode_parsed`, which accepts any parsed JSON.
    raw_dict = cast('dict[object, object]', value)
    key_tp = args[0] if len(args) >= 1 else str
    val_tp = args[1] if len(args) >= 2 else object
    # SAFETY: keys and values are decoded user types: the declared dict key and value types are known only at run time.
    out: dict[object, object] = {}
    for k, v in raw_dict.items():
        dk = decode_parsed(k, key_tp, error_map=error_map)
        if isinstance(dk, Err):
            return dk
        dv = decode_parsed(v, val_tp, error_map=error_map)
        if isinstance(dv, Err):
            return dv
        out[dk.value] = dv.value
    return Ok(out)


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it.
def _decode_concrete_type(
    value: object,
    tp: type[object],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[object] | Err[DecodeFailure]:
    if tp is bool:
        if not isinstance(value, bool):
            return Err(WrongJsonKind('bool', _found(value)))
        return Ok(value)
    if tp is int:
        if isinstance(value, bool) or not isinstance(value, int):
            return Err(WrongJsonKind('int', _found(value)))
        return Ok(value)
    if tp is float:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return Err(WrongJsonKind('float', _found(value)))
        res = float(value)
        if not math.isfinite(res):
            return Err(ValueRefused('float', 'non-finite float'))
        return Ok(res)
    if tp is str:
        if not isinstance(value, str):
            return Err(WrongJsonKind('str', _found(value)))
        return Ok(value)
    if tp is bytes:
        return _decode_bytes_value(value)
    return _decode_rich_type(value, tp, error_map=error_map)


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it.
def _decode_bytes_value(value: object) -> Ok[object] | Err[DecodeFailure]:
    if isinstance(value, str):
        try:
            return Ok(base64.b64decode(value.encode('ascii'), validate=True))
        except (ValueError, UnicodeEncodeError) as err:
            return Err(ValueRefused('bytes', f'invalid base64 bytes: {err}'))
    if isinstance(value, list):
        # SAFETY: `isinstance(value, list)` above; each element is checked below to be an `int` from 0 to 255.
        raw_ints = cast('list[object]', value)
        if all(isinstance(x, int) and not isinstance(x, bool) and 0 <= x <= 255 for x in raw_ints):
            # SAFETY: the `all(...)` above proved that every element is an `int` from 0 to 255.
            return Ok(bytes(cast('list[int]', raw_ints)))
    # SAFETY: the cast only gives the value the type that `_found` takes; `_found` reads only its class name.
    return Err(WrongJsonKind('base64 str for bytes', _found(cast('object', value))))


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it.
def _decode_rich_type(
    value: object,
    tp: type[object],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[object] | Err[DecodeFailure]:
    if tp is uuid.UUID:
        if not isinstance(value, str):
            return Err(WrongJsonKind('UUID str', _found(value)))
        try:
            return Ok(uuid.UUID(value))
        except ValueError as err:
            return Err(ValueRefused('UUID', f'invalid UUID: {err}'))
    if tp is datetime:
        if not isinstance(value, str):
            return Err(WrongJsonKind('ISO datetime str', _found(value)))
        return parse_iso_datetime(value)
    if tp is date:
        if not isinstance(value, str):
            return Err(WrongJsonKind('ISO date str', _found(value)))
        try:
            return Ok(date.fromisoformat(value))
        except ValueError:
            return Err(ValueRefused('date', 'not an ISO date'))
    if tp is time:
        if not isinstance(value, str):
            return Err(WrongJsonKind('ISO time str', _found(value)))
        try:
            return Ok(time.fromisoformat(value))
        except ValueError:
            return Err(ValueRefused('time', 'not an ISO time'))
    if tp is Decimal:
        return _decode_decimal(value)
    if tp is timedelta:
        if isinstance(value, bool) or not isinstance(value, int):
            return Err(WrongJsonKind('int microseconds for timedelta', _found(value)))
        return Ok(timedelta(microseconds=value))
    if issubclass(tp, enum.Enum):
        try:
            return Ok(tp(value))
        except ValueError:
            return Err(ValueRefused(tp.__name__, f'not a value of {tp.__name__}'))
    return _decode_structured_type(value, tp, error_map=error_map)


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it.
def _decode_decimal(value: object) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, (str, int)):
        return Err(WrongJsonKind('Decimal str', _found(value)))
    try:
        dec = Decimal(str(value))
    except InvalidOperation as err:
        return Err(ValueRefused('Decimal', f'invalid Decimal: {err}'))
    if not dec.is_finite():
        return Err(ValueRefused('Decimal', 'non-finite Decimal'))
    return Ok(dec)


def model_problems(err: ValueError) -> str:
    """The places and the rules of a model refusal (a pydantic `ValidationError` is a `ValueError`). The refused input
    and the chained error are left out. A `ValueError` that has no `errors()` gives no detail."""
    errors = getattr(err, 'errors', None)
    if not callable(errors):
        return 'the model refused the value'
    # SAFETY: `ValidationError.errors()` of pydantic gives a list of dicts with the keys `loc`, `msg` and `type`.
    problems = cast('list[dict[str, Any]]', errors(include_url=False, include_context=False, include_input=False))
    return '; '.join(
        # SAFETY: the `loc` of a pydantic error is a tuple of the parts of the path to the refused member.
        f'{".".join(str(part) for part in cast("list[object]", p["loc"])) or "<root>"}: {p["msg"]}' for p in problems
    )


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it.
def _decode_structured_type(
    value: object,
    tp: type[object],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[object] | Err[DecodeFailure]:
    if tp in (TaskRunId, WorkflowRunId, QuarantineId, WorkerId, FeedPosition, ChangeToken, PageCursor):
        if not isinstance(value, str):
            return Err(WrongJsonKind(f'str for {tp.__name__}', _found(value)))
        # SAFETY: every class of the tuple above declares a static `parse(text)` that returns `Ok` or `Err`.
        res = cast('type[_ParsedId]', tp).parse(value)
        if isinstance(res, Ok):
            return Ok(res.value)
        return Err(ValueRefused(tp.__name__, f'not the text form of a {tp.__name__}'))
    if tp is TaskRunRef:
        return _decode_task_run_ref(value)
    if tp is DurableRunRef:
        return _decode_workflow_run_ref(value, DurableRunRef)
    if tp is GraphRunRef:
        return _decode_workflow_run_ref(value, GraphRunRef)
    if tp is list:
        return _decode_list(value, object, error_map=error_map)
    if tp is tuple:
        return _decode_tuple(value, (), error_map=error_map)
    if tp is dict:
        return _decode_dict(value, (str, object), error_map=error_map)
    if tp is frozenset or tp is set:
        items = _decode_list(value, object, error_map=error_map)
        if isinstance(items, Err):
            return items
        return Ok(frozenset(items.value) if tp is frozenset else set(items.value))
    if typing.is_typeddict(tp):
        return _decode_typed_dict(value, tp, error_map=error_map)
    if dataclasses.is_dataclass(tp):
        return _decode_dataclass(value, tp, error_map=error_map)
    if _is_pydantic_model_class(tp):
        if isinstance(value, dict):
            # SAFETY: `isinstance(value, dict)` above; every key of a JSON object is a string.
            raw = cast('dict[str, object]', value)
            declared = _pydantic_input_keys(tp)
            for key in raw:
                if key not in declared:
                    return Err(MemberNotInType(str(key)))
        try:
            # SAFETY: `value` is parsed JSON of unknown shape; `model_validate` takes any input and validates it itself.
            return Ok(tp.model_validate(cast('object', value)))
        except ValueError as err:  # pydantic `ValidationError` is a `ValueError`: the model refuses the content
            return Err(ValueRefused(tp.__name__, f'{tp.__name__} validation failed: {model_problems(err)}'))
    raise HorsiesDefect('codec.decode', f'cannot decode into unsupported type {tp.__name__}: registration did not check it')


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it.
def _decode_task_run_ref(value: object) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, dict):
        return Err(WrongJsonKind('object for TaskRunRef', _found(value)))
    # SAFETY: `isinstance(value, dict)` above; every key read is a `str` literal and each value is checked before use.
    d = cast('dict[str, object]', value)
    raw_id = d.get('id')
    if not isinstance(raw_id, str):
        return Err(MemberMissing('TaskRunRef', 'id'))
    parsed = TaskRunId.parse(raw_id)
    if not isinstance(parsed, Ok):
        return Err(ValueRefused('TaskRunRef', 'the id of a TaskRunRef is not the text form of a run id'))
    name = d.get('task_name')
    if name is not None and not isinstance(name, str):
        return Err(WrongJsonKind('string or null for TaskRunRef.task_name', _found(name)))
    if 'task_name' not in d:
        return Err(MemberMissing('TaskRunRef', 'task_name'))
    # SAFETY: the type arguments of `TaskRunRef` only exist at run time: the ref is built with the id and the task name that the JSON gives.
    return Ok(cast('TaskRunRef[object, object, object]', TaskRunRef(parsed.value, name, None)))


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it.
def _decode_workflow_run_ref(
    value: object, ref_type: type[DurableRunRef[object, object, object]] | type[GraphRunRef[object, object]]
) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, dict):
        return Err(WrongJsonKind(f'object for {ref_type.__name__}', _found(value)))
    # SAFETY: `isinstance(value, dict)` above; every key read is a `str` literal and each value is checked before use.
    d = cast('dict[str, object]', value)
    raw_id = d.get('id')
    if not isinstance(raw_id, str):
        return Err(MemberMissing(ref_type.__name__, 'id'))
    parsed = WorkflowRunId.parse(raw_id)
    if not isinstance(parsed, Ok):
        return Err(ValueRefused(ref_type.__name__, f'the id of a {ref_type.__name__} is not the text form of a run id'))
    name = d.get('workflow_name')
    version = d.get('workflow_version')
    if 'workflow_name' not in d:
        return Err(MemberMissing(ref_type.__name__, 'workflow_name'))
    if 'workflow_version' not in d:
        return Err(MemberMissing(ref_type.__name__, 'workflow_version'))
    if name is not None and not isinstance(name, str):
        return Err(WrongJsonKind(f'string or null for {ref_type.__name__}.workflow_name', _found(name)))
    if version is not None and (not isinstance(version, int) or isinstance(version, bool)):
        return Err(WrongJsonKind(f'int or null for {ref_type.__name__}.workflow_version', _found(version)))
    return Ok(ref_type(parsed.value, name, version, None))


# SAFETY: `hint` is a type hint from `typing.get_type_hints`: the standard library has no type for it.
def _is_class_var(hint: object) -> bool:
    return hint is typing.ClassVar or get_origin(hint) is typing.ClassVar


# SAFETY: the values are type expressions as `typing.get_type_hints` gives them; the standard library has no type for them.
def _safe_type_hints(cls: type[object]) -> dict[str, object]:
    """The field hints of a record class. A `ClassVar` is no field and is left out."""
    try:
        hints = dict(typing.get_type_hints(cls, include_extras=True))
    except Exception:
        hints = dict(getattr(cls, '__annotations__', {}))
    return {name: hint for name, hint in hints.items() if not _is_class_var(hint)}


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it.
def _decode_typed_dict(
    value: object,
    tp: type[object],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, dict):
        return Err(WrongJsonKind(f'dict for {tp.__name__}', _found(value)))
    # SAFETY: `isinstance(value, dict)` above; every key read is a `str` literal and each value goes to `decode_parsed`.
    d = cast('dict[str, object]', value)
    hints = _safe_type_hints(tp)
    required_keys: frozenset[str] = getattr(tp, '__required_keys__', frozenset())
    for key in d:
        if key not in hints:
            return Err(MemberNotInType(str(key)))
    # SAFETY: the values are decoded user values: the field types of a TypedDict are known only at run time.
    out: dict[str, object] = {}
    for key in required_keys:
        if key not in d:
            return Err(MemberMissing(tp.__name__, key))
    for key, val in d.items():
        field_tp = hints.get(key, object)
        decoded = decode_parsed(val, field_tp, error_map=error_map)
        if isinstance(decoded, Err):
            return decoded
        out[key] = decoded.value
    return Ok(out)


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `type_map` maps type parameters to type expressions, and `kwargs` collects decoded field values that are as varied as the dataclass fields.
def _decode_dataclass(
    value: object,
    tp: type[object],
    *,
    error_map: Mapping[str, type] | None,
    type_map: Mapping[object, object] | None = None,
) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, dict):
        return Err(WrongJsonKind(f'object for {tp.__name__}', _found(value)))
    # SAFETY: `isinstance(value, dict)` above; every key read is a dataclass field name and each value goes to `decode_parsed`.
    d = cast('dict[str, object]', value)
    hints = _safe_type_hints(tp)
    # SAFETY: every caller passes a dataclass class (`dataclasses.is_dataclass` is checked first, or the class is a declared error class); `dataclasses.fields` raises `TypeError` for any other class.
    fields = dataclasses.fields(cast('Any', tp))
    declared = {field.name for field in fields}
    for key in d:
        if key not in declared:
            return Err(MemberNotInType(str(key)))
    # SAFETY: the values are decoded user values: the field types of a dataclass are known only at run time.
    kwargs: dict[str, object] = {}
    for field in fields:
        if not field.init:
            continue
        if field.name in d:
            field_tp = hints.get(field.name, object)
            if type_map:
                field_tp = _substitute_type_params(field_tp, type_map)
            decoded = decode_parsed(d[field.name], field_tp, error_map=error_map)
            if isinstance(decoded, Err):
                return decoded
            kwargs[field.name] = decoded.value
        elif field.default is not dataclasses.MISSING:
            kwargs[field.name] = field.default
        elif field.default_factory is not dataclasses.MISSING:
            kwargs[field.name] = field.default_factory()
        else:
            return Err(MemberMissing(tp.__name__, field.name))
    try:
        return Ok(tp(**kwargs))
    except ValueError as err:  # the class refuses the content in its own constructor, as a pydantic model does
        return Err(ValueRefused(tp.__name__, f'{tp.__name__} refused the value: {err}'))


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `tp`, `origin` and `args` are type expressions.
def _try_decode_hook_input(
    value: object,
    tp: object,
    origin: object,
    args: tuple[object, ...],
) -> Ok[object] | Err[DecodeFailure] | _Sentinel:
    from horsies._context import RunEndHookInput, StepEndHookInput

    if tp is RunEndHookInput or origin is RunEndHookInput:
        in_tp = args[0] if len(args) >= 1 else object
        out_tp = args[1] if len(args) >= 2 else object
        err_tp = args[2] if len(args) >= 3 else Never
        return _decode_run_end_hook_input(value, in_tp, out_tp, err_tp)
    if tp is StepEndHookInput or origin is StepEndHookInput:
        in_tp = args[0] if len(args) >= 1 else object
        out_tp = args[1] if len(args) >= 2 else object
        err_tp = args[2] if len(args) >= 3 else Never
        return _decode_step_end_hook_input(value, in_tp, out_tp, err_tp)
    return _NOT_HANDLED


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `in_tp`, `out_tp` and `err_tp` are type expressions.
def _decode_run_end_hook_input(
    value: object,
    in_tp: object,
    out_tp: object,
    err_tp: object,
) -> Ok[object] | Err[DecodeFailure]:
    from horsies._context import RunEndHookInput

    if not isinstance(value, dict):
        return Err(WrongJsonKind('JSON object for RunEndHookInput', _found(value)))
    # SAFETY: `isinstance(value, dict)` above; every key read is a `str` literal and each value is checked before use.
    d = cast('dict[str, object]', value)
    run_id_str = d.get('run_id')
    wf_name = d.get('workflow_name')
    wf_ver = d.get('workflow_version')
    end_kind_str = d.get('end_kind')
    if not isinstance(run_id_str, str) or not isinstance(wf_name, str) or not isinstance(wf_ver, int):
        return Err(MemberMissing('RunEndHookInput', 'run_id, workflow_name or workflow_version'))
    if not isinstance(end_kind_str, str):
        return Err(MemberMissing('RunEndHookInput', 'end_kind'))
    run_id = WorkflowRunId._from_uuid(uuid.UUID(run_id_str))
    run_ref: DurableRunRef[object, object, object] = DurableRunRef(run_id, wf_name, wf_ver, None)
    decoded_input = decode_parsed(d.get('input'), in_tp)
    if isinstance(decoded_input, Err):
        return decoded_input
    end_kind = run_end_kind_of(end_kind_str, 'RunEndHookInput')
    ended_at = _required_hook_instant(d, 'RunEndHookInput')
    end_val = _decode_hook_end_value(
        end_kind_str=end_kind_str,
        end_cause=d.get('end_cause'),
        outcome=d.get('outcome'),
        ended_at=ended_at,
        out_tp=out_tp,
        err_tp=err_tp,
    )
    if isinstance(end_val, Err):
        return end_val
    return Ok(RunEndHookInput(run=run_ref, input=decoded_input.value, end=end_val.value, end_kind=end_kind))


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `in_tp`, `out_tp` and `err_tp` are type expressions.
def _decode_step_end_hook_input(
    value: object,
    in_tp: object,
    out_tp: object,
    err_tp: object,
) -> Ok[object] | Err[DecodeFailure]:
    from horsies._context import StepEndHookInput

    if not isinstance(value, dict):
        return Err(WrongJsonKind('JSON object for StepEndHookInput', _found(value)))
    # SAFETY: `isinstance(value, dict)` above; every key read is a `str` literal and each value is checked before use.
    d = cast('dict[str, object]', value)
    run_id_str = d.get('run_id')
    step_seq = d.get('step_seq')
    step_state = d.get('step_state')
    if not isinstance(run_id_str, str) or not isinstance(step_seq, int) or not isinstance(step_state, str):
        return Err(MemberMissing('StepEndHookInput', 'run_id, step_seq or step_state'))
    run_id = WorkflowRunId._from_uuid(uuid.UUID(run_id_str))
    decoded_input = decode_parsed(d.get('input'), in_tp)
    if isinstance(decoded_input, Err):
        return decoded_input
    end_cause = d.get('end_cause')
    end_kind = _step_end_kind_from_hook(step_state, end_cause)
    ended_at = _required_hook_instant(d, 'StepEndHookInput')
    if step_state == 'RELEASED':
        work = d.get('work')
        if not isinstance(work, dict):
            raise HorsiesDefect(
                'StepEndHookInput', "core fact missing: the hook input of a RELEASED step carries no 'work' member"
            )
        # SAFETY: `isinstance(work, dict)` above; the key read next is checked with `isinstance`.
        child_id_str = cast('dict[str, object]', work).get('id')
        if not isinstance(child_id_str, str):
            raise HorsiesDefect(
                'StepEndHookInput',
                "core fact missing: the hook input of a RELEASED step carries no child run id in its 'work' member",
            )
        child_id = WorkflowRunId._from_uuid(uuid.UUID(child_id_str))
        end_val: object = NotCompleted(
            ChildStepReleased(
                child=child_id,
                released_at=ended_at,
                subject=_END_SUBJECT,
                detail='the parent run ended and released the child run of this step',
            )
        )
    else:
        mapped_kind = 'COMPLETED' if step_state == 'SUCCEEDED' else step_state
        if end_kind is StepEndKind.DEADLINE_PASSED:
            mapped_kind = 'DEADLINE_PASSED'
        decoded_end = _decode_hook_end_value(
            end_kind_str=mapped_kind,
            end_cause=end_cause,
            outcome=d.get('outcome'),
            ended_at=ended_at,
            out_tp=out_tp,
            err_tp=err_tp,
        )
        if isinstance(decoded_end, Err):
            return decoded_end
        end_val = decoded_end.value
    return Ok(
        StepEndHookInput[Any, Any, Any](
            # SAFETY: the generic parameters of `StepEndHookInput` are the declared types of the step, which exist only at run time; the end value was decoded for them.
            run=run_id, step=step_seq, input=decoded_input.value, end=cast('Any', end_val), end_kind=end_kind
        )
    )


# SAFETY: `end_cause` is a part of parsed JSON: the function reads it only after `isinstance(end_cause, dict)`. A failed step ends as `DEADLINE_PASSED` when its cause is a deadline, else as `FAILED`; a step state that is none of the four of the core is a defect.
def _step_end_kind_from_hook(step_state: str, end_cause: object) -> StepEndKind:
    match step_state:
        case 'SUCCEEDED':
            return StepEndKind.COMPLETED
        case 'CANCELLED':
            return StepEndKind.CANCELLED
        case 'RELEASED':
            return StepEndKind.CHILD_RELEASED
        case 'FAILED':
            # SAFETY: `isinstance(end_cause, dict)` of this line; the only key read is `kind`.
            if isinstance(end_cause, dict) and cast('dict[str, object]', end_cause).get('kind') == 'DEADLINE':
                return StepEndKind.DEADLINE_PASSED
            return StepEndKind.FAILED
        case _:
            raise HorsiesDefect('hook_step_end_kind', f'the step state {step_state!r} is none of the four step states of an end hook')


# SAFETY: `end_cause` and `outcome` are parts of parsed JSON read only after an `isinstance(..., dict)` check, and `out_tp` and `err_tp` are type expressions.
def _decode_hook_end_value(
    *,
    end_kind_str: str,
    end_cause: object,
    outcome: object,
    ended_at: datetime,
    out_tp: object,
    err_tp: object,
) -> Ok[object] | Err[DecodeFailure]:
    # SAFETY: `isinstance(end_cause, dict)` of this line; every key read is checked before use.
    cause_dict = cast('dict[str, object]', end_cause) if isinstance(end_cause, dict) else {}
    # SAFETY: `isinstance(outcome, dict)` of this line; every key read is checked before use.
    out_dict = cast('dict[str, object]', outcome) if isinstance(outcome, dict) else {}
    match end_kind_str:
        case 'COMPLETED':
            done = decode_parsed(out_dict.get('value'), out_tp)
            if isinstance(done, Err):
                return done
            return Ok(Completed(done.value))
        case 'CANCELLED':
            return Ok(cancelled_end(_parse_cancel_cause(_hook_text_fact(cause_dict, 'code', 'end_cause')), ended_at))
        case 'DEADLINE_PASSED':
            return Ok(deadline_passed_end(_parse_deadline_cause(_hook_text_fact(cause_dict, 'code', 'end_cause')), ended_at))
        case 'FAILED':
            return _decode_failed_hook_end(cause_dict, out_dict, ended_at, err_tp)
        case _:
            raise HorsiesDefect('hook_end_value', f'the end kind {end_kind_str!r} is none of the four end kinds of a run')


# SAFETY: the dicts are JSON objects from the core read with `.get` and checked with `isinstance`, and `err_tp` is a type expression.
def _decode_failed_hook_end(
    cause_dict: dict[str, object],
    out_dict: dict[str, object],
    ended_at: datetime,
    err_tp: object,
) -> Ok[object] | Err[DecodeFailure]:
    if cause_dict.get('kind') == 'WORKFLOW_FAILURE':
        code_str = _hook_text_fact(cause_dict, 'code', 'end_cause')
        reason_str = _hook_text_fact(cause_dict, 'reason', 'end_cause')
        wf_code: BuiltInCode | WorkflowFailureCause = (
            WorkflowFailureCause(code_str)
            if code_str in _WORKFLOW_FAILURE_VALUES
            else _parse_builtin_code(code_str)
        )
        return Ok(system_failure_end(wf_code, reason_str, ended_at))
    err_code = _hook_text_fact(out_dict, 'code', 'outcome')
    err_msg = out_dict.get('message')
    err_data = out_dict.get('data')
    data_bytes: bytes | None = None
    if err_data is not None:
        encoded = encode_value(err_data)
        if isinstance(encoded, Err):
            return Err(decode_failure_of_encode(encoded.error))
        data_bytes = encoded.value
    error_map = extract_error_classes(err_tp)
    return decode_error_outcome(
        err_code,
        err_msg if isinstance(err_msg, str) else None,
        data_bytes,
        error_map,
        ended_at=ended_at,
    )


def cancelled_end(cause: CancelCause, ended_at: datetime) -> NotCompleted[Cancelled]:
    return NotCompleted(Cancelled[CancelCause](code=cause, ended_at=ended_at, subject=_END_SUBJECT, detail=cause.value))


def deadline_passed_end(cause: DeadlineCause, ended_at: datetime) -> NotCompleted[DeadlinePassed]:
    return NotCompleted(
        DeadlinePassed[DeadlineCause](code=cause, ended_at=ended_at, subject=_END_SUBJECT, detail=cause.value)
    )


def system_failure_end(
    code: BuiltInCode | WorkflowFailureCause, detail: str | None, ended_at: datetime
) -> NotCompleted[SystemFailure]:
    return NotCompleted(
        SystemFailure[BuiltInCode | WorkflowFailureCause](
            code=code, ended_at=ended_at, subject=_END_SUBJECT, detail=detail
        )
    )


def failed_outcome_returned_end(
    cause: ReturnedOutcome, detail: str | None, ended_at: datetime
) -> NotCompleted[FailedOutcomeReturned]:
    return NotCompleted(
        FailedOutcomeReturned(cause=cause, ended_at=ended_at, subject=_END_SUBJECT, detail=detail)
    )


def end_join_not_met_end(not_completed: tuple[str, ...], total: int, ended_at: datetime) -> NotCompleted[EndJoinNotMet]:
    return NotCompleted(
        EndJoinNotMet(
            not_completed=not_completed,
            total=total,
            ended_at=ended_at,
            subject=_END_SUBJECT,
            detail=f'the graph ended and {total} needed nodes did not complete',
        )
    )


def require_ended_at(ended_at: datetime | None, subject: str, what: str) -> datetime:
    """Return `ended_at`; a missing instant is a `HorsiesDefect` that names the missing core fact."""
    if ended_at is None:
        raise HorsiesDefect(subject, f'core fact missing: the outcome {what} carries no ended_at instant')
    return ended_at


def cancelled_ordeadline_passed_end(
    subject: str,
    *,
    ended_at: datetime | None,
    cancel_cause: str | None,
    deadline_cause: str | None,
) -> NotCompleted[Cancelled] | NotCompleted[DeadlinePassed]:
    """Build the ended-without-value outcome from the facts the core gives.

    A `deadline_cause` makes `DeadlinePassed`; a `cancel_cause` makes `Cancelled`. A missing instant, or neither
    cause, is a `HorsiesDefect` that names the missing core fact.
    """
    at = require_ended_at(ended_at, subject, 'of a cancelled step')
    if deadline_cause is not None:
        return deadline_passed_end(DeadlineCause(deadline_cause), at)
    if cancel_cause is not None:
        return cancelled_end(CancelCause(cancel_cause), at)
    raise HorsiesDefect(subject, 'core fact missing: a cancelled outcome carries neither cancel_cause nor deadline_cause')


# SAFETY: `raw` is a part of parsed JSON: the function returns it only when `isinstance` says it is a `str`, else `None`.
def _optional_text(raw: object) -> str | None:
    return raw if isinstance(raw, str) else None


# SAFETY: `raw` is a part of parsed JSON: it is `None`, a `str` that is parsed, or else a `HorsiesDefect` that names the subject.
def _optional_instant(raw: object, subject: str) -> datetime | None:
    """The instant the core sent, or `None` when it sent none. A text that is no instant is a core fault."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise HorsiesDefect(subject, f'core returned an ended_at that is not text: {raw!r}')
    parsed = parse_iso_datetime(raw)
    if isinstance(parsed, Err):
        raise HorsiesDefect(subject, f'core returned an instant that does not parse: {parsed.error.message}')
    return parsed.value


# SAFETY: `d` is a JSON object from the core with fixed keys: each key is read with `.get` and checked with `isinstance` before use.
def _required_hook_instant(d: dict[str, object], subject: str) -> datetime:
    return require_ended_at(_optional_instant(d.get('ended_at'), subject), subject, 'of a hook input')


def parse_iso_datetime(text: str) -> Ok[datetime] | Err[ValueRefused]:
    """Parse an RFC 3339 / ISO-8601 timezone-aware timestamp."""
    normalized = text[:-1] + '+00:00' if text.endswith('Z') else text
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return Err(ValueRefused('datetime', 'not an ISO datetime'))
    if dt.tzinfo is None or dt.utcoffset() is None:
        return Err(ValueRefused('datetime', 'datetime must be timezone-aware'))
    return Ok(dt)


# SAFETY: `error_type` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks.
def declared_error_classes(error_type: object) -> list[type]:
    """The classes of a declared error type or union that carry an error code of any kind (ignoring `Never`)."""
    classes: list[type] = []
    for member in _flatten_union(error_type):
        unwrapped = unwrap_type(member)
        if is_never_type(unwrapped) or unwrapped is object or unwrapped is Any or unwrapped is EncodedError:
            continue
        if isinstance(unwrapped, type) and error_code_mark_of(unwrapped) is not None:
            classes.append(unwrapped)
    return classes


# SAFETY: `error_type` is a Python type expression (class, alias, generic, `Annotated`, union): the function reads it only through `declared_error_classes`.
def extract_error_classes(error_type: object) -> dict[str, type]:
    """Extract `{code: cls}` from a declared error type or union (ignoring `Never`). A class whose code is not text
    is left out here and refused by the check of the definitions (`declared_error_code_problems`)."""
    out: dict[str, type] = {}
    for cls in declared_error_classes(error_type):
        code = error_code_of(cls)
        if code is not None:
            out[code] = cls
    return out


# SAFETY: `err_obj` is a user value of any type that the task body returned as `Err`; the function reads its class with `error_code_of` and raises `HorsiesDefect` when the class is not a declared error.
def extract_declared_error_payload(err_obj: object) -> Ok[tuple[str, str | None, bytes | None]] | Err[EncodeFailure]:
    """Extract `(code, message, data_bytes)` from a declared `@horsies.error` instance.

    Failure: `Err(EncodeFailure)` when the error data cannot cross the wire. An instance of a class that is not
    decorated with `@horsies.error` is a `HorsiesDefect`: the types make it impossible.
    """
    cls = type(err_obj)
    code = error_code_of(cls)
    if code is None:
        raise HorsiesDefect('codec.error_payload', f'Err value of type {cls.__name__} is not decorated with @horsies.error')
    data_bytes = encode_value(err_obj)
    if isinstance(data_bytes, Err):
        return data_bytes
    raw_message = getattr(err_obj, 'message', None)
    message = raw_message if isinstance(raw_message, str) else None
    return Ok((code, message, data_bytes.value))


# SAFETY: `reason` is the reason of a returned failed outcome, of any reason class; the function gives the extra data text of the classes that have it and `None` for any other.
def _reason_extra_data_text(reason: object) -> str | None:
    if isinstance(reason, EndJoinNotMet):
        return json.dumps(
            {
                'not_completed_node_ids': [str(node) for node in reason.not_completed],
                'total_not_completed': reason.total,
            },
            separators=(',', ':'),
            sort_keys=True,
        )
    if isinstance(reason, NodeSkipped):
        return json.dumps({'node': reason.node}, separators=(',', ':'), sort_keys=True)
    if isinstance(reason, ChildStepReleased):
        released = reason.released_at
        aware = released if released.tzinfo is not None else released.replace(tzinfo=timezone.utc)
        released_micros = int(aware.timestamp() * 1_000_000)
        return json.dumps(
            {'child': str(reason.child), 'released_at_micros': released_micros},
            separators=(',', ':'),
            sort_keys=True,
        )
    return None


# SAFETY: `code` is a reason code of a returned failed outcome, a member of a code catalog or any other value that its author set; the function reads its text.
def _returned_code_text(code: object) -> str:
    value = getattr(code, 'value', None)
    return value if isinstance(value, str) else str(code)


_REASON_CODE_ENUMS: Final[tuple[type[enum.StrEnum], ...]] = (
    TransientCode,
    DeployCode,
    CallerTransactionCode,
    InvalidCallCode,
    ReasonCode,
    BuiltInCode,
    WorkflowFailureCause,
    CancelCause,
    DeadlineCause,
)


def _reason_code_of_text(code: str) -> AnyCode | None:
    """The reason code member with the text `code`, or `None` when no closed reason catalog lists it. A text that two
    catalogs list gives the member of the first catalog in `_REASON_CODE_ENUMS`."""
    for code_enum in _REASON_CODE_ENUMS:
        for member in code_enum:
            if member.value == code:
                return member
    return None


# SAFETY: the envelope is the stored JSON object of a returned failed outcome: text keys, and values that are text, numbers, `None` or nested objects; `json.dumps` writes it.
def _returned_outcome_envelope(
    cause: ReturnedOutcome,
    *,
    seen: set[int] | None = None,
    depth: int = 1,
) -> dict[str, object]:
    if seen is None:
        seen = set()
    if depth > MAX_STORED_JSON_DEPTH:
        raise HorsiesDefect(
            'failed outcome',
            f'the returned failed outcome cause nests deeper than {MAX_STORED_JSON_DEPTH} levels',
        )
    if id(cause) in seen:
        raise HorsiesDefect('failed outcome', 'the returned failed outcome cause is cyclic')
    if isinstance(cause, ReturnedDeclaredError):
        return {
            'v': 1,
            'kind': 'DECLARED_ERROR',
            'outcome': type(cause).__name__,
            'code': cause.code,
            'message': None,
            'data_text': cause.data.text,
            'ended_at_micros': None,
            'cause': None,
        }
    if isinstance(cause, FailedOutcome):
        return {
            'v': 1,
            'kind': 'FAILED_OUTCOME',
            'outcome': type(cause).__name__,
            'code': _returned_code_text(cause.code),
            'message': cause.detail,
            'data_text': None,
            'ended_at_micros': None,
            'cause': None,
        }
    seen.add(id(cause))
    nested = _returned_outcome_envelope(cause.cause, seen=seen, depth=depth + 1)
    return {
        'v': 1,
        'kind': 'FAILED_OUTCOME',
        'outcome': type(cause).__name__,
        'code': BuiltInCode.FAILED_OUTCOME_RETURNED.value,
        'message': cause.detail,
        'data_text': None,
        'ended_at_micros': None,
        'cause': nested,
    }


# SAFETY: `outcome` is the value that a task body returned, of any type; the function gives `None` for a value that is no failed outcome.
def encode_failed_outcome_error_data(outcome: object) -> bytes | None:
    """The canonical JSON text of a failed outcome that a body returned, as the
    core stores it in the end's `error_data`. Returns `None` when the value is
    not a failed outcome."""
    cls = type(outcome)
    declared_code = error_code_of(cls)
    if declared_code is not None:
        payload = extract_declared_error_payload(outcome)
        if isinstance(payload, Err):
            raise HorsiesDefect(
                'failed outcome',
                f'the data of the declared error cannot be encoded: {payload.error.message}',
            )
        code, message, data = payload.value
        raw_message = getattr(outcome, 'message', None)
        if not isinstance(message, str):
            message = raw_message if isinstance(raw_message, str) else None
        if data is None:
            raise HorsiesDefect('failed outcome', 'the declared error has no encoded data for its returned outcome envelope')
        # SAFETY: the envelope is the stored JSON object of a returned failed outcome: text keys, and values that are text, numbers, `None` or nested objects; `json.dumps` writes it.
        envelope: dict[str, object] = {
            'v': 1,
            'kind': 'DECLARED_ERROR',
            'outcome': cls.__name__,
            'code': code,
            'message': message,
            'data_text': data.decode('utf-8'),
            'ended_at_micros': None,
            'cause': None,
        }
        return json.dumps(envelope, separators=(',', ':'), sort_keys=True).encode('utf-8')
    reason = getattr(outcome, 'reason', None)
    if reason is None:
        return None
    from horsies._outcome_support import reason_code_of_failed_outcome

    code = reason_code_of_failed_outcome(outcome)
    raw_detail = getattr(reason, 'detail', None)
    detail = raw_detail if isinstance(raw_detail, str) else None
    # SAFETY: the envelope is the stored JSON object of a returned failed outcome: text keys, and values that are text, numbers, `None` or nested objects; `json.dumps` writes it.
    cause: dict[str, object] | None = None
    if code == BuiltInCode.FAILED_OUTCOME_RETURNED.value:
        nested = getattr(reason, 'cause', None)
        if not isinstance(nested, (ReturnedDeclaredError, FailedOutcome, FailedOutcomeWithCause)):
            raise HorsiesDefect(
                'failed outcome',
                'the returned failed outcome reason FAILED_OUTCOME_RETURNED has no typed cause',
            )
        cause = _returned_outcome_envelope(nested)
    ended = getattr(reason, 'ended_at', None)
    ended_micros: int | None = None
    if isinstance(ended, datetime):
        aware = ended if ended.tzinfo is not None else ended.replace(tzinfo=timezone.utc)
        ended_micros = int(aware.timestamp() * 1_000_000)
    envelope = {
        'v': 1,
        'kind': 'FAILED_OUTCOME',
        'outcome': cls.__name__,
        'code': code,
        'message': detail,
        'data_text': _reason_extra_data_text(reason),
        'ended_at_micros': ended_micros,
        'cause': cause,
    }
    return json.dumps(envelope, separators=(',', ':'), sort_keys=True).encode('utf-8')


# SAFETY: `envelope` is the parsed JSON object of a stored returned failed outcome: the function checks each member before it uses it.
def _decode_returned_outcome_envelope(
    envelope: Mapping[str, object],
    error_map: Mapping[str, type],
    fallback_ended_at: datetime | None,
    depth: int = 1,
) -> Ok[ReturnedOutcome] | Err[DecodeFailure]:
    if depth > MAX_STORED_JSON_DEPTH:
        return Err(
            ValueRefused(
                'returned failed outcome',
                f'the returned failed outcome cause nests deeper than {MAX_STORED_JSON_DEPTH} levels',
            )
        )
    kind = envelope.get('kind')
    code = envelope.get('code')
    if envelope.get('v') != 1 or not isinstance(kind, str) or not isinstance(code, str):
        return Err(ValueRefused('returned failed outcome', 'the returned failed outcome envelope has no v=1, kind and code'))
    raw_message = envelope.get('message')
    message = raw_message if isinstance(raw_message, str) else None
    raw_data_text = envelope.get('data_text')
    if raw_data_text is not None and not isinstance(raw_data_text, str):
        return Err(ValueRefused('returned failed outcome', 'the returned outcome data_text is not text'))
    data_bytes: bytes | None = None
    if isinstance(raw_data_text, str):
        data_bytes = raw_data_text.encode('utf-8')
        parsed = parse_json_bytes(data_bytes)
        if isinstance(parsed, Err):
            return parsed
    raw_micros = envelope.get('ended_at_micros')
    inner_ended_at = fallback_ended_at
    if isinstance(raw_micros, int) and not isinstance(raw_micros, bool):
        try:
            inner_ended_at = datetime.fromtimestamp(raw_micros / 1_000_000, tz=timezone.utc)
        except (OverflowError, ValueError, OSError) as cause:
            return Err(ValueRefused('returned failed outcome', f'ended_at_micros {raw_micros} is out of range: {cause}'))
    if kind == 'DECLARED_ERROR':
        if data_bytes is None:
            return Err(
                ValueRefused(
                    'returned failed outcome',
                    'the declared error cause has no data_text; absent data is not the JSON value null',
                )
            )
        return Ok(ReturnedDeclaredError(code=code, data=make_encoded_value(data_bytes)))
    if kind != 'FAILED_OUTCOME':
        return Err(ValueRefused('returned failed outcome', f'unknown returned failed outcome kind {kind!r}'))
    if code == BuiltInCode.FAILED_OUTCOME_RETURNED.value:
        raw_cause = envelope.get('cause')
        if not isinstance(raw_cause, dict):
            return Err(ValueRefused('returned failed outcome', 'the nested returned cause is not an object'))
        nested = _decode_returned_outcome_envelope(
            # SAFETY: the isinstance above proves a dict; the keys of a JSON object are text.
            cast('Mapping[str, object]', raw_cause),
            error_map,
            inner_ended_at,
            depth + 1,
        )
        if isinstance(nested, Err):
            return nested
        return Ok(FailedOutcomeWithCause(detail=message, cause=nested.value))
    # The code is the reason code of the returned outcome (of any reason catalog: an invalid call, a transient fault,
    # a deploy problem, a built-in end), not the code of a run end, so it is checked against the reason catalogs only.
    reason_code = _reason_code_of_text(code)
    if reason_code is None:
        return Err(ValueRefused('returned failed outcome', f'{code!r} is not a reason code of a returned outcome'))
    return Ok(FailedOutcome(code=reason_code, detail=message))


def _decode_returned_failed_outcome(
    data_bytes: bytes,
    error_map: Mapping[str, type],
    ended_at: datetime | None,
) -> Ok[ReturnedOutcome] | Err[DecodeFailure]:
    try:
        parsed: object = json.loads(data_bytes.decode('utf-8'))
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as cause:
        return Err(BytesNotJson(detail=str(cause)))
    if not isinstance(parsed, dict):
        return Err(WrongJsonKind(expected='object', found=_found(parsed)))
    # SAFETY: the isinstance above proves a dict; the keys of a JSON object are text.
    envelope = cast('dict[str, object]', parsed)
    return _decode_returned_outcome_envelope(envelope, error_map, ended_at)


def decode_error_outcome(
    code: str,
    message: str | None,
    data_bytes: bytes | None,
    error_map: Mapping[str, type],
    *,
    ended_at: datetime | None = None,
    return_encoded: bool = False,
) -> Ok[object] | Err[DecodeFailure]:
    """Decode a failed run/step error into a declared error instance, `EncodedError`, or built-in failure.

    `ended_at` is needed only for the outcomes that carry an end instant (everything except a declared error or an
    `EncodedError`); a missing instant for one of those is a `HorsiesDefect` naming the missing core fact.
    Failure: `Err(DecodeFailure)` when the stored error data does not fit the declared error class.
    """
    subject = 'decode_error_outcome'
    if code == BuiltInCode.FAILED_OUTCOME_RETURNED.value:
        ended_at_instant = require_ended_at(ended_at, subject, code)
        if data_bytes is None:
            return Err(ValueRefused('returned failed outcome', 'the returned failed outcome end has no error_data envelope'))
        decoded = _decode_returned_failed_outcome(data_bytes, error_map, ended_at_instant)
        if isinstance(decoded, Err):
            return decoded
        return Ok(failed_outcome_returned_end(decoded.value, message, ended_at_instant))
    if code == WorkflowFailureCause.END_JOIN_NOT_MET.value:
        not_completed: tuple[str, ...] = ()
        total = 0
        if data_bytes is not None:
            parsed = parse_json_bytes(data_bytes)
            parsed_value: object = parsed.value if isinstance(parsed, Ok) else None
            if isinstance(parsed_value, dict):
                # SAFETY: `isinstance(parsed_value, dict)` above; every key read is checked before use.
                d = cast('dict[str, object]', parsed_value)
                raw_nc = d.get('not_completed_node_ids')
                if isinstance(raw_nc, list):
                    # SAFETY: `isinstance(raw_nc, list)` above; each element is converted with `str`.
                    not_completed = tuple(str(x) for x in cast('list[object]', raw_nc))
                raw_tot = d.get('total_not_completed')
                if isinstance(raw_tot, int) and not isinstance(raw_tot, bool):
                    total = raw_tot
        return Ok(
            NotCompleted(
                EndJoinNotMet(
                    not_completed=not_completed,
                    total=total,
                    ended_at=require_ended_at(ended_at, subject, code),
                    subject=_END_SUBJECT,
                    detail=f'the graph ended and {total} needed nodes did not complete',
                )
            )
        )
    if code in _CANCEL_CAUSE_VALUES:
        return Ok(cancelled_end(CancelCause(code), require_ended_at(ended_at, subject, code)))
    deadline = deadline_cause_from_code(code)
    if deadline is not None:
        return Ok(deadline_passed_end(deadline, require_ended_at(ended_at, subject, code)))
    if code in _WORKFLOW_FAILURE_VALUES:
        return Ok(
            system_failure_end(WorkflowFailureCause(code), message, require_ended_at(ended_at, subject, code))
        )
    if code in _BUILTIN_CODE_VALUES:
        return Ok(system_failure_end(BuiltInCode(code), message, require_ended_at(ended_at, subject, code)))
    if return_encoded:
        if data_bytes is None:
            return Ok(EncodedError(code=code, data=None))
        decoded = decode_bytes(data_bytes, EncodedValue)
        if isinstance(decoded, Err):
            return decoded
        # SAFETY: `decode_bytes` with the target `EncodedValue` gives a value of that type.
        return Ok(EncodedError(code=code, data=cast('EncodedValue', decoded.value)))
    err_cls = error_map.get(code)
    if err_cls is not None:
        if data_bytes is not None:
            return decode_bytes(data_bytes, err_cls)
        return _decode_dataclass({}, err_cls, error_map=None)
    raise HorsiesDefect(
        subject,
        f'core fact unknown: the failure code {code!r} is not in the catalog and no error class declares it',
    )


# SAFETY: `member` is a member of a hook input that the core wrote: a JSON object whose values are read one by one and checked.
def _hook_text_fact(member: Mapping[str, object], key: str, part: str) -> str:
    """The text `key` of the `part` member of a hook input. The core writes it for every end kind that reads it
    (`core/src/workflow_engine/hooks/input_text.rs`); a missing or non-text value is a defect."""
    value = member.get(key)
    if not isinstance(value, str):
        raise HorsiesDefect('hook input', f'core fact missing: the {part} member of the hook input has no text {key!r} (found {value!r})')
    return value


def _parse_cancel_cause(raw: str) -> CancelCause:
    if raw not in _CANCEL_CAUSE_VALUES:
        raise HorsiesDefect('hook input', f'core fact unknown: the cancel cause {raw!r} is not in the catalog')
    return CancelCause(raw)


def deadline_cause_from_code(code: str) -> DeadlineCause | None:
    """The deadline cause that `code` names, or `None` when `code` names no deadline cause."""
    return DeadlineCause(code) if code in _DEADLINE_CAUSE_VALUES else None


def _parse_deadline_cause(raw: str) -> DeadlineCause:
    if raw not in _DEADLINE_CAUSE_VALUES:
        raise HorsiesDefect('hook input', f'core fact unknown: the deadline cause {raw!r} is not in the catalog')
    return DeadlineCause(raw)


def _parse_builtin_code(raw: str) -> BuiltInCode:
    if raw not in _BUILTIN_CODE_VALUES:
        raise HorsiesDefect('hook input', f'core fact unknown: the failure code {raw!r} is not in the catalog')
    return BuiltInCode(raw)


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks.
def _flatten_union(tp: object) -> list[object]:
    unwrapped = unwrap_type(tp)
    origin = get_origin(unwrapped)
    if origin is typing.Union or origin is types.UnionType:
        items: list[object] = []
        for arg in get_args(unwrapped):
            items.extend(_flatten_union(arg))
        return items
    return [unwrapped]


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks. A type that cannot cross the wire is reported in the returned problem list.
def check_wire_type(tp: object, *, subject: str) -> list[tuple[str, str]]:
    """Validate statically whether `tp` can cross the wire; returns `(subject, detail)` problem tuples."""
    problems: list[tuple[str, str]] = []
    _walk_wire_type(tp, subject=subject, seen=set(), problems=problems)
    return problems


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks. A type that cannot cross the wire is appended to `problems`.
def _walk_wire_type(
    tp: object,
    *,
    subject: str,
    seen: set[int],
    problems: list[tuple[str, str]],
) -> None:
    if id(tp) in seen:
        return
    seen.add(id(tp))
    u = unwrap_type(tp)
    if u is Any or u is object or is_none_type(u) or is_never_type(u) or isinstance(u, typing.TypeVar):
        return
    known_scalar_types: tuple[object, ...] = (
        bool,
        int,
        float,
        str,
        bytes,
        uuid.UUID,
        datetime,
        date,
        time,
        Decimal,
        timedelta,
        EncodedValue,
        EncodedError,
        TaskRunId,
        WorkflowRunId,
        QuarantineId,
        WorkerId,
        FeedPosition,
        ChangeToken,
        PageCursor,
        TaskRunRef,
        DurableRunRef,
        GraphRunRef,
        SystemFailure,
        FailedOutcomeReturned,
        Cancelled,
        DeadlinePassed,
        EndJoinNotMet,
        NodeSkipped,
        NodeNotEnded,
        ChildStepReleased,
    )
    if any(u == known for known in known_scalar_types):
        return

    origin = get_origin(u)
    args = get_args(u)
    if origin is Literal:
        return
    if origin in (SystemFailure, Cancelled, DeadlinePassed):
        return
    if origin in (
        typing.Union, types.UnionType, list, Sequence, typing.Sequence, tuple, frozenset, set, Ok, Err, Completed, NotCompleted
    ):
        for arg in args:
            if arg is not Ellipsis:
                _walk_wire_type(arg, subject=subject, seen=seen, problems=problems)
        return
    if origin in (dict, Mapping, typing.Mapping):
        if len(args) >= 1:
            k_tp = unwrap_type(args[0])
            if k_tp is not str and k_tp is not Any and k_tp is not object:
                problems.append((subject, f'JSON object keys must be str, not {k_tp!r}'))
        if len(args) >= 2:
            _walk_wire_type(args[1], subject=subject, seen=seen, problems=problems)
        return
    from horsies._context import RunEndHookInput, StepEndHookInput

    hook_input_types: tuple[object, ...] = (RunEndHookInput, StepEndHookInput)
    if any(u == hook_type for hook_type in hook_input_types) or origin in (RunEndHookInput, StepEndHookInput, TaskRunRef, DurableRunRef, GraphRunRef):
        for arg in args:
            _walk_wire_type(arg, subject=subject, seen=seen, problems=problems)
        return
    if isinstance(origin, type) and dataclasses.is_dataclass(origin):
        # SAFETY: `__parameters__` of a generic class is a tuple of its type parameters (the `typing` contract); `getattr` gives `()` when absent.
        params = cast('tuple[object, ...]', getattr(origin, '__parameters__', ()))
        type_map = dict(zip(params, args, strict=False))
        for field_name, field_tp in _safe_type_hints(origin).items():
            resolved = _substitute_type_params(field_tp, type_map) if type_map else field_tp
            _walk_wire_type(resolved, subject=f'{subject}.{field_name}', seen=seen, problems=problems)
        return
    if isinstance(u, type):
        # SAFETY: `isinstance(u, type)` above.
        u_cls = cast('type[object]', u)
        if issubclass(u_cls, enum.Enum):
            return
        if typing.is_typeddict(u_cls) or dataclasses.is_dataclass(u_cls) or _is_pydantic_model_class(u_cls):
            for field_name, field_tp in _safe_type_hints(u_cls).items():
                _walk_wire_type(field_tp, subject=f'{subject}.{field_name}', seen=seen, problems=problems)
            return
        if u_cls in (list, tuple, dict, frozenset, set):
            return
    problems.append((subject, f'type {u!r} cannot cross the wire'))


# SAFETY: `fn` is a task or workflow callable of any signature: the function reads its annotations with `typing.get_type_hints` and keeps the defaults when it has none.
def extract_callable_types(fn: object) -> tuple[object, object, object, bool]:
    """Extract `(input_type, ok_type, err_type, is_async)` from a task/workflow callable."""
    is_async = inspect.iscoroutinefunction(fn)
    in_tp: object = object
    ok_tp: object = object
    err_tp: object = Never
    try:
        hints = typing.get_type_hints(fn, include_extras=True)
    except Exception:
        hints = dict(getattr(fn, '__annotations__', {}))
    try:
        # SAFETY: `fn` is a task or workflow callable; `inspect.signature` accepts any callable and raises `TypeError` for one without a signature, which the `except` below handles.
        sig = inspect.signature(cast('typing.Callable[..., object]', fn))
        params = list(sig.parameters.values())
        if len(params) >= 2 and params[1].name in hints:
            in_tp = hints[params[1].name]
    # kein-slop: ignore[no-swallowed-failure] -- a callable without a readable signature (a builtin) has no second parameter: its input type stays `object`
    except (TypeError, ValueError):
        pass
    ret = hints.get('return')
    if ret is not None:
        ok_tp, err_tp = _split_result_return_type(ret)
    return in_tp, ok_tp, err_tp, is_async


# SAFETY: `ret` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks.
def _split_result_return_type(ret: object) -> tuple[object, object]:
    """Extract `(T, E)` from `TaskResult[T, E]`, `WorkflowResult[T, E]`, `GraphEnd[T]`, or `Ok[T] | Err[E]`."""
    from horsies._context import EndRunCancelled, GraphEnd, NewSegment

    u = unwrap_type(ret)
    origin = get_origin(u)
    args = get_args(u)
    if origin is GraphEnd:
        return (args[0] if args else object), Never
    if origin is Ok:
        return (args[0] if args else object), Never
    if origin in (typing.Union, types.UnionType):
        ok_types: list[object] = []
        err_types: list[object] = []
        non_result_members: tuple[object, ...] = (EndRunCancelled, NewSegment)
        for member in _flatten_union(u):
            mu = unwrap_type(member)
            mo = get_origin(mu)
            ma = get_args(mu)
            if any(mu == non_result for non_result in non_result_members):
                continue
            if mo is Ok:
                ok_types.append(ma[0] if ma else object)
            elif mo is Err:
                e_arg = ma[0] if ma else Never
                if not is_never_type(e_arg):
                    err_types.append(e_arg)
        ok_tp = _join_union(ok_types) if ok_types else object
        err_tp = _join_union(err_types) if err_types else Never
        return ok_tp, err_tp
    return object, Never


def _join_union(items: Sequence[object]) -> object:
    if not items:
        return Never
    acc = items[0]
    for item in items[1:]:
        # SAFETY: `typing.Union` is called with two type expressions that exist only at run time; the type checker accepts a type expression only in an annotation.
        acc = typing.Union[acc, item]  # pyright: ignore[reportInvalidTypeForm]
    return acc


def extract_signal_reply_type(sig_cls: type[object]) -> object:
    """Extract `R` from `class MySignal(Signal[R])` (returns `Never` for `Signal` / `Signal[Never]`)."""
    from horsies._definitions import Signal

    for base in getattr(sig_cls, '__orig_bases__', ()):
        origin = get_origin(base)
        if origin is Signal:
            args = get_args(base)
            return args[0] if args else Never
    return Never


class ValueCodecBridgeAdapter:
    """Adapts a v9 `ValueCodec` object to `bridge/src/value_codec.rs` (`dict` context protocol)."""

    __slots__ = ('_codec',)
    _codec: ValueCodec

    def __init__(self, codec: ValueCodec) -> None:
        self._codec = codec

    # SAFETY: the dict is the codec context that `bridge/src/value_codec.rs` builds with the fixed keys `role` and `root`; both are converted with `str` and parsed into closed types.
    def _build_context(self, raw_ctx: dict[str, object]) -> CodecContext:
        from horsies._app import CodecContext, CodecHeldCallRoot, CodecRole, CodecScheduleRoot

        role = CodecRole(str(raw_ctx['role']))
        raw_root = str(raw_ctx['root'])
        root: TaskRunId | WorkflowRunId | CodecScheduleRoot | CodecHeldCallRoot
        if raw_root.startswith('tr_'):
            parsed_task = TaskRunId.parse(raw_root)
            if not isinstance(parsed_task, Ok):
                raise HorsiesDefect('codec.root', f'the core sent an invalid TaskRunId codec root {raw_root!r}')
            root = parsed_task.value
        elif raw_root.startswith('wr_'):
            parsed_wf = WorkflowRunId.parse(raw_root)
            if not isinstance(parsed_wf, Ok):
                raise HorsiesDefect('codec.root', f'the core sent an invalid WorkflowRunId codec root {raw_root!r}')
            root = parsed_wf.value
        elif raw_root.startswith('sc_'):
            root = CodecScheduleRoot(uuid.UUID(raw_root[3:]))
        elif raw_root.startswith('hc_'):
            root = CodecHeldCallRoot(uuid.UUID(raw_root[3:]))
        else:
            root_uuid = uuid.UUID(raw_root)
            if role is CodecRole.STORED_SCHEDULE_INPUT:
                root = CodecScheduleRoot(root_uuid)
            else:
                root = WorkflowRunId._from_uuid(root_uuid)
        return CodecContext(role=role, root=root)

    # SAFETY: the dict is the codec context that `bridge/src/value_codec.rs` builds with the fixed keys `role` and `root`; `_build_context` parses it.
    def encode(self, data: bytes, raw_ctx: dict[str, object]) -> bytes:
        ctx = self._build_context(raw_ctx)
        return self._codec.encode(data, ctx)

    # SAFETY: the dict is the codec context that `bridge/src/value_codec.rs` builds with the fixed keys `role` and `root`; `_build_context` parses it.
    def decode(self, data: bytes, raw_ctx: dict[str, object]) -> bytes | None:
        ctx = self._build_context(raw_ctx)
        return self._codec.decode(data, ctx)
