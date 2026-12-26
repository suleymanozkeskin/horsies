"""Strict JSON wire codec, type inspection, and ValueCodec adapter."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import base64
import calendar
import dataclasses
import enum
import functools
import importlib
import inspect
import json
import math
import re
import sys
import types
import typing
import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from time import perf_counter
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Final, Literal, Never, Protocol, TypeIs, cast, final, get_args, get_origin, runtime_checkable

import horsies._core as _core
from horsies._catalog.defaults import MAX_VALUE_JSON_DEPTH, STORED_VALUE_MAXIMUM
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
    BuiltInFailure,
    ValueErased,
)
from horsies._outcome_support import reason_code_of_failed_outcome
from horsies.core.end_kind import run_end_kind_of
from horsies.core.graph_mistake import GraphBuildMistake, GraphBuildMistakeCode
from horsies.core.pieces import Pieces, at_once
from horsies.core.codec_failures import (
    BytesNotJson,
    AboveStoredMaximum,
    CoreRefusedValue,
    DatetimeNotTimezoneAware,
    DatetimeOutsideUtcYears,
    DecodeFailure,
    EncodeFailure,
    ErrorCodeNotDeclared,
    MemberMissing,
    MemberNotInType,
    NestingTooDeep,
    TextAboveLimit,
    NoUnionBranch,
    NumberNotFinite,
    ObjectKeyNotText,
    TextNotUtf8,
    TypeCannotCrossWire,
    ValueRefused,
    WrongJsonKind,
    decode_failure_of_encode,
    entry_place,
    key_place,
    path_under,
)
from horsies.core.pydantic_rules import rule_text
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
    ChildProcessIncidentId,
    WorkerId,
    WorkflowRunId,
)

if TYPE_CHECKING:
    import horsies._app as _app_mod
    import horsies._context as _ctx_mod
    import horsies._definitions as _defs_mod
    import horsies.core.body_log as _body_log_mod
    from horsies._app import CodecContext, CodecRoot, ValueCodec
else:
    class _LazyMod:
        __slots__ = ('_name', '_mod')

        def __init__(self, name: str) -> None:
            self._name = name
            self._mod: types.ModuleType | None = None

        def __getattr__(self, attr: str) -> Any:
            mod = self._mod
            if mod is None:
                mod = sys.modules.get(self._name)
                if mod is None:
                    mod = importlib.import_module(self._name)
                self._mod = mod
            return getattr(mod, attr)

    _app_mod = _LazyMod('horsies._app')
    _ctx_mod = _LazyMod('horsies._context')
    _defs_mod = _LazyMod('horsies._definitions')
    _body_log_mod = _LazyMod('horsies.core.body_log')

_END_SUBJECT: Final[ReasonSubject] = ReasonSubject(call=CallName.WAIT, target=None)
"""The subject of a run end that a wait or a body reads. `app.step` gives its own."""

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

    # SAFETY: the codec reads the keys of `model_fields` and, through `pydantic_fields`, the type and the alias of each field info.
    model_fields: ClassVar[Mapping[str, object]]
    # SAFETY: pydantic's `ConfigDict` is a `TypedDict`; the codec reads three of its booleans (`pydantic_fields`).
    model_config: ClassVar[Mapping[str, object]]
    __pydantic_root_model__: ClassVar[bool]
    __pydantic_complete__: ClassVar[bool]

    @classmethod
    def model_rebuild(cls, *, raise_errors: bool) -> bool | None: ...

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

    # SAFETY: pydantic types it `type[Any] | None`: the declared type of the field, a Python type expression that `decode_parsed` reads.
    annotation: object
    # SAFETY: pydantic types it `str | AliasPath | AliasChoices | None`; `_validation_alias_places` reads each kind.
    validation_alias: object

    def is_required(self) -> bool: ...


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


# SAFETY: `path` holds the steps of a pydantic `AliasPath`: texts and indexes.
@dataclasses.dataclass(frozen=True, slots=True)
class MemberPlace:
    """Where a model field reads a stored value: a top-level member, and the path below it (empty: the member itself)."""

    key: str
    path: tuple[object, ...]


# SAFETY: `field_type` is a Python type expression, which the standard library has no type for.
@dataclasses.dataclass(frozen=True, slots=True)
class PydanticField:
    """The name and the type of a model field, the places that it reads, in the order in which pydantic tries them, and whether
    a value must have it."""

    name: str
    field_type: object
    places: tuple[MemberPlace, ...]
    is_required: bool


def pydantic_fields(tp: type[_PydanticModel]) -> tuple[PydanticField, ...]:
    """The fields of the model with their places: the validation aliases of the field (when the model reads by alias, the
    pydantic default), then its name (when the model reads by name: `validate_by_name` or `populate_by_name`, or when the
    field has no alias).

    A model can name a class that its module defines later: pydantic learns that class at the first use of the model, and
    so does this read."""
    if not tp.__pydantic_complete__:
        _ = tp.model_rebuild(raise_errors=False)
    reads_by_name = tp.model_config.get('validate_by_name') is True or tp.model_config.get('populate_by_name') is True
    reads_by_alias = tp.model_config.get('validate_by_alias') is not False
    fields: list[PydanticField] = []
    for name, info in tp.model_fields.items():
        if not isinstance(info, _PydanticFieldAlias):
            raise HorsiesDefect('codec.decode', f'{tp.__name__}.{name}: model_fields holds a {type(info).__name__} with no validation_alias')
        aliases = _validation_alias_places(info.validation_alias)
        places: list[MemberPlace] = []
        if reads_by_alias:
            places.extend(MemberPlace(key, path) for key, path in aliases)
        if reads_by_name or not aliases:
            places.append(MemberPlace(name, ()))
        fields.append(PydanticField(name, info.annotation, tuple(dict.fromkeys(places)), info.is_required()))
    return tuple(fields)


# SAFETY: `alias` is the `validation_alias` of a pydantic field (`str`, `AliasPath`, `AliasChoices` or `None` in pydantic); the match takes each of those and raises `HorsiesDefect` for any other.
def _validation_alias_places(alias: object) -> tuple[tuple[str, tuple[object, ...]], ...]:
    """The places that a pydantic validation alias reads, each a top-level key and the path below it: a text, the steps
    of an `AliasPath` whose first step is a key, each choice of `AliasChoices`. `None`: the field has no validation alias."""
    match alias:
        case None:
            return ()
        case str():
            return ((alias, ()),)
        case _PydanticAliasPath(path=[str() as first, *rest]):
            return ((first, tuple(rest)),)
        case _PydanticAliasPath():
            return ()
        case _PydanticAliasChoices(choices=choices):
            return tuple(place for choice in choices for place in _validation_alias_places(choice))
        case _:
            raise HorsiesDefect('codec.decode', f'a validation alias of a kind that pydantic does not make: {alias!r}')


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks. `mapping` has type parameters as keys and type expressions as values.
def _substitute_type_params(tp: object, mapping: Mapping[object, object]) -> object:
    """Substitute PEP 695 type parameters inside a type expression.

    An alias inside `tp` stays an alias (`unwrap_type` opens it when it is read): an alias can name itself, as in
    `type Json = dict[str, Json] | str`, and then it has no end."""
    if isinstance(tp, typing.TypeVar):
        return mapping.get(tp, tp)
    origin = get_origin(tp)
    args = get_args(tp)
    if origin is not None and args:
        sub_args = tuple(_substitute_type_params(a, mapping) for a in args)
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
    """The type that a PEP 695 `TypeAliasType` stands for (`TaskResult[int, MyErr]`), one step: an alias inside it stays."""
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


_QUALIFIERS: Final[tuple[object, ...]] = (Annotated, typing.Required, typing.NotRequired, typing.ReadOnly)
"""The forms around a type that say more about its place and leave its wire form as it is."""

_ALIAS_LAYERS_MAXIMUM: Final[int] = 100
"""Engine tuning: the aliases, new types and annotations around one type that are read. A program writes a few; the bound
ends the read of an alias that only names itself."""


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks.
def unwrap_type(tp: object) -> object:
    """Unwrap `TypeAliasType` (plain or parameterized) and `Annotated` layers until the underlying type. An alias that
    stands for nothing but itself (`type A = A`) stays an alias, which has no wire form."""
    current = tp
    for _ in range(_ALIAS_LAYERS_MAXIMUM):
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
        if origin in _QUALIFIERS:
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
    return encode_value_up_to(None, value)


# SAFETY: `value` is a value of the user of any type, as in `encode_value`: the walk checks the type of each part.
def encode_value_up_to(text_limit: int | None, value: object) -> Ok[bytes] | Err[EncodeFailure]:
    """`encode_value` for a text of at most about `text_limit` bytes (`None`: no limit).

    Failure: as `encode_value`, and `TextAboveLimit` as soon as the walk knows that the text is longer. The walk counts a lower
    bound: a text that is only a little longer than the limit is encoded, and the core refuses it by its real size."""
    return at_once(encode_in_pieces(value, WalkWork(limit=text_limit)), None)


# SAFETY: `value` is a value of the user of any type, as in `encode_value`: the walk checks the type of each part.
def encode_in_pieces(value: object, work: WalkWork) -> Pieces[Ok[bytes] | Err[EncodeFailure]]:
    """`encode_value_up_to` in pieces, with the limit of `work`. The write of the JSON text of the whole value is one piece."""
    if isinstance(value, EncodedValue):
        return Ok(value.text.encode('utf-8'))
    native = yield from native_in_pieces(value, work, for_encode=True)
    if isinstance(native, Err):
        return native
    return encode_native_bytes(native.value, value)


# SAFETY: `native` is JSON-native (may contain `_core._RawJson`/`_core._UnsortedSet`), and `original` is the source user value for UTF-8 error paths.
def encode_native_bytes(native: object, original: object) -> Ok[bytes] | Err[EncodeFailure]:
    try:
        return Ok(_core.encode_user_value(native))
    except OverflowError:
        return Err(AboveStoredMaximum(STORED_VALUE_MAXIMUM))
    except (TypeError, ValueError) as err:
        return Err(CoreRefusedValue(str(err), path=_place_of_a_text_that_is_not_utf8(original)))


# SAFETY: `native` is JSON-native (may contain `_core._RawJson`/`_core._UnsortedSet`), and `original` is the source user value for UTF-8 error paths.
def encode_native_owned(native: object, original: object) -> Ok[_core._EncodedBytes] | Err[EncodeFailure]:
    """Encode into a Rust-owned `_EncodedBytes` handle so body returns transfer to `horsies-core` with zero copy."""
    try:
        return Ok(_core.encode_user_value_owned(native))
    except OverflowError:
        return Err(AboveStoredMaximum(STORED_VALUE_MAXIMUM))
    except (TypeError, ValueError) as err:
        return Err(CoreRefusedValue(str(err), path=_place_of_a_text_that_is_not_utf8(original)))


_SURROGATE: Final[re.Pattern[str]] = re.compile('[\ud800-\udfff]')
"""Half of a UTF-16 pair. A Python text has one only alone, and UTF-8 has no form for it."""


# SAFETY: `value` is a user value of any type that `to_json_native` converted: only its parts and its texts are read.
def _place_of_a_text_that_is_not_utf8(value: object) -> str:
    """Where the first text stands that UTF-8 cannot write: the text itself, or the mapping that has it as a key. Empty for the
    value itself. Such a text is what the core refuses in a JSON-native value, and the place is looked for only then."""
    waiting: list[tuple[str, object]] = [('', value)]
    while waiting:
        path, part = waiting.pop()
        parts, texts = _parts_and_texts(part)
        if any(_SURROGATE.search(text) is not None for text in texts):
            return path
        waiting.extend((path_under(path, name) if path else name, inner) for name, inner in reversed(parts))
    return ''


# SAFETY: `part` is a user value of any type, and so is each part of it: the function reads the parts that `to_json_native` writes.
def _parts_and_texts(part: object) -> tuple[list[tuple[str, object]], list[str]]:
    """The parts of a value, each with its place in a path, and the texts of the value itself: a text, or the keys of a
    mapping."""
    if isinstance(part, enum.Enum):
        return _parts_and_texts(part.value)
    if isinstance(part, str):
        return [], [str.__str__(part)]
    if isinstance(part, Mapping):
        # SAFETY: `isinstance(part, Mapping)` above; a key is read only when it is a text.
        entries = cast('Mapping[object, object]', part)
        return [(entry_place(position), member) for position, member in enumerate(entries.values())], [key for key in entries if isinstance(key, str)]
    if isinstance(part, (list, tuple, set, frozenset)):
        # SAFETY: the `isinstance` check above; the items are user values of any type.
        return [(f'[{index}]', item) for index, item in enumerate(cast('Sequence[object]', part))], []
    if isinstance(part, Completed):
        # SAFETY: `isinstance(part, Completed)` above; the payload is a user value of any type.
        return [('value', cast('Completed[object]', part).value)], []
    if dataclasses.is_dataclass(part) and not isinstance(part, type):
        # kein-slop: ignore[no-dynamic-getattr] -- each field is read by the name that `dataclasses.fields` returned
        return [(field.name, getattr(part, field.name)) for field in dataclasses.fields(part)], []
    if _is_pydantic_model_instance(part):
        # kein-slop: ignore[no-dynamic-getattr] -- each field is read by the name that the model declares in `model_fields`
        return [(name, getattr(part, name)) for name in type(part).model_fields], []
    return [], []


# SAFETY: `value` is a user value of any type: the function checks its type with `isinstance` and returns `Err(TypeCannotCrossWire)` for a type that has no wire form.
def to_json_native(value: object, *, depth: int = 0) -> Ok[object] | Err[EncodeFailure]:
    """Convert a supported Python value into JSON-native objects (`None|bool|int|float|str|list|dict`)."""
    return at_once(native_in_pieces(value, WalkWork(limit=None), depth=depth), None)


type EncodeWalk = Pieces[Ok[object] | Err[EncodeFailure]]
"""A walk over a value. It pauses at each `yield`, and it returns the JSON-native value."""

WALK_PAUSES_AFTER: Final[float] = 0.005
"""Seconds. A walk pauses at the first look at the clock after this time. Engine tuning: a caller that lets its event loop
turn at each pause holds it for about this time. A smaller value gives more pauses, and the value of the walk is the same."""
WALK_LOOKS_EVERY: Final[int] = 16
"""Items between two looks at the clock. Engine tuning: the read of the clock costs about as much as one item. A larger value
makes a piece of items that take long run past `WALK_PAUSES_AFTER`."""


@final
class WalkWork:
    """What one walk over a value has done, and where it stops: the walk of an encode, or of a decode. The walk writes it, and its
    caller reads it at a pause."""

    __slots__ = ('_next_look', '_piece_began', 'items', 'limit', 'size_at_least', 'check_only')

    items: int
    """The items of lists and the members of records and mappings that the walk went over. It only grows."""
    size_at_least: int
    """A lower bound of the bytes of the JSON text of what the walk of an encode went over."""
    limit: int | None
    """The most bytes that the JSON text may have, or `None`: the walk stops at no size."""
    check_only: bool
    """When true, record readers validate shapes and types without instantiating user dataclasses."""

    def __init__(self, *, limit: int | None, check_only: bool = False) -> None:
        self.items = 0
        self.size_at_least = 0
        self.limit = limit
        self.check_only = check_only
        self._next_look = WALK_LOOKS_EVERY
        self._piece_began = perf_counter()

    def add(self, size: int) -> None:
        """Counts one item or member whose own JSON text, with its separator, has at least `size` bytes. The parts of a
        container are counted before it."""
        self.items += 1
        self.size_at_least += size

    def is_above_limit(self) -> bool:
        """Whether the JSON text of the whole value is above the limit for sure. The count holds one separator more than a text
        that is a value alone has."""
        return self.limit is not None and self.size_at_least - 1 > self.limit

    def pauses_here(self) -> bool:
        """Whether the walk pauses now: true at most once for each `WALK_PAUSES_AFTER`."""
        if self.items < self._next_look:
            return False
        self._next_look = self.items + WALK_LOOKS_EVERY
        return perf_counter() - self._piece_began >= WALK_PAUSES_AFTER

    def goes_on(self) -> None:
        """A new piece begins: the caller took the walk up again."""
        self._piece_began = perf_counter()


# SAFETY: `value` is a JSON-native value that the walk made; the function reads its class and the length of a text.
def _least_size(value: object) -> int:
    """A lower bound of the bytes of the JSON text of a value that is no container, with its separator."""
    if type(value) is str:
        return len(value) + 3
    if isinstance(value, _core._RawJson):
        return len(value.text) + 1
    return 2


# SAFETY: `value` is a user value of any type, as in `to_json_native`: `_native_leaf` and `_compound_in_pieces` check its type.
def native_in_pieces(value: object, work: WalkWork, *, depth: int = 0, for_encode: bool = False) -> EncodeWalk:
    """The JSON-native value of `value`, in pieces (`WalkWork`).

    Failure: as `to_json_native`, and `TextAboveLimit` as soon as the JSON text of what the walk went over is above the
    limit of `work`: the rest of the value is not read."""
    native = _native_leaf(value, depth=depth, for_encode=for_encode)
    if isinstance(native, _Sentinel):
        return (yield from _compound_in_pieces(value, work, depth=depth, for_encode=for_encode))
    if isinstance(native, Err):
        return native
    work.add(_least_size(native.value))
    return Err(TextAboveLimit(work.limit)) if work.limit is not None and work.is_above_limit() else native


# SAFETY: `value` is a user value of any type: the function checks its type, and answers `_NOT_HANDLED` for one that it does not know.
def _native_leaf(value: object, *, depth: int, for_encode: bool = False) -> Ok[object] | Err[EncodeFailure] | _Sentinel:
    """The JSON-native value of a value that holds no other value, or `_NOT_HANDLED` for one that can hold others."""
    if depth > MAX_ENCODE_DEPTH:
        return Err(NestingTooDeep(MAX_ENCODE_DEPTH))
    kind = type(value)
    if value is None or kind is str or kind is int or kind is bool:
        return Ok(value)
    if isinstance(value, NodeBindingPlaceholder):
        value._reject_direct_use('serialization')
    if isinstance(value, enum.Enum):
        return _NOT_HANDLED  # its value can be a container
    if isinstance(value, str):
        return Ok(str.__str__(value))  # a subclass of `str`: the JSON value is the text itself
    if isinstance(value, int):
        return Ok(int.__index__(value))
    if isinstance(value, float):
        if not math.isfinite(value):
            return Err(NumberNotFinite('float'))
        return Ok(value)
    if isinstance(value, EncodedValue):
        if for_encode:
            return Ok(_core._RawJson(value.text))
        native_text: object = json.loads(value.text)
        return Ok(native_text)
    if isinstance(value, bytes):
        return Ok(base64.b64encode(value).decode('ascii'))
    if isinstance(value, uuid.UUID):
        return Ok(str(value))
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            return Err(DatetimeNotTimezoneAware())
        try:
            in_utc = value.astimezone(timezone.utc)
        except OverflowError:
            return Err(DatetimeOutsideUtcYears())
        return Ok(in_utc.isoformat())
    if isinstance(value, (date, time)):
        return Ok(value.isoformat())
    if isinstance(value, Decimal):
        if not value.is_finite():
            return Err(NumberNotFinite('Decimal'))
        return Ok(str(value))
    if isinstance(value, timedelta):
        return Ok((value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds)
    return _NOT_HANDLED


# SAFETY: the items are user values of any type, as in `to_json_native`; the result holds JSON-native values.
def _items_in_pieces(
    items: Sequence[object], work: WalkWork, *, depth: int, for_encode: bool = False
) -> Pieces[Ok[list[object]] | Err[EncodeFailure]]:
    out: list[object] = []
    for index, item in enumerate(items):
        kind = type(item)
        if item is None or kind is str or kind is int or kind is bool:
            out.append(item)
            work.add(_least_size(item))
        else:
            leaf = _native_leaf(item, depth=depth + 1, for_encode=for_encode)
            native = (
                (yield from _compound_in_pieces(item, work, depth=depth + 1, for_encode=for_encode))
                if isinstance(leaf, _Sentinel)
                else leaf
            )
            if isinstance(native, Err):
                return Err(native.error.under(f'[{index}]'))
            out.append(native.value)
            work.add(_least_size(native.value))
        if work.limit is not None and work.is_above_limit():
            return Err(TextAboveLimit(work.limit))
        if work.pauses_here():
            yield
            work.goes_on()
    return Ok(out)


# SAFETY: the values are user values of any type, as in `to_json_native`, which checks each one; the result holds JSON-native values.
def _members_in_pieces(
    members: Iterable[tuple[str, object]],
    work: WalkWork,
    *,
    depth: int,
    place: Callable[[int, str], str],
    for_encode: bool = False,
) -> Pieces[Ok[dict[str, object]] | Err[EncodeFailure]]:
    """The JSON members of a record or of a mapping. `place` names a member by its position and its name, for a failure."""
    # SAFETY: the values are JSON-native values (`None`, `bool`, `int`, `float`, `str`, `list`, `dict`) that the walk made.
    out: dict[str, object] = {}
    for position, (name, item) in enumerate(members):
        work.size_at_least += len(name) + 3
        kind = type(item)
        if item is None or kind is str or kind is int or kind is bool:
            out[name] = item
            work.add(_least_size(item))
        else:
            leaf = _native_leaf(item, depth=depth + 1, for_encode=for_encode)
            native = (
                (yield from _compound_in_pieces(item, work, depth=depth + 1, for_encode=for_encode))
                if isinstance(leaf, _Sentinel)
                else leaf
            )
            if isinstance(native, Err):
                return Err(native.error.under(place(position, name)))
            out[name] = native.value
            work.add(_least_size(native.value))
        if work.limit is not None and work.is_above_limit():
            return Err(TextAboveLimit(work.limit))
        if work.pauses_here():
            yield
            work.goes_on()
    return Ok(out)


def _place_of_a_field(_position: int, name: str) -> str:
    """The place of a field: its name, which the type declares."""
    return name


# SAFETY: `items` are the user values of a set, and `native` holds the JSON-native value of each one: the function orders them and changes none.
def _in_text_order(items: Sequence[object], native: list[object]) -> Ok[object] | Err[EncodeFailure]:
    """The JSON items `native` of a set, ordered by their JSON texts.

    A set has no order, and its iteration order differs from process to process. The wire form needs one order: a replay
    of a durable run compares the encoded input of each step with the recorded one."""
    try:
        return Ok(sorted(native, key=_core.encode_user_value))
    except OverflowError:
        return Err(AboveStoredMaximum(STORED_VALUE_MAXIMUM))
    except (TypeError, ValueError) as err:
        return Err(CoreRefusedValue(str(err), path=_place_of_a_text_that_is_not_utf8(items)))


def _undeclared_place(declared: Sequence[str], present: Sequence[str]) -> str | None:
    """The place of the first name of `present` that `declared` does not hold, or `None`."""
    return next((entry_place(position) for position, name in enumerate(present) if name not in declared), None)


# SAFETY: `value` is a user value of any type; the function reads members of a dataclass instance and of a pydantic model instance only.
def undeclared_member(value: object) -> str | None:
    """The place of the first member of a record that the type of the record does not name, or `None`: an attribute set after
    construction, or an extra member of a model that allows them. The wire form holds the named members only, so a write of
    the record would drop it. The place is a position in the members of the record, its extra members last: the name of the
    member is a part of the value."""
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        names = [f.name for f in dataclasses.fields(value)]
        # SAFETY: an instance `__dict__` maps member names (text) to values.
        return _undeclared_place(names, list(cast('Mapping[str, object]', getattr(value, '__dict__', {}))))
    if _is_pydantic_model_instance(value):
        # SAFETY: `model_extra` of a pydantic model instance maps the names of its extra members (text) to their values, or is `None` when the model keeps none.
        extra_members = cast('Mapping[str, object] | None', getattr(value, 'model_extra', None)) or {}
        return _undeclared_place(list(type(value).model_fields), [*vars(value), *extra_members])
    return None


def _workflow_run_ref_to_json(
    ref: DurableRunRef[object, object, object] | GraphRunRef[object, object],
) -> dict[str, str | int | None]:
    """The stored JSON object of a workflow run ref. `form` tells a reader which of the two refs it is."""
    return {
        'id': ref.id.to_text(),
        'form': ref._form.value,
        'workflow_name': ref._workflow_name,
        'workflow_version': ref._workflow_version,
    }


# SAFETY: `value` is a user value of any type: the function checks its type with `isinstance` and returns `Err(TypeCannotCrossWire)` for a type that has no wire form.
def _compound_in_pieces(value: object, work: WalkWork, *, depth: int, for_encode: bool = False) -> EncodeWalk:
    if isinstance(value, enum.Enum):
        return (yield from native_in_pieces(value.value, work, depth=depth + 1, for_encode=for_encode))
    if isinstance(value, (TaskRunId, WorkflowRunId, QuarantineId, WorkerId, ChildProcessIncidentId, FeedPosition, ChangeToken, PageCursor)):
        return Ok(value.to_text())
    if depth >= MAX_ENCODE_DEPTH:
        return Err(NestingTooDeep(MAX_ENCODE_DEPTH))
    if isinstance(value, TaskRunRef):
        # SAFETY: `isinstance(value, TaskRunRef)` above; the type arguments only exist at run time and the code reads only `id` and `task_name`.
        ref = cast('TaskRunRef[object, object, object]', value)
        return Ok({'id': ref.id.to_text(), 'task_name': ref._task_name})
    if isinstance(value, DurableRunRef):
        # SAFETY: `isinstance(value, DurableRunRef)` above; the type arguments only exist at run time and the code reads no value of them.
        return Ok(_workflow_run_ref_to_json(cast('DurableRunRef[object, object, object]', value)))
    if isinstance(value, GraphRunRef):
        # SAFETY: `isinstance(value, GraphRunRef)` above; the type arguments only exist at run time and the code reads no value of them.
        return Ok(_workflow_run_ref_to_json(cast('GraphRunRef[object, object]', value)))
    if isinstance(value, (list, tuple)):
        # SAFETY: `isinstance(value, (list, tuple))` above; the elements go to `native_in_pieces`, which accepts any object.
        return (yield from _items_in_pieces(cast('Sequence[object]', value), work, depth=depth, for_encode=for_encode))
    if isinstance(value, (frozenset, set)):
        # SAFETY: `isinstance(value, (frozenset, set))` above; the elements go to `native_in_pieces`, which accepts any object.
        items = list(cast('set[object] | frozenset[object]', value))
        members = yield from _items_in_pieces(items, work, depth=depth, for_encode=for_encode)
        if isinstance(members, Err):
            return members
        if for_encode:
            return Ok(_core._UnsortedSet(members.value))
        return _in_text_order(items, members.value)
    if isinstance(value, Mapping):
        # SAFETY: `isinstance(value, Mapping)` above; every key is checked to be a `str` before use.
        mapping = cast('Mapping[object, object]', value)
        is_plain_dict = type(mapping) is dict
        out: dict[str, object] | None = None if is_plain_dict else {}
        for position, (k, v) in enumerate(mapping.items()):
            if type(k) is str:
                key_str = k
            elif isinstance(k, str):
                key_str = str.__str__(k)
                if out is None:
                    out = {}
                    for prev_i, (pk, pv) in enumerate(mapping.items()):
                        if prev_i == position:
                            break
                        out[cast('str', pk)] = pv
            else:
                return Err(ObjectKeyNotText(type(k).__name__))
            work.size_at_least += len(key_str) + 3
            v_kind = type(v)
            if v is None or v_kind is str or v_kind is int or v_kind is bool:
                if out is not None:
                    out[key_str] = v
                work.add(_least_size(v))
            else:
                leaf = _native_leaf(v, depth=depth + 1, for_encode=for_encode)
                native_v = (
                    (yield from _compound_in_pieces(v, work, depth=depth + 1, for_encode=for_encode))
                    if isinstance(leaf, _Sentinel)
                    else leaf
                )
                if isinstance(native_v, Err):
                    return Err(native_v.error.under(entry_place(position)))
                if out is None:
                    out = {}
                    for prev_i, (pk, pv) in enumerate(mapping.items()):
                        if prev_i == position:
                            break
                        out[cast('str', pk)] = pv
                out[key_str] = native_v.value
                work.add(_least_size(native_v.value))
            if work.limit is not None and work.is_above_limit():
                return Err(TextAboveLimit(work.limit))
            if work.pauses_here():
                yield
                work.goes_on()
        return Ok(cast('object', mapping) if out is None else out)
    if isinstance(value, Completed):
        # SAFETY: `isinstance(value, Completed)` above; the payload type is unknown here and checked by `native_in_pieces`.
        inner = yield from native_in_pieces(cast('Completed[object]', value).value, work, depth=depth + 1, for_encode=for_encode)
        if isinstance(inner, Err):
            return Err(inner.error.under('value'))
        return Ok({'kind': 'ok', 'value': inner.value})
    if isinstance(value, NodeNotEnded):
        return Ok({'kind': 'not_ended', 'node_id': value.node})
    if isinstance(value, NotCompleted):
        # SAFETY: `isinstance(value, NotCompleted)` above; its reason type is checked inside `_not_completed_to_json`.
        return _not_completed_to_json(cast('NotCompleted[RunEndReason]', value).reason, depth=depth + 1)
    undeclared = undeclared_member(value)
    if undeclared is not None:
        return Err(MemberNotInType(undeclared))
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        # kein-slop: ignore[no-dynamic-getattr] -- each field is read by the name that `dataclasses.fields` returned
        fields = ((f.name, getattr(value, f.name)) for f in dataclasses.fields(value))
        return (yield from _members_in_pieces(fields, work, depth=depth, place=_place_of_a_field, for_encode=for_encode))
    if _is_pydantic_model_instance(value):
        # kein-slop: ignore[no-dynamic-getattr] -- each field is read by the name that the model declares in `model_fields`
        fields = ((name, getattr(value, name)) for name in type(value).model_fields)
        return (yield from _members_in_pieces(fields, work, depth=depth, place=_place_of_a_field, for_encode=for_encode))
    return Err(TypeCannotCrossWire(type(value).__name__))


_RUN_END_REASON_TYPES: Final = (
    NodeSkipped,
    Cancelled,
    DeadlinePassed,
    ChildStepReleased,
    BuiltInFailure,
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
    if isinstance(reason, BuiltInFailure):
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


def parse_json_bytes(raw: bytes, *, raw_keys: frozenset[str] | None = None) -> Ok[object] | Err[BytesNotJson]:
    """Parse UTF-8 JSON bytes into Python primitives in Rust (zero Python `json.loads`).

    `Err`: bytes that are not UTF-8, a text that is not JSON, and an integer above the digit limit of Python
    (`sys.get_int_max_str_digits`), which are all a `ValueError`; and a text that nests too deep for the parser."""
    try:
        return Ok(_core.parse_json_bytes(raw, raw_keys))
    except (ValueError, RecursionError) as err:
        return Err(BytesNotJson(str(err)))


_READER_CACHE_LIMIT: Final[int] = 2_048
_READER_CACHE: Final[dict[object, _Reader]] = {}
_ENCODED_KEYS_CACHE: Final[dict[object, frozenset[str] | None]] = {}


# SAFETY: `declared` is a Python type expression, cached by object equality/hash when hashable.
def _get_reader(declared: object) -> _Reader:
    try:
        cached = _READER_CACHE.get(declared)
    except TypeError:
        return _reader_of(declared)
    if cached is not None:
        return cached
    reader = _reader_of(declared)
    if len(_READER_CACHE) < _READER_CACHE_LIMIT:
        _READER_CACHE[declared] = reader
    return reader


def _is_or_contains_encoded_value(tp: object) -> bool:
    part = unwrap_type(tp)
    if part is EncodedValue:
        return True
    origin = get_origin(part)
    if origin is typing.Union or origin is types.UnionType:
        return any(unwrap_type(m) is EncodedValue for m in union_members(part))
    return False


def _collect_encoded_field_names(tp: object, out: set[str], seen: set[int]) -> None:
    part = unwrap_type(tp)
    key = id(part)
    if key in seen:
        return
    seen.add(key)
    origin = get_origin(part)
    if origin is typing.Union or origin is types.UnionType:
        for member in union_members(part):
            _collect_encoded_field_names(member, out, seen)
        return
    args = get_args(part)
    for arg in args:
        _collect_encoded_field_names(arg, out, seen)
    cls = origin if isinstance(origin, type) else (part if isinstance(part, type) else None)
    if cls is None or not is_record_class(cls):
        return
    hints = _safe_type_hints(cls)
    for name, field_tp in hints.items():
        if _is_or_contains_encoded_value(field_tp):
            out.add(name)
        else:
            _collect_encoded_field_names(field_tp, out, seen)


def _encoded_value_field_names(declared: object) -> frozenset[str] | None:
    try:
        if declared in _ENCODED_KEYS_CACHE:
            return _ENCODED_KEYS_CACHE[declared]
    except TypeError:
        found: set[str] = set()
        _collect_encoded_field_names(declared, found, set())
        return frozenset(found) if found else None
    found_set: set[str] = set()
    _collect_encoded_field_names(declared, found_set, set())
    result = frozenset(found_set) if found_set else None
    if len(_ENCODED_KEYS_CACHE) < _READER_CACHE_LIMIT:
        _ENCODED_KEYS_CACHE[declared] = result
    return result


# SAFETY: `raw` is UTF-8 JSON bytes and `target_type` is a Python type expression.
def check_bytes_against_type(raw: bytes, target_type: object) -> str | None:
    """Validate that `raw` JSON bytes fit `target_type` without constructing user dataclasses."""
    unwrapped = unwrap_type(target_type)
    if unwrapped is EncodedValue:
        try:
            _ = raw.decode('utf-8')
        except UnicodeDecodeError as err:
            return TextNotUtf8(err.start).message
        return None
    parsed = parse_json_bytes(raw, raw_keys=_encoded_value_field_names(unwrapped))
    if isinstance(parsed, Err):
        return parsed.error.message
    work = WalkWork(limit=None, check_only=True)
    try:
        reader = _get_reader(unwrapped)
        checked = at_once(_invoke_reader(reader, parsed.value, None, work), None)
    except RecursionError:
        return ValueRefused('value', 'the value nests too deep for the stack of this thread').message
    return None if isinstance(checked, Ok) else checked.error.message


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
    parsed = parse_json_bytes(raw, raw_keys=_encoded_value_field_names(unwrapped))
    if isinstance(parsed, Err):
        return parsed
    try:
        reader = _get_reader(unwrapped)
        value = parsed.value
        decoded = (
            at_once(reader.in_pieces(value, error_map, WalkWork(limit=None)), None)
            if isinstance(reader, _PausingReader)
            else reader(value, error_map)
        )
    except RecursionError:
        return Err(ValueRefused('value', 'the value nests too deep for the stack of this thread'))
    if isinstance(decoded, Ok):
        _keep_text_of_hook_input(decoded.value, raw)
    return decoded


# SAFETY: `value` is JSON-native (may contain `_core._RawJson`/`_core._UnsortedSet`) and `declared` is a Python type expression.
def check_native_in_pieces(
    native: object, declared: object, work: WalkWork, *, error_map: Mapping[str, type] | None = None
) -> Pieces[Ok[None] | Err[DecodeFailure]]:
    """Validate that JSON-native `native` fits `declared` without decoding bytes back or constructing dataclasses."""
    unwrapped = unwrap_type(declared)
    if unwrapped is EncodedValue:
        return Ok(None)
    check_work = WalkWork(limit=None, check_only=True)
    check_work.items = work.items
    try:
        reader = _get_reader(unwrapped)
        decoded = yield from _invoke_reader(reader, native, error_map, check_work)
    except RecursionError:
        return Err(ValueRefused('value', 'the value nests too deep for the stack of this thread'))
    work.items = check_work.items
    return Err(decoded.error) if isinstance(decoded, Err) else Ok(None)


# SAFETY: `value` is a user value of any type and `declared` is a Python type expression.
def encode_checked_in_pieces(
    value: object, declared: object, work: WalkWork
) -> Pieces[Ok[bytes] | Err[EncodeFailure | DecodeFailure]]:
    """Encode `value` and validate it against `declared` in one pass without calling `decode_in_pieces`."""
    if isinstance(value, EncodedValue):
        raw = value.text.encode('utf-8')
        if unwrap_type(declared) is EncodedValue:
            return Ok(raw)
        checked = yield from check_native_in_pieces(_core._RawJson(value.text), declared, work)
        return Err(checked.error) if isinstance(checked, Err) else Ok(raw)
    native = yield from native_in_pieces(value, work, for_encode=True)
    if isinstance(native, Err):
        return Err(native.error)
    encoded = encode_native_bytes(native.value, value)
    if isinstance(encoded, Err):
        return Err(encoded.error)
    checked = yield from check_native_in_pieces(native.value, declared, work)
    return Err(checked.error) if isinstance(checked, Err) else encoded


# SAFETY: `value` is a user value of any type and `declared` is a Python type expression.
def encode_checked_owned_in_pieces(
    value: object, declared: object, work: WalkWork
) -> Pieces[Ok[_core._EncodedBytes | bytes] | Err[EncodeFailure | DecodeFailure]]:
    """Like `encode_checked_in_pieces`, returning Rust-owned `_EncodedBytes` so body returns cross into Rust with zero copy."""
    if isinstance(value, EncodedValue):
        raw = value.text.encode('utf-8')
        if unwrap_type(declared) is EncodedValue:
            return Ok(raw)
        checked = yield from check_native_in_pieces(_core._RawJson(value.text), declared, work)
        return Err(checked.error) if isinstance(checked, Err) else Ok(raw)
    native = yield from native_in_pieces(value, work, for_encode=True)
    if isinstance(native, Err):
        return Err(native.error)
    encoded = encode_native_owned(native.value, value)
    if isinstance(encoded, Err):
        return Err(encoded.error)
    checked = yield from check_native_in_pieces(native.value, declared, work)
    return Err(checked.error) if isinstance(checked, Err) else encoded


def _invoke_reader(
    reader: _Reader, value: object, errors: Mapping[str, type] | None, work: WalkWork
) -> _ReadWalk:
    if isinstance(value, _core._RawJson) and reader is not _read_encoded_value and reader is not _read_anything and not isinstance(reader, _ContainerReader):
        try:
            value = _core.parse_json_value(value.text)
        except ValueError as err:
            return Err(BytesNotJson(str(err)))
    if isinstance(reader, _PausingReader):
        return (yield from reader.in_pieces(value, errors, work))
    return reader(value, errors)


# SAFETY: `target_type` is a Python type expression, as in `decode_bytes`; the value that comes out has that type, which is known only at run time.
def decode_in_pieces(
    raw: bytes, target_type: object, work: WalkWork, *, error_map: Mapping[str, type] | None = None
) -> _ReadWalk:
    """`decode_bytes` in pieces (`WalkWork`). The parse of the JSON text is one piece, and so is the check of a pydantic model."""
    unwrapped = unwrap_type(target_type)
    if unwrapped is EncodedValue:
        try:
            text = raw.decode('utf-8')
        except UnicodeDecodeError as err:
            return Err(TextNotUtf8(err.start))
        return Ok(EncodedValue(text=text, size_bytes=len(raw)))
    parsed = parse_json_bytes(raw, raw_keys=_encoded_value_field_names(unwrapped))
    if isinstance(parsed, Err):
        return parsed
    try:
        reader = _get_reader(unwrapped)
        value = parsed.value
        decoded = (
            (yield from reader.in_pieces(value, error_map, work)) if isinstance(reader, _PausingReader) else reader(value, error_map)
        )
    except RecursionError:
        return Err(ValueRefused('value', 'the value nests too deep for the stack of this thread'))
    if isinstance(decoded, Ok):
        _keep_text_of_hook_input(decoded.value, raw)
    return decoded


# SAFETY: `value` is a decoded value of any type: the function reads its class and changes only the input of an end hook.
def _keep_text_of_hook_input(value: object, text: bytes) -> None:
    """Keeps with the input of an end hook the JSON text that it was read from. horsies writes that form itself, and a new
    segment of a run carries it on (`stored_text_of_hook_input`)."""
    if isinstance(value, (_ctx_mod.RunEndHookInput, _ctx_mod.StepEndHookInput)):
        value._stored_text = text


# SAFETY: `value` is a value that a caller gives, of any type: the function reads its class.
def stored_text_of_hook_input(value: object) -> bytes | None:
    """The JSON text that the input of an end hook was read from, or `None` for a sample (`for_check`) and for a value of
    another class. Pure."""
    return value._stored_text if isinstance(value, (_ctx_mod.RunEndHookInput, _ctx_mod.StepEndHookInput)) else None


# SAFETY: `value` is parsed JSON of unknown shape and `target_type` is a Python type expression, which the standard library has no type for: the reader of the type checks the value before it uses a part of it.
def decode_parsed(
    value: object,
    target_type: object,
    *,
    error_map: Mapping[str, type] | None = None,
) -> Ok[object] | Err[DecodeFailure]:
    """Decode an already-parsed JSON value into `target_type`."""
    return _get_reader(target_type)(value, error_map)


# --- Readers: a reader is made once for a declared type, and then reads each value with no look at the type expression


# SAFETY: a reader takes parsed JSON of unknown shape and checks it before it uses a part of it; the value that it gives has the declared type, which is known only at run time.
type _Reader = Callable[[object, Mapping[str, type] | None], Ok[object] | Err[DecodeFailure]]
"""Reads a parsed JSON value as the type that the reader was made for. The second argument holds the declared errors of a
run by their codes: a union of node outcomes reads them, and a container passes them on."""


type _ReadWalk = Pieces[Ok[object] | Err[DecodeFailure]]
"""The read of a value that can hold many others. It pauses at each `yield`, and it returns the decoded value."""


class _PausingReader(ABC):
    """A reader whose read can pause, because its value can hold many others. The call reads the value with no pause."""

    __slots__ = ()

    @abstractmethod
    # SAFETY: a reader takes parsed JSON of unknown shape and checks it before it uses a part of it.
    def in_pieces(self, value: object, errors: Mapping[str, type] | None, work: WalkWork) -> _ReadWalk: ...

    # SAFETY: as in `in_pieces`, which gets the value unread.
    def __call__(self, value: object, errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
        return at_once(self.in_pieces(value, errors, WalkWork(limit=None)), None)


@final
class _ContainerReader(_PausingReader):
    """The reader of a container or a union, from the function that reads it in pieces."""

    __slots__ = ('_read',)

    def __init__(self, read: Callable[[object, Mapping[str, type] | None, WalkWork], _ReadWalk]) -> None:
        self._read = read

    # SAFETY: `value` is parsed JSON of unknown shape, which the function checks.
    def in_pieces(self, value: object, errors: Mapping[str, type] | None, work: WalkWork) -> _ReadWalk:
        return self._read(value, errors, work)


# SAFETY: a parsed JSON object holds values of unknown shape: each reader checks the one that it gets.
type _JsonObject = Mapping[str, object]

# SAFETY: the read values of a record have the types of its fields, which are known only at run time.
type _ReadMembers = dict[str, object]


@final
class _PartReader:
    """The reader of a part of a type (an element, a field), made at its first use, because a type can hold itself."""

    __slots__ = ('_declared', '_made')

    # SAFETY: `declared` is a Python type expression, which the standard library has no type for.
    def __init__(self, declared: object) -> None:
        self._declared = declared
        self._made: _Reader | None = None

    def get(self) -> _Reader:
        made = self._made
        if made is None:
            made = self._made = _get_reader(self._declared)
        return made


# SAFETY: `declared` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `unwrap_type`, `get_origin`, `get_args` and `isinstance` checks.
def _reader_of(declared: object) -> _Reader:
    """The reader of a declared type. It reads the type expression one level deep, so it ends for a type that holds itself."""
    part = unwrap_type(declared)
    if isinstance(part, type):
        known = _READER_OF_CLASS.get(part)
        return _reader_of_own_class(part, ()) if known is None else known
    if part is None:
        return _read_none
    if part is Never or part is typing.NoReturn:
        return _read_never
    if isinstance(part, typing.TypeVar):
        return _read_anything
    origin, args = get_origin(part), get_args(part)
    if origin is typing.Union or origin is types.UnionType:
        return _union_reader(union_members(part))
    with_arguments = _READER_WITH_ARGUMENTS.get(origin)
    if with_arguments is not None:
        return with_arguments(args)
    if isinstance(origin, type):
        known = _READER_OF_CLASS.get(origin)  # a run ref: its type arguments are not in the JSON value
        return _reader_of_own_class(origin, args) if known is None else known
    return _unsupported_reader(part)


# SAFETY: `args` are type expressions, which the standard library has no type for.
def _reader_of_own_class(cls: type[object], args: tuple[object, ...]) -> _Reader:
    """The reader of a class of the program (with its type arguments, if it is generic), or of an end hook input."""
    if issubclass(cls, enum.Enum):
        return _enum_reader(cls)
    hook_input = _hook_input_reader(cls, args)
    if hook_input is not None:
        return hook_input
    if not is_record_class(cls):
        return _unsupported_reader(cls)
    return _record_reader(cls, args) if args else _kept_record_reader(cls)


# SAFETY: `declared` is a Python type expression, which the standard library has no type for; the reader raises for every value.
def _unsupported_reader(declared: object) -> _Reader:
    # SAFETY: the value is not read.
    def refuse(value: object, errors: Mapping[str, type] | None) -> Never:
        _ = (value, errors)
        raise HorsiesDefect('codec.decode', f'unsupported target type {declared!r}: registration did not check it')

    return refuse


# SAFETY: a value under `Any`, `object` or a type variable has any JSON shape, and goes on as it is.
def _read_anything(value: object, _errors: Mapping[str, type] | None) -> Ok[object]:
    return Ok(value)


# SAFETY: `value` is parsed JSON of unknown shape; `encode_value` refuses what is no JSON value.
def _read_encoded_value(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    if isinstance(value, _core._RawJson):
        text = value.text
        return Ok(EncodedValue(text=text, size_bytes=len(text.encode('utf-8'))))
    encoded = encode_value(value)
    if isinstance(encoded, Err):
        return Err(decode_failure_of_encode(encoded.error))
    return Ok(make_encoded_value(encoded.value))


# SAFETY: `value` is parsed JSON of unknown shape, compared with `None`.
def _read_none(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    return Ok(None) if value is None else Err(WrongJsonKind('None', _found(value)))


# SAFETY: the value is not read: the declared type has no value.
def _read_never(value: object, errors: Mapping[str, type] | None) -> Never:
    _ = (value, errors)
    raise HorsiesDefect('codec.decode', 'a value is decoded into Never: the declared type has no value')


class _Sentinel:
    __slots__ = ()


_NOT_HANDLED: Final[_Sentinel] = _Sentinel()


# SAFETY: `allowed` holds the values of a `Literal`, of any type that `Literal` takes.
def _literal_reader(allowed: tuple[object, ...]) -> _Reader:
    """The reader of a `Literal`: a JSON value is the literal that is written as that value, so an enum member and bytes
    read back as themselves and not as their JSON form."""
    forms = [(native.value, item) for item in allowed if isinstance(native := to_json_native(item), Ok)]

    # SAFETY: `value` is parsed JSON of unknown shape: its type and its value are compared.
    def read_literal(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
        for form, item in forms:
            if type(value) is type(form) and value == form:
                return Ok(item)
        return Err(ValueRefused('Literal', f'a {_found(value)} does not match Literal{allowed!r}'))

    return read_literal


# SAFETY: `args` are type expressions, which the standard library has no type for.
def _completed_reader(args: tuple[object, ...]) -> _Reader:
    """The reader of `Completed[T]`, the outcome of a graph node that completed: `{"kind": "ok", "value": ...}`."""
    inner = _PartReader(args[0] if args else object)

    # SAFETY: `value` is parsed JSON of unknown shape: its kind is checked first.
    def read_completed(value: object, errors: Mapping[str, type] | None, work: WalkWork) -> _ReadWalk:
        if isinstance(value, dict):
            # SAFETY: `isinstance(value, dict)` above; every key read is a `str` literal and each value is checked before use.
            members = cast('dict[str, object]', value)
            if members.get('kind') == 'ok' and 'value' in members:
                reader, held = inner.get(), members['value']
                decoded = (yield from reader.in_pieces(held, errors, work)) if isinstance(reader, _PausingReader) else reader(held, errors)
                return Err(decoded.error.under('value')) if isinstance(decoded, Err) else Ok(Completed(decoded.value))
        # SAFETY: the cast only gives the value the type that `_found` takes; `_found` reads only its class name.
        return Err(WrongJsonKind('graph outcome ok object', _found(cast('object', value))))

    return _ContainerReader(read_completed)


# --- Unions


# SAFETY: `members` are type expressions of a union, unwrapped, which the standard library has no type for.
def _union_reader(members: tuple[object, ...]) -> _Reader:
    """The reader of a union: the JSON value belongs to the member that writes it.

    A type can read a value that it never writes: a `float` reads the integer 5, a `date` reads `"20260101"`. So the
    first member that reads the value and writes it back as the same JSON value takes it. A value that no member writes
    has an older form, and the first member that reads it takes it. The check `UNION_MEMBERS_SHARE_JSON_FORM` refuses a
    union with two members that write one JSON value for two different values."""
    takes_none = any(is_none_type(member) for member in members)
    named = tuple(member for member in members if not is_none_type(member) and not is_never_type(member))
    readers = tuple((member, _reader_of(member)) for member in named)
    is_outcome = _is_outcome_union(members)
    if len(readers) == 1 and takes_none and not is_outcome:
        return _reader_or_none(readers[0][1])
    has_records = sum(1 for _, reader in readers if isinstance(reader, _RECORD_READERS)) > 1
    forms = _UnionForms.of(named)

    # SAFETY: `value` is parsed JSON of unknown shape, which each reader checks.
    def read_union(value: object, errors: Mapping[str, type] | None, work: WalkWork) -> _ReadWalk:
        if value is None and takes_none:
            return Ok(None)
        whole = value
        tried = readers
        if isinstance(value, dict):
            # SAFETY: `isinstance(value, dict)` above; the keys of a JSON object are texts, and each value is checked before use.
            json_object = cast('dict[str, object]', value)
            if is_outcome:
                outcome = _try_decode_graph_outcome_union(json_object, members, error_map=errors)
                if not isinstance(outcome, _Sentinel):
                    return outcome
            if has_records:
                tried = _without_other_records(readers, json_object)
        return (yield from _read_by_the_writer(whole, tried, errors, work, compares=forms.more_than_one_reads(whole)))

    return _ContainerReader(read_union)


def _reader_or_none(reader: _Reader) -> _Reader:
    """The reader of `T | None`, the union that programs write most."""

    # SAFETY: `value` is parsed JSON of unknown shape, which `reader` checks.
    def read_or_none(value: object, errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
        return Ok(None) if value is None else reader(value, errors)

    if not isinstance(reader, _PausingReader):
        return read_or_none

    # SAFETY: `value` is parsed JSON of unknown shape, which `reader` checks.
    def read_in_pieces_or_none(value: object, errors: Mapping[str, type] | None, work: WalkWork) -> _ReadWalk:
        return Ok(None) if value is None else (yield from reader.in_pieces(value, errors, work))

    return _ContainerReader(read_in_pieces_or_none)


# SAFETY: a member is a type expression, which the standard library has no type for; `json_object` holds parsed JSON of unknown shape.
def _without_other_records(
    readers: tuple[tuple[object, _Reader], ...], json_object: _JsonObject
) -> tuple[tuple[object, _Reader], ...]:
    """The members of a union to try for a JSON object: when it fits a record by the marks of the record, the other records
    are left out. No record fits an object of an older form: then every member stays."""
    fits = [not isinstance(reader, _RECORD_READERS) or reader.fields.fits(json_object) for _, reader in readers]
    records_that_fit = [reader for (_, reader), fit in zip(readers, fits, strict=True) if fit and isinstance(reader, _RECORD_READERS)]
    return tuple(part for part, fit in zip(readers, fits, strict=True) if fit) if records_that_fit else readers


# SAFETY: `value` is parsed JSON of unknown shape, which each reader checks; a member is a type expression, which the standard library has no type for.
def _read_by_the_writer(
    value: object,
    readers: tuple[tuple[object, _Reader], ...],
    errors: Mapping[str, type] | None,
    work: WalkWork,
    *,
    compares: bool,
) -> _ReadWalk:
    """The value that the first member of `readers` reads and writes back as `value`, or else that the first one reads.
    With `compares` false at most one member reads this kind of JSON value, and nothing is written back."""
    older: Ok[object] | None = None
    failed: list[tuple[object, DecodeFailure]] = []
    for member, reader in readers:
        decoded = (yield from reader.in_pieces(value, errors, work)) if isinstance(reader, _PausingReader) else reader(value, errors)
        if isinstance(decoded, Err):
            failed.append((member, decoded.error))
        elif not compares or _is_written_as(decoded.value, value):
            return decoded
        elif older is None:
            older = decoded
    if older is not None:
        return older
    if value is None:
        return Err(ValueRefused('union', f'None not allowed in union {tuple(member for member, _ in readers)!r}'))
    if len(failed) == 1:
        return Err(failed[0][1])  # the one member that the value can be: its own failure says why
    return Err(NoUnionBranch(_found(value), tuple(f'{member!r}: {failure.message}' for member, failure in failed)))


# SAFETY: the members of a union are type expressions, and `value` is parsed JSON of unknown shape: the standard library has no type for them.
@dataclasses.dataclass(frozen=True, slots=True)
class _UnionForms:
    """For which kinds of JSON values more than one member of a union can read the value, so that the reader must ask which
    member writes it. Two records are never asked: the check `RECORD_UNION_MEMBERS_OVERLAP` refuses two records that one
    JSON object fits."""

    scalars: bool
    arrays: bool
    objects: bool

    @classmethod
    def of(cls, members: tuple[object, ...]) -> _UnionForms:
        object_members = [member for member in members if _can_read_an_object(member)]
        only_records = all(is_record_class(_class_of(member)) for member in object_members)
        return cls(
            scalars=len(members) > 1,
            arrays=sum(1 for member in members if _can_read_an_array(member)) > 1,
            objects=len(object_members) > 1 and not only_records,
        )

    # SAFETY: the function reads only the kind of the JSON value.
    def more_than_one_reads(self, value: object) -> bool:
        if isinstance(value, dict):
            return self.objects
        return self.arrays if isinstance(value, list) else self.scalars


# SAFETY: `member` is a type expression, which the standard library has no type for.
def _class_of(member: object) -> object:
    """The class of an unwrapped type expression: `list` for `list[int]`, the class itself for a plain class."""
    origin = get_origin(member)
    return member if origin is None else origin


# SAFETY: `member` is a type expression, which the standard library has no type for.
def _reads_any_json(member: object) -> bool:
    return member is Any or member is object or member is EncodedValue or isinstance(member, typing.TypeVar)


# SAFETY: `member` is a type expression, which the standard library has no type for.
def _can_read_an_array(member: object) -> bool:
    """A pydantic model is one of them: a validator of the model can take a list."""
    cls = _class_of(member)
    return _reads_any_json(member) or cls in _ARRAY_CLASSES or _is_pydantic_model_class(cls) or _is_enum_of_containers(cls)


# SAFETY: `member` is a type expression, which the standard library has no type for.
def _can_read_an_object(member: object) -> bool:
    cls = _class_of(member)
    return _reads_any_json(member) or cls in _OBJECT_CLASSES or is_record_class(cls) or _is_enum_of_containers(cls)


# SAFETY: `cls` is a class or another part of a type expression, which the standard library has no type for.
def _is_enum_of_containers(cls: object) -> bool:
    """Whether a member of the enum has a value that is written as an array or an object."""
    if not isinstance(cls, type) or not issubclass(cls, enum.Enum):
        return False
    return any(isinstance(native := to_json_native(member), Ok) and isinstance(native.value, (list, dict)) for member in cls)


# SAFETY: `read` is a decoded value of any declared type and `written` is parsed JSON.
def _is_written_as(read: object, written: object) -> bool:
    """Whether the codec writes `read` as the JSON value `written`."""
    if read is written:
        return True
    native = to_json_native(read)
    return isinstance(native, Ok) and is_same_json(native.value, written)


# SAFETY: both arguments are JSON values of any kind.
def is_same_json(left: object, right: object) -> bool:
    """Whether two parsed JSON values are one JSON value: `1`, `1.0` and `true` are three. The recursion ends with the
    nesting of the values, which the codec bounds."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict) and isinstance(right, dict):
        # SAFETY: both `isinstance` checks above; the keys of a JSON object are texts, and the values are JSON values.
        one, other = cast('dict[str, object]', left), cast('dict[str, object]', right)
        if one.keys() != other.keys():
            return False
        return all([is_same_json(member, other[key]) for key, member in one.items()])
    if isinstance(left, list) and isinstance(right, list):
        # SAFETY: both `isinstance` checks above; the items are JSON values.
        items, other_items = cast('list[object]', left), cast('list[object]', right)
        if len(items) != len(other_items):
            return False
        return all([is_same_json(item, other_item) for item, other_item in zip(items, other_items, strict=True)])
    return left == right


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


# SAFETY: `members` are type expressions of the union; `unwrap_type` and `get_origin` read their typing form and ignore a form they cannot read.
def _is_outcome_union(members: tuple[object, ...]) -> bool:
    """True when `members` names an outcome of a node: `Completed`, `NotCompleted` or `NodeNotEnded`."""
    for member in members:
        unwrapped = unwrap_type(member)
        named = get_origin(unwrapped) or unwrapped
        if named is Completed or named is NotCompleted or named is NodeNotEnded:
            return True
    return False


# SAFETY: `d` is a JSON object from the core with fixed keys: each key is read with `.get` and checked with `isinstance` before use. `members` are type expressions of the union.
def _try_decode_graph_outcome_union(
    d: dict[str, object],
    members: tuple[object, ...],
    *,
    error_map: Mapping[str, type] | None,
) -> Ok[object] | Err[DecodeFailure] | _Sentinel:
    """The outcome of a graph node in its wire form, when `members` is a union of outcomes. A union of the author whose
    member has its own `kind` field (`'err'`, `'released'`, `'cancelled'`) is decoded as any other union."""
    kind = d.get('kind')
    if not isinstance(kind, str) or not _is_outcome_union(members):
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
                        return Err(inner.error.under('value'))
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


# --- Containers


# SAFETY: `args` are type expressions, which the standard library has no type for; the items have the declared element type, which is known only at run time.
def _items_reader(args: tuple[object, ...]) -> _Reader:
    """The reader of `list[T]` and `Sequence[T]`."""
    return _ContainerReader(_items_walk(args))


type _ItemsWalk = Callable[
    [object, Mapping[str, type] | None, WalkWork], Pieces[Ok[list[object]] | Err[DecodeFailure]]
]


# SAFETY: `args` are type expressions, which the standard library has no type for; the items have the declared element type, which is known only at run time.
def _items_walk(args: tuple[object, ...]) -> _ItemsWalk:
    """Reads the items of a JSON array, all as `args[0]`."""
    element = _PartReader(args[0] if args else object)

    # SAFETY: `value` is parsed JSON of unknown shape, checked to be a list; each item goes to the reader of the element type.
    def read_items(
        value: object, errors: Mapping[str, type] | None, work: WalkWork
    ) -> Pieces[Ok[list[object]] | Err[DecodeFailure]]:
        if isinstance(value, _core._UnsortedSet):
            value = value.items
        if not isinstance(value, list):
            return Err(WrongJsonKind('list', _found(value)))
        read_item = element.get()
        items: list[object] = []
        # SAFETY: `isinstance(value, list)` above.
        for item in cast('list[object]', value):
            decoded = yield from _invoke_reader(read_item, item, errors, work)
            if isinstance(decoded, Err):
                return Err(decoded.error.under(f'[{len(items)}]'))
            items.append(decoded.value)
            work.items += 1
            if work.pauses_here():
                yield
                work.goes_on()
        return Ok(items)

    return read_items


# SAFETY: `args` are type expressions, which the standard library has no type for.
def _set_reader(args: tuple[object, ...]) -> _Reader:
    return _set_reader_of(set, args)


# SAFETY: `args` are type expressions, which the standard library has no type for.
def _frozenset_reader(args: tuple[object, ...]) -> _Reader:
    return _set_reader_of(frozenset, args)


# SAFETY: `args` are type expressions, which the standard library has no type for; the items have the declared element type, which is known only at run time.
def _set_reader_of(cls: type[set[object]] | type[frozenset[object]], args: tuple[object, ...]) -> _Reader:
    read_items = _items_walk(args)

    # SAFETY: `value` is parsed JSON of unknown shape, which `read_items` checks.
    def read_set(value: object, errors: Mapping[str, type] | None, work: WalkWork) -> _ReadWalk:
        items = yield from read_items(value, errors, work)
        if isinstance(items, Err):
            return items
        try:
            return Ok(cls(items.value))
        except TypeError as err:  # an item that Python cannot hash, such as the list that an array under `Any` reads as
            return Err(ValueRefused(cls.__name__, f'a {cls.__name__} does not hold this item: {err}'))

    return _ContainerReader(read_set)


# SAFETY: `args` are type expressions, which the standard library has no type for.
def _tuple_reader(args: tuple[object, ...]) -> _Reader:
    """The reader of `tuple` (any items), `tuple[T, ...]` and a tuple with one type for each place."""
    of_any_length = not args or (len(args) == 2 and args[1] is Ellipsis)
    read_items = _items_walk(args[:1])
    places = tuple(_PartReader(arg) for arg in args)

    # SAFETY: `value` is parsed JSON of unknown shape, checked to be a list; each item goes to the reader of its place.
    def read_tuple(value: object, errors: Mapping[str, type] | None, work: WalkWork) -> _ReadWalk:
        if isinstance(value, _core._UnsortedSet):
            value = value.items
        if not isinstance(value, list):
            return Err(WrongJsonKind('list for tuple', _found(value)))
        # SAFETY: `isinstance(value, list)` above.
        items = cast('list[object]', value)
        if of_any_length:
            same = yield from read_items(items, errors, work)
            return same if isinstance(same, Err) else Ok(tuple(same.value))
        if len(items) != len(places):
            return Err(ValueRefused('tuple', f'expected tuple of length {len(places)}, got {len(items)}'))
        out: list[object] = []
        for item, place in zip(items, places, strict=True):
            reader = place.get()
            decoded = yield from _invoke_reader(reader, item, errors, work)
            if isinstance(decoded, Err):
                return Err(decoded.error.under(f'[{len(out)}]'))
            out.append(decoded.value)
        return Ok(tuple(out))

    return _ContainerReader(read_tuple)


# SAFETY: `args` are type expressions, which the standard library has no type for.
def _mapping_reader(args: tuple[object, ...]) -> _Reader:
    key_part = _PartReader(args[0] if len(args) >= 1 else str)
    member_part = _PartReader(args[1] if len(args) >= 2 else object)

    # SAFETY: `value` is parsed JSON of unknown shape, checked to be a dict; the keys and the values have the declared types, which are known only at run time.
    def read_mapping(value: object, errors: Mapping[str, type] | None, work: WalkWork) -> _ReadWalk:
        if not isinstance(value, dict):
            return Err(WrongJsonKind('dict', _found(value)))
        read_key, read_member = key_part.get(), member_part.get()
        out: dict[object, object] = {}
        # SAFETY: `isinstance(value, dict)` above.
        for position, (key, member) in enumerate(cast('dict[object, object]', value).items()):
            decoded_key = read_key(key, errors)
            if isinstance(decoded_key, Err):
                return Err(decoded_key.error.under(key_place(position)))
            decoded = yield from _invoke_reader(read_member, member, errors, work)
            if isinstance(decoded, Err):
                return Err(decoded.error.under(entry_place(position)))
            out[decoded_key.value] = decoded.value
            work.items += 1
            if work.pauses_here():
                yield
                work.goes_on()
        return Ok(out)

    return _ContainerReader(read_mapping)


# --- Scalars


# SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
def _read_bool(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    return Ok(value) if isinstance(value, bool) else Err(WrongJsonKind('bool', _found(value)))


# SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
def _read_int(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    if isinstance(value, bool) or not isinstance(value, int):
        return Err(WrongJsonKind('int', _found(value)))
    return Ok(value)


# SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
def _read_float(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return Err(WrongJsonKind('float', _found(value)))
    try:
        number = float(value)
    except OverflowError:
        return Err(ValueRefused('float', 'an integer above the range of a float'))
    if not math.isfinite(number):
        return Err(ValueRefused('float', 'non-finite float'))
    return Ok(number)


# SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
def _read_text(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    return Ok(value) if isinstance(value, str) else Err(WrongJsonKind('str', _found(value)))


# SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
def _read_bytes(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, str):
        return Err(WrongJsonKind('base64 str for bytes', _found(value)))
    try:
        return Ok(base64.b64decode(value.encode('ascii'), validate=True))
    except UnicodeEncodeError:
        return Err(ValueRefused('bytes', 'invalid base64 bytes: a character that is not ASCII'))
    except ValueError as err:
        return Err(ValueRefused('bytes', f'invalid base64 bytes: {err}'))


# SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
def _read_uuid(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, str):
        return Err(WrongJsonKind('UUID str', _found(value)))
    try:
        return Ok(uuid.UUID(value))
    except ValueError as err:
        return Err(ValueRefused('UUID', f'invalid UUID: {err}'))


# SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
def _read_datetime(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    return parse_iso_datetime(value) if isinstance(value, str) else Err(WrongJsonKind('ISO datetime str', _found(value)))


# SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
def _read_date(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, str):
        return Err(WrongJsonKind('ISO date str', _found(value)))
    try:
        return Ok(date.fromisoformat(value))
    except ValueError:
        return Err(ValueRefused('date', 'not an ISO date'))


# SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
def _read_time(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, str):
        return Err(WrongJsonKind('ISO time str', _found(value)))
    try:
        return Ok(time.fromisoformat(value))
    except ValueError:
        return Err(ValueRefused('time', 'not an ISO time'))


# SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
def _read_decimal(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    if not isinstance(value, (str, int)):
        return Err(WrongJsonKind('Decimal str', _found(value)))
    try:
        dec = Decimal(str(value))
    except InvalidOperation as err:
        return Err(ValueRefused('Decimal', f'invalid Decimal: {err}'))
    if not dec.is_finite():
        return Err(ValueRefused('Decimal', 'non-finite Decimal'))
    return Ok(dec)


# SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
def _read_timedelta(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
    if isinstance(value, bool) or not isinstance(value, int):
        return Err(WrongJsonKind('int microseconds for timedelta', _found(value)))
    try:
        return Ok(timedelta(microseconds=value))
    except OverflowError:
        return Err(ValueRefused('timedelta', 'a length outside the range of a timedelta'))


def _enum_reader(cls: type[enum.Enum]) -> _Reader:
    """The reader of an enum, for the kinds of JSON values that its members are written as: `true` is no member of an enum
    of integers, as it is no `int`. The class gives the member, so its `_missing_` and combined flags work; a member with
    another JSON form than its value (a `Decimal`, a date, a tuple) is found by that form."""
    written = [native.value for member in cls if isinstance(native := to_json_native(member), Ok)]
    kinds = {type(form) for form in written}
    if float in kinds:
        kinds.add(int)  # a `float` reads an integer too

    # SAFETY: `value` is parsed JSON of unknown shape, which the enum class looks up.
    def read_member(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
        if type(value) not in kinds:
            return Err(ValueRefused(cls.__name__, f'a {_found(value)} is no value of {cls.__name__}'))
        try:
            return Ok(cls(value))
        except ValueError:
            member = next((member for member in cls if _is_written_as(member, value)), None)
        return Err(ValueRefused(cls.__name__, f'not a value of {cls.__name__}')) if member is None else Ok(member)

    return read_member


def _id_reader(cls: type[_ParsedId]) -> _Reader:
    """The reader of an id or a token of horsies, which is written as its text form."""

    # SAFETY: `value` is parsed JSON of unknown shape; its kind is checked first.
    def read_id(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
        if not isinstance(value, str):
            return Err(WrongJsonKind(f'str for {cls.__name__}', _found(value)))
        parsed = cls.parse(value)
        if isinstance(parsed, Ok):
            return Ok(parsed.value)
        return Err(ValueRefused(cls.__name__, f'not the text form of a {cls.__name__}'))

    return read_id


# --- Records


def is_model_refusal(err: ValueError) -> bool:
    """True for a pydantic `ValidationError` (a `ValueError` of the module `pydantic_core`)."""
    return type(err).__module__.startswith('pydantic_core') and type(err).__name__ == 'ValidationError'


# SAFETY: `value` is what the class refused, of any type: only its shape is read.
def _refusal_of_a_class(err: ValueError, cls: type[object], value: object) -> str:
    """Why the constructor of the class `cls` refused `value`: the words of the class, or the places and the rules of a
    pydantic refusal, whose own text shows the value."""
    if not is_model_refusal(err):
        return str(err)
    return model_problems(err, (cls, *loaded_models(err)), value)


# SAFETY: `value` is what the model refused, of any type, or `None` when the caller does not have it: only its shape is read.
def model_problems(err: ValueError, models: Sequence[type[object]], value: object) -> str:
    """The place and the rule of each problem of a model refusal (a pydantic `ValidationError` is a `ValueError`), with no part
    of the refused value. `models` are the classes that can have refused it: the place goes as far as one of them declares
    it. The refused input and the chained error are left out. A `ValueError` that has no `errors()` gives no detail."""
    errors = getattr(err, 'errors', None)
    if not callable(errors):
        return 'the model refused the value'
    # SAFETY: `ValidationError.errors()` of pydantic gives a list of dicts with the keys `loc`, `msg`, `type` and, for a rule with facts, `ctx`.
    problems = cast('list[dict[str, Any]]', errors(include_url=False, include_input=False))
    texts: list[str] = []
    for problem in problems:
        place = ''
        for model in models:
            # SAFETY: the `loc` of a pydantic error is a tuple of the parts of the path to the refused member.
            place = max(place, _declared_place(model, cast('tuple[object, ...]', problem['loc']), value), key=len)
        texts.append(f'{place or "<root>"}: {rule_text(problem)}')
    return '; '.join(texts)


# SAFETY: `declared` is a Python type expression, `loc` holds the parts of a pydantic place, and `value` is a refused value of any type or `None`.
def _declared_place(declared: object, loc: Sequence[object], value: object) -> str:
    """The place `loc` of a pydantic problem, as far as `declared` names it: a field by its name, an item by its position, an
    entry of a mapping by its position in `value`. It ends at the first part that the type does not declare."""
    place, below, held = '', declared, value
    for part in loc:
        step = _declared_step(below, part, held)
        if step is None:
            break
        name, below, held = step
        place = path_under(place, name) if place else name
    return place


# SAFETY: as in `_declared_place`; the answer holds the name of the part in a path, its declared type and its value (`None`: not known).
type _DeclaredStep = tuple[str, object, object]


# SAFETY: as in `_declared_place`: a type expression, one part of a pydantic place, and the value that has the part (`None`: not known).
def _declared_step(declared: object, part: object, held: object) -> _DeclaredStep | None:
    """One step of `_declared_place`, or `None` when the type does not declare the part."""
    tp = unwrap_type(declared)
    members = [member for member in union_members(tp) if not is_none_type(member)]
    if len(members) == 1:
        tp = unwrap_type(members[0])
    cls, args = _class_of(tp), get_args(tp)
    if cls is dict or cls is Mapping:
        _, value_type = args or (object, object)
        return _declared_entry(value_type, part, held)
    if cls in _ARRAY_CLASSES and isinstance(part, int):
        has_places = cls is tuple and Ellipsis not in args
        types_from_here = args[part:] if has_places else args
        return _declared_item(types_from_here[0] if types_from_here else object, part, held)
    if is_record_class(cls) and isinstance(part, str):
        return _declared_field(_names_of_fields(cls, args), part, held)
    return None


# SAFETY: as in `_declared_step`.
def _declared_entry(below: object, key: object, held: object) -> _DeclaredStep:
    if isinstance(held, Mapping):
        # SAFETY: the `isinstance` check; the keys and the values are of any type.
        entries = cast('Mapping[object, object]', held)
        if key in entries:
            return entry_place(list(entries).index(key)), below, entries[key]
    return '[an entry]', below, None


# SAFETY: as in `_declared_step`.
def _declared_item(below: object, index: int, held: object) -> _DeclaredStep:
    if isinstance(held, (list, tuple)):
        # SAFETY: the `isinstance` check; the items are of any type.
        items = cast('Sequence[object]', held)
        if index < len(items):
            return f'[{index}]', below, items[index]
    return f'[{index}]', below, None


# SAFETY: as in `_declared_step`; `fields` holds the declared types of the fields.
def _declared_field(fields: Mapping[str, object], name: str, held: object) -> _DeclaredStep | None:
    if name not in fields:
        return None
    if isinstance(held, Mapping):
        # SAFETY: the `isinstance` check; the values are of any type.
        members = cast('Mapping[object, object]', held)
        return name, fields[name], members[name] if name in members else None
    # kein-slop: ignore[no-dynamic-getattr] -- the name is a field that the class declares
    return name, fields[name], getattr(held, name, None)


# SAFETY: the type arguments and the types of the fields are type expressions, which the standard library has no type for.
def _names_of_fields(cls: type[object], args: tuple[object, ...]) -> Mapping[str, object]:
    """The declared types of the fields of a record class, by each name that a pydantic place can use for them."""
    if not _is_pydantic_model_class(cls):
        return _safe_type_hints(cls, args)
    names: dict[str, object] = {}
    for field in pydantic_fields(cls):
        names[field.name] = field.field_type
        for place in field.places:
            names[place.key] = object if place.path else field.field_type
    return names


def loaded_models(refusal: ValueError) -> tuple[type[object], ...]:
    """The pydantic models of this process that can have made the refusal `refusal`: it holds the title of its model, and not
    the class. Empty when no loaded model has the title, as for a `TypeAdapter`."""
    title: object = getattr(refusal, 'title', None)
    base: object = getattr(sys.modules.get('pydantic'), 'BaseModel', None)
    if not isinstance(title, str) or not isinstance(base, type):
        return ()
    found: list[type[object]] = []
    waiting: list[type[object]] = [base]
    seen: set[type[object]] = set()
    while waiting:
        cls = waiting.pop()
        if cls in seen:
            continue
        seen.add(cls)
        waiting.extend(cls.__subclasses__())
        if _is_pydantic_model_class(cls) and title in (cls.__name__, cls.model_config.get('title')):
            found.append(cls)
    return tuple(found)


_RECORD_READERS_KEPT: Final[int] = 1_024
"""Engine tuning: the record classes whose reader is kept. A program declares far fewer. A program that makes classes in a
function keeps at most this number of them alive, and a class that is not kept is read again with the same result."""


@functools.lru_cache(maxsize=_RECORD_READERS_KEPT)
def _kept_record_reader(cls: type[object]) -> _RecordReader:
    """The reader of a record class that is not generic. The class itself is the key, not its name."""
    return _record_reader(cls, ())


# SAFETY: `args` are type expressions, which the standard library has no type for.
def _record_reader(cls: type[object], args: tuple[object, ...]) -> _RecordReader:
    if _is_pydantic_model_class(cls):
        return _ModelReader(cls)
    return _TypedDictReader(cls, args) if typing.is_typeddict(cls) else _DataclassReader(cls, args)


@dataclasses.dataclass(frozen=True, slots=True)
class _RecordMarks:
    """What tells one record of a union from another: the members that its JSON object can have, the ones that it must
    have, and its literals. By these facts `RECORD_UNION_MEMBERS_OVERLAP` refuses two records that one object fits.

    A reader looks at them before it reads any other member. So the read of the wrong record ends before the values that
    are nested in the object. Without this order each level of a nested union doubles the time of the read."""

    record: str
    known: frozenset[str]
    needed: tuple[frozenset[str], ...]
    """The object has one member of each set: a pydantic field can have more than one alias."""
    literals: Mapping[str, _Reader]

    def unknown_member(self, members: _JsonObject) -> MemberNotInType | None:
        return next((MemberNotInType(entry_place(position)) for position, key in enumerate(members) if key not in self.known), None)

    def missing_member(self, members: _JsonObject) -> MemberMissing | None:
        return next((MemberMissing(self.record, min(keys)) for keys in self.needed if keys.isdisjoint(members)), None)

    def other_literal(self, members: _JsonObject) -> DecodeFailure | None:
        """Why the first literal member that has another value does not fit, or `None` when each one fits."""
        for key, read in self.literals.items():
            decoded = read(members[key], None) if key in members else None
            if isinstance(decoded, Err):
                return decoded.error
        return None

    def misfit(self, members: _JsonObject) -> DecodeFailure | None:
        """Why the object is not this record, or `None` when it fits."""
        found = self.unknown_member(members)
        if found is None:
            found = self.missing_member(members)
        return self.other_literal(members) if found is None else found


@dataclasses.dataclass(frozen=True, slots=True)
class _RecordFields:
    """The fields of a record that each read one member of the JSON object: the reader of each member. A known member with
    no reader is a field that the constructor does not take. `final`: each name in the types of the fields has a meaning."""

    marks: _RecordMarks
    readers: Mapping[str, _Reader]
    final: bool

    def read(
        self, members: _JsonObject, errors: Mapping[str, type] | None, work: WalkWork
    ) -> Pieces[Ok[_ReadMembers] | Err[DecodeFailure]]:
        """The decoded values of the known members `members`, in their order."""
        read_members: _ReadMembers = {}
        for key, member in members.items():
            reader = self.readers.get(key)
            if reader is None:
                continue
            decoded = yield from _invoke_reader(reader, member, errors, work)
            if isinstance(decoded, Err):
                return Err(decoded.error.under(key))
            read_members[key] = decoded.value
        return Ok(read_members)


@dataclasses.dataclass(frozen=True, slots=True)
class _AliasedFields:
    """The fields of a pydantic model that reads some of them at more than one place, or inside another member: the reader
    of each field and its places. `final`: pydantic knows the types of all fields."""

    marks: _RecordMarks
    fields: tuple[tuple[_Reader, tuple[MemberPlace, ...]], ...]
    final: bool

    def read(
        self, members: _JsonObject, errors: Mapping[str, type] | None, work: WalkWork
    ) -> Pieces[Ok[_ReadMembers] | Err[DecodeFailure]]:
        """`members` with the value at the place of each field decoded. Pydantic takes the first place of a field that the
        object has. Two fields can read one place: its value is decoded once."""
        read_members: _ReadMembers = dict(members)
        read_places: list[MemberPlace] = []
        for reader, places in self.fields:
            place = next((place for place in places if _has_place(members, place)), None)
            if place is None or place in read_places:
                continue
            decoded = yield from _read_at(read_members[place.key], place.path, reader, errors, work)
            if isinstance(decoded, Err):
                return Err(decoded.error.under(place.key))
            read_members[place.key] = decoded.value
            read_places.append(place)
        return Ok(read_members)


@final
class _KeptFields:
    """The fields of a record class, made at its first value. While they are not final they are made again for each value: a
    module that is still being imported can define a name of a field type later."""

    __slots__ = ('_kept', '_make')

    def __init__(self, make: Callable[[], _RecordFields | _AliasedFields]) -> None:
        self._make = make
        self._kept: _RecordFields | _AliasedFields | None = None

    def get(self) -> _RecordFields | _AliasedFields:
        fields = self._kept
        if fields is None:
            fields = self._make()
            self._kept = fields if fields.final else None
        return fields

    def fits(self, json_object: _JsonObject) -> bool:
        """Whether the marks of the record fit the JSON object."""
        return self.get().marks.misfit(json_object) is None


@dataclasses.dataclass(frozen=True, slots=True)
class _MemberNames:
    """The names of the members of a dataclass or a `TypedDict`: the ones that its JSON object can have, the ones that it
    must have, and the ones that the constructor takes."""

    known: frozenset[str]
    needed: frozenset[str]
    taken: frozenset[str]


# SAFETY: `args` are type expressions, which the standard library has no type for.
def _fields_by_name(cls: type[object], args: tuple[object, ...], names: _MemberNames) -> _RecordFields:
    """The fields of a dataclass or a `TypedDict`: each one reads the member with its own name."""
    types_of_fields = _types_of_fields(cls, args)
    typed = types_of_fields.by_name
    readers = {name: _get_reader(typed.get(name, object)) for name in names.taken}
    marks = _RecordMarks(
        record=cls.__name__,
        known=names.known,
        needed=tuple(frozenset((name,)) for name in sorted(names.needed)),
        literals={name: reader for name, reader in readers.items() if _is_literal(typed.get(name, object))},
    )
    return _RecordFields(marks, readers, final=types_of_fields.final)


# SAFETY: `declared` is a type expression, which the standard library has no type for.
def _is_literal(declared: object) -> bool:
    """Whether the type is a `Literal`, or a union of literals and `None`: the values that tell two records apart."""
    part = unwrap_type(declared)
    if get_origin(part) in (typing.Union, types.UnionType):
        return all(is_none_type(member) or _is_literal(member) for member in union_members(part))
    return get_origin(part) is Literal


def _names_of_typed_dict(cls: type[object]) -> _MemberNames:
    names = frozenset(_safe_type_hints(cls))
    return _MemberNames(known=names, needed=required_members(cls), taken=names)


def required_members(cls: type[object]) -> frozenset[str]:
    """The members that every value of the `TypedDict` class `cls` has.

    `__required_keys__` misses the `Required` and the `NotRequired` of a module with `from __future__ import annotations`,
    whose types are texts when Python makes the class. So the qualifier of the resolved type decides first."""
    # SAFETY: `__required_keys__` of a `TypedDict` class is a frozenset of member names.
    by_the_class = cast('frozenset[str]', cast('Any', cls).__required_keys__)
    return frozenset(
        name
        for name, hint in _safe_type_hints(cls).items()
        if _has_qualifier(hint, typing.Required) or (name in by_the_class and not _has_qualifier(hint, typing.NotRequired))
    )


# SAFETY: `hint` is the type expression of a `TypedDict` member and `qualifier` one of its special forms: the standard library has no type for either.
def _has_qualifier(hint: object, qualifier: object) -> bool:
    """Whether `qualifier` stands around the type of a member, alone or among others (`ReadOnly[NotRequired[int]]`)."""
    part = hint
    while (origin := get_origin(part)) in _QUALIFIERS:
        if origin is qualifier:
            return True
        part = get_args(part)[0]
    return False


@final
class _TypedDictReader(_PausingReader):
    __slots__ = ('_cls', 'fields')

    # SAFETY: `args` are type expressions, which the standard library has no type for.
    def __init__(self, cls: type[object], args: tuple[object, ...]) -> None:
        self._cls = cls
        self.fields = _KeptFields(lambda: _fields_by_name(cls, args, _names_of_typed_dict(cls)))

    # SAFETY: `value` is parsed JSON of unknown shape, checked to be a dict; the reader of each member checks its value.
    def in_pieces(self, value: object, errors: Mapping[str, type] | None, work: WalkWork) -> _ReadWalk:
        if not isinstance(value, dict):
            return Err(WrongJsonKind(f'dict for {self._cls.__name__}', _found(value)))
        # SAFETY: `isinstance(value, dict)` above; the keys of a JSON object are texts.
        members = cast('dict[str, object]', value)
        fields = self.fields.get()
        misfit = fields.marks.misfit(members)
        return (yield from fields.read(members, errors, work)) if misfit is None else Err(misfit)


@final
class _DataclassReader(_PausingReader):
    __slots__ = ('_cls', '_defaults', 'fields')

    # SAFETY: `args` are type expressions, which the standard library has no type for.
    def __init__(self, cls: type[object], args: tuple[object, ...]) -> None:
        self._cls = cls
        # SAFETY: the caller passes a dataclass; `dataclasses.fields` takes its argument as `Any`, and a default has the type of its field.
        declared = dataclasses.fields(cast('Any', cls))
        self._defaults = {
            field.name: field
            for field in declared
            if field.init and (field.default is not dataclasses.MISSING or field.default_factory is not dataclasses.MISSING)
        }
        taken = frozenset(field.name for field in declared if field.init)
        names = _MemberNames(frozenset(field.name for field in declared), taken - self._defaults.keys(), taken)
        self.fields = _KeptFields(lambda: _fields_by_name(cls, args, names))

    # SAFETY: `value` is parsed JSON of unknown shape, checked to be a dict; the reader of each member checks its value.
    def in_pieces(self, value: object, errors: Mapping[str, type] | None, work: WalkWork) -> _ReadWalk:
        if not isinstance(value, dict):
            return Err(WrongJsonKind(f'object for {self._cls.__name__}', _found(value)))
        # SAFETY: `isinstance(value, dict)` above; the keys of a JSON object are texts.
        members = cast('dict[str, object]', value)
        fields = self.fields.get()
        misfit = fields.marks.misfit(members)
        if misfit is not None:
            return Err(misfit)
        decoded = yield from fields.read(members, errors, work)
        if isinstance(decoded, Err):
            return decoded
        if work.check_only:
            return Ok(None)
        arguments = decoded.value
        for name, field in self._defaults.items():
            if name not in arguments:
                made = field.default_factory
                arguments[name] = field.default if made is dataclasses.MISSING else made()
        try:
            return Ok(self._cls(**arguments))
        except ValueError as err:  # the class refuses the content in its own constructor, as a pydantic model does
            cause = _refusal_of_a_class(err, self._cls, arguments)
            return Err(ValueRefused(self._cls.__name__, f'{self._cls.__name__} refused the value: {cause}'))


@final
class _ModelReader(_PausingReader):
    """The reader of a pydantic model: the codec reads each member by the type of the field that takes it, and the model
    validates the Python values.

    The model never reads the wire form of a member itself, because pydantic gives a JSON value another meaning: a number
    is a `timedelta` of seconds (the wire form holds microseconds) and a text is the `bytes` of its UTF-8 form (the wire
    form holds base64)."""

    __slots__ = ('_cls', 'fields')

    def __init__(self, cls: type[_PydanticModel]) -> None:
        self._cls = cls
        self.fields = _KeptFields(lambda: _fields_of_model(cls))

    # SAFETY: `value` is parsed JSON of unknown shape: a JSON object is read member by member, and any other value goes to the model, which validates it itself.
    def in_pieces(self, value: object, errors: Mapping[str, type] | None, work: WalkWork) -> _ReadWalk:
        taken: object = value
        if isinstance(value, dict):
            # SAFETY: `isinstance(value, dict)` above; the keys of a JSON object are texts.
            members = cast('dict[str, object]', value)
            fields = self.fields.get()
            wrong = fields.marks.unknown_member(members)
            if wrong is None:
                # A missing member is no mistake here: a validator of the model can add it, and the model refuses it else.
                wrong = fields.marks.other_literal(members)
            decoded = (yield from fields.read(members, errors, work)) if wrong is None else Err(wrong)
            if isinstance(decoded, Err):
                return decoded
            # A root model (`RootModel`) is written as its one member, and validates the value of that member.
            is_root = self._cls.__pydantic_root_model__ and 'root' in decoded.value
            taken = decoded.value['root'] if is_root else decoded.value
        try:
            return Ok(self._cls.model_validate(taken))
        except ValueError as err:  # pydantic `ValidationError` is a `ValueError`: the model refuses the content
            name = self._cls.__name__
            return Err(ValueRefused(name, f'{name} validation failed: {model_problems(err, (self._cls,), taken)}'))


type _RecordReader = _DataclassReader | _TypedDictReader | _ModelReader

_RECORD_READERS: Final = (_DataclassReader, _TypedDictReader, _ModelReader)


def _fields_of_model(model: type[_PydanticModel]) -> _RecordFields | _AliasedFields:
    declared = pydantic_fields(model)
    fields = tuple((_get_reader(field.field_type), field.places) for field in declared)
    keys = [place.key for field in declared for place in field.places]
    marks = _RecordMarks(
        record=model.__name__,
        known=frozenset(keys),
        needed=tuple(frozenset(place.key for place in field.places) for field in declared if field.is_required),
        literals={
            place.key: reader
            for field, (reader, places) in zip(declared, fields, strict=True)
            for place in places
            if not place.path and _is_literal(field.field_type)
        },
    )
    final = model.__pydantic_complete__
    if len(set(keys)) == len(keys) == len(fields) and all(not places[0].path for _, places in fields):
        return _RecordFields(marks, {places[0].key: reader for reader, places in fields}, final=final)
    return _AliasedFields(marks, fields, final=final)


# SAFETY: `raw` is a JSON object with values of unknown shape: each step checks the kind of the value before it reads a part of it.
def _has_place(raw: Mapping[str, object], place: MemberPlace) -> bool:
    """Whether the stored members `raw` have a value at `place`. Pure."""
    if place.key not in raw:
        return False
    value = raw[place.key]
    for step in place.path:
        if isinstance(value, dict):
            # SAFETY: `isinstance(value, dict)` above.
            members = cast('dict[object, object]', value)
            if step not in members:
                return False
            value = members[step]
        elif isinstance(value, list) and isinstance(step, int):
            # SAFETY: `isinstance(value, list)` above.
            items = cast('list[object]', value)
            if not -len(items) <= step < len(items):
                return False
            value = items[step]
        else:
            return False
    return True


# SAFETY: `value` is parsed JSON of unknown shape that has a value at `path` (`_has_place`), whose steps are texts and indexes.
def _read_at(
    value: object, path: Sequence[object], reader: _Reader, errors: Mapping[str, type] | None, work: WalkWork
) -> _ReadWalk:
    """`value` with the part at `path` read by `reader`. An empty path reads the whole value. The recursion ends with the
    path, which the model declares."""
    if not path:
        return (yield from reader.in_pieces(value, errors, work)) if isinstance(reader, _PausingReader) else reader(value, errors)
    step, below = path[0], path[1:]
    if isinstance(value, dict):
        # SAFETY: `isinstance(value, dict)` above; the copy changes one member.
        members = dict(cast('dict[object, object]', value))
        part = yield from _read_at(members[step], below, reader, errors, work)
        if isinstance(part, Err):
            return Err(part.error.under(str(step)))
        members[step] = part.value
        return Ok(members)
    if isinstance(value, list) and isinstance(step, int):
        # SAFETY: `isinstance(value, list)` above; the copy changes one element.
        items = list(cast('list[object]', value))
        part = yield from _read_at(items[step], below, reader, errors, work)
        if isinstance(part, Err):
            return Err(part.error.under(f'[{step}]'))
        items[step] = part.value
        return Ok(items)
    # SAFETY: the cast only gives the value the type that `_found` takes; `_found` reads only its class name.
    kind = _found(cast('object', value))
    raise HorsiesDefect('codec.decode', f'a member path of a model leads into a {kind}')


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it.
def _read_task_run_ref(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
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
    if 'form' not in d:
        return Err(MemberMissing(ref_type.__name__, 'form'))
    form = ref_type._form.value
    if d['form'] != form:
        return Err(ValueRefused(ref_type.__name__, f'the form of a {ref_type.__name__} is {form}'))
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
def _is_no_field(hint: object) -> bool:
    """Whether an annotation of a record class is a `ClassVar`, or the `KW_ONLY` mark of a dataclass."""
    return hint is typing.ClassVar or hint is dataclasses.KW_ONLY or get_origin(hint) is typing.ClassVar


# SAFETY: a type argument is a type expression, which the standard library has no type for.
type _TypeArguments = Mapping[object, object]
"""The type parameters of a generic class, each with the type in its place."""


# SAFETY: `args` are type expressions, which the standard library has no type for.
def _type_arguments(cls: type[object], args: tuple[object, ...]) -> _TypeArguments:
    # SAFETY: `__parameters__` of a generic class is a tuple of its type parameters (the `typing` contract); `getattr` gives `()` when absent.
    parameters = cast('tuple[object, ...]', getattr(cls, '__parameters__', ()))
    return dict(zip(parameters, args, strict=False))


# SAFETY: `args` are type expressions, which the standard library has no type for.
def _type_arguments_by_class(cls: type[object], args: tuple[object, ...]) -> dict[type[object], _TypeArguments]:
    """The type arguments of a record class and of each class below it: `class Orders(Page[Order])` gives `Order` to the
    fields of `Page`. A class stands before its bases."""
    found: dict[type[object], _TypeArguments] = {}
    waiting = [(cls, _type_arguments(cls, args))]
    while waiting:
        current, arguments = waiting.pop(0)
        if current in found:
            continue
        found[current] = arguments
        for base in types.get_original_bases(current):
            base_cls = get_origin(base) or base
            if isinstance(base_cls, type):
                in_place = tuple(_substitute_type_params(arg, arguments) for arg in get_args(base))
                waiting.append((base_cls, _type_arguments(base_cls, in_place)))
    return found


def _declaring_class(cls: type[object], name: str, classes: Sequence[type[object]]) -> type[object]:
    """The class of `classes` whose annotation gives the field `name` of the record class `cls` its type."""
    if typing.is_typeddict(cls):
        # A `TypedDict` repeats the annotations of its bases and cannot change them: the last class with the name declares it.
        return next(base for base in reversed(classes) if name in inspect.get_annotations(base))
    return next(base for base in cls.__mro__ if name in inspect.get_annotations(base))


@dataclasses.dataclass(frozen=True, slots=True)
class _TypesOfFields:
    """The type of each field of a record class. `final`: each name in the types has a meaning. A module that is still being
    imported can define one of them later: until then, the types are the written annotations."""

    # SAFETY: the types are type expressions, which the standard library has no type for.
    by_name: dict[str, object]
    final: bool


# SAFETY: `args` are type expressions, which the standard library has no type for.
def _types_of_fields(cls: type[object], args: tuple[object, ...]) -> _TypesOfFields:
    """The types of the fields of the record class `cls` with the type arguments `args`. An annotation that is no field is left
    out."""
    try:
        hints = typing.get_type_hints(cls, include_extras=True)
    except Exception:
        written = dict(getattr(cls, '__annotations__', {}))
        return _TypesOfFields({name: hint for name, hint in written.items() if not _is_no_field(hint)}, final=False)
    fields = {name: hint for name, hint in hints.items() if not _is_no_field(hint)}
    arguments_by_class = _type_arguments_by_class(cls, args)
    if any(arguments_by_class.values()):
        classes = tuple(arguments_by_class)
        for name, hint in fields.items():
            fields[name] = _substitute_type_params(hint, arguments_by_class[_declaring_class(cls, name, classes)])
    return _TypesOfFields(fields, final=True)


# SAFETY: the values are type expressions as `typing.get_type_hints` gives them, and so are `args`; the standard library has no type for them.
def _safe_type_hints(cls: type[object], args: tuple[object, ...] = ()) -> dict[str, object]:
    """The type of each field of the record class `cls` with the type arguments `args` (`_types_of_fields`)."""
    return _types_of_fields(cls, args).by_name


def _workflow_run_ref_reader(
    cls: type[DurableRunRef[object, object, object]] | type[GraphRunRef[object, object]],
) -> _Reader:
    # SAFETY: `value` is parsed JSON of unknown shape, which `_decode_workflow_run_ref` checks.
    def read_ref(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
        return _decode_workflow_run_ref(value, cls)

    return read_ref


# SAFETY: the keys are classes of the wire, and `typing.Any` and `object`, which take any value.
_READER_OF_CLASS: Final[Mapping[object, _Reader]] = types.MappingProxyType({
    Any: _read_anything,
    object: _read_anything,
    EncodedValue: _read_encoded_value,
    type(None): _read_none,
    bool: _read_bool,
    int: _read_int,
    float: _read_float,
    str: _read_text,
    bytes: _read_bytes,
    uuid.UUID: _read_uuid,
    datetime: _read_datetime,
    date: _read_date,
    time: _read_time,
    Decimal: _read_decimal,
    timedelta: _read_timedelta,
    TaskRunId: _id_reader(TaskRunId),
    WorkflowRunId: _id_reader(WorkflowRunId),
    QuarantineId: _id_reader(QuarantineId),
    WorkerId: _id_reader(WorkerId),
    ChildProcessIncidentId: _id_reader(ChildProcessIncidentId),
    FeedPosition: _id_reader(FeedPosition),
    ChangeToken: _id_reader(ChangeToken),
    PageCursor: _id_reader(PageCursor),
    TaskRunRef: _read_task_run_ref,
    DurableRunRef: _workflow_run_ref_reader(DurableRunRef),
    GraphRunRef: _workflow_run_ref_reader(GraphRunRef),
    list: _items_reader(()),
    set: _set_reader(()),
    frozenset: _frozenset_reader(()),
    tuple: _tuple_reader(()),
    dict: _mapping_reader(()),
})
"""The reader of each class that needs no look at the class itself. A run ref has type arguments, which are not in its JSON
value."""

# SAFETY: the keys are the origins of generic type expressions, and a maker takes their type arguments: the standard library has no type for them.
_READER_WITH_ARGUMENTS: Final[Mapping[object, Callable[[tuple[object, ...]], _Reader]]] = types.MappingProxyType({
    Literal: _literal_reader,
    Completed: _completed_reader,
    list: _items_reader,
    Sequence: _items_reader,
    set: _set_reader,
    frozenset: _frozenset_reader,
    tuple: _tuple_reader,
    dict: _mapping_reader,
    Mapping: _mapping_reader,
})

_ARRAY_CLASSES: Final[frozenset[object]] = frozenset({list, Sequence, set, frozenset, tuple})
"""The classes whose values are written as a JSON array."""

_OBJECT_CLASSES: Final[frozenset[object]] = frozenset({dict, Mapping, TaskRunRef, DurableRunRef, GraphRunRef})
"""The classes beside the records whose values are written as a JSON object."""


# SAFETY: `args` are the type arguments of an end hook input: type expressions, which the standard library has no type for.
def _hook_input_reader(cls: type[object], args: tuple[object, ...]) -> _Reader | None:
    """The reader of an end hook input, or `None` for any other class."""
    if cls is not _ctx_mod.RunEndHookInput and cls is not _ctx_mod.StepEndHookInput:
        return None
    decode = _decode_run_end_hook_input if cls is _ctx_mod.RunEndHookInput else _decode_step_end_hook_input
    input_type = args[0] if len(args) >= 1 else object
    output_type = args[1] if len(args) >= 2 else object
    error_type = args[2] if len(args) >= 3 else Never

    # SAFETY: `value` is parsed JSON of unknown shape, which the two functions check.
    def read_hook_input(value: object, _errors: Mapping[str, type] | None) -> Ok[object] | Err[DecodeFailure]:
        return decode(value, input_type, output_type, error_type)

    return read_hook_input


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `in_tp`, `out_tp` and `err_tp` are type expressions.
def _decode_run_end_hook_input(
    value: object,
    in_tp: object,
    out_tp: object,
    err_tp: object,
) -> Ok[object] | Err[DecodeFailure]:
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
    run_ref: DurableRunRef[object, object, object] | GraphRunRef[object, object]
    match d.get('form'):
        case 'DURABLE_FUNCTION':
            run_ref = DurableRunRef(run_id, wf_name, wf_ver, None)
        case 'GRAPH':
            run_ref = GraphRunRef(run_id, wf_name, wf_ver, None)
        case form:
            raise HorsiesDefect('RunEndHookInput', f'core fact missing: the hook input names no form of its run (found {form!r})')
    decoded_input = decode_parsed(d.get('input'), in_tp)
    if isinstance(decoded_input, Err):
        return Err(decoded_input.error.under('input'))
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
    return Ok(_ctx_mod.RunEndHookInput(run=run_ref, input=decoded_input.value, end=end_val.value, end_kind=end_kind))


# SAFETY: `value` is parsed JSON of unknown shape: the function checks its kind against the target type and returns `Err(WrongJsonKind)` or `Err(MemberMissing)` before it uses a part of it. `in_tp`, `out_tp` and `err_tp` are type expressions.
def _decode_step_end_hook_input(
    value: object,
    in_tp: object,
    out_tp: object,
    err_tp: object,
) -> Ok[object] | Err[DecodeFailure]:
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
    if 'input' not in d:
        # The start of the step was refused, and no row could hold its input.
        return Err(MemberMissing('StepEndHookInput', 'input'))
    decoded_input = decode_parsed(d['input'], in_tp)
    if isinstance(decoded_input, Err):
        return Err(decoded_input.error.under('input'))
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
        decoded_end = _decode_hook_end_value(
            end_kind_str=end_kind.value,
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
        _ctx_mod.StepEndHookInput[Any, Any, Any](
            # SAFETY: the generic parameters of `StepEndHookInput` are the declared types of the step, which exist only at run time; the end value was decoded for them.
            run=run_id, step=step_seq, input=decoded_input.value, end=cast('Any', end_val), end_kind=end_kind
        )
    )


# SAFETY: `end_cause` is a part of parsed JSON: the function reads it only after `isinstance(end_cause, dict)`.
def _step_end_kind_from_hook(step_state: str, end_cause: object) -> StepEndKind:
    """How a step ended, from its state and the cause of its end. The core stores a child step as FAILED also when its
    child run was cancelled or passed its deadline; the cause names that end. A state that is none of the four of the
    core is a defect."""
    # SAFETY: `isinstance(end_cause, dict)` of this line; the only key read is `kind`.
    cause = cast('dict[str, object]', end_cause).get('kind') if isinstance(end_cause, dict) else None
    match (step_state, cause):
        case ('SUCCEEDED', _):
            return StepEndKind.COMPLETED
        case ('RELEASED', _):
            return StepEndKind.CHILD_RELEASED
        case ('FAILED' | 'CANCELLED', 'DEADLINE'):
            return StepEndKind.DEADLINE_PASSED
        case ('CANCELLED', _) | ('FAILED', 'CANCEL'):
            return StepEndKind.CANCELLED
        case ('FAILED', _):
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
                return Err(done.error.under('value'))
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


def cancelled_end(cause: CancelCause, ended_at: datetime, *, subject: ReasonSubject = _END_SUBJECT) -> NotCompleted[Cancelled]:
    return NotCompleted(Cancelled[CancelCause](code=cause, ended_at=ended_at, subject=subject, detail=cause.value))


def deadline_passed_end(
    cause: DeadlineCause, ended_at: datetime, *, subject: ReasonSubject = _END_SUBJECT
) -> NotCompleted[DeadlinePassed]:
    return NotCompleted(DeadlinePassed[DeadlineCause](code=cause, ended_at=ended_at, subject=subject, detail=cause.value))


def system_failure_end(
    code: BuiltInCode | WorkflowFailureCause, detail: str | None, ended_at: datetime, *, subject: ReasonSubject = _END_SUBJECT
) -> NotCompleted[BuiltInFailure]:
    return NotCompleted(
        BuiltInFailure[BuiltInCode | WorkflowFailureCause](code=code, ended_at=ended_at, subject=subject, detail=detail)
    )


def failed_outcome_returned_end(
    cause: ReturnedOutcome, detail: str | None, ended_at: datetime, *, subject: ReasonSubject = _END_SUBJECT
) -> NotCompleted[FailedOutcomeReturned]:
    return NotCompleted(FailedOutcomeReturned(cause=cause, ended_at=ended_at, subject=subject, detail=detail))


def end_join_not_met_end(
    not_completed: tuple[str, ...], total: int, ended_at: datetime, *, subject: ReasonSubject = _END_SUBJECT
) -> NotCompleted[EndJoinNotMet]:
    return NotCompleted(
        EndJoinNotMet(
            not_completed=not_completed,
            total=total,
            ended_at=ended_at,
            subject=subject,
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
    reason_subject: ReasonSubject = _END_SUBJECT,
) -> NotCompleted[Cancelled] | NotCompleted[DeadlinePassed]:
    """Build the ended-without-value outcome from the facts the core gives.

    A `deadline_cause` makes `DeadlinePassed`; a `cancel_cause` makes `Cancelled`. A missing instant, or neither
    cause, is a `HorsiesDefect` that names the missing core fact.
    """
    at = require_ended_at(ended_at, subject, 'of a cancelled step')
    if deadline_cause is not None:
        return deadline_passed_end(DeadlineCause(deadline_cause), at, subject=reason_subject)
    if cancel_cause is not None:
        return cancelled_end(CancelCause(cancel_cause), at, subject=reason_subject)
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
    for member in union_members(error_type):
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
def declared_error_payload_in_pieces(
    err_obj: object, work: WalkWork
) -> Pieces[Ok[tuple[str, str | None, bytes | None]] | Err[EncodeFailure]]:
    """Extract `(code, message, data_bytes)` from a declared `@horsies.error` instance, in pieces, with the limit of `work`.

    Failure: `Err(EncodeFailure)` when the error data cannot cross the wire. An instance of a class that is not
    decorated with `@horsies.error` is a `HorsiesDefect`: the types make it impossible.
    """
    cls = type(err_obj)
    code = error_code_of(cls)
    if code is None:
        raise HorsiesDefect('codec.error_payload', f'Err value of type {cls.__name__} is not decorated with @horsies.error')
    data_bytes = yield from encode_in_pieces(err_obj, work)
    if isinstance(data_bytes, Err):
        return data_bytes
    raw_message = getattr(err_obj, 'message', None)
    message = raw_message if isinstance(raw_message, str) else None
    return Ok((code, message, data_bytes.value))


# SAFETY: `err_obj` is a user value of any type that the task body returned as `Err`; the function reads its class with `error_code_of` and raises `HorsiesDefect` when the class is not a declared error.
def extract_declared_error_payload(err_obj: object) -> Ok[tuple[str, str | None, bytes | None]] | Err[EncodeFailure]:
    """`declared_error_payload_in_pieces` in one step, with no limit."""
    return at_once(declared_error_payload_in_pieces(err_obj, WalkWork(limit=None)), None)


def _epoch_micros(instant: datetime) -> int:
    """The whole microseconds from the epoch to `instant` (UTC when it names no zone). Integer arithmetic: a float of
    seconds loses the last microsecond of some instants."""
    utc = instant.replace(tzinfo=timezone.utc) if instant.tzinfo is None else instant.astimezone(timezone.utc)
    return calendar.timegm(utc.timetuple()) * 1_000_000 + utc.microsecond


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
        return json.dumps(
            {'child': str(reason.child), 'released_at_micros': _epoch_micros(reason.released_at)},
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
def encode_failed_outcome_error_data(outcome: object) -> bytes | AboveStoredMaximum | None:
    """The canonical JSON text of a failed outcome that a body returned, as the
    core stores it in the end's `error_data`. Returns `None` when the value is
    not a failed outcome, and `AboveStoredMaximum` when the data of a declared
    error is above the size that the core stores."""
    cls = type(outcome)
    declared_code = error_code_of(cls)
    if declared_code is not None:
        payload = extract_declared_error_payload(outcome)
        if isinstance(payload, Err):
            if isinstance(payload.error, AboveStoredMaximum):
                return payload.error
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
    ended_micros = _epoch_micros(ended) if isinstance(ended, datetime) else None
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
    parsed = parse_json_bytes(data_bytes)
    if isinstance(parsed, Err):
        return parsed
    stored = parsed.value
    if not isinstance(stored, dict):
        return Err(WrongJsonKind(expected='object', found=_found(stored)))
    # SAFETY: the isinstance above proves a dict; the keys of a JSON object are text.
    envelope = cast('dict[str, object]', stored)
    return _decode_returned_outcome_envelope(envelope, error_map, ended_at)


def _decode_unmet_end_join(
    data_bytes: bytes | None, ended_at: datetime, subject: ReasonSubject
) -> Ok[NotCompleted[EndJoinNotMet]] | Err[DecodeFailure]:
    """The end of a graph whose end join was not met, from the detail that the core stores: the ids of needed nodes that did
    not complete, and how many there are, which can be more than the listed ids.

    Failure: `Err(BytesNotJson)` or `Err(ValueRefused)` for a detail that is missing or has another shape. Its count is
    never made up."""
    stored: object = None
    if data_bytes is not None:
        parsed = parse_json_bytes(data_bytes)
        if isinstance(parsed, Err):
            return parsed
        stored = parsed.value
    if isinstance(stored, dict):
        # SAFETY: the isinstance above proves a dict; the keys of a JSON object are text.
        detail = cast('dict[str, object]', stored)
        node_ids, total = detail.get('not_completed_node_ids'), detail.get('total_not_completed')
        if isinstance(node_ids, list) and isinstance(total, int) and not isinstance(total, bool):
            # SAFETY: the isinstance above proves a list; the core writes the ids as texts.
            not_completed = tuple(str(node_id) for node_id in cast('list[object]', node_ids))
            return Ok(end_join_not_met_end(not_completed, total, ended_at, subject=subject))
    problem = 'the stored detail has no list not_completed_node_ids or no count total_not_completed'
    return Err(ValueRefused('unmet end join', problem))


def decode_error_outcome(
    code: str,
    message: str | None,
    data_bytes: bytes | None,
    error_map: Mapping[str, type],
    *,
    ended_at: datetime | None = None,
    return_encoded: bool = False,
    reason_subject: ReasonSubject = _END_SUBJECT,
) -> Ok[object] | Err[DecodeFailure]:
    """Decode a failed run/step error into a declared error instance, `EncodedError`, or built-in failure.

    `ended_at` is needed only for the outcomes that carry an end instant (everything except a declared error or an
    `EncodedError`); a missing instant for one of those is a `HorsiesDefect` naming the missing core fact.
    Failure: `Err(DecodeFailure)` when the stored error data does not fit the declared error class, or when no class of
    `error_map` declares `code`.
    """
    subject = 'decode_error_outcome'
    if code == BuiltInCode.FAILED_OUTCOME_RETURNED.value:
        ended_at_instant = require_ended_at(ended_at, subject, code)
        if data_bytes is None:
            return Err(ValueRefused('returned failed outcome', 'the returned failed outcome end has no error_data envelope'))
        decoded = _decode_returned_failed_outcome(data_bytes, error_map, ended_at_instant)
        if isinstance(decoded, Err):
            return decoded
        return Ok(failed_outcome_returned_end(decoded.value, message, ended_at_instant, subject=reason_subject))
    if code == WorkflowFailureCause.END_JOIN_NOT_MET.value:
        return _decode_unmet_end_join(data_bytes, require_ended_at(ended_at, subject, code), reason_subject)
    if code in _CANCEL_CAUSE_VALUES:
        return Ok(cancelled_end(CancelCause(code), require_ended_at(ended_at, subject, code), subject=reason_subject))
    deadline = deadline_cause_from_code(code)
    if deadline is not None:
        return Ok(deadline_passed_end(deadline, require_ended_at(ended_at, subject, code), subject=reason_subject))
    if code in _WORKFLOW_FAILURE_VALUES:
        failed_at = require_ended_at(ended_at, subject, code)
        return Ok(system_failure_end(WorkflowFailureCause(code), message, failed_at, subject=reason_subject))
    if code in _BUILTIN_CODE_VALUES:
        return Ok(system_failure_end(BuiltInCode(code), message, require_ended_at(ended_at, subject, code), subject=reason_subject))
    if return_encoded:
        if data_bytes is None:
            return Ok(EncodedError(code=code, data=None))
        decoded = decode_bytes(data_bytes, EncodedValue)
        if isinstance(decoded, Err):
            return decoded
        # SAFETY: `decode_bytes` with the target `EncodedValue` gives a value of that type.
        return Ok(EncodedError(code=code, data=cast('EncodedValue', decoded.value)))
    err_cls = error_map.get(code)
    # SAFETY: `horsies.Error` makes each of its subclasses a dataclass, which is the one kind that `fields` takes.
    if err_cls is not None and data_bytes is None and dataclasses.fields(cast('Any', err_cls)):
        # The core drops the data that is over the stored value limit. The defaults of the class are not that data.
        return Err(ValueRefused(f'error {code}', f'the data of the error {code} is not stored: it was over the stored value limit'))
    if err_cls is not None:
        if data_bytes is not None:
            return decode_bytes(data_bytes, err_cls)
        return decode_parsed({}, err_cls)
    return Err(ErrorCodeNotDeclared(code))


# SAFETY: `member` is a member of a hook input that the core wrote: a JSON object whose values are read one by one and checked.
def _hook_text_fact(member: Mapping[str, object], key: str, part: str) -> str:
    """The text `key` of the `part` member of a hook input. The core writes it for every end kind that reads it
    (`core/src/workflow_engine/hooks/input_text.rs`); a missing or non-text value is a defect."""
    value = member.get(key)
    if not isinstance(value, str):
        raise HorsiesDefect('hook input', f'core fact missing: the {part} member of the hook input has no text {key!r} (found {_found(value)})')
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


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union) and so is each member: the standard library has no type for them.
def union_members(tp: object) -> tuple[object, ...]:
    """The members of the union `tp`, unwrapped, in their order; a member that is an alias of a union gives its members in
    its place. A type that is no union is its own only member. A member with no end, which `check_wire_type` refuses, is left
    out. Pure."""
    members: list[object] = []
    opened: set[object] = set()
    waiting: list[object] = [tp]
    while waiting:
        current = unwrap_type(waiting.pop())
        if get_origin(current) not in (typing.Union, types.UnionType):
            members.append(current)
            continue
        if type_has_no_end(current):
            continue
        key = type_key(current)
        if key in opened:
            continue  # an alias of a union that names itself as a member adds nothing
        opened.add(key)
        waiting.extend(reversed(get_args(current)))
    return tuple(members)


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `get_origin`, `get_args` and `isinstance` checks. A type that cannot cross the wire is reported in the returned problem list.
def check_wire_type(tp: object, *, subject: str) -> list[tuple[str, str]]:
    """Validate statically whether `tp` can cross the wire; returns `(subject, detail)` problem tuples."""
    parts = wire_type_parts(tp, subject=subject)
    if isinstance(parts, TypeWithNoEnd):
        return [(subject, f'type {tp!r} has no end: it holds itself with larger type arguments in each step')]
    problems: list[tuple[str, str]] = []
    for place, part in parts:
        problem = _cannot_cross_wire(part)
        if problem is not None:
            problems.append((place, problem))
    return problems


# SAFETY: `part` is a part of a declared type as `wire_type_parts` gives it: a Python type expression, which the standard library has no type for.
def _cannot_cross_wire(part: object) -> str | None:
    """Why `part` itself has no wire form, or `None` when it has one. Its own parts are checked on their own."""
    origin = get_origin(part)
    if origin in (dict, Mapping, typing.Mapping):
        args = get_args(part)
        key_type = unwrap_type(args[0]) if args else str
        if key_type is not str and key_type is not Any and key_type is not object:
            return f'JSON object keys must be str, not {key_type!r}'
        return None
    if _is_pydantic_model_class(part):
        return _field_not_read_back(part)
    return None if _is_scalar_wire_type(part) or _is_compound_wire_type(part) else f'type {part!r} cannot cross the wire'


def _field_not_read_back(model: type[_PydanticModel]) -> str | None:
    """Why a stored value of the model cannot be read: the codec writes each field under its name, and the model reads one
    of them under its alias only. `None` when the model reads each field by its name."""
    for name, field in zip(model.model_fields, pydantic_fields(model), strict=True):
        if MemberPlace(name, ()) not in field.places:
            aliases = ', '.join(f'`{place.key}`' for place in field.places)
            return (
                f'the field `{name}` of {model.__name__} is written under its name and read as {aliases} only; '
                'set `validate_by_name=True` in the `model_config` of the model'
            )
    return None


# SAFETY: `part` is a Python type expression, which the standard library has no type for: the function reads its typing form only.
def member_names_of_wire_type(part: object) -> tuple[str, ...] | None:
    """The names of the top-level members that a stored value of `part` has: the fields of a record, and none for a scalar
    or a list. `None` when the type names no closed list of members, or has no wire form."""
    record = get_origin(part) if is_record_class(get_origin(part)) else part
    if is_record_class(record):
        if _is_pydantic_model_class(record):
            return tuple(record.model_fields)
        if dataclasses.is_dataclass(record):
            return tuple(field.name for field in dataclasses.fields(record))
        return tuple(_safe_type_hints(record))
    if isinstance(part, typing.TypeVar) or any(part == known for known in _TYPES_WITH_ANY_MEMBERS):
        return None
    is_list = any(known in (part, get_origin(part)) for known in _LIST_TYPES)
    return () if is_list or _is_scalar_wire_type(part) else None


# SAFETY: `part` is a Python type expression, which the standard library has no type for: the function reads its typing form only.
def member_type_of_record(part: object, name: str) -> object | None:
    """The type of the field `name` as the record type `part` writes it, with its qualifiers (`NotRequired`). `None` when
    `part` is no record or has no such field."""
    origin = get_origin(part)
    if is_record_class(origin):
        return _safe_type_hints(origin, get_args(part)).get(name)
    return _safe_type_hints(part).get(name) if is_record_class(part) else None


_TYPES_WITH_ANY_MEMBERS: Final[tuple[object, ...]] = (Any, object, dict, EncodedValue)
_LIST_TYPES: Final[tuple[object, ...]] = (list, tuple, set, frozenset, Sequence, typing.Sequence)


_SCALAR_WIRE_TYPES: Final[tuple[object, ...]] = (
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
    ChildProcessIncidentId,
    WorkerId,
    FeedPosition,
    ChangeToken,
    PageCursor,
    TaskRunRef,
    DurableRunRef,
    GraphRunRef,
    BuiltInFailure,
    FailedOutcomeReturned,
    Cancelled,
    DeadlinePassed,
    EndJoinNotMet,
    NodeSkipped,
    NodeNotEnded,
    ChildStepReleased,
)
"""The declared types that the codec writes and reads as one value: `wire_type_parts` looks at none of their fields."""


# SAFETY: `part` is a Python type expression, which the standard library has no type for: the function reads its typing form only.
def _is_scalar_wire_type(part: object) -> bool:
    """Whether the codec reads `part` as one value, with no part of its own to check."""
    if part is Any or part is object or is_none_type(part) or is_never_type(part) or isinstance(part, typing.TypeVar):
        return True
    if any(part == known for known in _SCALAR_WIRE_TYPES):
        return True
    if get_origin(part) in (Literal, BuiltInFailure, Cancelled, DeadlinePassed):
        return True
    return isinstance(part, type) and (issubclass(part, enum.Enum) or part in (list, tuple, dict, frozenset, set))


# SAFETY: `part` is a Python type expression, which the standard library has no type for: the function reads its typing form only.
def _is_compound_wire_type(part: object) -> bool:
    """Whether `part` is a container, a union, a record or an outcome, whose own parts are checked one by one."""
    origin = get_origin(part)
    if origin in _CONTAINER_ORIGINS or origin in (
        _ctx_mod.RunEndHookInput,
        _ctx_mod.StepEndHookInput,
        TaskRunRef,
        DurableRunRef,
        GraphRunRef,
    ):
        return True
    if any(part == hook_type for hook_type in (_ctx_mod.RunEndHookInput, _ctx_mod.StepEndHookInput)):
        return True
    return is_record_class(origin) or is_record_class(part)


_CONTAINER_ORIGINS: Final[tuple[object, ...]] = (
    typing.Union, types.UnionType, list, Sequence, typing.Sequence, tuple, frozenset, set, dict, Mapping, typing.Mapping,
    Ok, Err, Completed, NotCompleted,
)


# SAFETY: `tp` is a Python type expression or `None`, which the standard library has no type for.
def is_record_class(tp: object) -> TypeIs[type[object]]:
    """Whether `tp` is a dataclass, a `TypedDict` or a pydantic model class."""
    if not isinstance(tp, type):
        return False
    # SAFETY: `isinstance(tp, type)` above.
    cls = cast('type[object]', tp)
    return typing.is_typeddict(cls) or dataclasses.is_dataclass(cls) or _is_pydantic_model_class(cls)


TYPE_LEVELS_MAXIMUM: Final[int] = 2 * MAX_ENCODE_DEPTH
"""The levels of one type expression: `list[int | None]` has three. A value nests one level for each container or record of its
type, with at most one union between two of them, and the encoder refuses a value that nests deeper than `MAX_ENCODE_DEPTH`.
So no value reaches a deeper level of its type. A type that holds itself with larger type arguments in each step
(`type Growing[T] = T | list[Growing[list[T]]]`) does, and has no end."""

TYPE_PARTS_MAXIMUM: Final[int] = 10_000
"""Engine tuning: the parts of one type expression, with its type arguments in place. A program writes a few, and a few hundred
in a large union. The bound ends the read of a type that doubles its type arguments in each step before its levels do. It is no
limit for the classes and the fields of a program: each one is an expression of its own."""


# SAFETY: `tp` is a Python type expression, which the standard library has no type for: the function reads only its type arguments.
def type_has_no_end(tp: object) -> bool:
    """Whether `tp` is larger than any type that a value has: it holds itself with larger type arguments in each step."""
    waiting: list[tuple[object, int]] = [(tp, 1)]
    parts = 0
    while waiting:
        part, level = waiting.pop()
        parts += 1
        if level > TYPE_LEVELS_MAXIMUM or parts > TYPE_PARTS_MAXIMUM:
            return True
        waiting.extend((arg, level + 1) for arg in get_args(part))
    return False


# SAFETY: `tp` is a Python type expression, which the standard library has no type for.
def type_key(tp: object) -> object:
    """A key that two equal type expressions share, so that a walk over a type that holds itself ends. The members of a
    union count in their order. An expression that Python cannot hash is its own key: the caller keeps it alive."""
    key = (tp, get_args(tp))
    try:
        _ = hash(key)
    except TypeError:
        return id(tp)
    return key


@dataclasses.dataclass(frozen=True, slots=True)
class TypeWithNoEnd:
    """The declared type holds itself with larger type arguments in each step (`type_has_no_end`)."""


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union) and so is each part that the function gives: the standard library has no type for them.
def wire_type_parts(tp: object, *, subject: str) -> list[tuple[str, object]] | TypeWithNoEnd:
    """`tp` and every type inside it, unwrapped, each with the place where it stands (`<subject>.<field>` in a record).
    A type that occurs twice is listed once. Pure."""
    found: list[tuple[str, object]] = []
    # Each type expression by its key: a key that is an id stays valid while its expression is alive.
    seen: dict[object, object] = {}
    waiting: list[tuple[str, object]] = [(subject, tp)]
    while waiting:
        place, current = waiting.pop()
        part = unwrap_type(current)
        if type_has_no_end(part):
            return TypeWithNoEnd()
        key = type_key(part)
        if key in seen:
            continue
        seen[key] = part
        found.append((place, part))
        waiting.extend(reversed(_parts_inside(part, place)))
    return found


# SAFETY: `part` is a Python type expression and so is each part inside it: the standard library has no type for them.
def _parts_inside(part: object, place: str) -> list[tuple[str, object]]:
    """The types directly inside `part`, each with its place. None for a type with no wire form: it is one problem as a
    whole."""
    origin = get_origin(part)
    args = get_args(part)
    if origin in (dict, Mapping, typing.Mapping):
        return [(place, value_type) for value_type in args[1:]]
    if _is_scalar_wire_type(part) or not _is_compound_wire_type(part):
        return []
    if is_record_class(origin) or is_record_class(part):
        return [(f'{place}.{name}', field) for name, field in fields_of_record(part)]
    return [(place, arg) for arg in args if arg is not Ellipsis]


# SAFETY: `record` is a record type, plain or with type arguments, and each field is a type expression: the standard library has no type for them.
def fields_of_record(record: object) -> list[tuple[str, object]]:
    """The fields of a dataclass, a `TypedDict` or a pydantic model, each with its declared type. The type arguments of a
    generic record take the place of its type parameters."""
    if _is_pydantic_model_class(record):
        return [(field.name, field.field_type) for field in pydantic_fields(record)]
    # SAFETY: a type without an origin is a class, and the caller passes a record.
    cls = cast('type[object]', get_origin(record) or record)
    return list(_safe_type_hints(cls, get_args(record)).items())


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
    u = unwrap_type(ret)
    origin = get_origin(u)
    args = get_args(u)
    if origin is _ctx_mod.GraphEnd:
        return (args[0] if args else object), Never
    if origin is Ok:
        return (args[0] if args else object), Never
    if origin in (typing.Union, types.UnionType):
        ok_types: list[object] = []
        err_types: list[object] = []
        non_result_members: tuple[object, ...] = (_ctx_mod.EndRunCancelled, _ctx_mod.NewSegment)
        for mu in union_members(u):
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
    for base in getattr(sig_cls, '__orig_bases__', ()):
        origin = get_origin(base)
        if origin is _defs_mod.Signal:
            args = get_args(base)
            return args[0] if args else Never
    return Never


def _codec_root_of_text(text: str) -> CodecRoot:
    """The root that `text`, which the core gives, names. A text of no known kind is a defect: a codec that takes its key by
    the root would take the key of another tree."""
    kind, separator, rest = text.partition('_')
    match kind + separator:
        case 'tr_':
            run = TaskRunId.parse(text)
        case 'wr_':
            run = WorkflowRunId.parse(text)
        case prefix if prefix == _app_mod.SCHEDULE_ROOT_PREFIX:
            return _app_mod.CodecScheduleRoot(uuid.UUID(rest))
        case prefix if prefix == _app_mod.HELD_CALL_ROOT_PREFIX:
            return _app_mod.CodecHeldCallRoot(uuid.UUID(rest))
        case _:
            raise HorsiesDefect('ValueCodec', f'the codec root {text!r} of the core names no run, no schedule and no held call')
    if isinstance(run, Err):
        raise HorsiesDefect('ValueCodec', f'the codec root {text!r} of the core is no run id: {run.error}')
    return run.value


def log_codec_failure(operation: Literal['encode', 'decode'], context: CodecContext, error: Exception) -> None:
    """Writes the exception of a codec to the log. The refusal that the caller gets names only its type, because its text can
    hold a part of the value."""
    code = _body_log_mod.AppCode(
        f'the value codec, in its {operation} of the role {context.role.value} for {context.root.to_text()},'
    )
    _body_log_mod.log_raised(code, error, logger_name='horsies.codec')


class ValueCodecBridgeAdapter:
    """Adapts a v9 `ValueCodec` object to `bridge/src/value_codec.rs` (`dict` context protocol)."""

    __slots__ = ('_codec',)
    _codec: ValueCodec

    def __init__(self, codec: ValueCodec) -> None:
        self._codec = codec

    # SAFETY: the dict is the codec context that `bridge/src/value_codec.rs` builds with `role` and either `root_kind`/`root_bytes` or `root`.
    def _build_context(self, raw_ctx: dict[str, object]) -> CodecContext:
        role = _app_mod.CodecRole(str(raw_ctx['role']))
        root_kind = raw_ctx.get('root_kind')
        root_bytes = raw_ctx.get('root_bytes')
        if isinstance(root_kind, str) and isinstance(root_bytes, bytes) and len(root_bytes) == 16:
            raw_uuid = uuid.UUID(bytes=root_bytes)
            match root_kind:
                case 'TASK_RUN':
                    return _app_mod.CodecContext(role=role, root=TaskRunId._from_uuid(raw_uuid))
                case 'WORKFLOW_RUN':
                    return _app_mod.CodecContext(role=role, root=WorkflowRunId._from_uuid(raw_uuid))
                case 'SCHEDULE':
                    return _app_mod.CodecContext(role=role, root=_app_mod.CodecScheduleRoot(raw_uuid))
                case 'HELD_CALL':
                    return _app_mod.CodecContext(role=role, root=_app_mod.CodecHeldCallRoot(raw_uuid))
                case _:
                    raise HorsiesDefect('ValueCodec', f'the codec root kind {root_kind!r} of the core is unknown')
        return _app_mod.CodecContext(role=role, root=_codec_root_of_text(str(raw_ctx['root'])))

    # SAFETY: the dict is the codec context that `bridge/src/value_codec.rs` builds with the fixed keys `role` and `root`; `_build_context` parses it.
    def encode(self, data: bytes, raw_ctx: dict[str, object]) -> bytes:
        ctx = self._build_context(raw_ctx)
        try:
            # SAFETY: a codec of an app with no type checker can return any value; the check below reads its class.
            encoded = cast('object', self._codec.encode(data, ctx))
            if not isinstance(encoded, bytes):
                raise TypeError(f'ValueCodec.encode returns bytes, and it returned {type(encoded).__name__}')
        except Exception as error:
            log_codec_failure('encode', ctx, error)
            raise
        return encoded

    # SAFETY: the dict is the codec context that `bridge/src/value_codec.rs` builds with the fixed keys `role` and `root`; `_build_context` parses it.
    def decode(self, data: bytes, raw_ctx: dict[str, object]) -> bytes | ValueErased | None:
        ctx = self._build_context(raw_ctx)
        try:
            # SAFETY: a codec of an app with no type checker can return any value; the check below reads its class.
            decoded = cast('object', self._codec.decode(data, ctx))
            if not isinstance(decoded, (bytes, types.NoneType, ValueErased)):
                raise TypeError(f'ValueCodec.decode returns bytes or None, and it returned {type(decoded).__name__}')
        except Exception as error:
            log_codec_failure('decode', ctx, error)
            raise
        return decoded
