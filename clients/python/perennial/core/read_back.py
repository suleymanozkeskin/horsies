"""Whether a stored value reads back as the value that was given.

The codec writes the fields of a record and reads them back through the constructor of its class. Code of that class can
give another value: a `__post_init__` that changes a field, a field with `init=False`, a validator. For a type with such a
class (`read_can_differ`) the value that the reader gets is written once more, and both written forms are compared
(`difference_after_read`). Every other type pays one look-up.
"""

from __future__ import annotations

import dataclasses
import functools
from collections.abc import Collection, Mapping, Sequence
from typing import ClassVar, Final, Protocol, cast, get_args, get_origin, runtime_checkable

from perennial._outcomes import Err
from perennial.core.codec import TYPE_PARTS_MAXIMUM, TypeWithNoEnd, WalkWork, decode_in_pieces, encode_in_pieces, is_same_json, parse_json_bytes, place_in_record, wire_type_parts
from perennial.core.codec_failures import ReadsBackAsAnother
from perennial.core.pieces import Pieces, at_once

_ANSWERS_KEPT: Final[int] = 1_024
"""Engine tuning: the declared types whose answer is kept. A program declares far fewer. A type that is not kept is walked
again with the same result."""


@runtime_checkable
class _PydanticDecorators(Protocol):
    """The part of the `DecoratorInfos` of a pydantic class that holds its validators, each under its name."""

    validators: Collection[str]
    field_validators: Collection[str]
    root_validators: Collection[str]
    model_validators: Collection[str]


class _FieldInfo(Protocol):
    """The part of a pydantic `FieldInfo` that can hold a validator: the marks beside the type, and the type itself."""

    # SAFETY: pydantic types them `list[Any]` and `type[Any] | None`: marks of any class, and a Python type expression.
    metadata: Sequence[object]
    annotation: object


@runtime_checkable
class _ModelWithCode(Protocol):
    """The part of a pydantic model class that tells whether its own code runs when it is made."""

    __pydantic_custom_init__: ClassVar[bool]
    # SAFETY: pydantic types it `None | Literal['model_post_init']`: the name of the method that runs after the fields are set.
    __pydantic_post_init__: ClassVar[object]
    model_fields: ClassVar[Mapping[str, _FieldInfo]]


class _DataclassParams(Protocol):
    """The part of the arguments of `@dataclass` that is read: whether it writes `__init__`, or the class has its own."""

    init: bool


@runtime_checkable
class _DataclassWithParams(Protocol):
    __dataclass_params__: ClassVar[_DataclassParams]


# SAFETY: `declared` is a Python type expression, which the standard library has no type for; `wire_type_parts` reads it.
def read_can_differ(declared: object) -> bool:
    """Whether a class inside `declared` has code of its own that runs when a value is read, so that the value can differ from
    the one that was written. The answer is kept for each type. Pure but for that."""
    try:
        return _kept_answer(declared)
    except TypeError:  # an expression that Python cannot hash, such as an `Annotated` with a list
        return _walk(declared)


@functools.lru_cache(maxsize=_ANSWERS_KEPT)
# SAFETY: as in `read_can_differ`.
def _kept_answer(declared: object) -> bool:
    return _walk(declared)


# SAFETY: as in `read_can_differ`.
def _walk(declared: object) -> bool:
    parts = wire_type_parts(declared, subject='')
    if isinstance(parts, TypeWithNoEnd):
        return False  # the check refuses such a type
    return any(_runs_code_when_made(get_origin(part) or part) for _, part in parts)


# SAFETY: `cls` is a part of a type expression: a class, or a typing form that runs no code.
def _runs_code_when_made(cls: object) -> bool:
    """Whether making a value of the record class `cls` runs code of the class, or leaves a field out."""
    if not isinstance(cls, type):
        return False
    # SAFETY: pydantic sets the attribute on a model class and on its own form of a dataclass.
    decorators = cast('object', getattr(cls, '__pydantic_decorators__', None))
    if isinstance(decorators, _PydanticDecorators) and (
        decorators.validators or decorators.field_validators or decorators.root_validators or decorators.model_validators
    ):
        return True
    if isinstance(cls, _ModelWithCode):
        return (
            cls.__pydantic_custom_init__
            or cls.__pydantic_post_init__ is not None
            or any(_holds_a_validator(field) for field in cls.model_fields.values())
        )
    if not dataclasses.is_dataclass(cls):
        return False
    has_own_init = isinstance(cls, _DataclassWithParams) and not cls.__dataclass_params__.init
    return has_own_init or hasattr(cls, '__post_init__') or any(not field.init for field in dataclasses.fields(cls))


def _holds_a_validator(field: _FieldInfo) -> bool:
    """Whether a validator (`AfterValidator`, `BeforeValidator`, ...) stands beside the type of the field, or inside it, as in
    `list[Annotated[int, AfterValidator(f)]]`. A type with more parts than
    `TYPE_PARTS_MAXIMUM` counts as one that holds a validator: its values are compared."""
    # SAFETY: the marks and the type arguments have any class; only the module of the class is read.
    waiting: list[object] = [*field.metadata, field.annotation]
    for _ in range(TYPE_PARTS_MAXIMUM):
        if not waiting:
            return False
        part = waiting.pop()
        if type(part).__module__ == 'pydantic.functional_validators':
            return True
        # The arguments of an `Annotated` hold its marks too.
        waiting.extend(get_args(part))
    return True


# SAFETY: `read` is the value that a reader gets from `written`, of any type, and `declared` is the type expression that both had.
def difference_after_read(written: bytes, read: object, declared: object) -> ReadsBackAsAnother | None:
    """The first part of the value `written` that `read` does not have, or `None`. `written` is the encoded form of the given
    value, and `read` is what a reader decodes from it. The text of the failure holds no part of the value. Pure."""
    return at_once(difference_after_read_in_pieces(written, read, declared), None)


# SAFETY: as in `difference_after_read`.
def difference_after_read_in_pieces(written: bytes, read: object, declared: object) -> Pieces[ReadsBackAsAnother | None]:
    """`difference_after_read`, with a pause after a few milliseconds of the second encode. The search for the place of a
    difference is one piece."""
    if not read_can_differ(declared):
        return None
    again = yield from encode_in_pieces(read, WalkWork(limit=None))
    if isinstance(again, Err):
        return ReadsBackAsAnother('')
    if again.value == written:
        return None
    given, got = parse_json_bytes(written), parse_json_bytes(again.value)
    if isinstance(given, Err) or isinstance(got, Err):
        return ReadsBackAsAnother('')
    loc = _first_difference(given.value, got.value)
    if loc is None:
        return None
    found = place_in_record(declared, loc, read)
    return ReadsBackAsAnother(found.record, path=found.place)


# SAFETY: both values are parsed JSON; the steps of the place are member names and list positions.
def _first_difference(given: object, got: object) -> tuple[object, ...] | None:
    """The place of the first part that differs, or `None`. Each step goes one level down, and the codec bounds the levels."""
    steps: list[object] = []
    while not is_same_json(given, got):
        step = _different_member(given, got)
        if step is None:
            return tuple(steps)
        name, given, got = step
        steps.append(name)
    return tuple(steps) if steps else None


# SAFETY: as in `_first_difference`.
def _different_member(given: object, got: object) -> tuple[object, object, object] | None:
    """The first member of two objects, or item of two lists, that differs, with both values. `None` when the two values have
    no part in common to compare: another kind, another length, other names."""
    if isinstance(given, dict) and isinstance(got, dict):
        # SAFETY: both `isinstance` checks; the keys of a JSON object are texts, and the values are JSON values.
        one, other = cast('dict[str, object]', given), cast('dict[str, object]', got)
        if one.keys() != other.keys():
            return None
        return next(((name, item, other[name]) for name, item in one.items() if not is_same_json(item, other[name])), None)
    if isinstance(given, list) and isinstance(got, list):
        # SAFETY: both `isinstance` checks; the items are JSON values.
        items, others = cast('Sequence[object]', given), cast('Sequence[object]', got)
        if len(items) != len(others):
            return None
        pairs = enumerate(zip(items, others, strict=True))
        return next(((index, item, other) for index, (item, other) in pairs if not is_same_json(item, other)), None)
    return None


# SAFETY: `error` is an instance of a declared error class of the user, of any type.
def error_difference_after_read_in_pieces(error: object, data: bytes | None) -> Pieces[ReadsBackAsAnother | None]:
    """The first part of the data of the declared error `error` that a reader does not get, or `None`, with the pauses
    of `difference_after_read_in_pieces`. `data` is its encoded form. Pure."""
    declared = type(error)
    if data is None or not read_can_differ(declared):
        return None
    read = yield from decode_in_pieces(data, declared, WalkWork(limit=None))
    if isinstance(read, Err):
        return ReadsBackAsAnother(declared.__name__)
    return (yield from difference_after_read_in_pieces(data, read.value, declared))
