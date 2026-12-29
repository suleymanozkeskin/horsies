"""For the tests of the codec: whether a program gets back the value that it gave."""

from __future__ import annotations

import dataclasses
import enum
from collections.abc import Mapping, Sequence, Set
from typing import cast

import pydantic

import perennial
from perennial.core.codec import decode_bytes, encode_value


# SAFETY: `value` is a value of any type of the wire.
def encoded(value: object) -> bytes:
    """The stored form of `value`. A value that the codec refuses fails the test."""
    written = encode_value(value)
    assert isinstance(written, perennial.Ok), written
    return written.value


# SAFETY: `declared` is a Python type expression, which the standard library has no type for, and `given` a value of any type of the wire.
def changes(given: object, declared: object) -> bool:
    """Whether `given`, written and read again as `declared`, is another value for a program or no value at all."""
    read = decode_bytes(encoded(given), declared)
    return isinstance(read, perennial.Err) or not _is_same_value(read.value, given)


# SAFETY: the values are values of any type of the wire.
def _is_same_value(read: object, given: object) -> bool:
    """Whether a program sees the same value: equal, and of the same class in each part, but for the plain text or number
    beside the member of a `StrEnum` or `IntEnum` that it is equal to."""
    enums = (enum.StrEnum, enum.IntEnum)
    if read != given or not (type(read) is type(given) or isinstance(read, enums) or isinstance(given, enums)):
        return False
    others = _parts(given)
    return all(_is_same_value(part, others[place]) for place, part in _parts(read).items())


# SAFETY: `value` is a value of any type of the wire.
def _parts(value: object) -> Mapping[object, object]:
    """The parts of `value`, each by the place that its equal has in an equal value: the items of a list or a tuple by their
    index, the items of a set by themselves, the members of a dict by their keys and the fields of a record by their names.
    Any other value has no part."""
    match value:
        case list() | tuple():
            # SAFETY: the pattern of this arm.
            return dict(enumerate(cast('Sequence[object]', value)))
        case set() | frozenset():
            # SAFETY: the pattern of this arm.
            return {item: item for item in cast('Set[object]', value)}
        case dict():
            # SAFETY: the pattern of this arm.
            return cast('dict[object, object]', value)
        case pydantic.BaseModel():
            return dict(value)
        case _ if dataclasses.is_dataclass(value):
            # kein-slop: ignore[no-dynamic-getattr] -- the names are the fields of the dataclass, which can have slots
            return {field.name: getattr(value, field.name) for field in dataclasses.fields(value)}
        case _:
            return {}
