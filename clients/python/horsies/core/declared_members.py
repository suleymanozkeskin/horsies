"""The members of a value that its declared type does not name.

`encode_value` sees a `dict` as a plain mapping, so it cannot tell that a key is outside a `TypedDict`. A send knows the
declared input type of its definition: `undeclared_member` walks the value together with that type and names the first
`TypedDict` key that the type does not hold. Records (dataclass, pydantic) are refused by the encoder itself; the walk
goes through them only to reach the `TypedDict` values below them.
"""

from __future__ import annotations

import dataclasses
import types
import typing
from collections.abc import Iterable, Mapping, Sequence
from typing import Any, NotRequired, Protocol, Required, cast, get_args, get_origin

# SAFETY: `_safe_type_hints` is the helper of `codec` that the other modules of `horsies.core` share; it is no public name of the package.
from horsies.core.codec import MAX_ENCODE_DEPTH, _safe_type_hints, unwrap_type  # pyright: ignore[reportPrivateUsage]
from horsies.core.codec_failures import MemberNotInType

class _ModelFieldsClass(Protocol):
    """A class with a `model_fields` mapping: a pydantic model class."""

    # SAFETY: pydantic maps each field name to its `FieldInfo`; the walk reads only the names.
    model_fields: Mapping[str, object]


_SEQUENCE_ORIGINS: tuple[object, ...] = (list, Sequence, typing.Sequence, set, frozenset)
_MAPPING_ORIGINS: tuple[object, ...] = (dict, Mapping, typing.Mapping)


# SAFETY: `value` is a user value of any type and `declared` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it. A value that does not have the shape of its type is left to the encoder.
def undeclared_member(value: object, declared: object) -> MemberNotInType | None:
    """The first `TypedDict` key of `value` that `declared` does not name, with its path from the root, or `None`.

    A value that does not have the shape of its declared type is not judged here: the encoder and the decoder judge
    it. A value deeper than the encoder's depth bound is left to the encoder, which refuses it.
    """
    return _walk(value, declared, depth=0)


# SAFETY: `value` is a user value of any type and `declared` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it. A value that does not have the shape of its type is left to the encoder.
def _walk(value: object, declared: object, *, depth: int) -> MemberNotInType | None:
    if depth > MAX_ENCODE_DEPTH:
        return None
    tp = unwrap_type(declared)
    origin = get_origin(tp)
    args = get_args(tp)
    if origin is typing.Union or origin is types.UnionType:
        return _walk_union(value, args, depth=depth)
    if typing.is_typeddict(tp):
        # SAFETY: `typing.is_typeddict` above proves that `tp` is a `TypedDict` class.
        return _walk_typed_dict(value, cast('type[object]', tp), depth=depth)
    if origin in _SEQUENCE_ORIGINS:
        return _walk_items(value, args[0] if args else object, depth=depth)
    if origin is tuple:
        return _walk_tuple(value, args, depth=depth)
    if origin in _MAPPING_ORIGINS:
        return _walk_mapping_values(value, args[1] if len(args) == 2 else object, depth=depth)
    record = origin if isinstance(origin, type) else tp
    if isinstance(record, type) and dataclasses.is_dataclass(record):
        # SAFETY: the `is_dataclass` check above proves a dataclass; `dataclasses.fields` takes its argument as `Any`.
        return _walk_fields(value, _safe_type_hints(record), depth=depth, names=[f.name for f in dataclasses.fields(cast('Any', record))])
    if isinstance(record, type) and hasattr(record, 'model_fields'):
        # SAFETY: the `hasattr` check above proves that the class has `model_fields`; `_ModelFieldsClass` declares only that member.
        return _walk_fields(value, _safe_type_hints(record), depth=depth, names=list(cast('type[_ModelFieldsClass]', record).model_fields))
    return None


# SAFETY: `value` is a user value of any type; a value that does not have the shape of a member is left to the encoder.
def _walk_union(value: object, args: tuple[object, ...], *, depth: int) -> MemberNotInType | None:
    """A member of a union that has the shape of the value is judged; the value passes if one of them accepts it."""
    first: MemberNotInType | None = None
    for arg in args:
        if not _has_shape_of(value, arg):
            continue
        found = _walk(value, arg, depth=depth + 1)
        if found is None:
            return None
        first = first or found
    return first


# SAFETY: `value` is a user value of any type and `declared` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it.
def _has_shape_of(value: object, declared: object) -> bool:
    tp = unwrap_type(declared)
    origin = get_origin(tp)
    if typing.is_typeddict(tp) or origin in _MAPPING_ORIGINS:
        return isinstance(value, dict)
    if origin in _SEQUENCE_ORIGINS or origin is tuple:
        return isinstance(value, (list, tuple, set, frozenset))
    record = origin if isinstance(origin, type) else tp
    return isinstance(record, type) and isinstance(value, record)


# SAFETY: `hint` is the type hint of a `TypedDict` key, a Python type expression: the standard library has no type for it.
def _declared_hint(hint: object) -> object:
    """The type that a `TypedDict` key holds, without its `Required` or `NotRequired` mark."""
    if get_origin(hint) in (Required, NotRequired):
        return get_args(hint)[0]
    return hint


# SAFETY: `value` is a user value of any type; the isinstance below keeps only a dict.
def _walk_typed_dict(value: object, tp: type[object], *, depth: int) -> MemberNotInType | None:
    if not isinstance(value, dict):
        return None
    # SAFETY: the isinstance above proves a dict; the keys of a `TypedDict` value are text.
    members = cast('dict[str, object]', value)
    hints = _safe_type_hints(tp)
    for key in members:
        if key not in hints:
            return MemberNotInType(str(key))
    for key, member in members.items():
        found = _walk(member, _declared_hint(hints[key]), depth=depth + 1)
        if found is not None:
            return found.under(key)
    return None


# SAFETY: `value` is a user value of any type; `hints` maps field names to Python type expressions, which the standard library has no type for.
def _walk_fields(value: object, hints: Mapping[str, object], *, depth: int, names: Sequence[str]) -> MemberNotInType | None:
    """The `TypedDict` values below the fields of a record. A value that is no record is left to the encoder."""
    if isinstance(value, type) or not (dataclasses.is_dataclass(value) or hasattr(type(value), 'model_fields')):
        return None
    for name in names:
        # kein-slop: ignore[no-dynamic-getattr] -- each field is read by the name that the dataclass or the model declares
        found = _walk(getattr(value, name, None), _declared_hint(hints.get(name, object)), depth=depth + 1)
        if found is not None:
            return found.under(name)
    return None


# SAFETY: `value` is a user value of any type and `element` is a Python type expression: the standard library has no type for it.
def _walk_items(value: object, element: object, *, depth: int) -> MemberNotInType | None:
    if not isinstance(value, (list, tuple, set, frozenset)):
        return None
    # SAFETY: the isinstance above proves a list, tuple, set or frozenset: an iterable of values.
    for index, item in enumerate(list(cast('Iterable[object]', value))):
        found = _walk(item, element, depth=depth + 1)
        if found is not None:
            return found.under(f'[{index}]')
    return None


# SAFETY: `value` is a user value of any type; the isinstance below keeps only a list or a tuple.
def _walk_tuple(value: object, args: tuple[object, ...], *, depth: int) -> MemberNotInType | None:
    if not isinstance(value, (list, tuple)):
        return None
    # SAFETY: the isinstance above proves a list or a tuple.
    items = cast('Sequence[object]', value)
    variadic = len(args) == 2 and args[1] is Ellipsis
    for index, item in enumerate(items):
        element = args[0] if variadic else (args[index] if index < len(args) else object)
        found = _walk(item, element, depth=depth + 1)
        if found is not None:
            return found.under(f'[{index}]')
    return None


# SAFETY: `value` is a user value of any type and `element` is a Python type expression: the standard library has no type for it.
def _walk_mapping_values(value: object, element: object, *, depth: int) -> MemberNotInType | None:
    if not isinstance(value, dict):
        return None
    # SAFETY: the isinstance above proves a dict.
    for key, item in cast('dict[object, object]', value).items():
        found = _walk(item, element, depth=depth + 1)
        if found is not None:
            return found.under(str(key))
    return None
