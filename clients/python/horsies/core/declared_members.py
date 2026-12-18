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
from collections.abc import Mapping, Sequence
from typing import Any, NotRequired, Required, cast, get_args, get_origin

from horsies.core.codec import MAX_ENCODE_DEPTH, _safe_type_hints, unwrap_type  # pyright: ignore[reportPrivateUsage]
from horsies.core.codec_failures import MemberNotInType

_SEQUENCE_ORIGINS: tuple[object, ...] = (list, Sequence, typing.Sequence, set, frozenset)
_MAPPING_ORIGINS: tuple[object, ...] = (dict, Mapping, typing.Mapping)


def undeclared_member(value: object, declared: object) -> MemberNotInType | None:
    """The first `TypedDict` key of `value` that `declared` does not name, with its path from the root, or `None`.

    A value that does not have the shape of its declared type is not judged here: the encoder and the decoder judge
    it. A value deeper than the encoder's depth bound is left to the encoder, which refuses it.
    """
    return _walk(value, declared, depth=0)


def _walk(value: object, declared: object, *, depth: int) -> MemberNotInType | None:
    if depth > MAX_ENCODE_DEPTH:
        return None
    tp = unwrap_type(declared)
    origin = get_origin(tp)
    args = get_args(tp)
    if origin is typing.Union or origin is types.UnionType:
        return _walk_union(value, args, depth=depth)
    if typing.is_typeddict(tp):
        return _walk_typed_dict(value, cast('type[object]', tp), depth=depth)
    if origin in _SEQUENCE_ORIGINS:
        return _walk_items(value, args[0] if args else object, depth=depth)
    if origin is tuple:
        return _walk_tuple(value, args, depth=depth)
    if origin in _MAPPING_ORIGINS:
        return _walk_mapping_values(value, args[1] if len(args) == 2 else object, depth=depth)
    record = origin if isinstance(origin, type) else tp
    if isinstance(record, type) and dataclasses.is_dataclass(record):
        return _walk_fields(value, _safe_type_hints(record), depth=depth, names=[f.name for f in dataclasses.fields(cast('Any', record))])
    if isinstance(record, type) and hasattr(record, 'model_fields'):
        return _walk_fields(value, _safe_type_hints(record), depth=depth, names=list(cast('Mapping[str, object]', getattr(record, 'model_fields'))))
    return None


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


def _has_shape_of(value: object, declared: object) -> bool:
    tp = unwrap_type(declared)
    origin = get_origin(tp)
    if typing.is_typeddict(tp) or origin in _MAPPING_ORIGINS:
        return isinstance(value, dict)
    if origin in _SEQUENCE_ORIGINS or origin is tuple:
        return isinstance(value, (list, tuple, set, frozenset))
    record = origin if isinstance(origin, type) else tp
    return isinstance(record, type) and isinstance(value, record)


def _declared_hint(hint: object) -> object:
    """The type that a `TypedDict` key holds, without its `Required` or `NotRequired` mark."""
    if get_origin(hint) in (Required, NotRequired):
        return get_args(hint)[0]
    return hint


def _walk_typed_dict(value: object, tp: type[object], *, depth: int) -> MemberNotInType | None:
    if not isinstance(value, dict):
        return None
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


def _walk_fields(value: object, hints: Mapping[str, object], *, depth: int, names: Sequence[str]) -> MemberNotInType | None:
    """The `TypedDict` values below the fields of a record. A value that is no record is left to the encoder."""
    if isinstance(value, type) or not (dataclasses.is_dataclass(value) or hasattr(type(value), 'model_fields')):
        return None
    for name in names:
        found = _walk(getattr(value, name, None), _declared_hint(hints.get(name, object)), depth=depth + 1)
        if found is not None:
            return found.under(name)
    return None


def _walk_items(value: object, element: object, *, depth: int) -> MemberNotInType | None:
    if not isinstance(value, (list, tuple, set, frozenset)):
        return None
    for index, item in enumerate(cast('Sequence[object]', list(cast('Sequence[object]', value)))):
        found = _walk(item, element, depth=depth + 1)
        if found is not None:
            return found.under(f'[{index}]')
    return None


def _walk_tuple(value: object, args: tuple[object, ...], *, depth: int) -> MemberNotInType | None:
    if not isinstance(value, (list, tuple)):
        return None
    items = cast('Sequence[object]', value)
    variadic = len(args) == 2 and args[1] is Ellipsis
    for index, item in enumerate(items):
        element = args[0] if variadic else (args[index] if index < len(args) else object)
        found = _walk(item, element, depth=depth + 1)
        if found is not None:
            return found.under(f'[{index}]')
    return None


def _walk_mapping_values(value: object, element: object, *, depth: int) -> MemberNotInType | None:
    if not isinstance(value, dict):
        return None
    for key, item in cast('dict[object, object]', value).items():
        found = _walk(item, element, depth=depth + 1)
        if found is not None:
            return found.under(str(key))
    return None
