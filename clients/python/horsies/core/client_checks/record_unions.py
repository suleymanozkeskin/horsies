"""The record union shapes of the declared wire types: the input of the core check `RECORD_UNION_MEMBERS_OVERLAP`.

A record is a dataclass, a pydantic model or a `TypedDict`. A union declaration holds its record members in
declaration order; the core rule refuses a pair whose required fields fit one object unless a required literal field
with different values tells them apart. A field literal carries a kind prefix (`s:` text, `i:` integer, `b:` bool,
`f:` float, `e:` enum member, `n:` null) so the tokens `i:1` and `s:1` differ.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
import enum
import types
import typing
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, TypedDict, cast, get_args, get_origin

from horsies.core.codec import (
    _is_pydantic_model_class,
    _pydantic_input_keys,
    _safe_type_hints,
    _substitute_type_params,
    _validation_alias_keys,
    is_never_type,
    is_none_type,
    unwrap_type,
)

if TYPE_CHECKING:
    from horsies._definitions import Definitions


class RecordLiteralFieldWire(TypedDict):
    name: str
    values: list[str]


class RecordMemberWire(TypedDict):
    name: str
    fields: list[str]
    required: list[str]
    literals: list[RecordLiteralFieldWire]


class RecordUnionWire(TypedDict):
    subject: str
    location: str
    members: list[RecordMemberWire]


# SAFETY: `value` is one value of a `Literal` annotation, of any type; the function gives a token for the types that have a wire form and `None` for any other.
def _literal_token(value: object) -> str | None:
    """The canonical token of one literal value, or `None` when the value is not a literal of the wire."""
    if value is None:
        return 'n'
    if isinstance(value, enum.Enum):
        inner = _literal_token(value.value)
        if inner is None:
            return None
        return f'e:{type(value).__qualname__}.{value.name}:{inner}'
    if isinstance(value, bool):
        return 'b:true' if value else 'b:false'
    if isinstance(value, int):
        return f'i:{value}'
    if isinstance(value, float):
        return f'f:{value!r}'
    if isinstance(value, str):
        return f's:{value}'
    return None


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `unwrap_type`, `get_origin` and `get_args`.
def _literal_tokens(tp: object) -> list[str] | None:
    """The sorted distinct literal value tokens of the field type `tp`, or `None` when it is not a finite literal."""
    u = unwrap_type(tp)
    origin = get_origin(u)
    args = get_args(u)
    if origin is Literal:
        tokens: set[str] = set()
        for value in args:
            token = _literal_token(value)
            if token is None:
                return None
            tokens.add(token)
        return sorted(tokens)
    if origin in (typing.Union, types.UnionType):
        tokens = set()
        for member in args:
            mu = unwrap_type(member)
            if is_none_type(mu):
                tokens.add('n')
                continue
            sub = _literal_tokens(mu)
            if sub is None:
                return None
            tokens.update(sub)
        return sorted(tokens)
    return None


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `unwrap_type`, `get_origin` and `get_args`.
def _record_origin(tp: object) -> type[object] | None:
    """The record class that `tp` is, or `None` when `tp` is not a record. A declared error (a `horsies.Error`
    subclass) is no record: the decoder selects an error class by its code, so two errors with the same fields in one
    union (the `E` of a `NodeOutcome`) are told apart."""
    from horsies._errors import Error

    u = unwrap_type(tp)
    origin = get_origin(u)
    candidate: object = origin if isinstance(origin, type) else u
    if not isinstance(candidate, type):
        return None
    # SAFETY: the isinstance above proves that `candidate` is a class.
    record = cast('type[object]', candidate)
    if record.__module__.startswith('horsies.') or issubclass(record, Error):
        return None
    if dataclasses.is_dataclass(record) or _is_pydantic_model_class(record) or typing.is_typeddict(record):
        return record
    return None


# SAFETY: the field types of a record are Python type expressions, which the standard library has no type for; the functions read them only through `get_origin`, `get_args` and `isinstance` checks.
def _substitute_fields(
    hints: Mapping[str, object],
    params: Sequence[object],
    args: tuple[object, ...],
) -> dict[str, object]:
    if not params or not args:
        return dict(hints)
    mapping = dict(zip(params, args, strict=False))
    return {name: _substitute_type_params(hint, mapping) for name, hint in hints.items()}


# SAFETY: the field types of a record are Python type expressions, which the standard library has no type for; the function reads them only through `_literal_tokens`.
def _pydantic_shape(record: type[object]) -> tuple[dict[str, object], list[str], list[str], dict[str, list[str]]]:
    # SAFETY: `record` is a pydantic model class (the caller checked `_is_pydantic_model_class`); the function reads `model_config` and `model_fields` of it, which `Any` gives without a pydantic import.
    model = cast('Any', record)
    _ = _pydantic_input_keys(model)
    hints = _safe_type_hints(record)
    reads_by_name = model.model_config.get('validate_by_name') is True or model.model_config.get('populate_by_name') is True
    reads_by_alias = model.model_config.get('validate_by_alias') is not False
    # SAFETY: a field name to its type expression: the standard library has no type for a type expression.
    field_types: dict[str, object] = {}
    required: list[str] = []
    literals: dict[str, list[str]] = {}
    # SAFETY: `model_fields` of a pydantic model class maps each field name to its `FieldInfo`; the loop reads `validation_alias`, `annotation` and `is_required` of it by `getattr`.
    for name, info in cast('Mapping[str, Any]', model.model_fields).items():
        keys: set[str] = set()
        alias_keys = _validation_alias_keys(getattr(info, 'validation_alias', None))
        if not alias_keys or reads_by_name:
            keys.add(name)
        if reads_by_alias:
            keys.update(alias_keys)
        if not keys:
            continue
        field_type = hints.get(name, getattr(info, 'annotation', object))
        field_types[name] = field_type
        is_required = getattr(info, 'is_required', None)
        if callable(is_required) and bool(is_required()):
            required.append(name if name in keys else sorted(keys)[0])
        tokens = _literal_tokens(field_type)
        if tokens is not None:
            for key in keys:
                literals[key] = tokens
    fields = sorted(_pydantic_input_keys(model))
    return field_types, fields, sorted(set(required)), literals


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union), and the field types of the result are type expressions too: the standard library has no type for them.
def _record_details(record: type[object], tp: object) -> tuple[RecordMemberWire, dict[str, object]]:
    """The wire shape of one record member and the field types to walk for nested unions."""
    origin = get_origin(unwrap_type(tp))
    # SAFETY: `__parameters__` of a generic class is a tuple of its type parameters.
    params = tuple(cast('Sequence[object]', getattr(origin if isinstance(origin, type) else record, '__parameters__', ())))
    args = get_args(unwrap_type(tp))
    hints = _substitute_fields(_safe_type_hints(record), params, args)
    literals: dict[str, list[str]] = {}
    if dataclasses.is_dataclass(record):
        # SAFETY: the `is_dataclass` check above proves a dataclass; `dataclasses.fields` takes its argument as `Any`.
        record_fields = dataclasses.fields(cast('Any', record))
        fields = [field.name for field in record_fields]
        required = sorted(
            field.name
            for field in record_fields
            if field.init and field.default is dataclasses.MISSING and field.default_factory is dataclasses.MISSING
        )
        # SAFETY: a field name to its type expression: the standard library has no type for a type expression.
        field_types: dict[str, object] = {name: hints.get(name, object) for name in fields}
    elif typing.is_typeddict(record):
        field_types = dict(hints)
        fields = sorted(field_types)
        no_required: frozenset[str] = frozenset()
        # SAFETY: `__required_keys__` of a `TypedDict` class is a frozenset of key names.
        required = sorted(cast('frozenset[str]', getattr(record, '__required_keys__', no_required)))
    elif _is_pydantic_model_class(record):
        field_types, fields, required, literals = _pydantic_shape(record)
    else:
        return {'name': record.__name__, 'fields': [], 'required': [], 'literals': []}, {}
    if not _is_pydantic_model_class(record):
        for name, field_type in field_types.items():
            tokens = _literal_tokens(field_type)
            if tokens is not None:
                literals[name] = tokens
    shape: RecordMemberWire = {
        'name': record.__name__,
        'fields': fields,
        'required': required,
        'literals': [{'name': name, 'values': literals[name]} for name in sorted(literals)],
    }
    return shape, field_types


# SAFETY: `tp` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `unwrap_type`, `get_origin` and `get_args`.
def _walk_type(tp: object, path: str, subject: str, seen: set[int], out: list[RecordUnionWire]) -> None:
    u = unwrap_type(tp)
    if u is Any or u is object or is_none_type(u) or is_never_type(u) or isinstance(u, typing.TypeVar):
        return
    if id(u) in seen:
        return
    origin = get_origin(u)
    args = get_args(u)
    if origin is Literal:
        return
    if origin in (typing.Union, types.UnionType):
        seen.add(id(u))
        members = list(args)
        record_members = [member for member in members if _record_origin(member) is not None]
        if len(record_members) > 1:
            shapes = [_record_details(_record_origin(member) or object, member)[0] for member in record_members]
            out.append({'subject': subject, 'location': path, 'members': shapes})
        for member in members:
            _walk_type(member, path, subject, seen, out)
        return
    if origin in (list, Sequence, typing.Sequence, frozenset, set):
        seen.add(id(u))
        _walk_type(args[0] if args else object, f'{path}[]', subject, seen, out)
        return
    if origin is tuple:
        seen.add(id(u))
        if args and args[-1] is Ellipsis:
            _walk_type(args[0], f'{path}[]', subject, seen, out)
        else:
            for index, arg in enumerate(args):
                _walk_type(arg, f'{path}[{index}]', subject, seen, out)
        return
    if origin in (dict, Mapping, typing.Mapping):
        seen.add(id(u))
        value_type = args[-1] if args else object
        _walk_type(value_type, f'{path}{{}}', subject, seen, out)
        return
    record = _record_origin(u)
    if record is not None:
        seen.add(id(u))
        _, field_types = _record_details(record, u)
        for name, field_type in field_types.items():
            _walk_type(field_type, f'{path}.{name}', subject, seen, out)
        return


def read_record_unions(definitions: Definitions) -> list[RecordUnionWire]:
    """The record union shapes of every declared wire type: task input, output and published values; database step
    input and output; workflow input, output, published values and signal payloads. Error types are not included:
    the decoder selects an error class by its code, not by union order. Pure."""
    from horsies._definitions import DatabaseStepTask, DurableFunction, Graph, Task

    out: list[RecordUnionWire] = []
    for task in definitions._tasks:
        subject = f'task {task.name}'
        if isinstance(task, Task):
            # SAFETY: the isinstance above proves a `Task`; its type arguments are unknown here and this function reads none.
            typed = cast('Task[Any, Any, Any]', task)
            entries: list[tuple[str, object]] = [
                ('input', typed._input_type),
                ('output', typed._ok_type),
                *((f'published:{p.name}', p._value_type) for p in typed._published),
            ]
        elif isinstance(task, DatabaseStepTask):
            # SAFETY: the isinstance above proves a `DatabaseStepTask`; its type arguments are unknown here and this function reads none.
            typed_step = cast('DatabaseStepTask[Any, Any, Any]', task)
            entries = [('input', typed_step._input_type), ('output', typed_step._ok_type)]
        else:
            continue
        for label, tp in entries:
            _walk_type(tp, label, subject, set(), out)
    for workflow in definitions._workflows:
        subject = f'workflow {workflow.name} version {workflow.version}'
        if isinstance(workflow, (DurableFunction, Graph)):
            entries = [
                ('input', workflow._input_type),
                ('output', workflow._ok_type),
                *((f'published:{p.name}', p._value_type) for p in workflow._published),
                *((f'signal:{s.__name__}', s) for s in workflow._signals),
            ]
        else:
            continue
        for label, tp in entries:
            _walk_type(tp, label, subject, set(), out)
    return out
