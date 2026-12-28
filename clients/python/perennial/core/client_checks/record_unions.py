"""The record union shapes of the declared wire types: the input of the core check `RECORD_UNION_MEMBERS_OVERLAP`.

A record is a dataclass, a pydantic model or a `TypedDict`. A union declaration holds its record members in
declaration order; the core rule refuses a pair whose required fields fit one object unless a required literal field
with different values tells them apart. The token of a literal value is its JSON form with a kind prefix (`s:` text, `i:`
integer, `b:` bool, `f:` float, `n:` null), so the tokens `i:1` and `s:1` differ. An enum member has the token of its value:
the decoder reads the JSON form, which does not name the class of the member.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import dataclasses
import enum
import types
import typing
from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Literal, TypedDict, cast, get_args, get_origin

from perennial.core.codec import (
    _is_pydantic_model_class,
    fields_of_record,
    is_none_type,
    pydantic_fields,
    required_members,
    type_has_no_end,
    type_key,
    union_members,
    unwrap_type,
)

if TYPE_CHECKING:
    from perennial._definitions import Definitions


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
        return _literal_token(value.value)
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
        for mu in union_members(u):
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
def record_of_the_program(tp: object) -> type[object] | None:
    """The record class of the program that `tp` is, or `None`: `tp` is no record, or a class of Perennial. A declared error (a
    `perennial.Error` subclass) is no record: the decoder selects an error class by its code, so two errors with the same
    fields in one union (the `E` of a `NodeOutcome`) are told apart."""
    from perennial._errors import Error

    u = unwrap_type(tp)
    origin = get_origin(u)
    candidate: object = origin if isinstance(origin, type) else u
    if not isinstance(candidate, type):
        return None
    # SAFETY: the isinstance above proves that `candidate` is a class.
    record = cast('type[object]', candidate)
    if record.__module__.startswith('perennial.') or issubclass(record, Error):
        return None
    if dataclasses.is_dataclass(record) or _is_pydantic_model_class(record) or typing.is_typeddict(record):
        return record
    return None


# SAFETY: the values are type expressions, which the standard library has no type for.
type _TypesByMember = dict[str, object]
"""The type of each member of the JSON object of a record. A pydantic field has a member for each of its places."""


# SAFETY: `declared` is a record type, plain or with type arguments: a type expression, which the standard library has no type for.
def _members_of_record(record: type[object], declared: object) -> tuple[_TypesByMember, list[str]]:
    """The members of the JSON object of the record, and the ones that each object has, sorted by name."""
    if _is_pydantic_model_class(record):
        fields = pydantic_fields(record)
        types_by_member = {place.key: field.field_type for field in fields for place in field.places if not place.path}
        members_inside_others = {place.key: object for field in fields for place in field.places if place.path}
        required: list[str] = []
        for field in fields:
            keys = [place.key for place in field.places]
            if field.is_required and keys:
                # The object that the encoder writes has the name of the field, if the model reads it.
                required.append(field.name if field.name in keys else min(keys))
        return {**members_inside_others, **types_by_member}, sorted(set(required))
    types_by_member = dict(fields_of_record(declared))
    if typing.is_typeddict(record):
        return types_by_member, sorted(required_members(record))
    # SAFETY: a record that is no pydantic model and no `TypedDict` is a dataclass; `dataclasses.fields` takes its argument as `Any`.
    declared_fields = dataclasses.fields(cast('Any', record))
    without_default = [
        field.name
        for field in declared_fields
        if field.init and field.default is dataclasses.MISSING and field.default_factory is dataclasses.MISSING
    ]
    return {field.name: types_by_member.get(field.name, object) for field in declared_fields}, sorted(without_default)


# SAFETY: `declared` is a record type, plain or with type arguments: a type expression, which the standard library has no type for.
def _record_member(record: type[object], declared: object) -> RecordMemberWire:
    """The wire shape of one record member of a union."""
    types_by_member, required = _members_of_record(record, declared)
    tokens = {name: _literal_tokens(member) for name, member in types_by_member.items()}
    return {
        'name': record.__name__,
        'fields': list(types_by_member),
        'required': required,
        'literals': [{'name': name, 'values': values} for name, values in sorted(tokens.items()) if values is not None],
    }


# SAFETY: `declared` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it, and the function reads it only through `unwrap_type`, `get_origin` and `get_args`.
def _record_unions_inside(declared: object, label: str, subject: str) -> list[RecordUnionWire]:
    """The record unions inside `declared`, each with its location: `label`, then `.field`, `[]`, `[0]` or `{}` for each step.

    The walk reads each type once. It leaves out a type with no end, which `check_wire_type` refuses."""
    found: list[RecordUnionWire] = []
    # Each type expression by its key: a key that is an id stays valid while its expression is alive.
    read: dict[object, object] = {}
    waiting: list[tuple[str, object]] = [(label, declared)]
    while waiting:
        location, current = waiting.pop()
        part = unwrap_type(current)
        if type_has_no_end(part) or type_key(part) in read:
            continue
        read[type_key(part)] = part
        if get_origin(part) in (typing.Union, types.UnionType):
            records = [(record, member) for member in union_members(part) if (record := record_of_the_program(member)) is not None]
            if len(records) > 1:
                members = [_record_member(record, member) for record, member in records]
                found.append({'subject': subject, 'location': location, 'members': members})
        waiting.extend(reversed(_parts_inside(part, location)))
    return found


# SAFETY: `part` is a type expression and so is each part inside it: the standard library has no type for them.
def _parts_inside(part: object, location: str) -> list[tuple[str, object]]:
    """The types directly inside `part`, each with its location."""
    origin, args = get_origin(part), get_args(part)
    if origin in (typing.Union, types.UnionType):
        return [(location, member) for member in union_members(part)]
    if origin in (list, Sequence, frozenset, set) or (origin is tuple and args[-1:] == (Ellipsis,)):
        return [(f'{location}[]', item) for item in args[:1]]
    if origin is tuple:
        return [(f'{location}[{index}]', place) for index, place in enumerate(args)]
    if origin in (dict, Mapping):
        return [(f'{location}{{}}', member) for member in args[1:]]
    record = record_of_the_program(part)
    if record is None:
        return []
    return [(f'{location}.{name}', field) for name, field in fields_of_record(part)]


def read_record_unions(definitions: Definitions) -> list[RecordUnionWire]:
    """The record union shapes of every declared wire type: task input, output and published values; database step
    input and output; workflow input, output, published values and signal payloads. Error types are not included:
    the decoder selects an error class by its code, not by union order. Pure."""
    from perennial._definitions import DatabaseStepTask, DurableFunction, Graph, Task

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
            out.extend(_record_unions_inside(tp, label, subject))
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
            out.extend(_record_unions_inside(tp, label, subject))
    return out
