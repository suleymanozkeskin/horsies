"""The unions whose members share one JSON form: the finding `UNION_MEMBERS_SHARE_JSON_FORM`.

The wire holds the JSON value and not the member of the union that wrote it. The decoder gives a JSON value to the first
member that is written as this value. So a union keeps each of its values when no two members write one JSON value for two
different values. A `timedelta` beside an `int` breaks this: five microseconds and the number 5 are both written as 5, and
the member that is declared first takes both.

The check compares two members type by type. It reads a few values of the scalar types with the decoder, and it never makes a
record of the program, whose constructor could refuse a made-up value or do some work."""

from __future__ import annotations

import dataclasses
import enum
import json
import types
import typing
import uuid
from collections.abc import Iterable, Iterator, Mapping, Sequence
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import Any, Final, Literal, TypeIs, cast, final, get_args, get_origin

from perennial._errors import Error
from perennial._outcomes import Completed, NodeNotEnded, NotCompleted, Ok
from perennial._runs import (
    ChangeToken,
    DurableRunRef,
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
from perennial.core.client_checks.record_unions import record_of_the_program
from perennial.core.codec import (
    TypeWithNoEnd,
    decode_parsed,
    encode_value,
    fields_of_record,
    is_never_type,
    is_none_type,
    is_record_class,
    is_same_json,
    parse_json_bytes,
    required_members,
    type_key,
    union_members,
    unwrap_type,
    wire_type_parts,
)

# SAFETY: the keys are types of the wire: Python type expressions, which the standard library has no type for.
_SAMPLES: Final[Mapping[object, str]] = {
    bool: '[true, false]',
    int: '[5]',
    float: '[1.5, 5.0]',
    str: '["text"]',
    # `"1234"` is a number too, and `"20260101"` is a date with no dashes.
    bytes: '["AA==", "1234", "20260101"]',
    uuid.UUID: '["00000000-0000-0000-0000-000000000001"]',
    datetime: '["2026-01-01T00:00:00+00:00"]',
    date: '["2026-01-01"]',
    time: '["09:00:00", "09:00:00+00:00"]',
    # The last one has 32 digits, as a UUID with no dashes.
    Decimal: '["1234", "20260101", "12345678901234567890123456789012"]',
    timedelta: '[5]',
    TaskRunId: '["tr_AQEBkvawAABwAIAAAAAAAAChLWLsQw"]',
    WorkflowRunId: '["wr_AQIBkvawAABwAIAAAAAAAACxeCZl8A"]',
    QuarantineId: '["qr_AQMAAAAAAAAAAQBlI9gb"]',
    WorkerId: '["wk_AQQAAAABGZdyYQ"]',
    ChildProcessIncidentId: '["ci_AQoAAAAAAAAAAWZD-qE"]',
    FeedPosition: '["fp_AQUAAAAAAAAAAQEACfE_ico"]',
}
"""A few values of each scalar type of the wire, as a JSON array of their written forms: one that each other scalar type
writes too, if there is one."""

_TEXTS_OF_THE_CORE: Final[tuple[object, ...]] = (ChangeToken, PageCursor)
"""The scalar types whose text only the core makes. They have no sample, and of the other types only `str` is written as
such a text."""

# SAFETY: the keys are classes of the wire, and the values are the types of their members: the standard library has no type for a type expression.
_FIELDS_OF_A_REF: Final[Mapping[object, Mapping[str, object]]] = {
    TaskRunRef: {'id': TaskRunId, 'task_name': str | None},
    DurableRunRef: {'id': WorkflowRunId, 'form': Literal['DURABLE_FUNCTION'], 'workflow_name': str | None, 'workflow_version': int | None},
    GraphRunRef: {'id': WorkflowRunId, 'form': Literal['GRAPH'], 'workflow_name': str | None, 'workflow_version': int | None},
}
"""The members of the JSON object of each run ref. Its type arguments are not in the object."""

_PLAIN_JSON: Final[tuple[object, ...]] = (type(None), bool, int, float, str, list[Any], dict[str, Any])
"""The types that give the same Python values as `Any` and `object`, which take a JSON value as it is."""


@dataclasses.dataclass(frozen=True, slots=True)
class SharedForm:
    """A union at `place` that reads the JSON text `written`, which a value of the member `writer` gives, as another
    value (`read`)."""

    place: str
    writer: str
    other: str
    written: str
    read: str

    @property
    def detail(self) -> str:
        return (
            f'a union cannot tell its members `{self.writer}` and `{self.other}` apart: the value of `{self.writer}` that '
            f'is written as {self.written} reads back as {self.read}'
        )


# SAFETY: `tp` is a declared type in any annotation form: a Python type expression, which the standard library has no type for.
def shared_json_forms(tp: object, *, subject: str) -> list[SharedForm]:
    """The unions and the literals inside `tp` whose members the decoder cannot tell apart, one finding for each pair of
    members. A type with no end, which `check_wire_type` refuses, gives none. Pure."""
    parts = wire_type_parts(tp, subject=subject)
    if isinstance(parts, TypeWithNoEnd):
        return []
    found: list[SharedForm] = []
    for place, part in parts:
        origin = get_origin(part)
        if origin is Literal:
            found.extend(_shared_literals(place, get_args(part)))
        elif origin in (typing.Union, types.UnionType):
            found.extend(_shared_members(place, union_members(part)))
    return found


# SAFETY: `members` are the members of a union: Python type expressions, which the standard library has no type for.
def _shared_members(place: str, members: Sequence[object]) -> Iterator[SharedForm]:
    """The pairs of members with one JSON form for two values. Two records of the program in one union are not compared here:
    the core refuses the ones that one object fits (`RECORD_UNION_MEMBERS_OVERLAP`)."""
    named = [(_name_of(member), compared, record_of_the_program(member) is not None) for member, compared in _compared_members(members)]
    common_forms = _CommonForms()
    for index, (left_name, left, left_is_record) in enumerate(named):
        for right_name, right, right_is_record in named[index + 1 :]:
            common = None if left_is_record and right_is_record else common_forms.of(left, right)
            if common is not None and not common.is_same:
                yield SharedForm(place, right_name, left_name, json.dumps(common.written), common.left)


# SAFETY: `values` are the values of a `Literal`, of any type that `Literal` takes.
def _shared_literals(place: str, values: Sequence[object]) -> Iterator[SharedForm]:
    """The pairs of literal values with one JSON form that are not the same value (`Color.RED` beside `'red'`)."""
    for index, left in enumerate(values):
        for right in values[index + 1 :]:
            written = _native(left)
            if is_same_json(written, _native(right)) and not _is_same_value(left, right):
                yield SharedForm(place, repr(right), repr(left), json.dumps(written), repr(left))


# --- What a type is written as


@final
class _EncodedValueBesideNone:
    """Stands for the `EncodedValue` of a union that has `None` too: in such a union, a null is `None`."""

    __slots__ = ()


# SAFETY: `members` are the members of a union: Python type expressions, which the standard library has no type for.
def _compared_members(members: Sequence[object]) -> list[tuple[object, object]]:
    """The members of a union that have values, each with the type that the check compares in its place."""
    has_none = any(is_none_type(member) for member in members)
    return [
        (member, _EncodedValueBesideNone if has_none and unwrap_type(member) is EncodedValue else member)
        for member in members
        if not is_never_type(member)
    ]


# SAFETY: the values are values of a `Literal` or of an enum, and their JSON forms: of any type.
@dataclasses.dataclass(frozen=True, slots=True)
class _Values:
    """A closed list of values, each with its JSON form: a `Literal`, an enum or `None`."""

    forms: tuple[tuple[object, object], ...]


# SAFETY: `tp` is a key of `_SAMPLES`.
@dataclasses.dataclass(frozen=True, slots=True)
class _Scalar:
    """A type of the wire that is written as one JSON text, number or boolean."""

    tp: object


@dataclasses.dataclass(frozen=True, slots=True)
class _TextOfTheCore:
    """One of `_TEXTS_OF_THE_CORE`."""

    name: str

    @property
    def sample(self) -> str:
        """A text that stands for the text of a value: of the types here, only `str` and this one are written as it."""
        return f'<text of a {self.name}>'


@dataclasses.dataclass(frozen=True, slots=True)
class _AnyJson:
    """An `EncodedValue`: it holds any JSON value as its text, which is no value of another type. `takes_null`: it is not in
    one union with `None`."""

    takes_null: bool


class _Container(enum.Enum):
    """The class of a value that is written as a JSON array."""

    LIST = 'list'
    TUPLE = 'tuple'
    SET = 'set'
    FROZENSET = 'frozenset'


# SAFETY: `item` is a type expression, which the standard library has no type for.
@dataclasses.dataclass(frozen=True, slots=True)
class _Items:
    """A `list`, `set`, `frozenset` or `tuple` of any length: a JSON array."""

    cls: _Container
    item: object


# SAFETY: `places` are type expressions, which the standard library has no type for.
@dataclasses.dataclass(frozen=True, slots=True)
class _Places:
    """A `tuple` with one type for each place: a JSON array of one length."""

    places: tuple[object, ...]

    @property
    def cls(self) -> _Container:
        return _Container.TUPLE


# SAFETY: `member` is a type expression, which the standard library has no type for.
@dataclasses.dataclass(frozen=True, slots=True)
class _Members:
    """A `dict` or `Mapping`: a JSON object with any keys."""

    member: object


# SAFETY: the values are type expressions, which the standard library has no type for.
type _TypesByName = Mapping[str, object]


# SAFETY: `cls` is a class of the program or of the wire.
@dataclasses.dataclass(frozen=True, slots=True)
class _Fields:
    """A record or a run ref: a JSON object with the named members. `always`: the ones that each value writes, which are all
    of them but for the members of a `TypedDict` that a value can leave out."""

    cls: object
    name: str
    fields: _TypesByName
    always: frozenset[str]


# SAFETY: `members` are type expressions, which the standard library has no type for.
@dataclasses.dataclass(frozen=True, slots=True)
class _OneOf:
    members: tuple[object, ...]


@dataclasses.dataclass(frozen=True, slots=True)
class _ToldByItsKind:
    """A declared error, which the decoder reads by its code, an outcome, which it reads by its `kind`, or a type that has no
    wire form, which has a problem of its own."""


_NONE: Final[_Values] = _Values(((None, None),))

type _OneForm = _Values | _Scalar | _TextOfTheCore | _Items | _Places | _Members | _Fields
"""The form of a type whose values are compared with the values of another type."""

type _Form = _OneForm | _AnyJson | _OneOf | _ToldByItsKind

_CLASS_OF_ITEMS: Final[Mapping[object, _Container]] = {
    list: _Container.LIST,
    Sequence: _Container.LIST,
    tuple: _Container.TUPLE,
    set: _Container.SET,
    frozenset: _Container.FROZENSET,
}
"""The class of the value that each container of any length reads as."""


# SAFETY: `declared` is a Python type expression, which the standard library has no type for: the function reads its typing form only.
def _form_of(declared: object) -> _Form:
    part = unwrap_type(declared)
    cls, args = _class_of(part), get_args(part)
    if cls is typing.Union or cls is types.UnionType:
        return _OneOf(tuple(compared for _, compared in _compared_members(union_members(part))))
    if part is Any or part is object or isinstance(part, typing.TypeVar):
        return _OneOf(_PLAIN_JSON)
    if is_none_type(part):
        return _NONE
    if cls is Literal:
        return _Values(tuple((_native(value), value) for value in args))
    if cls is EncodedValue or cls is _EncodedValueBesideNone:
        return _AnyJson(takes_null=cls is EncodedValue)
    if cls is tuple and args and args[-1] is not Ellipsis:
        return _Places(args)
    if cls in _CLASS_OF_ITEMS:
        return _Items(_CLASS_OF_ITEMS[cls], args[0] if args else object)
    if cls is dict or cls is Mapping:
        return _Members(args[1] if args else object)
    if cls in _FIELDS_OF_A_REF:
        return _Fields(cls, _name_of(cls), _FIELDS_OF_A_REF[cls], frozenset(_FIELDS_OF_A_REF[cls]))
    return _form_of_class(part, cls)


# SAFETY: `part` is a class of the wire or of the program, with its type arguments, and `cls` the class itself: the standard library has no type for a type expression.
def _form_of_class(part: object, cls: object) -> _Form:
    if cls in _SAMPLES:
        return _Scalar(cls)
    if any(cls is known for known in _TEXTS_OF_THE_CORE):
        return _TextOfTheCore(_name_of(cls))
    if _is_enum_class(cls):
        return _Values(tuple((_native(member), member) for member in cls))
    if not is_record_class(cls) or issubclass(cls, (Error, Completed, NotCompleted, NodeNotEnded)):
        return _ToldByItsKind()
    fields = dict(fields_of_record(part))
    return _Fields(cls, cls.__name__, fields, required_members(cls) if typing.is_typeddict(cls) else frozenset(fields))


# SAFETY: `cls` is a part of a type expression, which the standard library has no type for.
def _is_enum_class(cls: object) -> TypeIs[type[enum.Enum]]:
    return isinstance(cls, type) and issubclass(cls, enum.Enum)


# --- The JSON values that two types share


# SAFETY: `written` is a JSON value of any kind.
@dataclasses.dataclass(frozen=True, slots=True)
class _CommonForm:
    """A JSON value that a value of each of two types is written as. `left` and `right` are the two values as Python shows
    them. `is_same`: a program sees the same value on both sides, as for a member of a `StrEnum` and its text."""

    written: object
    left: str
    right: str
    is_same: bool

    def swapped(self) -> _CommonForm:
        return _CommonForm(self.written, self.right, self.left, self.is_same)


@final
class _CommonForms:
    """Finds a JSON value that two types share: one with two different values, if there is one.

    A type can hold itself, so the answer for a pair of types can need the answer for the same pair. A pair starts with no
    common form, and all pairs are read again with the answers so far until no answer changes. An answer changes at most
    twice (nothing, one value, two values), so the rounds end."""

    __slots__ = ('_answers', '_compared', '_has_new_answer', '_read_in_this_round')

    def __init__(self) -> None:
        self._answers: dict[object, _CommonForm] = {}
        self._read_in_this_round: set[object] = set()
        self._has_new_answer = False
        self._compared: list[tuple[object, object]] = []
        """Keeps each compared expression alive: the key of one that Python cannot hash is its id (`type_key`)."""

    # SAFETY: `left` and `right` are type expressions, which the standard library has no type for.
    def of(self, left: object, right: object) -> _CommonForm | None:
        while True:
            self._read_in_this_round.clear()
            self._has_new_answer = False
            answer = self._of_pair(left, right)
            if not self._has_new_answer:
                return answer

    # SAFETY: `left` and `right` are type expressions, which the standard library has no type for.
    def _of_pair(self, left: object, right: object) -> _CommonForm | None:
        key = (type_key(left), type_key(right))
        if key not in self._read_in_this_round:
            self._read_in_this_round.add(key)
            self._compared.append((left, right))
            before, now = self._answers.get(key), self._read(left, right)
            if now is not None and (before is None or (before.is_same and not now.is_same)):
                self._answers[key] = now
                self._has_new_answer = True
        return self._answers.get(key)

    # SAFETY: `left` and `right` are type expressions, which the standard library has no type for.
    def _read(self, left: object, right: object) -> _CommonForm | None:
        match _form_of(left), _form_of(right):
            case (_ToldByItsKind(), _) | (_, _ToldByItsKind()):
                return None
            case _OneOf(members=members), _:
                return _strongest(self._of_pair(member, right) for member in members)
            case _, _OneOf(members=members):
                return _strongest(self._of_pair(left, member) for member in members)
            case _AnyJson(), _AnyJson():
                return _CommonForm(None, 'EncodedValue', 'EncodedValue', is_same=True)
            case _AnyJson() as any_json, form:
                return self._beside_any_json(any_json, form, right)
            case form, _AnyJson() as any_json:
                found = self._beside_any_json(any_json, form, left)
                return None if found is None else found.swapped()
            case (_Items() | _Places()) as one, (_Items() | _Places()) as other:
                return self._of_arrays(one, other)
            case (_Members() | _Fields()) as one, (_Members() | _Fields()) as other:
                return self._of_objects(one, other)
            case one, other:
                samples = (*_samples_of(one), *_samples_of(other))
                return _strongest(_as_both_write(written, one, other) for written in samples)

    # SAFETY: `tp` is a type expression, which the standard library has no type for.
    def _beside_any_json(self, any_json: _AnyJson, form: _OneForm, tp: object) -> _CommonForm | None:
        """An `EncodedValue` on the left takes every JSON value of `tp`, whose form is `form`: a null only when it
        `takes_null`."""
        match form:
            case _Values(forms=forms):
                own = next(
                    (
                        _CommonForm(written, repr(value), repr(value), is_same=True)
                        for written, value in forms
                        if any_json.takes_null or written is not None
                    ),
                    None,
                )
            case _Scalar() | _TextOfTheCore() | _Items() | _Places() | _Members() | _Fields():
                own = self._of_pair(tp, tp)
        if own is None:
            return None
        text = json.dumps(own.written)
        return _CommonForm(own.written, repr(EncodedValue(text, len(text))), own.right, is_same=False)

    def _of_arrays(self, left: _Items | _Places, right: _Items | _Places) -> _CommonForm | None:
        same_class = left.cls is right.cls
        match left, right:
            case _Items(item=one), _Items(item=other):
                item = self._of_pair(one, other)
                if item is None or item.is_same:
                    # Both types are written as an empty array.
                    return _CommonForm([], _array_text(left.cls, []), _array_text(right.cls, []), same_class)
                items = [item]
            case _Places(places=one), _Items(item=other):
                items = self._of_each(one, (other,) * len(one))
            case _Items(item=one), _Places(places=other):
                items = self._of_each((one,) * len(other), other)
            case _Places(places=one), _Places(places=other):
                items = self._of_each(one, other) if len(one) == len(other) else None
        if items is None:
            return None
        return _CommonForm(
            written=[item.written for item in items],
            left=_array_text(left.cls, [item.left for item in items]),
            right=_array_text(right.cls, [item.right for item in items]),
            is_same=same_class and all(item.is_same for item in items),
        )

    # SAFETY: the two tuples hold type expressions, which the standard library has no type for.
    def _of_each(self, left: tuple[object, ...], right: tuple[object, ...]) -> list[_CommonForm] | None:
        """The common form of each place, or `None` when a place has none."""
        found = [self._of_pair(one, other) for one, other in zip(left, right, strict=True)]
        common = [place for place in found if place is not None]
        return common if len(common) == len(found) else None

    def _of_objects(self, left: _Members | _Fields, right: _Members | _Fields) -> _CommonForm | None:
        match left, right:
            case _Members(member=one), _Members(member=other):
                member = self._of_pair(one, other)
                found = {} if member is None or member.is_same else {'key': member}
            case _Members(member=one), _Fields(fields=fields, always=always):
                found = self._of_members(dict.fromkeys(fields, one), fields, always)
            case _Fields(fields=fields, always=always), _Members(member=other):
                found = self._of_members(fields, dict.fromkeys(fields, other), always)
            case _Fields(), _Fields():
                always = left.always | right.always
                known = left.fields.keys() & right.fields.keys()
                found = self._of_members(left.fields, right.fields, always) if always <= known else None
        if found is None:
            return None
        both_are_dicts = _is_dict(left) and _is_dict(right)
        same_class = isinstance(left, _Fields) and isinstance(right, _Fields) and left.cls is right.cls
        return _CommonForm(
            written={name: member.written for name, member in found.items()},
            left=_object_text(left, {name: member.left for name, member in found.items()}),
            right=_object_text(right, {name: member.right for name, member in found.items()}),
            is_same=(both_are_dicts or same_class) and all(member.is_same for member in found.values()),
        )

    def _of_members(self, left: _TypesByName, right: _TypesByName, always: frozenset[str]) -> dict[str, _CommonForm] | None:
        """The common form of each member that every value writes, or `None` when one of them has none. A member that a value
        can leave out is there only when it has two values for one form."""
        found: dict[str, _CommonForm] = {}
        for name in left.keys() & right.keys():
            member = self._of_pair(left[name], right[name])
            if member is None and name in always:
                return None
            if member is not None and (name in always or not member.is_same):
                found[name] = member
        return {name: found[name] for name in left if name in found}


def _strongest(candidates: Iterable[_CommonForm | None]) -> _CommonForm | None:
    """The first common form of two different values, else the first one of the same value, else `None`."""
    same: _CommonForm | None = None
    for candidate in candidates:
        if candidate is not None and not candidate.is_same:
            return candidate
        same = candidate if same is None else same
    return same


# SAFETY: the samples are JSON values of any kind.
def _samples_of(form: _OneForm) -> list[object]:
    """Some JSON values that values of the type are written as: all of them for a closed list of values, and none for a
    container or a record, which is compared part by part."""
    match form:
        case _Values(forms=forms):
            return [written for written, _ in forms]
        case _Scalar(tp=tp):
            # SAFETY: each text of `_SAMPLES` is a JSON array.
            return cast('list[object]', json.loads(_SAMPLES[tp]))
        case _TextOfTheCore():
            return [form.sample]
        case _Items() | _Places() | _Members() | _Fields():
            return []


# SAFETY: `written` is a JSON value of any kind.
def _as_both_write(written: object, left: _OneForm, right: _OneForm) -> _CommonForm | None:
    one, other = _value_written_as(written, left), _value_written_as(written, right)
    if one is None or other is None:
        return None
    return _CommonForm(written, repr(one.value), repr(other.value), _is_same_value(one.value, other.value))


# SAFETY: `written` is a JSON value of any kind, and the value is one of a type that is known only at run time.
def _value_written_as(written: object, form: _OneForm) -> Ok[object] | None:
    """The value of the type that is written as the JSON value `written`, or `None` when there is none."""
    match form:
        case _Values(forms=forms):
            return next((Ok(value) for own, value in forms if is_same_json(own, written)), None)
        case _Scalar(tp=tp):
            read = decode_parsed(written, tp)
            return read if isinstance(read, Ok) and is_same_json(_native(read.value), written) else None
        case _TextOfTheCore():
            return Ok(form) if written == form.sample else None
        case _Items() | _Places():
            # An enum member can be a tuple. It is never told apart from an array, whatever the items of the array are.
            return Ok(written) if _is_kind(written, list) else None
        case _Members() | _Fields():
            return Ok(written) if _is_kind(written, dict) else None


# SAFETY: `written` is a JSON value of any kind.
def _is_kind(written: object, kind: type) -> bool:
    return type(written) is kind


# SAFETY: `value` is a value of any wire type; the result is its JSON form.
def _native(value: object) -> object:
    """The JSON form of `value`, or `value` itself when it has none (a literal of a type that cannot cross the wire)."""
    encoded = encode_value(value)
    if not isinstance(encoded, Ok):
        return value
    parsed = parse_json_bytes(encoded.value)
    return parsed.value if isinstance(parsed, Ok) else value


_PLAIN_JSON_CLASSES: Final[tuple[type, ...]] = (str, int, float, bool)


# SAFETY: both arguments are values of a scalar type, a `Literal` or an enum.
def _is_same_value(left: object, right: object) -> bool:
    """Whether a program sees the same value: equal, and of one class or one of the two is the plain JSON value itself (a
    member of a `StrEnum` is equal to its text)."""
    one_is_plain = type(left) in _PLAIN_JSON_CLASSES or type(right) in _PLAIN_JSON_CLASSES
    return bool(left == right) and (type(left) is type(right) or one_is_plain)


# --- Texts for the finding


def _array_text(cls: _Container, items: Sequence[str]) -> str:
    """A container of the class as Python shows it, from the texts of its items."""
    inside = ', '.join(items)
    match cls:
        case _Container.LIST:
            return f'[{inside}]'
        case _Container.TUPLE:
            return f'({inside},)' if len(items) == 1 else f'({inside})'
        case _Container.SET:
            return f'{{{inside}}}' if items else 'set()'
        case _Container.FROZENSET:
            return f'frozenset({{{inside}}})' if items else 'frozenset()'


def _object_text(form: _Members | _Fields, members: Mapping[str, str]) -> str:
    """A mapping or a record as Python shows it, from the texts of its members."""
    if isinstance(form, _Members) or _is_dict(form):
        return '{' + ', '.join(f'{name!r}: {text}' for name, text in members.items()) + '}'
    return f'{form.name}(' + ', '.join(f'{name}={text}' for name, text in members.items()) + ')'


def _is_dict(form: _Members | _Fields) -> bool:
    """Whether the value is a Python `dict`: a mapping, or a `TypedDict`."""
    return isinstance(form, _Members) or typing.is_typeddict(form.cls)


# SAFETY: `member` is a type expression, which the standard library has no type for.
def _class_of(member: object) -> object:
    """The class of a type expression: `list` for `list[int]`, the class itself for a plain class."""
    origin = get_origin(member)
    return member if origin is None else origin


# SAFETY: `member` is a type expression, which the standard library has no type for.
def _name_of(member: object) -> str:
    """The type as a program writes it."""
    return member.__name__ if isinstance(member, type) else str(member).replace('typing.', '')
