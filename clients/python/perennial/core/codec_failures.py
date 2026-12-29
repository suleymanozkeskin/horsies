"""The closed failure types of the value codec.

`encode_value` answers `Ok[bytes] | Err[EncodeFailure]`. `decode_bytes` and `decode_parsed` answer
`Ok[object] | Err[DecodeFailure]`. Each variant is one named state. `message` is the text a caller puts in
a refusal or an end detail. It names the part of the value that fails: `order.lines[2].price: expected int, got str`.

The text is stored, and the value codec of the app does not cover it. So it holds no part of the value: it names a member that
the type declares by its name, and every other part by its position: `prices[entry 2]: expected int, got str`.
"""

from __future__ import annotations

import abc
from dataclasses import dataclass, replace
from typing import Self, final


def path_under(parent: str, path: str) -> str:
    """The path of a part, seen from a parent whose member `parent` (a name, or `[2]` for an item) holds the value. An empty
    `path` is that value itself."""
    if not path:
        return parent
    return f'{parent}{path}' if path.startswith('[') else f'{parent}.{path}'


def entry_place(position: int) -> str:
    """The place of an entry of a mapping, or of a member that the type does not name: its position, counted from 0 in the
    order in which the mapping gives its entries. The key is a part of the value."""
    return f'[entry {position}]'


def key_place(position: int) -> str:
    """The place of the key of the entry at `position`, for a key that does not fit the declared key type."""
    return f'[key of entry {position}]'


@dataclass(frozen=True, slots=True, kw_only=True)
class _FailureOfAPart(abc.ABC):
    """A failure of one part of a value. `path` is the part from the root of the value, for example `order.lines[2].price`,
    and it is empty when the value itself fails."""

    path: str = ''

    @property
    @abc.abstractmethod
    def problem(self) -> str:
        """What is wrong with the part, without its place."""

    @property
    def message(self) -> str:
        return f'{self.path}: {self.problem}' if self.path else self.problem

    def under(self, parent: str) -> Self:
        """The same failure, seen from a parent whose member `parent` holds the value."""
        return replace(self, path=path_under(parent, self.path))


@dataclass(frozen=True, slots=True)
class _FailureOfTheWhole(abc.ABC):
    """A failure of the value as a whole: it has no place."""

    @property
    @abc.abstractmethod
    def problem(self) -> str:
        """What is wrong with the value."""

    @property
    def message(self) -> str:
        return self.problem

    def under(self, parent: str) -> Self:
        """The same failure: the parent `parent` is a part of the value that fails."""
        _ = parent
        return self


@final
@dataclass(frozen=True, slots=True)
class TypeCannotCrossWire(_FailureOfAPart):
    """The value has a Python type that the wire form does not hold."""

    type_name: str

    @property
    def problem(self) -> str:
        return f'value of type {self.type_name} cannot cross the wire'


@final
@dataclass(frozen=True, slots=True)
class NumberNotFinite(_FailureOfAPart):
    """A float or a Decimal is NaN or an infinity."""

    kind: str

    @property
    def problem(self) -> str:
        return f'non-finite {self.kind} is not allowed'


@final
@dataclass(frozen=True, slots=True)
class DatetimeNotTimezoneAware(_FailureOfAPart):
    """A datetime has no time zone."""

    @property
    def problem(self) -> str:
        return 'naive datetime is not allowed on wire; use timezone-aware datetime'


@final
@dataclass(frozen=True, slots=True)
class DatetimeOutsideUtcYears(_FailureOfAPart):
    """The instant of a datetime is before the year 1 or after the year 9999 in UTC, the zone of the wire form."""

    @property
    def problem(self) -> str:
        return 'the datetime is outside the years 1 to 9999 in UTC'


@final
@dataclass(frozen=True, slots=True)
class NestingTooDeep(_FailureOfTheWhole):
    """A value nests deeper than the wire form allows (a cycle ends here too)."""

    limit: int

    @property
    def problem(self) -> str:
        return f'value nesting depth exceeds {self.limit}'


@final
@dataclass(frozen=True, slots=True)
class TextAboveLimit(_FailureOfTheWhole):
    """The JSON text of a value is above the limit that its walk got. Only a walk with a limit gives it."""

    limit: int

    @property
    def problem(self) -> str:
        return f'the JSON text of the value is above the limit of {self.limit} bytes'


@final
@dataclass(frozen=True, slots=True)
class ObjectKeyNotText(_FailureOfAPart):
    """A mapping has a key that is not text."""

    key_type: str

    @property
    def problem(self) -> str:
        return f'JSON object key must be str, got {self.key_type}'


@final
@dataclass(frozen=True, slots=True)
class KeyKindNotCanonical(_FailureOfTheWhole):
    """A run limit key value has a kind that has no canonical key text (a key is a text or an i64 integer)."""

    kind: str

    @property
    def problem(self) -> str:
        return f'a run limit key must be a text or an integer in the signed 64-bit range, not {self.kind}'


@final
@dataclass(frozen=True, slots=True)
class LimitKeyFieldMissing(_FailureOfTheWhole):
    """The input of a run does not have the field that keys the run limit of its definition."""

    field: str

    @property
    def problem(self) -> str:
        return f'the input has no field `{self.field}`, which keys the run limit'


@final
@dataclass(frozen=True, slots=True)
class CoreRefusedValue(_FailureOfAPart):
    """The core encoder refused a JSON-native value (for example a lone surrogate in a string)."""

    detail: str

    @property
    def problem(self) -> str:
        return self.detail


@final
@dataclass(frozen=True, slots=True)
class AboveStoredMaximum(_FailureOfTheWhole):
    """The JSON of the value is above the size that the core stores. The encoder stops at the bound, so the size of the
    value is not known."""

    limit_bytes: int

    @property
    def problem(self) -> str:
        return f'the JSON of the value is above {self.limit_bytes} bytes, the most that Perennial stores'


@final
@dataclass(frozen=True, slots=True)
class MemberNotInType:
    """A record has a member that its type does not name (an attribute set after construction, or an extra member of a
    model that allows them). `path` is the place of the member from the encoded root, for example `order.line[entry 3]`:
    the name of the member is a part of the value (`entry_place`)."""

    path: str

    @property
    def problem(self) -> str:
        return 'the member is not named by its type, so it would be dropped'

    @property
    def message(self) -> str:
        return f'{self.path}: {self.problem}'

    def under(self, parent: str) -> MemberNotInType:
        """The same member, seen from a parent whose member `parent` holds the record."""
        return MemberNotInType(path_under(parent, self.path))


type EncodeFailure = (
    TypeCannotCrossWire
    | NumberNotFinite
    | DatetimeNotTimezoneAware
    | DatetimeOutsideUtcYears
    | NestingTooDeep
    | TextAboveLimit
    | ObjectKeyNotText
    | KeyKindNotCanonical
    | LimitKeyFieldMissing
    | CoreRefusedValue
    | AboveStoredMaximum
    | MemberNotInType
)


@final
@dataclass(frozen=True, slots=True)
class BytesNotJson(_FailureOfTheWhole):
    """The bytes are not UTF-8 JSON."""

    detail: str

    @property
    def problem(self) -> str:
        return f'invalid JSON bytes: {self.detail}'


@final
@dataclass(frozen=True, slots=True)
class TextNotUtf8(_FailureOfTheWhole):
    """The bytes are not valid UTF-8 text; `offset` is the first byte that does not start a valid sequence."""

    offset: int

    @property
    def problem(self) -> str:
        return f'stored text is not UTF-8: byte {self.offset} does not start a valid sequence'


@final
@dataclass(frozen=True, slots=True)
class WrongJsonKind(_FailureOfAPart):
    """The JSON value has another kind than the target type needs."""

    expected: str
    found: str

    @property
    def problem(self) -> str:
        return f'expected {self.expected}, got {self.found}'


@final
@dataclass(frozen=True, slots=True)
class MemberMissing(_FailureOfAPart):
    """A JSON object has no member that the target type needs."""

    owner: str
    member: str

    @property
    def problem(self) -> str:
        return f'{self.owner} missing required member {self.member!r}'


@final
@dataclass(frozen=True, slots=True)
class ValueRefused(_FailureOfAPart):
    """The JSON value has the right kind, and the target type refuses its content."""

    target: str
    detail: str

    @property
    def problem(self) -> str:
        return self.detail


@final
@dataclass(frozen=True, slots=True)
class NoUnionBranch(_FailureOfAPart):
    """No member of a union accepts the JSON value. `tried` has one line per member."""

    found: str
    tried: tuple[str, ...]

    @property
    def problem(self) -> str:
        return f'no union branch matched {self.found}: {"; ".join(self.tried)}'


@final
@dataclass(frozen=True, slots=True)
class ErrorCodeNotDeclared(_FailureOfAPart):
    """A run or a step failed with an error code that neither Perennial nor the definition of the reader declares: another
    version of the definition wrote it."""

    code: str

    @property
    def problem(self) -> str:
        return f'the stored error code {self.code!r} is not declared by the definition of this reader'


@final
@dataclass(frozen=True, slots=True)
class ReadsBackAsAnother(_FailureOfAPart):
    """The stored form of the value reads back as another value: a class on the way changes a field when it is made (a
    `__post_init__`, a validator), or its constructor does not take the field (`init=False`). `path` is the first part that
    differs, and `record` is the class that has it."""

    record: str

    @property
    def problem(self) -> str:
        owner = f'{self.record} reads' if self.record else 'the value reads'
        return f'{owner} back with another value here than the one that was given; the class changes this part when it is made'


type DecodeFailure = (
    BytesNotJson
    | TextNotUtf8
    | WrongJsonKind
    | MemberMissing
    | ValueRefused
    | NoUnionBranch
    | MemberNotInType
    | ErrorCodeNotDeclared
)


def decode_failure_of_encode(failure: EncodeFailure) -> ValueRefused:
    """A stored JSON value that the core encoder refuses reads as a refused value."""
    if isinstance(failure, _FailureOfAPart | MemberNotInType):
        return ValueRefused('JSON value', failure.problem, path=failure.path)
    return ValueRefused('JSON value', failure.problem)


def has_no_stored_form(failure: EncodeFailure | DecodeFailure) -> bool:
    """Whether the value is of a type that Perennial stores and breaks a rule of a stored value. `False`: the value is of another
    type than the wire form or its declaration takes."""
    match failure:
        case (
            NumberNotFinite()
            | DatetimeNotTimezoneAware()
            | DatetimeOutsideUtcYears()
            | NestingTooDeep()
            | TextAboveLimit()
            | CoreRefusedValue()
            | AboveStoredMaximum()
        ):
            return True
        case (
            TypeCannotCrossWire()
            | ObjectKeyNotText()
            | KeyKindNotCanonical()
            | LimitKeyFieldMissing()
            | MemberNotInType()
            | BytesNotJson()
            | TextNotUtf8()
            | WrongJsonKind()
            | MemberMissing()
            | ValueRefused()
            | NoUnionBranch()
            | ErrorCodeNotDeclared()
        ):
            return False
