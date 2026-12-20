"""The closed failure types of the value codec.

`encode_value` answers `Ok[bytes] | Err[EncodeFailure]`. `decode_bytes` and `decode_parsed` answer
`Ok[object] | Err[DecodeFailure]`. Each variant is one named state. `message` is the text a caller puts in
a refusal or an end detail.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import final


@final
@dataclass(frozen=True, slots=True)
class TypeCannotCrossWire:
    """The value has a Python type that the wire form does not hold."""

    type_name: str

    @property
    def message(self) -> str:
        return f'value of type {self.type_name} cannot cross the wire'


@final
@dataclass(frozen=True, slots=True)
class NumberNotFinite:
    """A float or a Decimal is NaN or an infinity."""

    kind: str

    @property
    def message(self) -> str:
        return f'non-finite {self.kind} is not allowed'


@final
@dataclass(frozen=True, slots=True)
class DatetimeNotTimezoneAware:
    """A datetime has no time zone."""

    @property
    def message(self) -> str:
        return 'naive datetime is not allowed on wire; use timezone-aware datetime'


@final
@dataclass(frozen=True, slots=True)
class NestingTooDeep:
    """A value nests deeper than the wire form allows (a cycle ends here too)."""

    limit: int

    @property
    def message(self) -> str:
        return f'value nesting depth exceeds {self.limit}'


@final
@dataclass(frozen=True, slots=True)
class ObjectKeyNotText:
    """A mapping has a key that is not text."""

    key_type: str

    @property
    def message(self) -> str:
        return f'JSON object key must be str, got {self.key_type}'


@final
@dataclass(frozen=True, slots=True)
class KeyKindNotCanonical:
    """A run limit key value has a kind that has no canonical key text (a key is a text or an i64 integer)."""

    kind: str

    @property
    def message(self) -> str:
        return f'a run limit key must be a text or an integer in the signed 64-bit range, not {self.kind}'


@final
@dataclass(frozen=True, slots=True)
class CoreRefusedValue:
    """The core encoder refused a JSON-native value (for example a lone surrogate in a string)."""

    detail: str

    @property
    def message(self) -> str:
        return self.detail


@final
@dataclass(frozen=True, slots=True)
class MemberNotInType:
    """A record has a member that its type does not name (an attribute set after construction, or an extra member of a
    model that allows them). `path` is the member from the encoded root, for example `order.line.note`."""

    path: str

    @property
    def message(self) -> str:
        return f'{self.path}: the member is not named by its type, so it would be dropped'

    def under(self, parent: str) -> MemberNotInType:
        """The same member, seen from a parent whose member `parent` holds the record."""
        return MemberNotInType(f'{parent}.{self.path}' if not self.path.startswith('[') else f'{parent}{self.path}')


type EncodeFailure = (
    TypeCannotCrossWire
    | NumberNotFinite
    | DatetimeNotTimezoneAware
    | NestingTooDeep
    | ObjectKeyNotText
    | KeyKindNotCanonical
    | CoreRefusedValue
    | MemberNotInType
)


@final
@dataclass(frozen=True, slots=True)
class BytesNotJson:
    """The bytes are not UTF-8 JSON."""

    detail: str

    @property
    def message(self) -> str:
        return f'invalid JSON bytes: {self.detail}'


@final
@dataclass(frozen=True, slots=True)
class TextNotUtf8:
    """The bytes are not valid UTF-8 text; `offset` is the first byte that does not start a valid sequence."""

    offset: int

    @property
    def message(self) -> str:
        return f'stored text is not UTF-8: byte {self.offset} does not start a valid sequence'


@final
@dataclass(frozen=True, slots=True)
class WrongJsonKind:
    """The JSON value has another kind than the target type needs."""

    expected: str
    found: str

    @property
    def message(self) -> str:
        return f'expected {self.expected}, got {self.found}'


@final
@dataclass(frozen=True, slots=True)
class MemberMissing:
    """A JSON object has no member that the target type needs."""

    owner: str
    member: str

    @property
    def message(self) -> str:
        return f'{self.owner} missing required member {self.member!r}'


@final
@dataclass(frozen=True, slots=True)
class ValueRefused:
    """The JSON value has the right kind, and the target type refuses its content."""

    target: str
    detail: str

    @property
    def message(self) -> str:
        return self.detail


@final
@dataclass(frozen=True, slots=True)
class NoUnionBranch:
    """No member of a union accepts the JSON value. `tried` has one line per member."""

    found: str
    tried: tuple[str, ...]

    @property
    def message(self) -> str:
        return f'no union branch matched {self.found}: {"; ".join(self.tried)}'


type DecodeFailure = BytesNotJson | TextNotUtf8 | WrongJsonKind | MemberMissing | ValueRefused | NoUnionBranch | MemberNotInType


def decode_failure_of_encode(failure: EncodeFailure) -> ValueRefused:
    """A stored JSON value that the core encoder refuses reads as a refused value."""
    return ValueRefused('JSON value', failure.message)
