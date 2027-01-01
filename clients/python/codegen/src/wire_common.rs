//! Render `_catalog/wire_common.py`: shared wire encoder, decoder, operation
//! metadata record, and refusal record parser used by all generated wire modules.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::python_text::GENERATED_HEADER;

/// The file name of the common wire runtime helpers inside `_catalog/`.
pub const WIRE_COMMON_MODULE_FILE: &str = "wire_common.py";

const WIRE_COMMON_BODY: &str = r#""""Shared wire encoder, decoder, and refusal record types."""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Final, Literal, Never, cast, dataclass_transform

from perennial._reasons import PerennialDefect

__all__ = [
    'WireDecodeError',
    'WireEncodeError',
    'WireEncoder',
    'WireDecoder',
    'WireRecord',
    'OperationMeta',
    'RefusalRecord',
    'decode_answer_envelope',
    'decode_refusal_record',
]

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=timezone.utc)
_WIRE_MICROS_MINIMUM: Final = -(2**63)
_WIRE_MICROS_MAXIMUM: Final = 2**63 - 1
"""A length of time is a signed 64-bit count of microseconds on the wire."""


class WireDecodeError(PerennialDefect):
    """A defect: wire bytes from perennial-core do not match the schema that this build was generated from.

    The core answered a shape that this build does not know (a missing member, an unknown tag or choice). `cause`
    names the wire field or the fact.
    """

    def __init__(self, cause: str) -> None:
        super().__init__('wire decode', cause)


class WireEncodeError(PerennialDefect):
    """A defect: a request reached the generated wire encoder in a form that the call must have refused first.

    A request class that the encoder does not know, or a datetime without a time zone (the call answers
    `TIME_ZONE_MISSING` before it encodes).
    """

    def __init__(self, cause: str) -> None:
        super().__init__('wire encode', cause)


_set_member: Final = object.__setattr__


@dataclass_transform(eq_default=True, frozen_default=True, kw_only_default=True)
class WireRecordType(type):
    """The type of the generated record classes. The annotated members of a class become its slots, and the defaults that it
    writes stay beside them. A type checker reads such a class as a frozen dataclass with keyword members."""

    member_defaults: dict[str, object]

    def __new__(cls, name: str, bases: tuple[type, ...], namespace: dict[str, object]) -> WireRecordType:
        # SAFETY: the compiler writes the annotations of a class body as a dict with the names of the members.
        members = tuple(cast('dict[str, object]', namespace.get('__annotations__', {})))
        defaults = {member: namespace.pop(member) for member in members if member in namespace}
        record = super().__new__(cls, name, bases, {**namespace, '__slots__': members})
        record.member_defaults = defaults
        return record


class WireRecord(metaclass=WireRecordType):
    """The base of the generated records of the wire: frozen, with slots, equal by its members.

    Every record shares these methods. There are hundreds of record classes in every process, and a class with generated
    methods of its own (`dataclass`) takes several times the memory of its slots and most of the import time."""

    def __init__(self, **members: object) -> None:
        for name, value in members.items():
            _set_member(self, name, value)
        names = _names_of(self)
        if len(members) == len(names):
            return
        for name in names:
            if name not in members:
                _set_member(self, name, _default_of(self, name))

    def __setattr__(self, name: str, value: object) -> Never:
        raise PerennialDefect(type(self).__qualname__, f'a wire record is frozen, and its member {name!r} was written')

    def __delattr__(self, name: str) -> Never:
        raise PerennialDefect(type(self).__qualname__, f'a wire record is frozen, and its member {name!r} was deleted')

    def __eq__(self, other: object) -> bool:
        if type(self) is not type(other):
            return NotImplemented
        return _values_of(self) == _values_of(other)

    def __hash__(self) -> int:
        return hash(_values_of(self))

    def __reduce__(self) -> tuple[object, ...]:
        return _record_of, (type(self), dict(zip(_names_of(self), _values_of(self), strict=True)))

    def __repr__(self) -> str:
        members = ', '.join(f'{name}={getattr(self, name)!r}' for name in _names_of(self))
        return f'{type(self).__qualname__}({members})'


def _record_of(record: type[WireRecord], members: dict[str, object]) -> WireRecord:
    """The copy of a record out of its members, for `copy` and `pickle`."""
    return record(**members)


def _names_of(record: object) -> tuple[str, ...]:
    # SAFETY: `WireRecordType` writes the slots of each record as a tuple of its member names.
    return cast('tuple[str, ...]', type(record).__dict__['__slots__'])


def _values_of(record: object) -> tuple[object, ...]:
    return tuple(getattr(record, name) for name in _names_of(record))


def _default_of(record: WireRecord, name: str) -> object:
    """A record that is made without a member that has no default is a defect of the client."""
    defaults = type(record).member_defaults
    if name not in defaults:
        raise PerennialDefect(type(record).__qualname__, f'the record is made without its member {name!r}')
    return defaults[name]


class WireEncoder:
    """Encodes metadata and collects value-slot bytes into one contiguous buffer."""

    __slots__ = ('_first', '_chunks', '_len')
    _first: bytes | None
    _chunks: list[bytes] | None
    _len: int

    def __init__(self) -> None:
        self._first = None
        self._chunks = None
        self._len = 0

    def slot(self, data: bytes) -> dict[str, int]:
        offset = self._len
        length = len(data)
        if self._chunks is not None:
            self._chunks.append(data)
        elif self._first is None:
            self._first = data
        else:
            self._chunks = [self._first, data]
            self._first = None
        self._len = offset + length
        return {'offset': offset, 'length': length}

    def epoch_micros(self, value: datetime) -> int:
        if value.tzinfo is None:
            raise WireEncodeError('a datetime without a time zone reached the wire encoder')
        delta = value.astimezone(timezone.utc) - _EPOCH
        return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds

    def micros(self, value: timedelta) -> int:
        """The whole microseconds of `value`. A length outside a signed 64-bit count goes as the bound that is nearest:
        the core refuses that bound as `DURATION_OUT_OF_RANGE` and names the argument of the call."""
        micros = (value.days * 86_400 + value.seconds) * 1_000_000 + value.microseconds
        return max(_WIRE_MICROS_MINIMUM, min(micros, _WIRE_MICROS_MAXIMUM))

    def finish(self, meta_obj: object) -> tuple[bytes, bytes]:
        meta = json.dumps(meta_obj, separators=(',', ':'), ensure_ascii=False, allow_nan=False).encode('utf-8')
        if self._chunks is not None:
            return meta, b''.join(self._chunks)
        if self._first is not None:
            return meta, self._first
        return meta, b''


class WireDecoder:
    """Decodes parsed JSON metadata and slices value slots from a value buffer."""

    __slots__ = ('_answer_of', '_values')

    def __init__(self, values: bytes, answer_of: str | None = None) -> None:
        self._values = values
        self._answer_of = answer_of

    def in_answer(self, cause: str) -> str:
        """`cause` with the name of the answer that is read. Answers with an equal shape share its decoder, whose texts name
        the first of them."""
        return cause if self._answer_of is None else f'{self._answer_of}: {cause}'

    def expect_dict(self, raw: object, path: str) -> dict[str, object]:
        if not isinstance(raw, dict):
            raise WireDecodeError(self.in_answer(f'{path}: expected object, got {type(raw).__name__}'))
        return cast('dict[str, object]', raw)

    def expect_list(self, raw: object, path: str) -> list[object]:
        if not isinstance(raw, list):
            raise WireDecodeError(self.in_answer(f'{path}: expected list, got {type(raw).__name__}'))
        return cast('list[object]', raw)

    def expect_bool(self, raw: object, path: str) -> bool:
        if not isinstance(raw, bool):
            raise WireDecodeError(self.in_answer(f'{path}: expected bool, got {type(raw).__name__}'))
        return raw

    def expect_int(self, raw: object, path: str) -> int:
        if isinstance(raw, bool) or not isinstance(raw, int):
            raise WireDecodeError(self.in_answer(f'{path}: expected int, got {type(raw).__name__}'))
        return raw

    def expect_decimal_int(self, raw: object, path: str) -> int:
        text = self.expect_str(raw, path)
        try:
            return int(text)
        except ValueError as err:
            raise WireDecodeError(self.in_answer(f'{path}: invalid decimal integer {text!r}')) from err

    def expect_str(self, raw: object, path: str) -> str:
        if not isinstance(raw, str):
            raise WireDecodeError(self.in_answer(f'{path}: expected str, got {type(raw).__name__}'))
        return raw

    def expect_choice(self, raw: object, allowed: tuple[str, ...], path: str) -> str:
        text = self.expect_str(raw, path)
        if text not in allowed:
            raise WireDecodeError(self.in_answer(f'{path}: unexpected choice {text!r}'))
        return text

    def expect_uuid(self, raw: object, path: str) -> uuid.UUID:
        text = self.expect_str(raw, path)
        try:
            return uuid.UUID(text)
        except ValueError as err:
            raise WireDecodeError(self.in_answer(f'{path}: invalid UUID {text!r}')) from err

    def expect_epoch_micros(self, raw: object, path: str) -> datetime:
        micros = self.expect_int(raw, path)
        return _EPOCH + timedelta(microseconds=micros)

    def expect_micros(self, raw: object, path: str) -> timedelta:
        micros = self.expect_int(raw, path)
        return timedelta(microseconds=micros)

    def expect_slot(self, raw: object, path: str) -> bytes:
        obj = self.expect_dict(raw, path)
        offset = obj.get('offset')
        if isinstance(offset, bool) or not isinstance(offset, int):
            raise WireDecodeError(self.in_answer(f'{path}.offset: expected int, got {type(offset).__name__}'))
        length = obj.get('length')
        if isinstance(length, bool) or not isinstance(length, int):
            raise WireDecodeError(self.in_answer(f'{path}.length: expected int, got {type(length).__name__}'))
        end = offset + length
        if offset < 0 or length < 0 or end > len(self._values):
            raise WireDecodeError(self.in_answer(f'{path}: slot [{offset}..{end}] outside value buffer of {len(self._values)} bytes'))
        return self._values[offset:end]


def decode_answer_envelope(meta: bytes) -> object:
    """Parse `{"answer": ...}` from reply metadata bytes and return the answer value."""
    try:
        parsed: object = json.loads(meta)
    except (UnicodeDecodeError, json.JSONDecodeError) as err:
        raise WireDecodeError(f'answer metadata is not valid JSON: {err}') from err
    if not isinstance(parsed, dict) or 'answer' not in parsed:
        raise WireDecodeError('answer metadata missing "answer" member')
    return cast('dict[str, object]', parsed)['answer']


@dataclass(frozen=True, slots=True, kw_only=True)
class OperationMeta:
    """Metadata of one core wire operation."""

    name: str
    rust_type: str
    call_name: str
    entry: Literal['client', 'caller_transaction']
    reached_from: Literal['app_only', 'app_and_attempt']
    refusals: tuple[str, ...]


@dataclass(frozen=True, slots=True, kw_only=True)
class RefusalRecord:
    """Decoded wire refusal record produced by perennial-core."""

    refusal_class: str
    code: str
    retry: str
    call: str
    target: dict[str, object] | None
    detail: str
    field: str | None
    payload: dict[str, object]


def decode_refusal_record(meta: bytes) -> RefusalRecord:
    """Parse a core refusal JSON record into a structured `RefusalRecord`."""
    try:
        parsed: object = json.loads(meta)
    except (UnicodeDecodeError, json.JSONDecodeError) as err:
        raise WireDecodeError(f'refusal metadata is not valid JSON: {err}') from err
    dec = WireDecoder(b'')
    obj = dec.expect_dict(parsed, 'refusal')
    refusal_class = dec.expect_str(obj.get('class'), 'refusal.class')
    code = dec.expect_str(obj.get('code'), 'refusal.code')
    retry = dec.expect_str(obj.get('retry'), 'refusal.retry')
    subject = dec.expect_dict(obj.get('subject'), 'refusal.subject')
    call = dec.expect_str(subject.get('call'), 'refusal.subject.call')
    raw_target = subject.get('target')
    target = None if raw_target is None else dec.expect_dict(raw_target, 'refusal.subject.target')
    detail = dec.expect_str(obj.get('detail'), 'refusal.detail')
    raw_field = obj.get('field')
    field = None if raw_field is None else dec.expect_str(raw_field, 'refusal.field')
    reserved = {'class', 'code', 'retry', 'subject', 'detail', 'field'}
    payload = {k: v for k, v in obj.items() if k not in reserved}
    return RefusalRecord(
        refusal_class=refusal_class,
        code=code,
        retry=retry,
        call=call,
        target=target,
        detail=detail,
        field=field,
        payload=payload,
    )
"#;

/// Render `_catalog/wire_common.py`.
pub fn render_wire_common_module() -> String {
    format!("{GENERATED_HEADER}\n{WIRE_COMMON_BODY}")
}
