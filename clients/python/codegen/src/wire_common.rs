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
from typing import Final, Literal, cast

from horsies._reasons import HorsiesDefect

__all__ = [
    'WireDecodeError',
    'WireEncodeError',
    'WireEncoder',
    'WireDecoder',
    'OperationMeta',
    'RefusalRecord',
    'decode_answer_envelope',
    'decode_refusal_record',
]

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=timezone.utc)
_WIRE_MICROS_MINIMUM: Final = -(2**63)
_WIRE_MICROS_MAXIMUM: Final = 2**63 - 1
"""A length of time is a signed 64-bit count of microseconds on the wire."""


class WireDecodeError(HorsiesDefect):
    """A defect: wire bytes from horsies-core do not match the schema that this build was generated from.

    The core answered a shape that this build does not know (a missing member, an unknown tag or choice). `cause`
    names the wire field or the fact.
    """

    def __init__(self, cause: str) -> None:
        super().__init__('wire decode', cause)


class WireEncodeError(HorsiesDefect):
    """A defect: a request reached the generated wire encoder in a form that the call must have refused first.

    A request class that the encoder does not know, or a datetime without a time zone (the call answers
    `TIME_ZONE_MISSING` before it encodes).
    """

    def __init__(self, cause: str) -> None:
        super().__init__('wire encode', cause)


class WireEncoder:
    """Encodes metadata and collects value-slot bytes into one contiguous buffer."""

    __slots__ = ('_values',)

    def __init__(self) -> None:
        self._values = bytearray()

    def slot(self, data: bytes) -> dict[str, int]:
        offset = len(self._values)
        length = len(data)
        self._values.extend(data)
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
        return meta, bytes(self._values)


class WireDecoder:
    """Decodes parsed JSON metadata and slices value slots from a value buffer."""

    __slots__ = ('_values',)

    def __init__(self, values: bytes) -> None:
        self._values = values

    def expect_dict(self, raw: object, path: str) -> dict[str, object]:
        if not isinstance(raw, dict):
            raise WireDecodeError(f'{path}: expected object, got {type(raw).__name__}')
        return cast('dict[str, object]', raw)

    def expect_list(self, raw: object, path: str) -> list[object]:
        if not isinstance(raw, list):
            raise WireDecodeError(f'{path}: expected list, got {type(raw).__name__}')
        return cast('list[object]', raw)

    def expect_bool(self, raw: object, path: str) -> bool:
        if not isinstance(raw, bool):
            raise WireDecodeError(f'{path}: expected bool, got {type(raw).__name__}')
        return raw

    def expect_int(self, raw: object, path: str) -> int:
        if isinstance(raw, bool) or not isinstance(raw, int):
            raise WireDecodeError(f'{path}: expected int, got {type(raw).__name__}')
        return raw

    def expect_decimal_int(self, raw: object, path: str) -> int:
        text = self.expect_str(raw, path)
        try:
            return int(text)
        except ValueError as err:
            raise WireDecodeError(f'{path}: invalid decimal integer {text!r}') from err

    def expect_str(self, raw: object, path: str) -> str:
        if not isinstance(raw, str):
            raise WireDecodeError(f'{path}: expected str, got {type(raw).__name__}')
        return raw

    def expect_choice(self, raw: object, allowed: tuple[str, ...], path: str) -> str:
        text = self.expect_str(raw, path)
        if text not in allowed:
            raise WireDecodeError(f'{path}: unexpected choice {text!r}')
        return text

    def expect_uuid(self, raw: object, path: str) -> uuid.UUID:
        text = self.expect_str(raw, path)
        try:
            return uuid.UUID(text)
        except ValueError as err:
            raise WireDecodeError(f'{path}: invalid UUID {text!r}') from err

    def expect_epoch_micros(self, raw: object, path: str) -> datetime:
        micros = self.expect_int(raw, path)
        return _EPOCH + timedelta(microseconds=micros)

    def expect_micros(self, raw: object, path: str) -> timedelta:
        micros = self.expect_int(raw, path)
        return timedelta(microseconds=micros)

    def expect_slot(self, raw: object, path: str) -> bytes:
        obj = self.expect_dict(raw, path)
        offset = self.expect_int(obj.get('offset'), f'{path}.offset')
        length = self.expect_int(obj.get('length'), f'{path}.length')
        end = offset + length
        if offset < 0 or length < 0 or end > len(self._values):
            raise WireDecodeError(
                f'{path}: slot [{offset}..{end}] outside value buffer of {len(self._values)} bytes'
            )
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
    """Decoded wire refusal record produced by horsies-core."""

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
