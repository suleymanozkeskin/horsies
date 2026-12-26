"""The key value of a run limit keyed by an input field, in the one form of every path that makes a keyed run: a send,
a recorded send or start, a durable step or child, and a graph node.

The key is the plain canonical JSON of the value that the key field of the limit has in the JSON form of the run's
input: a text or an integer in the signed 64-bit range. The core reads the key of a code schedule from its stored input
by the same rule. The core digests it with the limit name and the key field that the
limit stores, so every path of one key value takes one key, and `limits.list_runs` finds the runs of a key value.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Final, cast

from horsies._outcomes import Err, Ok
from horsies._reasons import HorsiesDefect
from horsies._runs import EncodedValue
from horsies.core.codec import encode_value, to_json_native
from horsies.core.codec_failures import KeyKindNotCanonical, LimitKeyFieldMissing
from horsies.core.input_fields import MISSING_FIELD, top_level_field

if TYPE_CHECKING:
    from horsies._definitions import KeyedRunLimit
    from horsies.core.codec_failures import EncodeFailure

_KEY_INTEGER_MINIMUM: Final[int] = -(2**63)
_KEY_INTEGER_MAXIMUM: Final[int] = 2**63 - 1
_JSON_DECODER: Final[json.JSONDecoder] = json.JSONDecoder()
_JSON_WHITESPACE: Final[str] = ' \t\r\n'


def _skip_ws(text: str, pos: int) -> int:
    n = len(text)
    while pos < n and text[pos] in _JSON_WHITESPACE:
        pos += 1
    return pos


def _skip_json_string(text: str, pos: int) -> int:
    """Return index immediately after the closing quote of a JSON string starting at `pos` (`text[pos] == '\"'`)."""
    pos += 1
    n = len(text)
    while pos < n:
        ch = text[pos]
        if ch == '\\':
            pos += 1
            if pos < n:
                pos += 1
            continue
        if ch == '"':
            return pos + 1
        pos += 1
    return n


def _skip_json_value(text: str, pos: int) -> int:
    n = len(text)
    if pos >= n:
        return pos
    ch = text[pos]
    if ch == '"':
        return _skip_json_string(text, pos)
    if ch in '{[':
        depth = 0
        while pos < n:
            c = text[pos]
            if c == '"':
                pos = _skip_json_string(text, pos)
                continue
            if c in '{[':
                depth += 1
            elif c in '}]':
                depth -= 1
                if depth == 0:
                    return pos + 1
            pos += 1
        return pos
    while pos < n and text[pos] not in ',}] \t\r\n':
        pos += 1
    return pos


def _extract_encoded_value_field(text: str, field: str) -> Ok[object] | Err[EncodeFailure]:
    """Read only the single top-level `field` from a validated JSON string without calling `json.loads` on the full document."""
    pos = _skip_ws(text, 0)
    n = len(text)
    if pos >= n or text[pos] != '{':
        return Err(LimitKeyFieldMissing(field))
    pos = _skip_ws(text, pos + 1)
    if pos < n and text[pos] == '}':
        return Err(LimitKeyFieldMissing(field))
    while pos < n:
        if text[pos] != '"':
            return Err(LimitKeyFieldMissing(field))
        # SAFETY: `raw_decode` at a `"` position always returns a decoded JSON string and the end index.
        raw_key, pos = cast('tuple[str, int]', _JSON_DECODER.raw_decode(text, pos))
        pos = _skip_ws(text, pos)
        if pos >= n or text[pos] != ':':
            return Err(LimitKeyFieldMissing(field))
        pos = _skip_ws(text, pos + 1)
        if raw_key == field:
            # SAFETY: `raw_decode` parses a single JSON value from validated UTF-8 JSON text.
            value, _ = cast('tuple[object, int]', _JSON_DECODER.raw_decode(text, pos))
            return Ok(value)
        pos = _skip_json_value(text, pos)
        pos = _skip_ws(text, pos)
        if pos < n and text[pos] == ',':
            pos = _skip_ws(text, pos + 1)
            continue
        break
    return Err(LimitKeyFieldMissing(field))


# SAFETY: `input_val` is the caller's input of any type; `top_level_field` and `to_json_native` read it as the encoder of an input does.
def limit_key_json(run_limit: KeyedRunLimit, input_val: object, subject: str) -> Ok[bytes] | Err[EncodeFailure]:
    """The plain canonical JSON of the key value of the `INPUT_FIELD` limit `run_limit`: the value of its key field in the
    JSON form of `input_val`, or why the input gives no key. Each path maps that failure as it maps a refused input. Pure.
    """
    field = limit_key_field(run_limit, subject)
    native = _native_field(input_val, field)
    if isinstance(native, Err):
        return native
    key = native.value
    if isinstance(key, str):
        return encode_value(key)
    if type(key) is int:
        if _KEY_INTEGER_MINIMUM <= key <= _KEY_INTEGER_MAXIMUM:
            return encode_value(key)
        return Err(KeyKindNotCanonical('an integer outside the signed 64-bit range'))
    return Err(KeyKindNotCanonical(type(key).__name__))


# SAFETY: `input_val` is the caller's input of any type, and the result is a JSON-native value of any kind: `limit_key_json` checks its type.
def _native_field(input_val: object, field: str) -> Ok[object] | Err[EncodeFailure]:
    """The top-level field `field` of the JSON form of `input_val`. Only the field is converted when the input names its
    fields; an `EncodedValue` scans only top-level keys without `json.loads` of the full payload. Pure."""
    if isinstance(input_val, EncodedValue):
        return _extract_encoded_value_field(input_val.text, field)
    has_fields, found = top_level_field(input_val, field)
    if has_fields:
        if found is MISSING_FIELD:
            return Err(LimitKeyFieldMissing(field))
        native = to_json_native(found)
        return Err(native.error.under(field)) if isinstance(native, Err) else native
    whole = to_json_native(input_val)
    if isinstance(whole, Err):
        return whole
    native_input = whole.value
    if not isinstance(native_input, dict):
        return Err(LimitKeyFieldMissing(field))
    # SAFETY: `to_json_native` gives a JSON object as a `dict` with text keys and JSON-native values.
    members = cast('dict[str, object]', native_input)
    return Ok(members[field]) if field in members else Err(LimitKeyFieldMissing(field))


def limit_key_field(run_limit: KeyedRunLimit, subject: str) -> str:
    """The key field of the `INPUT_FIELD` limit `run_limit`. `per_key` sets it: a limit without one is a defect named by
    `subject`."""
    field = run_limit._field
    if field is None:
        raise HorsiesDefect(subject, f'the run limit {run_limit._limit._name!r} has scope INPUT_FIELD and no key field')
    return field
