"""The key value of a run limit keyed by an input field, in the one form of every path that makes a keyed run: a send,
a recorded send or start, a durable step or child, and a graph node.

The key is the plain canonical JSON of the value that the key field of the limit has in the JSON form of the run's
input: a text or an integer in the signed 64-bit range. The core reads the key of a code schedule from its stored input
by the same rule. The core digests it with the limit name and the key field that the
limit stores, so every path of one key value takes one key, and `limits.list_runs` finds the runs of a key value.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

from typing import TYPE_CHECKING, Final, assert_never, cast

from perennial._outcomes import Err, Ok
from perennial._reasons import PerennialDefect
from perennial._runs import EncodedValue
from perennial.core.codec import encode_value, parse_json_bytes
from perennial.core.codec_failures import CoreRefusedValue, KeyKindNotCanonical, LimitKeyFieldMissing
from perennial.core.input_fields import FieldMissing, FieldsNotNamed, FieldValue, top_level_field

if TYPE_CHECKING:
    from perennial._definitions import KeyedRunLimit
    from perennial.core.codec_failures import EncodeFailure

# The range of a signed 64-bit integer: the PostgreSQL `bigint` and the `i64` of the core. A run limit key and a parameter
# of a database step hold an integer of this range.
INT64_MINIMUM: Final[int] = -(2**63)
INT64_MAXIMUM: Final[int] = 2**63 - 1


# SAFETY: `input_val` is the caller's input of any type; `top_level_field` and `encode_value` read it as the encoder of an input does.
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
        if INT64_MINIMUM <= key <= INT64_MAXIMUM:
            return encode_value(key)
        return Err(KeyKindNotCanonical('an integer outside the signed 64-bit range'))
    return Err(KeyKindNotCanonical(type(key).__name__))


# SAFETY: `input_val` is the caller's input of any type, and the result is a JSON-native value of any kind: `limit_key_json` checks its type.
def _native_field(input_val: object, field: str) -> Ok[object] | Err[EncodeFailure]:
    """The top-level field `field` of the JSON form of `input_val`. Only the field is converted when the input names its
    fields; an input in another form (for example an encoded value) is converted as a whole. Pure."""
    # An `EncodedValue` holds its JSON as a text: its own fields are not the fields of the input.
    read = FieldsNotNamed() if isinstance(input_val, EncodedValue) else top_level_field(input_val, field)
    match read:
        case FieldValue(value=value):
            encoded = encode_value(value)
            if isinstance(encoded, Err):
                return Err(encoded.error.under(field))
            parsed = parse_json_bytes(encoded.value)
            if isinstance(parsed, Err):
                return Err(CoreRefusedValue(parsed.error.detail, path=field))
            return parsed
        case FieldMissing():
            return Err(LimitKeyFieldMissing(field))
        case FieldsNotNamed():
            return _field_of_whole(input_val, field)
        case _:
            assert_never(read)


# SAFETY: `input_val` is the caller's input of any type, which names no fields; `encode_value` reads it as the encoder of an input does.
def _field_of_whole(input_val: object, field: str) -> Ok[object] | Err[EncodeFailure]:
    """The top-level field `field` of the JSON form of `input_val`, which names no fields itself: the whole value is
    converted. Pure."""
    whole_encoded = encode_value(input_val)
    if isinstance(whole_encoded, Err):
        return whole_encoded
    whole_parsed = parse_json_bytes(whole_encoded.value)
    if isinstance(whole_parsed, Err):
        return Err(CoreRefusedValue(whole_parsed.error.detail))
    native_input = whole_parsed.value
    if not isinstance(native_input, dict):
        return Err(LimitKeyFieldMissing(field))
    # SAFETY: `parse_json_bytes` gives a JSON object as a `dict` with text keys and JSON-native values.
    members = cast('dict[str, object]', native_input)
    return Ok(members[field]) if field in members else Err(LimitKeyFieldMissing(field))


def limit_key_field(run_limit: KeyedRunLimit, subject: str) -> str:
    """The key field of the `INPUT_FIELD` limit `run_limit`. `per_key` sets it: a limit without one is a defect named by
    `subject`."""
    field = run_limit._field
    if field is None:
        raise PerennialDefect(subject, f'the run limit {run_limit._limit._name!r} has scope INPUT_FIELD and no key field')
    return field
