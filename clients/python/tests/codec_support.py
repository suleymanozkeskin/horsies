"""The value codec as the codec tests read it: a refusal raises `CodecError` with the text of the failure.

The product codec answers `Ok | Err`. A test that pins the text of a refusal reads it from the failure.
"""

from __future__ import annotations

from collections.abc import Mapping

from perennial import _outcomes
from perennial.core import codec


class CodecError(Exception):
    """The codec answered `Err`; the message is the text of the failure."""


def encode_value(value: object) -> bytes:  # SAFETY: `value` is a user value of any type, as `encode_value` of the library takes it
    match codec.encode_value(value):
        case _outcomes.Ok(encoded):
            return encoded
        case _outcomes.Err(failure):
            raise CodecError(failure.message)
    raise AssertionError('encode_value answers Ok or Err')


def decode_bytes(
    raw: bytes,
    target_type: object,  # SAFETY: a Python type expression (class, alias, generic, `Annotated`, union), as `decode_bytes` of the library takes it
    *,
    error_map: Mapping[str, type] | None = None,
) -> object:
    match codec.decode_bytes(raw, target_type, error_map=error_map):
        case _outcomes.Ok(decoded):
            return decoded
        case _outcomes.Err(failure):
            raise CodecError(failure.message)
    raise AssertionError('decode_bytes answers Ok or Err')
