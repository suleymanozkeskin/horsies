"""The checked encoding of a value that crosses into a run: a send, a step, a publish, a reply, a record and the return value of
a durable function."""

from __future__ import annotations

import perennial._core as _core
from perennial._outcomes import Err, Ok
from perennial.core.codec_failures import DecodeFailure, EncodeFailure, ReadsBackAsAnother
from perennial.core.codec_plan import decode_plan_bytes_in_pieces, decode_typed_bytes, encode_plan_bytes_in_pieces, encode_typed_bytes, plan_of
from perennial.core.pieces import Pieces
from perennial.core.read_back import difference_after_read, difference_after_read_in_pieces, read_can_differ


# SAFETY: `value` is a user value of any type and `declared` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it. The native single-pass encoder refuses what does not fit.
def encode_as_declared(value: object, declared: object) -> Ok[bytes] | Err[EncodeFailure | DecodeFailure | ReadsBackAsAnother]:
    """The wire bytes of `value`, or why it does not fit `declared`. Nothing is written.

    The bytes must read back as `declared`. The native compiled plan checks the value against `declared` while writing
    canonical UTF-8 JSON directly in one pass, with no intermediate tree. A value whose class runs its own code when read
    (`read_can_differ`) is also checked to read back equal (`difference_after_read`)."""
    encoded = encode_typed_bytes(value, declared)
    if isinstance(encoded, Err) or not read_can_differ(declared):
        return encoded
    decoded = decode_typed_bytes(encoded.value, declared)
    if isinstance(decoded, Err):
        return Err(decoded.error)
    difference = difference_after_read(encoded.value, decoded.value, declared)
    return encoded if difference is None else Err(difference)


# SAFETY: as in `encode_as_declared`.
def encode_as_declared_in_pieces(
    value: object,
    declared: object,
    *,
    text_limit: int | None = None,
    plan: _core.TypePlan | None = None,
) -> Pieces[Ok[bytes] | Err[EncodeFailure | DecodeFailure | ReadsBackAsAnother]]:
    """`encode_as_declared`, with a pause after a few milliseconds of work. A value whose JSON text is above `text_limit` bytes
    gives `TextAboveLimit`."""
    resolved = plan_of(declared) if plan is None else plan
    encoded = yield from encode_plan_bytes_in_pieces(resolved, value, limit=text_limit)
    if isinstance(encoded, Err) or not read_can_differ(declared):
        return encoded
    decoded = yield from decode_plan_bytes_in_pieces(resolved, encoded.value)
    if isinstance(decoded, Err):
        return Err(decoded.error)
    difference = yield from difference_after_read_in_pieces(encoded.value, decoded.value, declared)
    return encoded if difference is None else Err(difference)
