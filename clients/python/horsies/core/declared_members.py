"""The checked encoding of a value that crosses into a run: a send, a step, a publish, a reply, a record and the return value of
a durable function."""

from __future__ import annotations

from horsies._outcomes import Err, Ok
from horsies.core.codec_failures import DecodeFailure, EncodeFailure
from horsies.core.codec_plan import encode_plan_bytes_in_pieces, encode_typed_bytes, plan_of
from horsies.core.pieces import Pieces


# SAFETY: `value` is a user value of any type and `declared` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it. The native single-pass encoder refuses what does not fit.
def encode_as_declared(value: object, declared: object) -> Ok[bytes] | Err[EncodeFailure | DecodeFailure]:
    """The wire bytes of `value`, or why it does not fit `declared`. Nothing is written.

    The bytes must read back as `declared`. The native compiled plan checks the value against `declared` while writing
    canonical UTF-8 JSON directly in one pass, with no intermediate tree or decode round-trip."""
    return encode_typed_bytes(value, declared)


# SAFETY: as in `encode_as_declared`.
def encode_as_declared_in_pieces(
    value: object, declared: object, *, text_limit: int | None = None
) -> Pieces[Ok[bytes] | Err[EncodeFailure | DecodeFailure]]:
    """`encode_as_declared`, with a pause after a few milliseconds of work. A value whose JSON text is above `text_limit` bytes
    gives `TextAboveLimit`."""
    return (yield from encode_plan_bytes_in_pieces(plan_of(declared), value, limit=text_limit))
