"""The checked encoding of a value that crosses into a run: a send, a step, a publish, a reply, a record and the return value of
a durable function."""

from __future__ import annotations

from horsies._outcomes import Err, Ok
from horsies.core.codec import WalkWork, decode_in_pieces, encode_in_pieces
from horsies.core.codec_failures import DecodeFailure, EncodeFailure, ReadsBackAsAnother
from horsies.core.pieces import Pieces, at_once
from horsies.core.read_back import difference_after_read_in_pieces


# SAFETY: `value` is a user value of any type and `declared` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it. The encoder and the decoder refuse what does not fit.
def encode_as_declared(value: object, declared: object) -> Ok[bytes] | Err[EncodeFailure | DecodeFailure | ReadsBackAsAnother]:
    """The wire bytes of `value`, or why it does not fit `declared`. Nothing is written.

    The bytes must read back as `declared`. The encoder alone does not know the declared type: it writes a `dict` with a
    key that the declared `TypedDict` does not name, and a text where the type wants an integer. The run would then fail at
    its first read of the value, and the caller would not see why. A value that reads back as another one is refused too
    (`difference_after_read`)."""
    return at_once(encode_as_declared_in_pieces(value, declared), None)


# SAFETY: as in `encode_as_declared`.
def encode_as_declared_in_pieces(
    value: object, declared: object, *, text_limit: int | None = None
) -> Pieces[Ok[bytes] | Err[EncodeFailure | DecodeFailure | ReadsBackAsAnother]]:
    """`encode_as_declared`, with a pause after a few milliseconds of work. A value whose JSON text is above `text_limit` bytes
    gives `TextAboveLimit`."""
    work = WalkWork(limit=text_limit)
    encoded = yield from encode_in_pieces(value, work)
    if isinstance(encoded, Err):
        return Err(encoded.error)
    decoded = yield from decode_in_pieces(encoded.value, declared, work)
    if isinstance(decoded, Err):
        return Err(decoded.error)
    difference = yield from difference_after_read_in_pieces(encoded.value, decoded.value, declared)
    return encoded if difference is None else Err(difference)
