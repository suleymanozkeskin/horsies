"""The checked encoding of a value that crosses into a run: a send, a step, a publish, a reply, a record and the return value of
a durable function."""

from __future__ import annotations

from horsies._outcomes import Err, Ok
from horsies.core.codec import decode_bytes, encode_value
from horsies.core.codec_failures import DecodeFailure, EncodeFailure, ReadsBackAsAnother
from horsies.core.read_back import difference_after_read


# SAFETY: `value` is a user value of any type and `declared` is a Python type expression (class, alias, generic, `Annotated`, union): the standard library has no type for it. The encoder and the decoder refuse what does not fit.
def encode_as_declared(value: object, declared: object) -> Ok[bytes] | Err[EncodeFailure | DecodeFailure | ReadsBackAsAnother]:
    """The wire bytes of `value`, or why it does not fit `declared`. Nothing is written.

    The bytes must read back as `declared`. The encoder alone does not know the declared type: it writes a `dict` with a
    key that the declared `TypedDict` does not name, and a text where the type wants an integer. The run would then fail at
    its first read of the value, and the caller would not see why. A value that reads back as another one is refused too
    (`difference_after_read`)."""
    encoded = encode_value(value)
    if isinstance(encoded, Err):
        return Err(encoded.error)
    decoded = decode_bytes(encoded.value, declared)
    if isinstance(decoded, Err):
        return Err(decoded.error)
    difference = difference_after_read(encoded.value, decoded.value, declared)
    return encoded if difference is None else Err(difference)
