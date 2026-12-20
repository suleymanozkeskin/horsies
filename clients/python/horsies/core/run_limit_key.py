"""The key value of a run limit keyed by an input field, in the one form of every path that makes a keyed run: a send,
a recorded send or start, a durable step or child, and a graph node.

The key is the plain canonical JSON of the value that the key function of the limit gives for the run's input: a
text or an integer in the signed 64-bit range. The core digests it with the limit name and the key field that the
limit stores, so every path of one key value takes one key, and `limits.list_runs` finds the runs of a key value.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

from typing import TYPE_CHECKING, Final

from horsies._outcomes import Err, Ok
from horsies._reasons import HorsiesDefect
from horsies.core.codec import encode_value
from horsies.core.codec_failures import KeyKindNotCanonical

if TYPE_CHECKING:
    from horsies._definitions import KeyedRunLimit
    from horsies.core.codec_failures import EncodeFailure

_KEY_INTEGER_MINIMUM: Final[int] = -(2**63)
_KEY_INTEGER_MAXIMUM: Final[int] = 2**63 - 1


# SAFETY: `input_val` is the caller's input of any type; it goes unchanged to the key function that the run limit declared for that input, and `encode_value` refuses a key value that cannot cross the wire.
def limit_key_json(run_limit: KeyedRunLimit, input_val: object, subject: str) -> Ok[bytes] | Err[EncodeFailure]:
    """The plain canonical JSON of the key value of the `INPUT_FIELD` limit `run_limit` for `input_val`, or why the key
    value cannot cross the wire. Each path maps that failure as it maps a refused input.

    `per_key` sets the key function of every `INPUT_FIELD` limit: a limit without one is a defect named by `subject`.
    Effects: runs the key function, which may raise.
    """
    key_fn = run_limit._key_fn
    if key_fn is None:
        raise HorsiesDefect(subject, f'the run limit {run_limit._limit._name!r} has scope INPUT_FIELD and no key function')
    key = key_fn(input_val)
    if isinstance(key, str):
        return encode_value(key)
    if type(key) is int:
        if _KEY_INTEGER_MINIMUM <= key <= _KEY_INTEGER_MAXIMUM:
            return encode_value(key)
        return Err(KeyKindNotCanonical('an integer outside the signed 64-bit range'))
    return Err(KeyKindNotCanonical(type(key).__name__))


def limit_key_field(run_limit: KeyedRunLimit, subject: str) -> str:
    """The key field of the `INPUT_FIELD` limit `run_limit`. `per_key` sets it: a limit without one is a defect named by
    `subject`."""
    field = run_limit._field
    if field is None:
        raise HorsiesDefect(subject, f'the run limit {run_limit._limit._name!r} has scope INPUT_FIELD and no key field')
    return field
