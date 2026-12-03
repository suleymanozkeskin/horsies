"""The cut of the texts of a stored exception record.

Every client stores the texts of an exception cut to the bounds of
``horsies._catalog.exception_bounds``, rendered from horsies-core, so the
largest error envelope that the library writes has a known size. The rule of
a cut is the rule of the core (``core::task::exception_text``):

- A text of at most the bound in UTF-8 bytes is kept whole.
- A longer text is cut at a character boundary. The kept text and
  ``EXCEPTION_CUT_MARK`` together are at most the bound in UTF-8 bytes.
- The mark follows a kept head and precedes a kept tail.
"""

from __future__ import annotations

from enum import Enum
from typing import Final, assert_never

from horsies._catalog.exception_bounds import EXCEPTION_CUT_MARK


__all__ = [
    'KeptEnd',
    'cut_exception_text',
]

_UTF8_CONTINUATION_MASK: Final = 0b1100_0000
_UTF8_CONTINUATION_TAG: Final = 0b1000_0000
_UTF8_ERRORS: Final = 'surrogatepass'
"""A lone surrogate counts as three bytes, as in the TypeScript client."""

_MARK_BYTES: Final = len(EXCEPTION_CUT_MARK.encode('utf-8'))


class KeptEnd(Enum):
    """Which end of a cut text stays."""

    HEAD = 'head'
    TAIL = 'tail'


def _continues_a_character(byte: int) -> bool:
    return byte & _UTF8_CONTINUATION_MASK == _UTF8_CONTINUATION_TAG


def cut_exception_text(text: str, bound_bytes: int, kept_end: KeptEnd) -> str:
    """``text`` cut to at most ``bound_bytes`` bytes of UTF-8.

    Outcomes:

    - ``text`` itself when it is at most ``bound_bytes`` bytes;
    - the head of ``text`` and ``EXCEPTION_CUT_MARK`` for ``KeptEnd.HEAD``;
    - ``EXCEPTION_CUT_MARK`` and the tail of ``text`` for ``KeptEnd.TAIL``.

    The cut is at a character boundary. Pure. Does not log. ``bound_bytes``
    is one of the bounds of ``exception_bounds``, above the mark: a smaller
    bound is a defect and fails an assert.
    """
    assert bound_bytes > _MARK_BYTES, 'the bound of a cut holds the mark and one byte'
    if text.isascii() and len(text) <= bound_bytes:
        return text
    encoded = text.encode('utf-8', _UTF8_ERRORS)
    if len(encoded) <= bound_bytes:
        return text
    kept_bytes = bound_bytes - _MARK_BYTES
    match kept_end:
        case KeptEnd.HEAD:
            end = kept_bytes
            while end > 0 and _continues_a_character(encoded[end]):
                end -= 1
            return encoded[:end].decode('utf-8', _UTF8_ERRORS) + EXCEPTION_CUT_MARK
        case KeptEnd.TAIL:
            start = len(encoded) - kept_bytes
            while start < len(encoded) and _continues_a_character(encoded[start]):
                start += 1
            return EXCEPTION_CUT_MARK + encoded[start:].decode('utf-8', _UTF8_ERRORS)
        case _ as unreachable:
            assert_never(unreachable)
