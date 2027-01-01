"""The refusals of a text: a key or a name that UTF-8 cannot encode, and a stored text that does not read back.

A key or a name with a lone surrogate has no bytes and no size, so it is not a size refusal: `TEXT_NOT_UTF8` answers it
(its own cause, its own code). The check is made before a call is built, so the core never sees such a text.

A stored text (an id, a cursor, a held call, a lost call) is one that Perennial wrote. The core reads it back;
`stored_text_refusal` turns the error of that read into the refusal of the parse call.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Final

from perennial._reasons import CallName, PerennialDefect, InvalidCall, InvalidCallCode, ReasonSubject

if TYPE_CHECKING:
    from perennial._codes import ParseInvalid
    from perennial._definitions import Once

_LONE_SURROGATE_RE: Final[re.Pattern[str]] = re.compile(r'[\ud800-\udfff]')


def has_lone_surrogate(text: str) -> bool:
    return not text.isascii() and _LONE_SURROGATE_RE.search(text) is not None


def text_refusal(call: CallName, field: str, text: str | None) -> InvalidCall | None:
    """`InvalidCall(TEXT_NOT_UTF8)` for a text that UTF-8 cannot encode (a lone surrogate), else `None`. `field` names
    the argument."""
    if text is not None and has_lone_surrogate(text):
        return InvalidCall(
            code=InvalidCallCode.TEXT_NOT_UTF8,
            field=field,
            subject=ReasonSubject(call=call, target=None),
            detail=f'{field} has a character that UTF-8 cannot encode (a lone surrogate)',
        )
    return None


def key_refusal(call: CallName, field: str, key: Once | None) -> InvalidCall | None:
    """`text_refusal` of the text of a key, or `None` when there is no key."""
    return None if key is None else text_refusal(call, field, key._key)


def refused_stored_text[C: InvalidCallCode](code: C, detail: str) -> InvalidCall[C]:
    """The refusal of the stored text that a parse call got. Pure."""
    return InvalidCall(code=code, field='text', subject=ReasonSubject(call=CallName.PARSE, target=None), detail=detail)


def stored_text_refusal(read_error: ValueError) -> InvalidCall[ParseInvalid]:
    """The refusal of a stored text that does not read back. `read_error` is the error of the core function that read
    the text, `CODE|detail`, or the encode error of Python for a text that UTF-8 cannot encode.

    A text above the size limit of its kind is no text that Perennial wrote: its form is malformed, and the detail names
    its size and the limit. Defect: a code that the core gives for no stored text. Pure."""
    if isinstance(read_error, UnicodeEncodeError):
        return refused_stored_text(InvalidCallCode.TEXT_FORM_MALFORMED, str(read_error))
    code_text, _, detail = str(read_error).partition('|')
    match code_text:
        case InvalidCallCode.TEXT_FORM_MALFORMED | InvalidCallCode.TEXT_SIZE_OUT_OF_RANGE:
            return refused_stored_text(InvalidCallCode.TEXT_FORM_MALFORMED, detail)
        case InvalidCallCode.TEXT_OF_ANOTHER_KIND:
            return refused_stored_text(InvalidCallCode.TEXT_OF_ANOTHER_KIND, detail)
        case InvalidCallCode.TEXT_FROM_NEWER_FORMAT:
            return refused_stored_text(InvalidCallCode.TEXT_FROM_NEWER_FORMAT, detail)
        case _:
            raise PerennialDefect('parse', f'the core refused a stored text with {code_text!r}, which is no code of a parse call')
