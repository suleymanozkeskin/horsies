"""The refusal for a key or a name text that UTF-8 cannot encode.

A text with a lone surrogate has no bytes and no size, so it is not a size refusal: `TEXT_NOT_UTF8` answers it (its own
cause, its own code). The check is made before a call is built, so the core never sees such a text.
"""
# pyright: reportPrivateUsage=false

from __future__ import annotations

from typing import TYPE_CHECKING

from horsies._reasons import CallName, InvalidCall, InvalidCallCode, ReasonSubject

if TYPE_CHECKING:
    from horsies._definitions import Once


def has_lone_surrogate(text: str) -> bool:
    return any('\ud800' <= char <= '\udfff' for char in text)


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
