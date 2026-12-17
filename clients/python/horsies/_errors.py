"""The base of the declared errors of the author."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final, dataclass_transform

from horsies._outcome_support import LookedAtKind

ERROR_CODE_ATTR: Final[str] = '__horsies_error_code__'
"""The class attribute that holds the code of a declared error."""


class _DeclaredErrorKind(LookedAtKind):
    """Metaclass of `Error`: `isinstance(error, DeclaredError)` marks the error as looked at, and every instance is
    made of a hidden subclass (see `LookedAtKind`)."""

    def hidden_subclass_keywords(cls) -> dict[str, object]:
        return {'code': getattr(cls, ERROR_CODE_ATTR)}


@dataclass_transform(frozen_default=True)
class Error(metaclass=_DeclaredErrorKind):
    """The base of the declared errors of the author, and only of them (never of a horsies outcome or reason).
    `class CardDeclined(horsies.Error, code="CARD_DECLINED"): decline_code: str` declares an error: its code
    (`A-Z`, `0-9`, `_`; 1 to 64 bytes; not a built-in code, an `OutcomeKind` or a `ReasonCode`: `ERROR_CODE_RESERVED`,
    refused at the definition) and its data, as a frozen dataclass. Never `@final`: horsies
    gives an instance of a prepared subclass, to see whether the code looked at it (`DECLARED_ERROR_IS_FINAL`)."""

    def __init_subclass__(cls, *, code: str) -> None:
        super().__init_subclass__()
        if cls.__dict__.get('_is_looked_at_subclass', False):
            return  # the hidden subclass that instances are made of: it keeps the code and the fields of its class
        setattr(cls, ERROR_CODE_ATTR, code)
        _ = dataclass(frozen=True)(cls)
