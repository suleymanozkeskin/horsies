"""The base of the declared errors of the author."""

from __future__ import annotations

import inspect
from collections.abc import Mapping
from dataclasses import dataclass, field, fields
from types import MappingProxyType
from typing import Any, ClassVar, Self, cast, dataclass_transform

from perennial._class_markers import error_code_of, mark_error_code
from perennial._outcome_support import HiddenSubclassKeywords, LookedAtKind
from perennial._outcomes import Err
from perennial._reasons import PerennialDefect


RESERVED_ERROR_MEMBERS: Mapping[str, str] = MappingProxyType(
    {'code': 'which tells the code of the error', 'passed_up': 'the method that passes the error up to the run'}
)
"""The members that every declared error has, each with its meaning. A data field with one of these names is refused by
the check (`ERROR_DATA_MEMBER_RESERVED`)."""


# SAFETY: the class body of a declared error can hold any annotation.
def _take_no_default_from_reserved_members(error_class: type[Any]) -> None:
    """Gives each data field with a reserved name no default. Without this, `dataclass` takes the inherited member as the
    default, and a required field after it raises at import, before the check can report the name."""
    data_fields = inspect.get_annotations(error_class)
    if 'code' in data_fields and 'code' not in error_class.__dict__:
        error_class.code = field()
    if 'passed_up' in data_fields and 'passed_up' not in error_class.__dict__:
        error_class.passed_up = field()


class _DeclaredErrorKind(LookedAtKind):
    """Metaclass of `Error`: `isinstance(error, DeclaredError)` marks the error as looked at, and every instance is
    made of a hidden subclass (see `LookedAtKind`)."""

    def hidden_subclass_keywords(cls) -> HiddenSubclassKeywords:
        code = error_code_of(cls)
        if code is None:
            raise PerennialDefect('Error', f'{cls.__name__} has no error code mark')
        return {'code': code}


@dataclass_transform(frozen_default=True)
class Error(metaclass=_DeclaredErrorKind):
    """The base of the declared errors of the author, and only of them (never of a Perennial outcome or reason).
    `class CardDeclined(perennial.Error, code="CARD_DECLINED"): decline_code: str` declares an error: its code
    (`A-Z` first, then `A-Z`, `0-9`, `_`; 1 to 64 bytes; not a built-in code, `WORKFLOW_STOPPED`, an `OutcomeKind`, a reason name or a `ReasonCode`: `ERROR_CODE_RESERVED`,
    refused at the definition) and its data, as a frozen dataclass. Never `@final`: Perennial
    gives an instance of a prepared subclass, to see whether the code looked at it (`DECLARED_ERROR_IS_FINAL`).

    `code` tells the code of an error (`error.code`), so a program needs no match over its error classes to name it. No
    field of the data has the name `code` or `passed_up` (`ERROR_DATA_MEMBER_RESERVED`)."""

    __slots__ = ()

    code: ClassVar[str]

    def __init_subclass__(cls, *, code: str) -> None:
        super().__init_subclass__()
        if cls.__dict__.get('_is_looked_at_subclass', False):
            return  # the hidden subclass that instances are made of: it keeps the code and the fields of its class
        mark_error_code(cls, code)
        _take_no_default_from_reserved_members(cls)
        _ = dataclass(frozen=True)(cls)
        # SAFETY: the line above made `cls` a dataclass, which its type does not say.
        if all(field.name != 'code' for field in fields(cast('Any', cls))):
            cls.code = code

    def passed_up(self) -> Err[Self]:
        """`Err(self)`, for a durable body that ends its run with this declared error of a step or a child. A type checker
        refuses the return when the errors of the body do not include this class. See `NotCompleted.passed_up`."""
        return Err(self)
