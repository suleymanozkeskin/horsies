"""The marks that horsies sets on classes of the author: the code of a declared error and the name and buffer limit
of a signal. A mark is a class attribute, so a subclass of a marked class reads the mark of its base. One reader
and one writer per mark live here; no other module names the attributes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, cast, final


class _ErrorCodeMark(Protocol):
    __horsies_error_code__: str


class _ErrorCodeAsSet(Protocol):
    __horsies_error_code__: object


class _SignalMark(Protocol):
    __horsies_signal_name__: str
    __horsies_signal_buffer_limit__: int


@final
@dataclass(frozen=True, slots=True)
class ErrorCodeMark:
    """The error-code mark of a class with its value as the author set it: text, or a value of another type that the
    check of the definitions refuses (`ERROR_CODE_TEXT_INVALID`)."""

    value: object


def error_code_mark_of(cls: type) -> ErrorCodeMark | None:
    """The error-code mark of `cls`, or `None` when the class is not marked."""
    if not hasattr(cls, '__horsies_error_code__'):
        return None
    # SAFETY: the `hasattr` above proves the attribute; `_ErrorCodeAsSet` declares it as the value that the author set.
    marked = cast('type[_ErrorCodeAsSet]', cls)
    return ErrorCodeMark(marked.__horsies_error_code__)


def error_code_of(cls: type) -> str | None:
    """The code of a declared error class, or `None` when the class is not marked."""
    code: object = getattr(cls, '__horsies_error_code__', None)
    return code if isinstance(code, str) else None


def mark_error_code(cls: type, code: str) -> None:
    """Sets the code of a declared error class. Overwrites a mark of the same class."""
    # SAFETY: `_ErrorCodeMark` declares the one attribute that this function sets on the class.
    marked = cast('type[_ErrorCodeMark]', cls)
    marked.__horsies_error_code__ = code


def signal_name_of(cls: type) -> str | None:
    """The declared name of a signal class, or `None` when the class is not marked."""
    name: object = getattr(cls, '__horsies_signal_name__', None)
    return name if isinstance(name, str) else None


def signal_buffer_limit_of(cls: type) -> int | None:
    """The declared buffer limit of a signal class, or `None` when the class is not marked."""
    limit: object = getattr(cls, '__horsies_signal_buffer_limit__', None)
    return limit if isinstance(limit, int) else None


def mark_signal(cls: type, name: str, buffer_limit: int) -> None:
    """Sets the name and the buffer limit of a signal class. Overwrites a mark of the same class."""
    # SAFETY: `_SignalMark` declares the two attributes that this function sets on the class.
    marked = cast('type[_SignalMark]', cls)
    marked.__horsies_signal_name__ = name
    marked.__horsies_signal_buffer_limit__ = buffer_limit
