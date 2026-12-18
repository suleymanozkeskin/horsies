"""The marks that horsies sets on classes of the author: the code of a declared error and the name and buffer limit
of a signal. A mark is a class attribute, so a subclass of a marked class reads the mark of its base. One reader
and one writer per mark live here; no other module names the attributes."""

from __future__ import annotations

from typing import Protocol, cast


class _ErrorCodeMark(Protocol):
    __horsies_error_code__: str


class _SignalMark(Protocol):
    __horsies_signal_name__: str
    __horsies_signal_buffer_limit__: int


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
