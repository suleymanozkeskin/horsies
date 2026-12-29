"""The marks that Perennial sets on classes of the author: the code of a declared error, and the name, the buffer limit
and the match key rule of a signal. A mark is a class attribute, so a subclass of a marked class reads the mark of its base. One reader
and one writer per mark live here; no other module names the attributes."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, Protocol, cast, final

from perennial._sites import SourceSite


class _ErrorCodeMark(Protocol):
    __perennial_error_code__: str


class _ErrorCodeAsSet(Protocol):
    __perennial_error_code__: object


type MatchKeyRule = Literal['NOT_TAKEN', 'REQUIRED']
"""Whether the sends and the waits of a signal give a match key, as the core reads it (`perennial.MatchKey`)."""


class _SignalMark(Protocol):
    __perennial_signal_name__: str
    __perennial_signal_buffer_limit__: int
    __perennial_signal_match_key__: MatchKeyRule
    __perennial_signal_site__: object


@final
@dataclass(frozen=True, slots=True)
class ErrorCodeMark:
    """The error-code mark of a class with its value as the author set it: text, or a value of another type that the
    check of the definitions refuses (`ERROR_CODE_TEXT_INVALID`)."""

    value: object


def error_code_mark_of(cls: type) -> ErrorCodeMark | None:
    """The error-code mark of `cls`, or `None` when the class is not marked."""
    if not hasattr(cls, '__perennial_error_code__'):
        return None
    # SAFETY: the `hasattr` above proves the attribute; `_ErrorCodeAsSet` declares it as the value that the author set.
    marked = cast('type[_ErrorCodeAsSet]', cls)
    return ErrorCodeMark(marked.__perennial_error_code__)


def error_code_of(cls: type) -> str | None:
    """The code of a declared error class, or `None` when the class is not marked."""
    code: object = getattr(cls, '__perennial_error_code__', None)
    return code if isinstance(code, str) else None


def mark_error_code(cls: type, code: str) -> None:
    """Sets the code of a declared error class. Overwrites a mark of the same class."""
    # SAFETY: `_ErrorCodeMark` declares the one attribute that this function sets on the class.
    marked = cast('type[_ErrorCodeMark]', cls)
    marked.__perennial_error_code__ = code


def signal_name_of(cls: type) -> str | None:
    """The declared name of a signal class, or `None` when the class is not marked."""
    name: object = getattr(cls, '__perennial_signal_name__', None)
    return name if isinstance(name, str) else None


def signal_buffer_limit_of(cls: type) -> int | None:
    """The declared buffer limit of a signal class, or `None` when the class is not marked."""
    limit: object = getattr(cls, '__perennial_signal_buffer_limit__', None)
    return limit if isinstance(limit, int) else None


def signal_match_key_rule_of(cls: type) -> MatchKeyRule:
    """The declared match key rule of a signal class. `mark_signal` sets it with the name, so each class that has a name
    has it."""
    # SAFETY: the caller got the declared name of `cls`, and `mark_signal` sets the two marks together.
    return cast('type[_SignalMark]', cls).__perennial_signal_match_key__


def signal_site_of(cls: type) -> SourceSite | None:
    """The captured definition site of a signal class, or `None` when no site was captured."""
    site: Any = getattr(cls, '__perennial_signal_site__', None)
    if not isinstance(site, tuple):
        return None
    # SAFETY: a captured signal site is a `SourceSite`: a three-item tuple of file text, line and column.
    values = cast('tuple[object, ...]', site)
    if len(values) != 3:
        return None
    file, line, column = values
    if isinstance(file, str) and isinstance(line, int) and isinstance(column, int):
        return file, line, column
    return None


def mark_signal(
    cls: type, name: str, buffer_limit: int, match_key: MatchKeyRule, site: SourceSite | None = None
) -> None:
    """Sets the name, the buffer limit, the match key rule and the source site of a signal class. Overwrites a mark of the
    same class."""
    # SAFETY: `_SignalMark` declares the attributes that this function sets on the class.
    marked = cast('type[_SignalMark]', cls)
    marked.__perennial_signal_name__ = name
    marked.__perennial_signal_buffer_limit__ = buffer_limit
    marked.__perennial_signal_match_key__ = match_key
    marked.__perennial_signal_site__ = site
