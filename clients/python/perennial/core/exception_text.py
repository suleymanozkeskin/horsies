"""The texts of an exception that code of the app raised: the text of the stored end, and the report of a log."""

from __future__ import annotations

import textwrap
import traceback
from typing import Final, cast

from perennial._sites import traceback_from_the_app
from perennial.core.codec import is_model_refusal, loaded_models, model_problems


def exception_message(exc: BaseException) -> str:
    """The message of the exception as the stored end holds it.

    A pydantic `ValidationError` names the field of each problem and the rule it broke; it holds no part of the refused value
    (the value may be a secret and its size has no bound). Any other exception gives its own `str`: its text is the
    author's own words. When its `__str__` raises, the text says so, and the end keeps the type of the exception.
    """
    if isinstance(exc, ValueError) and is_model_refusal(exc):
        return f'validation failed: {model_problems(exc, loaded_models(exc), None)}'
    try:
        return str(exc)
    except Exception as unreadable:
        return f'<exception __str__ failed: {type(unreadable).__name__}>'


def exception_end_text(exc: BaseException) -> str:
    """The `Type: message` text of the stored end of a task body that raised `exc`."""
    return f'{type(exc).__name__}: {exception_message(exc)}'


_MAX_GROUP_DEPTH: Final[int] = 10
"""The deepest exception group whose members a report shows: `max_group_depth` of `traceback.TracebackException`."""

_CAUSED: Final[str] = '\nThe above exception was the direct cause of the following exception:\n\n'
_WHILE_HANDLED: Final[str] = '\nDuring handling of the above exception, another exception occurred:\n\n'


def exception_report(error: BaseException) -> str:
    """The traceback of `error` with the exceptions that led to it and the members of an exception group, as Python prints
    them, for a log. The frames of Perennial above the first frame of the app are left out. A pydantic `ValidationError`
    gives the text of `exception_message`, so the report holds no refused value. Reads the source files of the frames."""
    return _report(error, depth=0).rstrip('\n')


def _report(error: BaseException, *, depth: int) -> str:
    parts: list[str] = []
    seen: set[int] = set()
    current: BaseException | None = error
    link = ''
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        parts.append(_report_of_one(current, depth=depth) + link)
        if current.__cause__ is not None:
            current, link = current.__cause__, _CAUSED
        elif current.__suppress_context__:
            current = None
        else:
            current, link = current.__context__, _WHILE_HANDLED
    return ''.join(reversed(parts))


def _report_of_one(error: BaseException, *, depth: int) -> str:
    trace = traceback_from_the_app(error)
    frames = '' if trace is None else 'Traceback (most recent call last):\n' + ''.join(traceback.format_tb(trace))
    own = frames + _last_lines(error)
    if not isinstance(error, BaseExceptionGroup):
        return own
    # SAFETY: the `isinstance` above does not name the class of the members; each member of a group is an exception.
    members = cast('BaseExceptionGroup[BaseException]', error).exceptions
    if depth == _MAX_GROUP_DEPTH:
        return f'{own}  ({len(members)} exceptions of this group are not shown)\n'
    shown = [
        f'  --- exception {number} of {len(members)} ---\n' + textwrap.indent(_report(member, depth=depth + 1), '  ')
        for number, member in enumerate(members, 1)
    ]
    return own + ''.join(shown)


def _last_lines(error: BaseException) -> str:
    if isinstance(error, ValueError) and is_model_refusal(error):
        return exception_end_text(error) + '\n'
    return ''.join(traceback.format_exception_only(error))
