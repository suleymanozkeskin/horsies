"""The text that a stored end holds for an exception that a body raised."""

from __future__ import annotations

from typing import Any, cast

from pydantic import ValidationError


def exception_message(exc: BaseException) -> str:
    """The message of the exception as the stored end holds it.

    A pydantic `ValidationError` names its model, the field of each problem and the rule it broke; it never holds the
    refused value (the value may be a secret and its size has no bound). Any other exception gives its own `str`: its
    text is the author's own words.
    """
    if not isinstance(exc, ValidationError):
        return str(exc)
    problems = cast(
        'list[dict[str, Any]]', exc.errors(include_url=False, include_context=False, include_input=False)
    )
    places = '; '.join(
        f'{".".join(str(part) for part in cast("list[object]", p["loc"])) or "<root>"}: {p["msg"]}' for p in problems
    )
    return f'{exc.title} validation failed: {places}'


def exception_end_text(exc: BaseException) -> str:
    """The `Type: message` text of the stored end of a task body that raised `exc`."""
    return f'{type(exc).__name__}: {exception_message(exc)}'
