"""The text that a stored end holds for an exception that a body raised."""

from __future__ import annotations

from horsies.core.codec import is_model_refusal, loaded_models, model_problems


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
