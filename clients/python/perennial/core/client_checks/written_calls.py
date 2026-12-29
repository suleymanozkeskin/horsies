"""The arguments and the text of a call as the program writes it."""

from __future__ import annotations

import ast
from typing import Final

_WRITTEN_ARGUMENT_MAXIMUM: Final = 80
"""Engine tuning: the characters of an argument that a detail shows. A larger number makes the line of the report longer;
the place of the problem names the call in any case."""


def argument_of(call: ast.Call, position: int, name: str) -> ast.expr | None:
    """The argument of the parameter `name`, which is at `position` (from 0) after `self`. `None` when the call does not
    write it at a known place (`*args`, `**options`)."""
    before = call.args[: position + 1]
    if len(before) > position and not any(isinstance(argument, ast.Starred) for argument in before):
        return before[position]
    return next((keyword.value for keyword in call.keywords if keyword.arg == name), None)


def written_call(call: ast.Call, argument: ast.expr | None) -> str:
    """The call with the one argument that names its target: `ctx.run_step(picked)`."""
    text = '...' if argument is None else ast.unparse(argument)
    shown = text if len(text) <= _WRITTEN_ARGUMENT_MAXIMUM else f'{text[:_WRITTEN_ARGUMENT_MAXIMUM]}...'
    return f'{ast.unparse(call.func)}({shown})'
