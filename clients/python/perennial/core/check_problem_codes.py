"""The check problem code of a text that the core gives."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Final

from perennial._reasons import CheckProblemCode, PerennialDefect

_CODES: Final[Mapping[str, CheckProblemCode]] = MappingProxyType({code.value: code for code in CheckProblemCode})


def check_problem_code_of(text: str) -> CheckProblemCode:
    """The code whose text is `text`. The core also has codes that only the check of another client gives; such a code in
    an answer to this client is a `PerennialDefect`."""
    code = _CODES.get(text)
    if code is None:
        raise PerennialDefect('check problem', f'the core gave the problem code {text!r}, which this client does not list')
    return code
