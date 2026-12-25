"""The rule for the name of a member of `wait_first`. The check scan and the call itself both read it here."""

from __future__ import annotations

import re
from typing import Final

_IDENTIFIER: Final = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')


def is_wait_member_identifier(name: str) -> bool:
    """Whether `name` starts with an ASCII letter or `_` and goes on with ASCII letters, digits or `_`. Pure."""
    return _IDENTIFIER.fullmatch(name) is not None
