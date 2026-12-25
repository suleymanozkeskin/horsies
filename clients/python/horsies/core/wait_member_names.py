"""The rules for the members of `wait_first`: their count and their names. The check scan and the call read them here."""

from __future__ import annotations

import re
from typing import Final

WAIT_MEMBERS_MINIMUM: Final = 2
WAIT_MEMBERS_MAXIMUM: Final = 8
"""One overload of the public signature stands for each count from the minimum to the maximum."""

_IDENTIFIER: Final = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')


def is_wait_member_identifier(name: str) -> bool:
    """Whether `name` starts with an ASCII letter or `_` and goes on with ASCII letters, digits or `_`. Pure."""
    return _IDENTIFIER.fullmatch(name) is not None
