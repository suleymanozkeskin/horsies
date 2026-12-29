"""The start bound of a task run on the wire: which attempts it bounds."""

from __future__ import annotations

from typing import TYPE_CHECKING, assert_never

if TYPE_CHECKING:
    from perennial._definitions import StartBy


def bounds_first_attempt_only(start_by: StartBy) -> bool:
    """`True` for `FirstAttempt`, `False` for `EveryAttempt`. Pure."""
    from perennial._definitions import EveryAttempt, FirstAttempt

    match start_by:
        case FirstAttempt():
            return True
        case EveryAttempt():
            return False
        case _:
            assert_never(start_by)
