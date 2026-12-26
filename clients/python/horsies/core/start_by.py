"""The start bound of a task run on the wire: which attempts it bounds."""

from __future__ import annotations

from typing import assert_never

from horsies._definitions import EveryAttempt, FirstAttempt, StartBy


def bounds_first_attempt_only(start_by: StartBy) -> bool:
    """`True` for `FirstAttempt`, `False` for `EveryAttempt`. Pure."""
    match start_by:
        case FirstAttempt():
            return True
        case EveryAttempt():
            return False
        case _:
            assert_never(start_by)
