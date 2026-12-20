"""The closed set of deadline scopes and their wire spelling."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

from typing import TYPE_CHECKING, cast

from horsies._reasons import HorsiesDefect

if TYPE_CHECKING:
    from horsies._definitions import Deadline


def deadline_first_attempt_only(deadline: Deadline, subject: str) -> bool:
    """`True` for `FIRST_ATTEMPT`, `False` for `EVERY_ATTEMPT`; any other scope is a defect. Effects: none."""
    # SAFETY: `_scope` is typed as the two scopes; the cast to `str` lets the last branch refuse any other text.
    scope = cast('str', deadline._scope)
    if scope == 'FIRST_ATTEMPT':
        return True
    if scope == 'EVERY_ATTEMPT':
        return False
    raise HorsiesDefect(subject, f'the deadline has the scope {scope!r}, which this client does not know')
