"""The bound of `app.with_give_up_after`, checked before the client of the core takes it."""
from __future__ import annotations

from datetime import timedelta

from perennial._reasons import PerennialDefect
from perennial.core.compile import give_up_after_problem, td_us


def give_up_micros(give_up_after: timedelta) -> int:
    """The bound in whole microseconds. A negative bound, or one above what the core stores, is a defect."""
    problem = give_up_after_problem(give_up_after)
    if problem is not None:
        raise PerennialDefect('app.with_give_up_after', problem.detail)
    return td_us(give_up_after)
