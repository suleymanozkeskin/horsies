"""Brackets for the work of horsies on the result of a task.

A shared async child watches its event loop: task code that holds the loop
for too long ends the child (``loop_watchdog``). The work of horsies on a
result, after the body returned, also holds the loop, and it is not task
code. The encode of a result runs it inside ``ExcludedSpans.excluded``, so
the watchdog does not charge that time to the task. Where nothing watches
the loop, ``NO_EXCLUDED_SPANS`` brackets nothing.
"""

from __future__ import annotations

from contextlib import AbstractContextManager, nullcontext
from typing import Final, Protocol


class ExcludedSpans(Protocol):
    """Brackets work of horsies that holds the loop and is not task code."""

    def excluded(self) -> AbstractContextManager[None]:
        """A span of work that no task code runs in: its time is not charged
        against the block limit of the loop. Run it on the loop thread, with
        no ``await`` inside. Spans do not nest."""
        ...


class NoExcludedSpans:
    """No watchdog watches the run: a span charges nothing and measures
    nothing. A task child other than a shared async child has no event
    loop to watch."""

    def excluded(self) -> AbstractContextManager[None]:
        """A span that does nothing."""
        return nullcontext()


NO_EXCLUDED_SPANS: Final = NoExcludedSpans()
"""The spans of a run that no loop watchdog watches."""
