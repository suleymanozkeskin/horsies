"""The `give_up_after` bounds of tests whose calls get no answer: each is the shortest that still shows the case. The core
reads the bound only after a try failed, so a slow call that gets its answer does not meet it."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

CLOSED_PORT_GIVE_UP: Final[timedelta] = timedelta(milliseconds=100)
"""For a handle whose database URL names a port with no listener. Each try is refused at once, so the first refusal comes
long before this bound; the bound only ends the retries."""

LOST_REPLY_GIVE_UP: Final[timedelta] = timedelta(milliseconds=300)
"""For a handle on a real database that loses every reply of a call, or whose connection is cut. A call that loses every
reply commits at its first try and ends when the bound passes."""

REPAIR_GIVE_UP: Final[timedelta] = timedelta(seconds=1)
"""For a runtime that also repairs a reply that is lost once: the repair runs only when the first try ends inside the
bound, so a slow machine needs more time here."""
