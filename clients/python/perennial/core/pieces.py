"""Work on a value that can hold very many others, done in pieces.

The encode and the read of a value run on the event loop of a body. In one step they would hold the loop for as long as the
value is large: the other runs of the process stand still, and after 5 s the loop counts as blocked and its process is killed.
So the walk over a value pauses after a few milliseconds (`WalkWork`), and the drivers here run it to its end."""

from __future__ import annotations

import asyncio
from collections.abc import Generator
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    import perennial._core as _core

type Pieces[T] = Generator[None, None, T]
"""Work on a value that pauses at each `yield`, and returns a `T`."""


def at_once[T](pieces: Pieces[T], returned: _core.CoreAttempt | None) -> T:
    """Runs `pieces` to their end on this thread. `returned`: see `_tell_progress`."""
    while True:
        try:
            next(pieces)
        except StopIteration as end:
            # SAFETY: a `StopIteration` holds the value that the generator returned, and `Pieces` names its type.
            return cast('T', end.value)
        _tell_progress(returned)


async def in_turns[T](pieces: Pieces[T], returned: _core.CoreAttempt | None) -> T:
    """`at_once` on an event loop: at each pause the loop turns, so the other runs of the process go on."""
    while True:
        try:
            next(pieces)
        except StopIteration as end:
            # SAFETY: a `StopIteration` holds the value that the generator returned, and `Pieces` names its type.
            return cast('T', end.value)
        _tell_progress(returned)
        await asyncio.sleep(0)


def _tell_progress(returned: _core.CoreAttempt | None) -> None:
    """Counts one piece for the core. `returned` is the attempt whose body returned: it must show progress until its end is
    written. `None`: the work is before the return of a body, or it is a part of a wake-up, which has a bound of its own. A stop
    of the run changes nothing here: the core drops what the work gives."""
    if returned is not None:
        returned.end_path_step()
