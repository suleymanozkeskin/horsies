"""The claim lease of a task child (protocol version 6).

The core keeps the lease on native threads of the child's frame link
(``core.ChildFrameLink``, ``child_main.NativeParentFrames``):

- The link thread reads the socket and records the lease of each run frame
  and of each ``core.ClaimLeaseFrame`` at its receipt: the receipt plus its
  ``remaining_ms``, on the monotonic clock. A task child gets no
  ``core.ClaimLeaseFrame``: the link keeps it.
- The watch thread (``core.ChildFrameLink.start_lease_watch``) reads the
  lease and the runs held every 100 ms. When the lease ended while the child
  holds a run, it writes the cause to the standard error and ends the
  process with ``CLAIM_LEASE_ENDED_EXIT_CODE``. It waits for that line at
  most 100 ms (a full pipe that nobody reads cannot hold the exit), then
  ends the process at once, with no exit handler. A child with no run, a
  lease that is not enforced, and a child that has received no lease yet
  never end there.
- Neither needs the GIL: a body that holds the GIL, for example in a C call,
  delays neither the receipt of a lease nor the watch nor the exit. The exit
  flushes no Python buffer; a log record that a handler already wrote is on
  its stream.

The serve loops count the runs they hold through ``RunCount`` (the link): a
run counts from the moment the serve loop takes its frame until its end is
queued (a shared seat), or until its report is sent (an isolated run).

Time budget: the child exits at most one watch tick (100 ms), plus the
delivery of its lease frame, plus its own exit, after the worker's
fail-closed window ends. When the last beat write was slow, the window ends
only 500 ms (the kill margin of the worker) before the reaper may act, so
the tick, the delivery and the exit must stay under 500 ms.

This module is never the program of a process; ``child_main`` and the
shared children import it under its package name.
"""

from __future__ import annotations

from typing import Final, Protocol

from horsies.core.worker.child_frames import PROTOCOL_NUMBERS

CLAIM_LEASE_ENDED_EXIT_CODE: Final = PROTOCOL_NUMBERS.claim_lease_ended_exit_code
"""The exit code of a child whose claim lease ended while it held a run."""


class RunCount(Protocol):
    """The count of the runs that a task child holds, which the lease watch
    reads (``core.ChildFrameLink``). Safe from any thread."""

    def begin_run(self) -> None:
        """A serve loop took a run."""
        ...

    def end_run(self) -> None:
        """The run of an earlier ``begin_run`` ended. Raises
        ``RuntimeError`` when no run is held: a defect of the serve loop."""
        ...
