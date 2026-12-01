"""A count of the runs that a task child holds, for tests of the serve
loops that run without the core's frame link (``claim_lease.RunCount``)."""

from __future__ import annotations

import threading


class CountedRuns:
    """Counts ``begin_run`` and ``end_run`` in ``held``. Safe between
    threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._held = 0

    def begin_run(self) -> None:
        with self._lock:
            self._held += 1

    def end_run(self) -> None:
        with self._lock:
            if self._held == 0:
                raise RuntimeError('a run ended while no run is held')
            self._held -= 1

    @property
    def held(self) -> int:
        with self._lock:
            return self._held
