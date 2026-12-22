"""The exit times of processes, on the database clock.

A scenario compares the exit of a child process with the times that the engine and the ledger write. Both sides must come
from one clock, so the watch reads the clock of the database before and after each look at the processes.
"""

from __future__ import annotations

import threading
from collections.abc import Iterable
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import TracebackType
from typing import Final, Self

import psycopg

from tests.e2e.scenarios.harness import process_runs

EXIT_POLL: Final = timedelta(milliseconds=10)
"""Time between two looks at the watched processes. A shorter time narrows the interval that holds an exit; the order that
a scenario asserts holds for any value."""


@dataclass(frozen=True)
class StillRuns:
    """The process has not ended: it ran after `ran_after`."""

    ran_after: datetime


@dataclass(frozen=True)
class Exited:
    """The process ended between the two times: it ran after `ran_after`, and it was gone at `gone_by`."""

    ran_after: datetime
    gone_by: datetime


class ExitWatch:
    """Watches processes that run when the `with` block begins, until the block ends. It looks on a thread of its own, so
    a blocking call of the scenario does not stop it. A look that fails raises when the block ends."""

    def __init__(self, url: str, pids: Iterable[int]) -> None:
        self._url = url
        self._pids = frozenset(pids)
        assert self._pids, 'no process to watch'
        self._seen: dict[int, StillRuns | Exited] = {}
        self._ended = threading.Event()
        self._thread = ThreadPoolExecutor(max_workers=1, thread_name_prefix='exit-watch')

    def __enter__(self) -> Self:
        self._connection = psycopg.connect(self._url, autocommit=True)
        now = self._clock()
        gone = sorted(pid for pid in self._pids if not process_runs(pid))
        assert not gone, f'processes {gone} ended before the watch began'
        self._seen = {pid: StillRuns(ran_after=now) for pid in self._pids}
        self._looks: Future[None] = self._thread.submit(self._look_until_ended)
        return self

    def __exit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        self._ended.set()
        self._thread.shutdown(wait=True)
        self._connection.close()
        if error is None:
            self._looks.result()

    def still_running(self) -> list[int]:
        """The watched processes that run now."""
        return sorted(pid for pid in self._pids if process_runs(pid))

    def all_gone_by(self) -> datetime:
        """A time at which every watched process was gone. Read it after the `with` block."""
        gone_by: list[datetime] = []
        for pid, seen in sorted(self._seen.items()):
            match seen:
                case Exited():
                    gone_by.append(seen.gone_by)
                case StillRuns():
                    raise AssertionError(f'process {pid} still ran at {seen.ran_after.isoformat()}')
        return max(gone_by)

    def last_ran_after(self) -> datetime:
        """The latest time after which a watched process was seen running."""
        return max(seen.ran_after for seen in self._seen.values())

    def _look_until_ended(self) -> None:
        while any(isinstance(seen, StillRuns) for seen in self._seen.values()):
            last_look = self._ended.wait(EXIT_POLL.total_seconds())
            self._look()
            if last_look:
                return

    def _look(self) -> None:
        """One look at each process that still ran at the look before."""
        before = self._clock()
        running = {pid: seen for pid, seen in self._seen.items() if isinstance(seen, StillRuns)}
        gone = {pid for pid in running if not process_runs(pid)}
        after = self._clock()
        for pid, seen in running.items():
            if pid in gone:
                self._seen[pid] = Exited(ran_after=seen.ran_after, gone_by=after)
            else:
                self._seen[pid] = StillRuns(ran_after=before)

    def _clock(self) -> datetime:
        row = self._connection.execute('SELECT clock_timestamp()').fetchone()
        assert row is not None
        now = row[0]
        assert isinstance(now, datetime), now
        return now
