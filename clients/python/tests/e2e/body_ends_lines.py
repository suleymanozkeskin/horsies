"""The lines that the bodies of a case write, and the bodies that a set of lines tells of.

A body writes a line at its start, every 50 ms while it runs, at its end, and when something reaches it: a stop request, a
cancel, a refusal. The work that a body leaves writes on in the name of its body. All bodies of a run write to one file."""

from __future__ import annotations

import asyncio
import contextlib
import os
import time
from collections.abc import Callable, Generator, Iterable
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Final, final

BETWEEN_TWO_LINES: Final[float] = 0.05
"""Seconds. Engine tuning: the shortest overlap of two bodies that the lines show. More lines cost only the disk."""
FILE_OF_LINES: Final[str] = '.lines'


class Mark(Enum):
    """What a body does, or what reaches it, when it writes a line."""

    STARTS = 'starts'
    RUNS = 'runs'
    REQUEST = 'request'
    """It reads a stop request for the first time."""
    CANCEL = 'cancel'
    """A cancel, or the signal of a suspend, is raised in its code."""
    REFUSED = 'refused'
    """A statement that it sends after its stop is refused."""
    RETURNS = 'returns'
    """It returns or raises while work that it started goes on. Each later line comes from that work."""
    ENDS = 'ends'
    """The body has ended, and so has the work that it left."""


@dataclass(frozen=True)
class Line:
    """One line: the case, its run, the number of the attempt or of the wake-up, the process, the time and the mark.
    `beside`, in the first line of a body: the processes of earlier bodies of its run that lived at that moment."""

    case: str
    run: str
    number: int
    pid: int
    at: float
    mark: Mark
    beside: tuple[int, ...] = ()

    def __str__(self) -> str:
        beside = ','.join(map(str, self.beside)) or '-'
        return f'{self.case} {self.run} {self.number} {self.pid} {self.at:.6f} {self.mark.value} {beside}'

    @staticmethod
    def parse(text: str) -> Line:
        case, run, number, pid, at, mark, beside = text.split(' ')
        return Line(
            case=case,
            run=run,
            number=int(number),
            pid=int(pid),
            at=float(at),
            mark=Mark(mark),
            beside=() if beside == '-' else tuple(map(int, beside.split(','))),
        )


def lines_of(path: Path) -> list[Line]:
    """The whole lines of the file at this moment, none for a file that no body made yet."""
    if not path.exists():
        return []
    whole, _, _ = path.read_text(encoding='utf-8').rpartition('\n')
    return [Line.parse(text) for text in whole.splitlines()]


def lives(pid: int) -> bool:
    """Whether the process lives. One that ended counts as living until its worker has seen that end."""
    try:
        os.kill(pid, 0)
    except ProcessLookupError:  # kein-slop: ignore[no-swallowed-failure] -- the error is the answer: there is no such process
        return False
    return True


def _no_stop() -> bool:
    """The stop request of a body that has none to read."""
    return False


@final
class LineWriter:
    """Writes the lines of one body, and of the work that it leaves, into the file of its run."""

    __slots__ = ('_case', '_run', '_number', '_path', '_stop_is_requested', '_stopped_at')

    def __init__(
        self, path: Path, *, case: str, run: str, number: int, stop_is_requested: Callable[[], bool] = _no_stop
    ) -> None:
        self._path = path
        self._case = case
        self._run = run
        self._number = number
        self._stop_is_requested = stop_is_requested
        self._stopped_at: list[float] = []

    @staticmethod
    def of_the_next_body(path: Path, *, case: str, run: str) -> LineWriter:
        """The writer of a body that has no number of its own: it is one more than the bodies that wrote their start."""
        started = sum(1 for line in lines_of(path) if line.mark is Mark.STARTS)
        return LineWriter(path, case=case, run=run, number=started + 1)

    @property
    def number(self) -> int:
        return self._number

    def write(self, mark: Mark, *, beside: tuple[int, ...] = ()) -> None:
        line = Line(self._case, self._run, self._number, os.getpid(), time.time(), mark, beside)
        with self._path.open('a', encoding='utf-8') as file:
            file.write(f'{line}\n')

    def starts(self) -> None:
        """Writes the first line. The body looks itself which processes of earlier bodies live: they live at its start, and not
        only at some look of the suite before it."""
        earlier = {line.pid for line in lines_of(self._path) if line.run == self._run}
        self.write(Mark.STARTS, beside=tuple(pid for pid in sorted(earlier) if lives(pid)))

    def is_stopped(self, mark: Mark) -> None:
        """Writes what stopped the body: a request, a cancel or a refusal."""
        self._stopped_at.append(time.monotonic())
        self.write(mark)

    def runs(self) -> None:
        # The first stop is the one that a body can read. After a cancel it asks no more.
        if not self._stopped_at and self._stop_is_requested():
            self.is_stopped(Mark.REQUEST)
        self.write(Mark.RUNS)

    def _went_on_for(self, seconds: float) -> bool:
        """Whether the body went on for `seconds` after its last stop."""
        return bool(self._stopped_at) and time.monotonic() - self._stopped_at[-1] >= seconds

    @contextlib.contextmanager
    def until_the_end(self) -> Generator[None]:
        """Writes the end of the body when the block ends, however it ends."""
        try:
            yield
        finally:
            self.write(Mark.ENDS)

    async def run_for(self, seconds: float) -> None:
        """Runs for `seconds`. A cancel ends it."""
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            try:
                await asyncio.sleep(BETWEEN_TWO_LINES)
            except asyncio.CancelledError:
                self.is_stopped(Mark.CANCEL)
                raise
            self.runs()

    async def run_on_for(self, seconds: float) -> None:
        """Runs for `seconds`, whatever cancels come."""
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            await self._run_on()

    async def run_on_after_its_stop(self, seconds: float, *, at_most: float) -> None:
        """Runs until `seconds` after its last stop, whatever stops come. With no stop it runs for `at_most`."""
        until = time.monotonic() + at_most
        while time.monotonic() < until and not self._went_on_for(seconds):
            await self._run_on()

    async def _run_on(self) -> None:
        try:
            await asyncio.sleep(BETWEEN_TWO_LINES)
        except asyncio.CancelledError:  # kein-slop: ignore[no-swallowed-failure] -- the body of the case ignores every cancel: the suite checks what ends it
            self.is_stopped(Mark.CANCEL)
            return
        self.runs()

    def block_for(self, seconds: float) -> None:
        """Runs for `seconds` on the thread of the caller."""
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            time.sleep(BETWEEN_TWO_LINES)
            self.runs()

    def block_after_its_stop(self, seconds: float, *, at_most: float) -> None:
        """`run_on_after_its_stop` on the thread of the caller."""
        until = time.monotonic() + at_most
        while time.monotonic() < until and not self._went_on_for(seconds):
            time.sleep(BETWEEN_TWO_LINES)
            self.runs()


@dataclass(frozen=True, repr=False)
class Body:
    """One body, with its lines in the order of their times."""

    lines: tuple[Line, ...]

    @property
    def case(self) -> str:
        return self.lines[0].case

    @property
    def run(self) -> str:
        return self.lines[0].run

    @property
    def number(self) -> int:
        return self.lines[0].number

    @property
    def pid(self) -> int:
        return self.lines[0].pid

    @property
    def started_at(self) -> float:
        return self.lines[0].at

    @property
    def last_line_at(self) -> float:
        return self.lines[-1].at

    @property
    def beside(self) -> tuple[int, ...]:
        return self.lines[0].beside

    @property
    def wrote_its_end(self) -> bool:
        return bool(self.times_of(Mark.ENDS))

    def times_of(self, *marks: Mark) -> tuple[float, ...]:
        """The times of the lines with one of `marks`, in order."""
        return tuple(line.at for line in self.lines if line.mark in marks)

    def __repr__(self) -> str:
        """Without the lines: a body has up to some hundred of them."""
        return f'body {self.number} of {self.run} in process {self.pid}'


def bodies_of(lines: Iterable[Line]) -> list[Body]:
    """The bodies that wrote `lines`, in the order of their starts. A body is one attempt, or one wake-up, in one process: a
    second start of it raises an `AssertionError`."""
    by_body: dict[tuple[str, int, int], list[Line]] = {}
    for line in lines:
        own = by_body.setdefault((line.run, line.number, line.pid), [])
        starts_again = line.mark is Mark.STARTS and any(earlier.mark is Mark.STARTS for earlier in own)
        assert not starts_again, f'body {line.number} of {line.run} started twice in process {line.pid}'
        own.append(line)
    bodies = [Body(lines=tuple(sorted(own, key=lambda line: line.at))) for own in by_body.values()]
    for body in bodies:
        assert body.lines[0].mark is Mark.STARTS, f'{body} wrote a line before its start'
    return sorted(bodies, key=lambda body: body.started_at)


@final
class LineReader:
    """Reads the files of a folder again and again, and each line once."""

    __slots__ = ('_folder', '_read', '_by_run')

    def __init__(self, folder: Path) -> None:
        self._folder = folder
        self._read: dict[Path, int] = {}
        self._by_run: dict[str, list[Line]] = {}

    def _look(self) -> None:
        for path in self._folder.glob(f'*{FILE_OF_LINES}'):
            with path.open('rb') as file:
                _ = file.seek(self._read.get(path, 0))
                whole, end, _ = file.read().rpartition(b'\n')
            self._read[path] = self._read.get(path, 0) + len(whole) + len(end)
            for text in whole.decode('utf-8').splitlines():
                line = Line.parse(text)
                self._by_run.setdefault(line.run, []).append(line)

    def bodies(self) -> list[Body]:
        """All bodies of the folder, in the order of their starts."""
        self._look()
        return bodies_of(line for own in self._by_run.values() for line in own)

    def bodies_of_run(self, run: str) -> list[Body]:
        """The bodies of one run, in the order of their starts."""
        self._look()
        return bodies_of(self._by_run.get(run, ()))

    def starts_in(self, pid: int) -> list[Line]:
        """The first lines of all bodies of one process."""
        self._look()
        return [line for own in self._by_run.values() for line in own if line.pid == pid and line.mark is Mark.STARTS]
