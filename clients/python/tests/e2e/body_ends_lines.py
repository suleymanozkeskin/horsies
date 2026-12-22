"""The lines that the bodies of a case write, and the check that every case makes: no body starts beside one that still runs.

A body writes a line at its start, every 50 ms while it runs, and at its end. All bodies of a case write to one file."""

from __future__ import annotations

import asyncio
import contextlib
import os
import time
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Final, final

BETWEEN_TWO_LINES: Final[float] = 0.05
"""Seconds. Engine tuning: the shortest overlap of two bodies that the lines show. More lines cost only the disk."""


class Mark(Enum):
    """What a body does when it writes a line."""

    STARTS = 'starts'
    RUNS = 'runs'
    ENDS = 'ends'


@dataclass(frozen=True)
class Line:
    """One line: the case, its run, the number of the attempt or of the wake-up, the process, the time and the mark."""

    case: str
    run: str
    number: int
    pid: int
    at: float
    mark: Mark

    def __str__(self) -> str:
        return f'{self.case} {self.run} {self.number} {self.pid} {self.at:.6f} {self.mark.value}'

    @staticmethod
    def parse(text: str) -> Line:
        case, run, number, pid, at, mark = text.split(' ')
        return Line(case=case, run=run, number=int(number), pid=int(pid), at=float(at), mark=Mark(mark))


def lines_of(path: Path) -> list[Line]:
    """The whole lines of the file at this moment, none for a file that no body made yet."""
    if not path.exists():
        return []
    whole, _, _ = path.read_text(encoding='utf-8').rpartition('\n')
    return [Line.parse(text) for text in whole.splitlines()]


@final
class LineWriter:
    """Writes the lines of one body into the file of its case."""

    __slots__ = ('_case', '_run', '_number', '_path')

    def __init__(self, path: Path, *, case: str, run: str, number: int) -> None:
        self._path = path
        self._case = case
        self._run = run
        self._number = number

    @staticmethod
    def of_the_next_body(path: Path, *, case: str, run: str) -> LineWriter:
        """The writer of a body that has no number of its own: it is one more than the bodies that wrote their start."""
        started = sum(1 for line in lines_of(path) if line.mark is Mark.STARTS)
        return LineWriter(path, case=case, run=run, number=started + 1)

    @property
    def number(self) -> int:
        return self._number

    def write(self, mark: Mark) -> None:
        line = Line(self._case, self._run, self._number, os.getpid(), time.time(), mark)
        with self._path.open('a', encoding='utf-8') as file:
            file.write(f'{line}\n')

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
            await asyncio.sleep(BETWEEN_TWO_LINES)
            self.write(Mark.RUNS)

    async def run_on_for(self, seconds: float) -> None:
        """Runs for `seconds`, whatever cancels come."""
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            try:
                await asyncio.sleep(BETWEEN_TWO_LINES)
            except asyncio.CancelledError:  # kein-slop: ignore[no-swallowed-failure] -- the body of the case ignores every cancel: the suite checks what ends it
                continue
            self.write(Mark.RUNS)

    def block_for(self, seconds: float) -> None:
        """Runs for `seconds` on the thread of the caller."""
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            time.sleep(BETWEEN_TWO_LINES)
            self.write(Mark.RUNS)


@dataclass(frozen=True)
class LivesOn:
    """The process still lived when the watch ended."""


@dataclass(frozen=True)
class Gone:
    """The process ended. `last_seen_at`: a time at which it still lived."""

    last_seen_at: float


type ProcessLife = LivesOn | Gone


@dataclass(frozen=True)
class Body:
    """One body: what its lines say together."""

    run: str
    number: int
    pid: int
    started_at: float
    last_line_at: float
    wrote_its_end: bool

    def __str__(self) -> str:
        return f'body {self.number} of {self.run} in process {self.pid}'

    def runs_at(self, at: float, lives: Mapping[int, ProcessLife]) -> bool:
        """Whether the body runs at the time `at`. It runs up to its last line. One that did not write its end runs as long
        as its process lives: it can be held where it writes no line."""
        if self.last_line_at > at:
            return True
        if self.wrote_its_end:
            return False
        match lives[self.pid]:
            case LivesOn():
                return True
            case Gone(last_seen_at=seen):
                return seen > at


def bodies_of(lines: Iterable[Line]) -> list[Body]:
    """The bodies that wrote `lines`, in the order of their starts."""
    by_body: dict[tuple[str, int, int], list[Line]] = {}
    for line in lines:
        by_body.setdefault((line.run, line.number, line.pid), []).append(line)
    bodies = [
        Body(
            run=run,
            number=number,
            pid=pid,
            started_at=min(line.at for line in own),
            last_line_at=max(line.at for line in own),
            wrote_its_end=any(line.mark is Mark.ENDS for line in own),
        )
        for (run, number, pid), own in by_body.items()
    ]
    return sorted(bodies, key=lambda body: body.started_at)


@dataclass(frozen=True)
class SideBySide:
    """The body `later` started while the body `earlier` still ran."""

    earlier: Body
    later: Body

    def __str__(self) -> str:
        beside = self.earlier.last_line_at - self.later.started_at
        how = (
            f'wrote lines for {beside:.2f} s after that'
            if beside > 0
            else 'wrote no end, and its process still lived'
        )
        return f'{self.later} started beside {self.earlier}, which {how}'


def side_by_side_in_a_run(bodies: Sequence[Body], lives: Mapping[int, ProcessLife]) -> list[SideBySide]:
    """The bodies of one run that ran at the same time. `lives` knows the process of each body. Pure."""
    return _side_by_side(bodies, lives, lambda earlier, later: earlier.run == later.run)


def side_by_side_in_a_process(bodies: Sequence[Body], lives: Mapping[int, ProcessLife]) -> list[SideBySide]:
    """The bodies that ran at the same time in one process, whose child has one seat. `lives` knows the process of each body.
    Pure."""
    return _side_by_side(bodies, lives, lambda earlier, later: earlier.pid == later.pid)


def _side_by_side(
    bodies: Sequence[Body], lives: Mapping[int, ProcessLife], belong_together: Callable[[Body, Body], bool]
) -> list[SideBySide]:
    in_order = sorted(bodies, key=lambda body: body.started_at)
    return [
        SideBySide(earlier=earlier, later=later)
        for index, later in enumerate(in_order)
        for earlier in in_order[:index]
        if belong_together(earlier, later) and earlier.runs_at(later.started_at, lives)
    ]
