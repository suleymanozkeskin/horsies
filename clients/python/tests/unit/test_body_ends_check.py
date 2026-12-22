"""The check of the live suite on how a body ends: it finds two bodies that ran at the same time, and each case of the shared
list has a program."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Final

import pytest

from tests.e2e.body_ends_cases import Case, cases_of_this_client
from tests.e2e.body_ends_lines import (
    Gone,
    Line,
    LineWriter,
    LivesOn,
    Mark,
    ProcessLife,
    bodies_of,
    lines_of,
    side_by_side_in_a_process,
    side_by_side_in_a_run,
)
from tests.e2e.body_ends_programs import program_of

ONE_PROCESS: Final[int] = 100
ANOTHER_PROCESS: Final[int] = 200
BOTH_LIVE_ON: Final[Mapping[int, ProcessLife]] = {ONE_PROCESS: LivesOn(), ANOTHER_PROCESS: LivesOn()}


def _body(number: int, *, pid: int, at: tuple[float, ...], ends: bool = True, run: str = 'run') -> list[Line]:
    """The lines of one body: one for each time, the first one its start, the last one its end when `ends`."""
    marks = [Mark.STARTS, *[Mark.RUNS] * (len(at) - 1)]
    if ends:
        marks[-1] = Mark.ENDS
    return [Line(case='case', run=run, number=number, pid=pid, at=time, mark=mark) for time, mark in zip(at, marks, strict=True)]


@pytest.mark.parametrize('pid_of_the_later', [ONE_PROCESS, ANOTHER_PROCESS], ids=['same process', 'another process'])
def test_a_later_body_that_starts_before_the_last_line_of_an_earlier_one_is_found(pid_of_the_later: int) -> None:
    lines = [*_body(1, pid=ONE_PROCESS, at=(0.0, 1.0, 3.0)), *_body(2, pid=pid_of_the_later, at=(2.0, 4.0))]
    (found,) = side_by_side_in_a_run(bodies_of(lines), BOTH_LIVE_ON)
    assert (found.earlier.number, found.later.number) == (1, 2)
    assert str(found).endswith(f'started beside body 1 of run in process {ONE_PROCESS}, which wrote lines for 1.00 s after that')


def test_bodies_one_after_the_other_are_no_finding() -> None:
    lines = [*_body(1, pid=ONE_PROCESS, at=(0.0, 1.0)), *_body(2, pid=ONE_PROCESS, at=(1.0, 2.0)), *_body(3, pid=ANOTHER_PROCESS, at=(2.5, 3.0))]
    bodies = bodies_of(lines)
    assert side_by_side_in_a_run(bodies, BOTH_LIVE_ON) == []
    assert side_by_side_in_a_process(bodies, BOTH_LIVE_ON) == []


def test_a_body_with_no_end_ended_with_its_process() -> None:
    lines = [*_body(1, pid=ONE_PROCESS, at=(0.0, 1.0), ends=False), *_body(2, pid=ANOTHER_PROCESS, at=(2.0, 3.0))]
    assert side_by_side_in_a_run(bodies_of(lines), {ONE_PROCESS: Gone(last_seen_at=1.5), ANOTHER_PROCESS: LivesOn()}) == []


@pytest.mark.parametrize('life', [LivesOn(), Gone(last_seen_at=2.5)], ids=['lives on', 'ended later'])
def test_a_body_with_no_end_still_runs_while_its_process_lives(life: ProcessLife) -> None:
    lines = [*_body(1, pid=ONE_PROCESS, at=(0.0, 1.0), ends=False), *_body(2, pid=ANOTHER_PROCESS, at=(2.0, 3.0))]
    (found,) = side_by_side_in_a_run(bodies_of(lines), {ONE_PROCESS: life, ANOTHER_PROCESS: LivesOn()})
    assert str(found).endswith('which wrote no end, and its process still lived')


def test_every_earlier_body_of_a_run_counts_and_not_only_the_last_one() -> None:
    lines = [
        *_body(1, pid=ONE_PROCESS, at=(0.0, 5.0)),
        *_body(2, pid=ANOTHER_PROCESS, at=(1.0, 2.0)),
        *_body(3, pid=ANOTHER_PROCESS, at=(3.0, 4.0)),
    ]
    found = side_by_side_in_a_run(bodies_of(lines), BOTH_LIVE_ON)
    assert [(pair.earlier.number, pair.later.number) for pair in found] == [(1, 2), (1, 3)]


def test_two_runs_count_together_only_in_one_process() -> None:
    same_process = [*_body(1, pid=ONE_PROCESS, at=(0.0, 2.0)), *_body(1, pid=ONE_PROCESS, at=(1.0, 3.0), run='other')]
    assert side_by_side_in_a_run(bodies_of(same_process), BOTH_LIVE_ON) == []
    assert len(side_by_side_in_a_process(bodies_of(same_process), BOTH_LIVE_ON)) == 1
    two_processes = [*_body(1, pid=ONE_PROCESS, at=(0.0, 2.0)), *_body(1, pid=ANOTHER_PROCESS, at=(1.0, 3.0), run='other')]
    assert side_by_side_in_a_process(bodies_of(two_processes), BOTH_LIVE_ON) == []


def test_the_lines_of_a_body_are_read_as_they_were_written(tmp_path: Path) -> None:
    path = tmp_path / 'lines'
    assert lines_of(path) == []
    writer = LineWriter.of_the_next_body(path, case='case', run='run')
    writer.write(Mark.STARTS)
    with pytest.raises(RuntimeError), writer.until_the_end():
        raise RuntimeError('the body raises')
    with path.open('a', encoding='utf-8') as file:
        file.write('case run 1 half a li')
    (body,) = bodies_of(lines_of(path))
    assert (body.run, body.number, body.wrote_its_end) == ('run', 1, True)
    assert LineWriter.of_the_next_body(path, case='case', run='run').number == 2


@pytest.mark.parametrize('case', cases_of_this_client(), ids=lambda case: case.id)
def test_each_case_of_the_shared_list_has_a_program(case: Case) -> None:
    assert program_of(case) is not None, f'{case.id}: this client has no program for a {case.body.value} that {case.does.value}'
