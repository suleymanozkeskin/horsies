"""The checks of the live suite on how a body ends, on made-up lines: each fault is found, a case that could not show a fault
is found too, and each case of the shared list has a program."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from pathlib import Path
from typing import Final

import pytest

from tests.e2e.body_ends_cases import Case, ChildAfter, Does, cases_of_this_client
from tests.e2e.body_ends_checks import (
    no_seat_was_free,
    nobody_wanted_the_seat,
    not_done_by,
    started_beside_its_own_run,
    started_without_a_free_seat,
    written_after_the_end,
)
from tests.e2e.body_ends_lines import Body, Line, LineReader, LineWriter, Mark, bodies_of, lines_of
from tests.e2e.body_ends_programs import Crew, crews_of, program_of
from tests.e2e.body_ends_runner import LINES_OF_WORKERS, showings_of

ONE_PROCESS: Final[int] = 100
ANOTHER_PROCESS: Final[int] = 200
ONE_SEAT_EACH: Final[dict[int, int]] = {ONE_PROCESS: 1, ANOTHER_PROCESS: 1}


def _body(
    number: int,
    *marks: tuple[float, Mark],
    pid: int = ONE_PROCESS,
    run: str = 'run',
    ends_at: float | None = None,
    beside: tuple[int, ...] = (),
) -> Body:
    """A body with a line for each of `marks`. The first one is its start."""
    times = [*marks, *([(ends_at, Mark.ENDS)] if ends_at is not None else [])]
    lines = tuple(
        Line(case='case', run=run, number=number, pid=pid, at=at, mark=mark, beside=beside if mark is Mark.STARTS else ())
        for at, mark in times
    )
    return Body(lines=lines)


def _ran(number: int, begin: float, end: float, *, pid: int = ONE_PROCESS, run: str = 'run') -> Body:
    return _body(number, (begin, Mark.STARTS), pid=pid, run=run, ends_at=end)


# --- a body that starts beside another one


@pytest.mark.parametrize('pid_of_the_later', [ONE_PROCESS, ANOTHER_PROCESS], ids=['same process', 'another process'])
def test_a_later_body_that_starts_before_the_last_line_of_an_earlier_one_is_found(pid_of_the_later: int) -> None:
    (found,) = started_beside_its_own_run([_ran(1, 0.0, 3.0), _ran(2, 2.0, 4.0, pid=pid_of_the_later)])
    assert str(found) == (
        f'body 2 of run in process {pid_of_the_later} started beside '
        f'body 1 of run in process {ONE_PROCESS}, which wrote lines for 1.00 s after that'
    )


def test_bodies_one_after_the_other_are_no_finding() -> None:
    bodies = [_ran(1, 0.0, 1.0), _ran(2, 1.0, 2.0), _ran(3, 2.5, 3.0, pid=ANOTHER_PROCESS)]
    assert started_beside_its_own_run(bodies) == []
    assert started_without_a_free_seat(bodies, ONE_SEAT_EACH) == []


@pytest.mark.parametrize(('processes_that_lived', 'found'), [((ONE_PROCESS,), 1), ((), 0)], ids=['lived', 'was gone'])
def test_a_body_with_no_end_runs_as_long_as_its_process_lives(processes_that_lived: tuple[int, ...], found: int) -> None:
    with_no_end = _body(1, (0.0, Mark.STARTS), (1.0, Mark.RUNS))
    later = _body(2, (2.0, Mark.STARTS), pid=ANOTHER_PROCESS, ends_at=3.0, beside=processes_that_lived)
    beside = started_beside_its_own_run([with_no_end, later])
    assert len(beside) == found
    assert all(str(one).endswith('which wrote no end, and whose process still lived') for one in beside)


def test_every_earlier_body_of_a_run_counts_and_not_only_the_last_one() -> None:
    bodies = [_ran(1, 0.0, 5.0), _ran(2, 1.0, 2.0, pid=ANOTHER_PROCESS), _ran(3, 3.0, 4.0, pid=ANOTHER_PROCESS)]
    found = started_beside_its_own_run(bodies)
    assert [([earlier.number for earlier in one.earlier], one.later.number) for one in found] == [([1], 2), ([1], 3)]


def test_two_runs_count_together_only_in_one_process() -> None:
    one, other = _ran(1, 0.0, 2.0), _ran(1, 1.0, 3.0, run='other')
    assert started_beside_its_own_run([one, other]) == []
    (found,) = started_without_a_free_seat([one, other], ONE_SEAT_EACH)
    assert found.is_fault_of('run') and not found.is_fault_of('other')
    in_another_process = _ran(1, 1.0, 3.0, run='other', pid=ANOTHER_PROCESS)
    assert started_without_a_free_seat([one, in_another_process], ONE_SEAT_EACH) == []


def test_a_child_with_two_seats_holds_two_bodies_and_not_three() -> None:
    two = [_ran(1, 0.0, 5.0, run='one'), _ran(1, 1.0, 4.0, run='two')]
    third = _ran(1, 2.0, 3.0, run='three')
    assert started_without_a_free_seat(two, {ONE_PROCESS: 2}) == []
    (found,) = started_without_a_free_seat([*two, third], {ONE_PROCESS: 2})
    assert (found.later.run, [body.run for body in found.earlier]) == ('three', ['one', 'two'])


def test_a_line_after_the_recorded_end_is_found() -> None:
    body = _body(1, (0.0, Mark.STARTS), (1.0, Mark.RUNS), (2.0, Mark.RUNS), ends_at=3.0)
    assert written_after_the_end(body, 3.0) == ''
    assert written_after_the_end(body, 1.5).endswith('wrote 2 lines after its recorded end, up to 1.50 s after it')


# --- a body that did not do what its case says


START: Final[tuple[float, Mark]] = (0.0, Mark.STARTS)
DOES_ITS_ROW: Final[dict[Does, Body]] = {
    Does.RETURNS: _body(1, START, ends_at=0.3),
    Does.RAISES: _body(1, START, ends_at=0.3),
    Does.ENDS_ITS_PROCESS: _body(1, START, (0.3, Mark.RUNS)),
    Does.BLOCKS_ITS_LOOP: _body(1, START),
    Does.STOPS_AT_THE_REQUEST: _body(1, START, (1.0, Mark.REQUEST), ends_at=1.1),
    Does.ENDS_AT_THE_CANCEL: _body(1, START, (1.0, Mark.REQUEST), (1.5, Mark.CANCEL), ends_at=1.5),
    Does.GOES_ON_FOR_A_TIME: _body(1, START, (1.0, Mark.REQUEST), (1.5, Mark.CANCEL), ends_at=4.5),
    Does.NEVER_ENDS: _body(1, START, (1.0, Mark.REQUEST), (1.5, Mark.CANCEL), (1.8, Mark.RUNS)),
    Does.LEAVES_WORK: _body(1, START, (0.3, Mark.RETURNS), ends_at=3.3),
    Does.LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL: _body(1, START, (0.3, Mark.RETURNS), (5.3, Mark.CANCEL), ends_at=5.3),
    Does.LEAVES_WORK_THAT_NEVER_ENDS: _body(1, START, (0.3, Mark.RETURNS), (1.5, Mark.RUNS)),
}


@pytest.mark.parametrize('does', list(Does), ids=lambda does: does.value)
def test_a_body_that_does_what_its_case_says_is_no_finding(does: Does) -> None:
    assert not_done_by(DOES_ITS_ROW[does], does) == ''


@pytest.mark.parametrize(
    ('does', 'body', 'why'),
    [
        (Does.RETURNS, _body(1, START, (0.2, Mark.CANCEL), ends_at=0.2), 'it did not end by itself'),
        (Does.NEVER_ENDS, _body(1, START, (1.0, Mark.CANCEL), ends_at=1.0), 'it wrote its end'),
        (Does.BLOCKS_ITS_LOOP, _body(1, START, ends_at=0.3), 'it wrote its end'),
        (Does.STOPS_AT_THE_REQUEST, _body(1, START, (6.0, Mark.CANCEL), ends_at=6.0), 'it was cancelled'),
        (Does.STOPS_AT_THE_REQUEST, _body(1, START, ends_at=0.3), 'it did not reach its stop request and its end'),
        (Does.STOPS_AT_THE_REQUEST, _body(1, START, (1.0, Mark.REQUEST), ends_at=4.0), 'it ended only 3.00 s after its stop request'),
        (Does.ENDS_AT_THE_CANCEL, _body(1, START, (1.0, Mark.REQUEST), ends_at=1.1), 'it did not reach its cancel and its end'),
        (Does.GOES_ON_FOR_A_TIME, _body(1, START, (1.5, Mark.CANCEL), ends_at=1.5), 'it wrote lines for only 0.00 s after its stop'),
        (Does.GOES_ON_FOR_A_TIME, _body(1, START, ends_at=4.5), 'it did not reach its stop and its end'),
        (Does.LEAVES_WORK, _body(1, START, ends_at=0.3), 'it did not reach its return and its end'),
        (Does.LEAVES_WORK, _body(1, START, (0.3, Mark.RETURNS), ends_at=0.4), 'it wrote lines for only 0.10 s after its return'),
        (Does.LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL, _body(1, START, (5.3, Mark.CANCEL), ends_at=5.3), 'it did not return'),
        (Does.LEAVES_WORK_THAT_NEVER_ENDS, _body(1, START, (0.3, Mark.RUNS)), 'it did not return'),
        (Does.LEAVES_WORK_THAT_NEVER_ENDS, _body(1, START, (0.3, Mark.RETURNS), ends_at=0.4), 'its work ended'),
    ],
)
def test_a_body_that_does_something_else_is_found(does: Does, body: Body, why: str) -> None:
    assert not_done_by(body, does) == why


# --- a case that could not show a body that starts too early


def test_a_run_that_waited_for_the_seat_and_took_it_soon_is_a_proof() -> None:
    first = _body(1, START, (0.3, Mark.RETURNS), ends_at=3.3)
    follower = _ran(1, 3.4, 3.5, run='follower')
    for child in ChildAfter:
        assert nobody_wanted_the_seat(first, followers=[follower], sent_at={'follower': 1.0}, child=child) == ''


@pytest.mark.parametrize(
    ('follower', 'sent_at', 'why'),
    [
        (_ran(1, 3.4, 3.5, run='follower'), 3.35, 'no run waited for the seat of'),
        (_ran(1, 3.4, 3.5, run='follower', pid=ANOTHER_PROCESS), 1.0, 'no run came to the seat of'),
        (_ran(1, 9.3, 9.4, run='follower'), 1.0, 'the next run came to the seat of'),
    ],
    ids=['sent after the end', 'on another seat', 'too late'],
)
def test_a_seat_that_nobody_wanted_proves_nothing(follower: Body, sent_at: float, why: str) -> None:
    first = _body(1, START, (0.3, Mark.RETURNS), ends_at=3.3)
    said = nobody_wanted_the_seat(first, followers=[follower], sent_at={'follower': sent_at}, child=ChildAfter.STAYS)
    assert said.startswith(why)


def test_a_second_body_needs_a_free_seat_while_the_first_one_goes_on() -> None:
    first = _body(1, START, (1.0, Mark.REQUEST), ends_at=4.5)
    elsewhere = _ran(1, 2.0, 2.1, run='follower', pid=ANOTHER_PROCESS)
    assert no_seat_was_free(first, followers=[elsewhere]) == ''
    assert no_seat_was_free(first, followers=[_ran(1, 0.5, 0.6, run='follower', pid=ANOTHER_PROCESS)]).startswith('no other seat')
    assert no_seat_was_free(first, followers=[_ran(1, 2.0, 2.1, run='follower')]).startswith('no other seat')
    killed_at_once = _body(1, START, (1.0, Mark.REQUEST), (1.8, Mark.RUNS))
    assert no_seat_was_free(killed_at_once, followers=[]) == ''


# --- the lines


def test_a_body_that_starts_twice_in_one_process_is_an_error() -> None:
    start = Line(case='case', run='run', number=1, pid=ONE_PROCESS, at=0.0, mark=Mark.STARTS)
    with pytest.raises(AssertionError, match='body 1 of run started twice in process 100'):
        _ = bodies_of([start, start])


def test_a_line_before_the_start_of_its_body_is_an_error() -> None:
    with pytest.raises(AssertionError, match='wrote a line before its start'):
        _ = bodies_of([Line(case='case', run='run', number=1, pid=ONE_PROCESS, at=0.0, mark=Mark.RUNS)])


def test_the_lines_of_a_body_are_read_once_and_as_they_were_written(tmp_path: Path) -> None:
    path, reader = tmp_path / 'run.lines', LineReader(tmp_path)
    assert (lines_of(path), reader.bodies()) == ([], [])
    writer = LineWriter.of_the_next_body(path, case='case', run='run')
    writer.starts()
    assert [body.wrote_its_end for body in reader.bodies_of_run('run')] == [False]
    with pytest.raises(RuntimeError), writer.until_the_end():
        raise RuntimeError('the body raises')
    with path.open('a', encoding='utf-8') as file:
        _ = file.write('case run 1 half a li')
    assert reader.bodies() == bodies_of(lines_of(path))
    (body,) = reader.bodies_of_run('run')
    assert (body.run, body.number, body.pid, body.wrote_its_end) == ('run', 1, os.getpid(), True)
    assert [line.number for line in reader.starts_in(os.getpid())] == [1]
    assert LineWriter.of_the_next_body(path, case='case', run='run').number == 2


def test_a_body_writes_which_processes_of_earlier_bodies_live_at_its_start(tmp_path: Path) -> None:
    path = tmp_path / 'run.lines'
    ended = subprocess.Popen([sys.executable, '-c', ''])
    assert ended.wait() == 0
    for number, pid in ((1, ended.pid), (2, os.getppid())):
        with path.open('a', encoding='utf-8') as file:
            _ = file.write(f'{Line(case="case", run="run", number=number, pid=pid, at=float(number), mark=Mark.STARTS)}\n')
    LineWriter(path, case='case', run='run', number=3).starts()
    assert lines_of(path)[-1].beside == (os.getppid(),)


@pytest.mark.asyncio
async def test_a_body_that_goes_on_after_its_stop_counts_the_time_from_the_last_one(tmp_path: Path) -> None:
    path = tmp_path / 'run.lines'
    writer = LineWriter(path, case='case', run='run', number=1)
    body = asyncio.create_task(writer.run_on_after_its_stop(0.3, at_most=30.0))
    for _ in range(2):
        await asyncio.sleep(0.2)
        _ = body.cancel()
    await body
    lines = lines_of(path)
    first, last = (line.at for line in lines if line.mark is Mark.CANCEL)
    assert lines[-1].at - last >= 0.25 and last - first >= 0.15
    with_no_stop = LineWriter(path, case='case', run='run', number=2)
    with_no_stop.block_after_its_stop(0.0, at_most=0.1)
    assert {line.mark for line in lines_of(path) if line.number == 2} == {Mark.RUNS}


@pytest.mark.asyncio
async def test_a_body_writes_each_cancel_and_the_first_time_that_it_reads_a_stop_request(tmp_path: Path) -> None:
    path = tmp_path / 'run.lines'
    writer = LineWriter(path, case='case', run='run', number=1, stop_is_requested=lambda: True)

    async def goes_on() -> None:
        await writer.run_on_for(0.2)

    async def ends_at_the_cancel() -> None:
        await writer.run_for(60.0)

    for body, is_cancelled in ((goes_on, False), (ends_at_the_cancel, True)):
        task = asyncio.create_task(body())
        await asyncio.sleep(0.08)
        _ = task.cancel()
        _ = await asyncio.wait([task])
        assert task.cancelled() is is_cancelled
    marks = [line.mark for line in lines_of(path)]
    assert (marks.count(Mark.REQUEST), marks.count(Mark.CANCEL), marks[-1]) == (1, 2, Mark.CANCEL)


# --- the list


@pytest.mark.parametrize('case', cases_of_this_client(), ids=lambda case: case.id)
def test_each_case_of_the_shared_list_has_a_program_and_a_worker(case: Case) -> None:
    assert program_of(case) is not None, f'{case.id}: this client has no program for a {case.body.value} that {case.does.value}'
    assert crews_of(case) != ()


def test_each_worker_of_the_suite_runs_in_one_line_of_workers() -> None:
    assert sorted(crew.value for line in LINES_OF_WORKERS for crew in line) == sorted(crew.value for crew in Crew)


def test_the_worker_with_two_seats_shows_bodies_that_go_on_and_work_that_goes_on() -> None:
    showings = showings_of(cases_of_this_client())
    assert len(set(map(str, showings))) == len(showings)
    in_two_seats = [showing.case.does for showing in showings if showing.crew is Crew.TWO_SEATS]
    assert in_two_seats.count(Does.GOES_ON_FOR_A_TIME) == 3
    assert in_two_seats.count(Does.LEAVES_WORK) == 2
