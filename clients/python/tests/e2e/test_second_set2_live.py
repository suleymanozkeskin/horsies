# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportUnknownLambdaType=false
"""Live-worker tests of the shared thread and shared async seats: seats, deadlines, raises, cancels (second set, part 2)."""

from __future__ import annotations

import asyncio
import pathlib
import time
from datetime import datetime
from typing import Never

import pytest

import perennial

import perennial.sets
from tests.e2e import second_set2_apps as apps
from tests.e2e.test_cluster_live import _sent
from tests.e2e.test_six_programs_live_worker import _producer, _running_worker, _wait_for_live_worker
from tests.e2e.test_task_processes_live import _end, _until


def _locator(name: str) -> str:
    return f'tests.e2e.second_set2_apps:{name}'


def _lines(path: pathlib.Path) -> list[list[str]]:
    return [line.split(':') for line in path.read_text(encoding='utf-8').split('\n') if line] if path.exists() else []


async def _attempt_times(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef) -> tuple[datetime, datetime]:
    found = await app.attempts(run)
    # guarantee: X9
    assert isinstance(found, perennial.Found) and found.value, found
    attempt = found.value[-1]
    # guarantee: X12
    assert isinstance(attempt, perennial.AttemptEnded) and attempt.began_at is not None, attempt
    return attempt.began_at, attempt.end.ended_at


# --- the seats of a shared thread child


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_seats_of_a_thread_child_run_at_once_each_on_its_own_thread_and_nothing_ends_before_its_body_does(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'seats'
    async with _running_worker(_locator('s2_three_thread_seats_app'), db_url):
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            runs = [await _sent(app, apps.thread_hold, apps.Hold(path=str(path), label=f'r{n}', seconds=2.5)) for n in range(3)]
            await _until(lambda: len([row for row in _lines(path) if row[1] == 'start']) == 3, seconds=20, what='three seats run')
            states = [await app.state(run) for run in runs]
            outs = [await _end(app, run, seconds=30) for run in runs]
    names = {row[2] for row in _lines(path) if row[1] == 'start'}
    # guarantee: C16
    assert len(names) == 3, f'the three bodies did not run on three threads: {names}'
    # guarantee: C17
    assert all(isinstance(s, perennial.Found) and isinstance(s.value.state, perennial.TaskRunOpen) for s in states), states
    # guarantee: X8
    assert sorted(out.value for out in outs if isinstance(out, perennial.Completed)) == sorted(names), outs
    print(sorted(names))


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_free_seat_takes_the_next_run_while_another_seat_stays_in_a_long_run_and_the_short_runs_end_first(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'order'
    async with _running_worker(_locator('s2_three_thread_seats_app'), db_url):
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            long = await _sent(app, apps.thread_hold, apps.Hold(path=str(path), label='long', seconds=6.0))
            await _until(lambda: any(row[0] == 'long' and row[1] == 'start' for row in _lines(path)), seconds=20, what='the long run')
            first = await _sent(app, apps.thread_hold, apps.Hold(path=str(path), label='short2', seconds=0.3))
            await _end(app, first, seconds=20)
            second = await _sent(app, apps.thread_hold, apps.Hold(path=str(path), label='short3', seconds=0.3))
            await _end(app, second, seconds=20)
            long_out = await _end(app, long, seconds=30)
    ends = [row[0] for row in _lines(path) if row[1] == 'end']
    assert ends == ['short2', 'short3', 'long'], ends
    assert isinstance(long_out, perennial.Completed), long_out


# --- a body that raises, and the deadline of a thread run


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_thread_body_and_an_async_body_that_raise_end_as_unhandled_exception_with_the_error_in_the_detail(
    db_url: str,
) -> None:
    async with _running_worker(_locator('s2_three_thread_seats_app'), db_url):
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            thread_end = await _end(app, await _sent(app, apps.thread_raises, 3))
            async_end = await _end(app, await _sent(app, apps.async_raises, 4))
    for end, text in ((thread_end, 'ValueError: thread body 3'), (async_end, 'ValueError: async body 4')):
        assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.BuiltInFailure), end
        assert end.reason.code is perennial.BuiltInCode.UNHANDLED_EXCEPTION and end.reason.detail == text, end


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_thread_run_past_its_timeout_is_ended_after_one_second_and_not_before_and_the_next_thread_run_completes(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'late'
    async with _running_worker(_locator('s2_one_thread_seat_app'), db_url):
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.thread_times_out, apps.Hold(path=str(path), label='late', seconds=20))
            out = await _end(app, run, seconds=30)
            began, ended = await _attempt_times(app, run)
            after = await _end(app, await _sent(app, apps.thread_quick, 1))
    assert isinstance(out, perennial.NotCompleted) and isinstance(out.reason, perennial.BuiltInFailure), out
    assert out.reason.code in {perennial.BuiltInCode.TASK_TIMEOUT, perennial.BuiltInCode.TASK_STUCK}, out
    elapsed = (ended - began).total_seconds()
    assert 1.0 <= elapsed <= 2.0, f'the 1 s timeout ended the run after {elapsed:.2f}s'
    assert after == perennial.Completed(2), 'the seat of the killed child is served by a new child'


# --- a cancel at a thread seat


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_cancel_of_a_thread_run_that_waits_for_a_seat_ends_it_cancelled_and_its_body_never_starts(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'waiting'
    async with _running_worker(_locator('s2_one_thread_seat_app'), db_url):
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            holder = await _sent(app, apps.thread_hold, apps.Hold(path=str(path), label='holder', seconds=3))
            await _until(lambda: any(r[0] == 'holder' for r in _lines(path)), seconds=20, what='the holder runs')
            waiting = await _sent(app, apps.thread_hold, apps.Hold(path=str(path), label='waiting', seconds=1))
            cancel = await app.cancel(waiting, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='before its body')
            waiting_end = await _end(app, waiting)
            holder_end = await _end(app, holder, seconds=30)
    assert isinstance(cancel, perennial.Applied), cancel
    assert isinstance(waiting_end, perennial.NotCompleted) and isinstance(waiting_end.reason, perennial.Cancelled)
    assert not any(row[0] == 'waiting' for row in _lines(path)), 'the body of the cancelled run started'
    assert isinstance(holder_end, perennial.Completed), 'the run in the seat is not touched by that cancel'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_cancel_after_the_body_returned_or_of_a_run_that_does_not_exist_changes_no_run_in_flight(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'flight'
    async with _running_worker(_locator('s2_three_thread_seats_app'), db_url):
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            done = await _sent(app, apps.thread_quick, 1)
            assert await _end(app, done) == perennial.Completed(2)
            running = await _sent(app, apps.thread_hold, apps.Hold(path=str(path), label='flight', seconds=2))
            await _until(lambda: any(r[0] == 'flight' for r in _lines(path)), seconds=20, what='the run is in flight')
            after_return = await app.cancel(done, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='too late')
            no_run = perennial.TaskRunRef.of_id(_unknown_run_id())
            unknown = await app.cancel(no_run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='no such run')
            state_of_done = await app.state(done)
            running_end = await _end(app, running, seconds=30)
    assert isinstance(after_return, perennial.NotApplied) and isinstance(after_return.reason, perennial.RunAlreadyEnded)
    assert after_return.reason.end is perennial.RunEndKind.COMPLETED, after_return
    assert isinstance(unknown, perennial.NotApplied), unknown
    assert isinstance(state_of_done, perennial.Found) and isinstance(running_end, perennial.Completed), running_end


def _unknown_run_id() -> perennial.TaskRunId:
    import uuid

    from perennial import _core

    parsed = perennial.TaskRunId.parse(_core.format_task_run_id(uuid.uuid4()))
    assert isinstance(parsed, perennial.Ok), parsed
    return parsed.value


# --- the cause of a stop request that a shared async body reads


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_timeout_gives_the_body_the_cause_timeout_passed_and_a_later_cancel_does_not_change_that_cause(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'causes'
    async with _running_worker(_locator('s2_three_thread_seats_app'), db_url):
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            alone = await _sent(app, apps.async_stop_aware, apps.Hold(path=str(path), label='alone', seconds=4))
            alone_end = await _end(app, alone, seconds=30)
            cancelled_later = await _sent(app, apps.async_stop_aware, apps.Hold(path=str(path), label='later', seconds=4))
            await _until(lambda: any(r[0] == 'later' and r[1] == 'cause' and r[2] == 'TIMEOUT_PASSED' for r in _lines(path)), seconds=20, what='the deadline cause')
            cancel = await app.cancel(cancelled_later, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='after the timeout')
            later_end = await _end(app, cancelled_later, seconds=30)
            await asyncio.sleep(2.0)
    causes = {label: [r[2] for r in _lines(path) if r[0] == label and r[1] == 'cause'] for label in ('alone', 'later')}
    assert causes['alone'] == ['NONE', 'TIMEOUT_PASSED'], causes
    assert causes['later'] == ['NONE', 'TIMEOUT_PASSED'], 'the operator request did not replace the first cause'
    assert isinstance(alone_end, perennial.NotCompleted) and isinstance(alone_end.reason, perennial.BuiltInFailure)
    assert alone_end.reason.code is perennial.BuiltInCode.TASK_TIMEOUT, alone_end
    assert isinstance(cancel, (perennial.Applied, perennial.NotApplied)), cancel
    assert isinstance(later_end, perennial.NotCompleted), later_end


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_cancel_before_the_timeout_gives_the_body_the_cause_task_run_cancel_and_the_timeout_does_not_change_it(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'operator'
    async with _running_worker(_locator('s2_three_thread_seats_app'), db_url):
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.async_stop_aware, apps.Hold(path=str(path), label='op', seconds=4))
            await _until(lambda: any(r[0] == 'op' and r[1] == 'cause' for r in _lines(path)), seconds=20, what='the body polls')
            cancel = await app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='before the timeout')
            end = await _end(app, run, seconds=30)
            await asyncio.sleep(2.5)  # the body keeps polling for the grace; the 1 s timeout passes meanwhile
    causes = [r[2] for r in _lines(path) if r[0] == 'op' and r[1] == 'cause']
    assert isinstance(cancel, perennial.Applied), cancel
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.Cancelled), end
    assert causes == ['NONE', 'TASK_RUN_CANCEL'], causes


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_neighbour_of_a_cancelled_shared_async_run_keeps_its_own_result_and_reads_no_stop_request(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'neighbours'
    async with _running_worker(_locator('s2_three_thread_seats_app'), db_url):
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            victim = await _sent(app, apps.async_hold, apps.Hold(path=str(path), label='victim', seconds=8))
            neighbour = await _sent(app, apps.async_hold, apps.Hold(path=str(path), label='neighbour', seconds=3))
            await _until(lambda: len(_lines(path)) >= 2, seconds=20, what='both bodies run')
            cancel = await app.cancel(victim, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='one of two')
            victim_end = await _end(app, victim, seconds=30)
            neighbour_end = await _end(app, neighbour, seconds=30)
    assert isinstance(cancel, perennial.Applied), cancel
    assert isinstance(victim_end, perennial.NotCompleted) and isinstance(victim_end.reason, perennial.Cancelled)
    assert neighbour_end == perennial.Completed('neighbour:NONE'), neighbour_end



@pytest.mark.e2e
@pytest.mark.asyncio
async def test_an_async_body_that_ignores_the_stop_request_gets_a_cancelled_error_at_its_await(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'ignores'
    async with _running_worker(_locator('s2_three_thread_seats_app'), db_url):
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.async_ignores_stop, apps.Hold(path=str(path), label='deaf', seconds=30))
            await _until(lambda: any(row[1] == 'start' for row in _lines(path)), seconds=20, what='the body at its await')
            cancelled_at = time.time()
            cancel = await app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='the body does not look')
            end = await _end(app, run, seconds=30)
    assert isinstance(cancel, perennial.Applied), cancel
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.Cancelled), end
    rows = _lines(path)
    seen = [float(row[2]) for row in rows if row[1] == 'saw_cancel']
    assert not any(row[1] == 'end' for row in rows), f'the await ran to its end: {rows}'
    # The task declares a 1 s grace; the upper bound adds one round of the seat, as for left work above.
    # guarantee: X12
    assert len(seen) == 1 and 1.0 <= seen[0] - cancelled_at <= 2.5, (cancelled_at, rows)


# --- an idle child


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_child_processes_of_an_idle_worker_use_almost_no_cpu_time_while_they_wait_for_frames(db_url: str) -> None:
    import psutil

    idle_seconds = 6.0
    async with _running_worker(_locator('s2_three_thread_seats_app'), db_url) as worker:
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            assert await _end(app, await _sent(app, apps.async_quick, 1)) == perennial.Completed(2)
            assert await _end(app, await _sent(app, apps.thread_quick, 1)) == perennial.Completed(2)
        await asyncio.sleep(1.0)
        children = psutil.Process(worker.pid).children(recursive=True)
        assert children, 'the worker has no child process'
        before = {child.pid: sum(child.cpu_times()[:2]) for child in children}
        await asyncio.sleep(idle_seconds)
        used = {child.pid: sum(child.cpu_times()[:2]) - before[child.pid] for child in children}
    assert all(seconds < 0.3 for seconds in used.values()), f'CPU seconds of each idle child in {idle_seconds}s: {used}'


# --- work that an async body leaves behind, on a shared async seat and in an isolated child

KINDS = ['shared', 'isolated']
ENDS_WITHIN_GRACE, STARTS_MORE_IN_GRACE, ALIVE_AFTER_GRACE, SWALLOWS_EVERY_CANCEL, PAST_THE_DEADLINE = range(5)


async def _left_run(
    db_url: str, kind: apps.LeftKind, which: int, path: pathlib.Path, label: str, *, wait_seconds: float = 30
) -> tuple[perennial.sets.TaskWaitOutcome[str, Never], list[list[str]], list[list[str]]]:
    async with _running_worker(_locator('s2_three_thread_seats_app'), db_url):
        async with _producer(apps.S2_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.LEFT_BY_KIND[kind][which], apps.Left(path=str(path), label=label))
            out = await _end(app, run, seconds=wait_seconds)
            seen_at_end = [row for row in _lines(path)]
            await asyncio.sleep(3.5)
            return out, seen_at_end, _lines(path)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_work_that_an_async_body_leaves_and_that_ends_within_the_grace_runs_to_its_end_before_the_run_ends(
    db_url: str, tmp_path: pathlib.Path, kind: apps.LeftKind
) -> None:
    out, at_end, _ = await _left_run(db_url, kind, ENDS_WITHIN_GRACE, tmp_path / 'left', 'a')
    assert out == perennial.Completed('returned'), out
    assert [r[1] for r in at_end] == ['left_done'], f'the run ended before its left work: {at_end}'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_a_task_that_the_left_work_starts_during_the_grace_is_waited_for_before_the_run_ends(
    db_url: str, tmp_path: pathlib.Path, kind: apps.LeftKind
) -> None:
    out, at_end, _ = await _left_run(db_url, kind, STARTS_MORE_IN_GRACE, tmp_path / 'left', 'b')
    assert out == perennial.Completed('returned'), out
    assert sorted(r[1] for r in at_end) == ['inner_done', 'outer_done'], f'left work was not waited for: {at_end}'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_left_work_that_is_alive_after_the_grace_is_cancelled_and_sees_the_cancel_before_the_run_ends(
    db_url: str, tmp_path: pathlib.Path, kind: apps.LeftKind
) -> None:
    out, at_end, _ = await _left_run(db_url, kind, ALIVE_AFTER_GRACE, tmp_path / 'left', 'c')
    assert out == perennial.Completed('returned'), out
    kinds = [r[1] for r in at_end]
    assert kinds == ['returned', 'saw_cancel'], f'the run ended without a cancel of its left work: {at_end}'
    returned_at, cancelled_at = float(at_end[0][2]), float(at_end[1][2])
    assert 1.0 <= cancelled_at - returned_at <= 2.5, 'the cancel comes after the 1 s grace, within one round'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_left_work_that_swallows_every_cancel_is_stuck_and_the_run_ends_with_what_the_body_returned_after_the_kill(
    db_url: str, tmp_path: pathlib.Path, kind: apps.LeftKind
) -> None:
    out, at_end, later = await _left_run(db_url, kind, SWALLOWS_EVERY_CANCEL, tmp_path / 'left', 'd', wait_seconds=40)
    assert out == perennial.Completed('returned'), (out, later)
    assert len(at_end) >= 2, 'the work swallowed more than one cancel round'
    assert later == at_end, 'the work ran on after the run ended: its child was not killed'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('kind', KINDS)
async def test_a_deadline_that_passes_while_left_work_runs_does_not_change_the_result_that_the_body_returned(
    db_url: str, tmp_path: pathlib.Path, kind: apps.LeftKind
) -> None:
    out, _, later = await _left_run(db_url, kind, PAST_THE_DEADLINE, tmp_path / 'left', 'e')
    assert out == perennial.Completed('returned'), out
    assert [r[1] for r in later] in ([], ['left_done']), later
