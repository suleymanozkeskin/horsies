# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Live-worker tests of task processes: shared loops, sends from a body, timeouts, crashes, kills, recycling."""

from __future__ import annotations

import asyncio
import pathlib
import time
from collections.abc import Callable
from datetime import timedelta
from typing import Any, Final, Never, overload

import psutil
import psycopg
import pytest
from psycopg import sql
from psycopg.rows import TupleRow

import perennial

import perennial.sets
from tests.e2e import task_behaviour_apps as apps
from tests.e2e.scenarios.exit_watch import ExitWatch
from tests.e2e.test_six_programs_live_worker import (
    _producer,
    _running_worker,
    _send_ready,
    _start_ready,
    _wait_for_live_worker,
)

WAIT = timedelta(seconds=30)


def _locator(name: str) -> str:
    return f'tests.e2e.task_behaviour_apps:{name}'


def _pids(path: pathlib.Path) -> list[int]:
    if not path.exists():
        return []
    return [int(line.split(':')[0]) for line in path.read_text(encoding='utf-8').split() if line.strip()]


def _alive(pid: int) -> bool:
    if not psutil.pid_exists(pid):
        return False
    try:
        return psutil.Process(pid).status() != psutil.STATUS_ZOMBIE
    except psutil.NoSuchProcess:  # kein-slop: ignore[no-swallowed-failure] -- NoSuchProcess is the answer of the question: the process is gone, so it is not alive
        return False


async def _until(condition: Callable[[], bool], *, seconds: float, what: str) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f'not reached within {seconds}s: {what}')


async def _sent[In, T, E](
    app: perennial.AsyncPerennial, task: perennial.Task[In, T, E], value: In, **kwargs: Any
) -> perennial.TaskRunRef[In, T, E]:
    sent = await _send_ready(app, task, value, **kwargs)
    # guarantee: X1
    assert isinstance(sent, perennial.Sent), sent
    return sent.run


@overload
async def _end[In, T, E](
    app: perennial.AsyncPerennial, run: perennial.TaskRunRef[In, T, E], *, seconds: float = 30
) -> perennial.sets.TaskWaitOutcome[T, E]: ...


@overload
async def _end[In, T, E](
    app: perennial.AsyncPerennial, run: perennial.DurableRunRef[In, T, E], *, seconds: float = 30
) -> perennial.sets.DurableWaitOutcome[T, E]: ...


@overload
async def _end[In, T](
    app: perennial.AsyncPerennial, run: perennial.GraphRunRef[In, T], *, seconds: float = 30
) -> perennial.sets.GraphWaitOutcome[T]: ...


async def _end(
    app: perennial.AsyncPerennial,
    run: perennial.AnyTaskRunRef | perennial.AnyWorkflowRunRef,
    *,
    seconds: float = 30,
) -> perennial.sets.TaskWaitOutcome[object, object] | perennial.sets.DurableWaitOutcome[object, object] | perennial.sets.GraphWaitOutcome[object]:
    return await app.wait(run, max_wait=timedelta(seconds=seconds))


def _failure_code(out: perennial.sets.TaskWaitOutcome[object, object]) -> perennial.BuiltInCode:
    # guarantee: X9
    assert isinstance(out, perennial.NotCompleted) and isinstance(out.reason, perennial.BuiltInFailure), out
    return out.reason.code


async def _attempt_count(app: perennial.AsyncPerennial, run: perennial.AnyTaskRunRef) -> int:
    found = await app.attempts(run)
    # guarantee: R15
    assert isinstance(found, perennial.Found), found
    return len(found.value)


# --- loops and sends from a body


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_async_tasks_of_one_child_share_one_loop_and_a_def_task_sees_no_loop(db_url: str) -> None:
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            first = await _sent(app, apps.loop_report, 0.5)
            between = await _sent(app, apps.thread_probe, 5)
            second = await _sent(app, apps.loop_report, 0.5)
            out_first, out_between, out_second = await asyncio.gather(
                _end(app, first), _end(app, between), _end(app, second)
            )
    # guarantee: R16
    assert isinstance(out_first, perennial.Completed) and isinstance(out_second, perennial.Completed)
    assert out_first.value.pid == out_second.value.pid
    assert out_first.value.loop_id == out_second.value.loop_id
    assert isinstance(out_between, perennial.Completed)
    assert out_between.value.no_loop_running is True and out_between.value.asyncio_run_result == 15


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('task', [apps.isolated_sends, apps.shared_sends], ids=['isolated_sends', 'shared_sends'])
async def test_an_async_task_body_sends_a_task_and_that_task_returns_the_value_it_was_sent(
    db_url: str, task: perennial.Task[int, str, Never]
) -> None:
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, task, 21)
            out = await _end(app, run)
            assert isinstance(out, perennial.Completed), out
            parsed = perennial.TaskRunId.parse(out.value)
            assert isinstance(parsed, perennial.Ok), out.value
            child_out = await _end(app, apps.double.ref(parsed.value))
    assert child_out == perennial.Completed(42)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_graph_runs_a_def_task_then_an_async_task_then_a_def_task_and_completes_with_the_value(
    db_url: str,
) -> None:
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            started = await _start_ready(app, apps.chain_graph, 5)
            assert isinstance(started, perennial.Started), started
            out = await _end(app, started.run)
    assert out == perennial.Completed(15)  # ((5 + 1) * 2) + 3


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_graph_successor_starts_only_after_the_work_its_upstream_left_has_ended(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    marker = apps.PathOnly(path=str(tmp_path / 'left_work_marker'))
    async with _running_worker(_locator('live_main_app'), db_url):  # two isolated children: the successor could start at once
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            started = await _start_ready(app, apps.left_work_graph, marker)
            assert isinstance(started, perennial.Started), started
            out = await _end(app, started.run)
    assert out == perennial.Completed('ended')


# --- timeouts, crashes and kills


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_an_async_task_past_its_timeout_ends_timed_out_its_child_is_killed_and_a_later_task_runs_on_a_new_child(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    pid_file = tmp_path / 'pids'
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.hold_memory_timeout_3s, apps.Hold(seconds=60, path=str(pid_file)))
            await _until(lambda: bool(_pids(pid_file)), seconds=10, what='the body holds its memory')
            (killed_pid,) = _pids(pid_file)
            with ExitWatch(db_url, {killed_pid}) as child:
                out = await _end(app, run)
                running = child.still_running()
            assert _failure_code(out) is perennial.BuiltInCode.TASK_TIMEOUT
            # guarantee: R15
            assert running == [], 'the timed-out child ran when the caller read the timeout'
            found = await app.attempts(run)
            assert isinstance(found, perennial.Found) and len(found.value) == 1, found
            attempt = found.value[0]
            assert isinstance(attempt, perennial.AttemptEnded), attempt
            # guarantee: R15
            assert attempt.end.ended_at >= child.last_ran_after(), (attempt.end, child.last_ran_after())
            later = await _end(app, await _sent(app, apps.report_pid, 1))
    assert isinstance(later, perennial.Completed) and later.value != killed_pid


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_timeout_leaves_the_healthy_sibling_children_running(db_url: str, tmp_path: pathlib.Path) -> None:
    sibling_file, timeout_file = tmp_path / 'sibling', tmp_path / 'timeout'
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            sibling = await _sent(app, apps.hold_long, apps.Hold(seconds=6, path=str(sibling_file)))
            await _until(lambda: bool(_pids(sibling_file)), seconds=10, what='the sibling runs')
            slow = await _sent(app, apps.hold_isolated_timeout_1s, apps.Hold(seconds=60, path=str(timeout_file)))
            assert _failure_code(await _end(app, slow)) is perennial.BuiltInCode.TASK_TIMEOUT
            (sibling_pid,) = _pids(sibling_file)
            assert _alive(sibling_pid), 'the sibling child was killed by the timeout of another child'
            sibling_out = await _end(app, sibling)
    assert sibling_out == perennial.Completed(sibling_pid)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_crash_in_the_middle_of_a_body_gives_one_attempt_and_one_start(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    start_file = tmp_path / 'starts'
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.crash_body, apps.PathOnly(path=str(start_file)))
            out = await _end(app, run)
            await asyncio.sleep(1.5)
            attempts = await _attempt_count(app, run)
    assert _failure_code(out) is perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS
    assert attempts == 1
    assert len(start_file.read_text(encoding='utf-8').splitlines()) == 1


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_that_crashes_in_every_attempt_under_a_retry_on_a_crash_ends_after_its_last_attempt_and_the_worker_serves_on(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    start_file = tmp_path / 'starts'
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.crash_every_attempt, apps.PathOnly(path=str(start_file)))
            out = await _end(app, run, seconds=60)
            await asyncio.sleep(apps.CRASH_RETRY_ATTEMPTS)  # a retry that the bound does not stop would show here
            attempts = await _attempt_count(app, run)
            later = await _end(app, await _sent(app, apps.double, 4))
    assert _failure_code(out) is perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS
    assert attempts == apps.CRASH_RETRY_ATTEMPTS
    starts = start_file.read_text(encoding='utf-8').splitlines()
    assert [line.split(':')[0] for line in starts] == [str(n) for n in range(1, apps.CRASH_RETRY_ATTEMPTS + 1)], starts
    assert later == perennial.Completed(8)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_that_ends_near_its_deadline_does_not_cost_the_next_task_its_run(db_url: str) -> None:
    async with _running_worker(_locator('live_one_child_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            for round_index in range(8):
                body_seconds = 0.90 + 0.095 * round_index / 7
                edge = await _sent(app, apps.edge_of_deadline, body_seconds)
                following = await _sent(app, apps.ok_after, 1.0)
                following_out = await _end(app, following)
                assert isinstance(following_out, perennial.Completed), (round_index, following_out)
                edge_out = await _end(app, edge)
                assert isinstance(edge_out, perennial.Completed) or (
                    _failure_code(edge_out) is perennial.BuiltInCode.TASK_TIMEOUT
                )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_timeout_kill_reaches_the_subprocesses_of_the_task(db_url: str, tmp_path: pathlib.Path) -> None:
    pid_file = tmp_path / 'subprocess_pid'
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.spawn_then_hang, apps.PathOnly(path=str(pid_file)))
            out = await _end(app, run)
            assert _failure_code(out) is perennial.BuiltInCode.TASK_TIMEOUT
            (subprocess_pid,) = _pids(pid_file)
            await _until(lambda: not _alive(subprocess_pid), seconds=5, what='the subprocess of the task is gone')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_may_start_its_own_processes_with_the_spawn_and_forkserver_methods(db_url: str) -> None:
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            spawn = await _sent(app, apps.use_multiprocessing, 'spawn')
            forkserver = await _sent(app, apps.use_multiprocessing, 'forkserver')
            out_spawn, out_forkserver = await asyncio.gather(_end(app, spawn), _end(app, forkserver))
    assert out_spawn == perennial.Completed('spawn:49')
    assert out_forkserver == perennial.Completed('forkserver:49')


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_send_from_a_fork_pool_in_a_task_raises_forked_after_core_start_and_names_the_pids(db_url: str) -> None:
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            out = await _end(app, await _sent(app, apps.fork_pool_send, 1))
    assert isinstance(out, perennial.Completed), out
    task_pid, pool_worker_pid, error_class, text = out.value.split('|', 3)
    assert pool_worker_pid != task_pid
    assert error_class == 'ForkedAfterCoreStart', (error_class, text)
    assert task_pid in text and pool_worker_pid in text, text
    assert 'exec' in text, text


# --- recycling, survival, storms


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_that_fails_after_using_memory_is_a_failed_task_and_later_tasks_run_on_more_children_than_the_pool(
    db_url: str,
) -> None:
    async with _running_worker(_locator('live_recycle_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            pids: list[int] = []
            for _ in range(3):
                failed = await _end(app, await _sent(app, apps.raises_after_memory, 200))
                assert _failure_code(failed) is perennial.BuiltInCode.UNHANDLED_EXCEPTION
                later = await _end(app, await _sent(app, apps.report_pid, 1))
                assert isinstance(later, perennial.Completed), later
                pids.append(later.value)
    assert len(set(pids)) > 1, f'every later task ran on one child (pool size 1): {pids}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_timeout_fails_the_task_without_a_retry_and_the_worker_then_completes_another_task(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            run = await _sent(app, apps.hold_isolated_timeout_1s, apps.Hold(seconds=60, path=str(tmp_path / 'p')))
            assert _failure_code(await _end(app, run)) is perennial.BuiltInCode.TASK_TIMEOUT
            assert await _attempt_count(app, run) == 1
            later = await _end(app, await _sent(app, apps.double, 4))
    assert later == perennial.Completed(8)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_backlog_of_timeouts_drains_and_the_worker_then_completes_another_task(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            runs = [
                await _sent(app, apps.hold_isolated_timeout_1s, apps.Hold(seconds=60, path=str(tmp_path / f'p{i}')))
                for i in range(6)
            ]
            codes = [_failure_code(await _end(app, run, seconds=60)) for run in runs]
            later = await _end(app, await _sent(app, apps.double, 4))
    allowed = {perennial.BuiltInCode.TASK_TIMEOUT, perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS}
    assert set(codes) <= allowed, codes
    assert perennial.BuiltInCode.TASK_TIMEOUT in codes
    assert later == perennial.Completed(8)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_storm_of_tasks_that_kill_their_own_child_fails_each_as_a_crash_and_the_worker_survives(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            runs = [await _sent(app, apps.crash_body, apps.PathOnly(path=str(tmp_path / f'c{i}'))) for i in range(8)]
            codes = [_failure_code(await _end(app, run, seconds=60)) for run in runs]
            later = await _end(app, await _sent(app, apps.double, 4))
    assert set(codes) == {perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS}, codes
    assert later == perennial.Completed(8)


# --- a begin that the database refuses for good


def _refuse_the_begins_of(connection: psycopg.Connection[TupleRow], task_name: str) -> None:
    """The database refuses each begin of the task `task_name` with an error that no resend clears (42501)."""
    connection.execute(
        'CREATE FUNCTION public.refuse_the_begin() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN '
        'IF EXISTS (SELECT 1 FROM perennial.perennial_task_names n WHERE n.task_name_id = NEW.task_name_id AND n.name = TG_ARGV[0]) THEN '
        "RAISE EXCEPTION 'the begin is refused' USING ERRCODE = '42501'; END IF; RETURN NEW; END $$"
    )
    connection.execute(
        sql.SQL(
            'CREATE TRIGGER refuse_the_begins BEFORE UPDATE ON perennial.perennial_attempt_queue FOR EACH ROW '
            'WHEN (OLD.state = 2 AND NEW.state = 3) EXECUTE FUNCTION public.refuse_the_begin({})'
        ).format(sql.Literal(task_name))
    )


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'refused', [apps.report_pid, apps.async_value, apps.thread_value], ids=['isolated', 'shared_async', 'shared_thread']
)
async def test_a_begin_that_the_database_refuses_is_not_charged_and_holds_back_no_other_task(
    db_url: str, refused: perennial.Task[int, int, Never]
) -> None:
    """The refused task waits and is claimed again after the release delay, with no attempt charged. The tasks beside it, one of
    each mode, complete. When the refusal ends, the task completes in its first attempt."""
    others = [task for task in (apps.report_pid, apps.async_value, apps.thread_value) if task is not refused]
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            with psycopg.connect(db_url, autocommit=True) as connection:

                def claims_and_state() -> tuple[int, int, int]:
                    row = connection.execute(
                        'SELECT claims, attempt, failed_begins FROM perennial.perennial_attempt_queue WHERE task_run_id = %s',
                        (run.id._uuid,),
                    ).fetchone()
                    # guarantee: X1
                    assert row is not None, 'the refused run left the queue'
                    return row[0], row[1], row[2]

                _refuse_the_begins_of(connection, refused.name)
                run = await _sent(app, refused, 21)
                beside = [await _sent(app, task, 21) for task in others]
                for other in beside:
                    # guarantee: X1
                    assert isinstance(await _end(app, other), perennial.Completed)
                await _until(lambda: claims_and_state()[0] >= 2, seconds=30, what='a second claim of the refused run')
                _, attempt, failed_begins = claims_and_state()
                # guarantee: R15
                assert (attempt, failed_begins) == (1, 0), 'a refused begin charges nothing'
                connection.execute('DROP TRIGGER refuse_the_begins ON perennial.perennial_attempt_queue')
            # guarantee: X1
            assert isinstance(await _end(app, run), perennial.Completed)
            # guarantee: R15
            assert await _attempt_count(app, run) == 1


_REFUSED_PRIORITY: Final = 7
"""The priority that marks the refused run: no other run of these tests has it."""


def _refuse_the_begins_with_the_marked_priority(connection: psycopg.Connection[TupleRow]) -> None:
    """The database refuses each begin of a run of `_REFUSED_PRIORITY`, with a code that a value of its row gives (23514)."""
    connection.execute(
        'CREATE FUNCTION public.refuse_the_marked_run() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN '
        "RAISE EXCEPTION 'the row of the run is refused' USING ERRCODE = '23514'; END $$"
    )
    connection.execute(
        sql.SQL(
            'CREATE TRIGGER refuse_the_marked_run BEFORE UPDATE ON perennial.perennial_attempt_queue FOR EACH ROW '
            'WHEN (OLD.state = 2 AND NEW.state = 3 AND NEW.priority = {}) EXECUTE FUNCTION public.refuse_the_marked_run()'
        ).format(sql.Literal(_REFUSED_PRIORITY))
    )


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'task', [apps.report_pid, apps.async_value, apps.thread_value], ids=['isolated', 'shared_async', 'shared_thread']
)
async def test_a_begin_that_the_row_of_its_run_refuses_ends_the_run_and_the_run_beside_it_completes(
    db_url: str, task: perennial.Task[int, int, Never]
) -> None:
    """A batch commits as one, so one claim pass takes both runs. The begin of the other run shows that the cause belongs to
    the refused run: the refusal counts, and the run ends at its maximum of one attempt with no attempt made."""
    async with _running_worker(_locator('live_main_app'), db_url):
        async with _producer(apps.LIVE_DEFS, db_url) as app:
            await _wait_for_live_worker(app)
            with psycopg.connect(db_url, autocommit=True) as connection:
                _refuse_the_begins_with_the_marked_priority(connection)
            # guarantee: X1
            assert isinstance(await _end(app, await _sent(app, task, 20)), perennial.Completed), 'the worker is ready for the task'
            batch = await app.send_batch(task, [perennial.SendItem(21, priority=_REFUSED_PRIORITY), perennial.SendItem(22)])
            # guarantee: X1
            assert isinstance(batch, perennial.BatchSent), batch
            refused, beside = (answer.run for answer in batch.answers)
            # guarantee: X1
            assert isinstance(await _end(app, beside), perennial.Completed)
            end = await _end(app, refused)
            assert _failure_code(end) is perennial.BuiltInCode.TASK_RUN_BEGIN_REFUSED
            assert isinstance(end, perennial.NotCompleted) and 'SQLSTATE 23514: the row of the run is refused' in str(end.reason.detail), end
            # guarantee: R15
            assert await _attempt_count(app, refused) == 0


# Public names of the shared live-worker helpers: other test modules import these.
alive = _alive
end = _end
failure_code = _failure_code
locator = _locator
sent = _sent
until = _until
