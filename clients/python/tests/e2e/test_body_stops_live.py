"""Live-worker tests of bodies that are stopped, that return just before their deadline, or that end the interpreter or the
loop. `test_body_ends_live.py` has the cases of how each kind of body ends, which the suites of the three clients share."""

from __future__ import annotations

import asyncio
import pathlib
import re
import signal
from typing import Never

import pytest

import perennial
from tests.e2e import body_stop_apps as apps
from tests.e2e.test_six_programs_live_worker import producer, running_worker, wait_for_live_worker
from tests.e2e.test_task_processes_live import end, failure_code, sent, until


def _locator(name: str) -> str:
    return f'tests.e2e.body_stop_apps:{name}'


def _lines(path: pathlib.Path) -> list[str]:
    return path.read_text(encoding='utf-8').splitlines() if path.exists() else []


def _times_of_attempt(path: pathlib.Path, number: int) -> list[float]:
    """The times that the attempt `number` wrote, from lines `number:time`."""
    return [float(line.split(':')[1]) for line in _lines(path) if line.split(':')[0] == str(number)]


# --- a call in a thread that goes on after the cancel of its body, and a body whose loop was busy


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_retry_of_a_shared_async_task_starts_only_after_the_call_in_a_thread_of_the_earlier_attempt_ended(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'lines'
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            run = await sent(app, apps.awaits_a_call_in_a_thread, apps.Trace(path=str(path), seconds=12.0))
            out = await end(app, run, seconds=60)
            attempts = await app.attempts(run)
            await asyncio.sleep(1.0)
    assert out == perennial.Completed(2), out
    assert isinstance(attempts, perennial.Found), attempts
    stopped = attempts.value[0]
    assert isinstance(stopped, perennial.AttemptEnded) and isinstance(stopped.end, perennial.AttemptEndedByEngine), stopped
    # guarantee: R16
    assert stopped.end.code is perennial.BuiltInCode.TASK_STUCK
    first, second = _times_of_attempt(path, 1), _times_of_attempt(path, 2)
    assert first and second, _lines(path)
    # guarantee: X12
    assert max(first) < min(second), f'attempt 1 ran on for {max(first) - min(second):.1f} s beside its retry'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_body_that_leaves_a_call_in_a_thread_completes_with_what_it_returned(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'lines'
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            run = await sent(app, apps.leaves_a_call_in_a_thread, apps.Trace(path=str(path), seconds=6.0))
            out = await end(app, run, seconds=40)
    assert _times_of_attempt(path, 1), 'the call in the thread did not run'
    # guarantee: X8
    assert out == perennial.Completed(1), out


async def _until_running(app: perennial.AsyncPerennial, run: perennial.TaskRunRef[apps.Trace, int, Never]) -> None:
    """Waits until the worker started the attempt of `run`."""
    async with asyncio.timeout(20):
        while True:
            found = await app.state(run)
            assert isinstance(found, perennial.Found), found
            state = found.value.state
            if isinstance(state, perennial.TaskRunOpen) and state.code is perennial.TaskRunStateCode.RUNNING:
                return
            await asyncio.sleep(0.02)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_shared_async_body_does_not_start_after_its_attempt_ended_while_the_loop_of_its_child_was_busy(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    holder, late = tmp_path / 'holder', tmp_path / 'late'
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            holds = await sent(app, apps.holds_the_loop, apps.Trace(path=str(holder), seconds=4.0))
            await until(lambda: bool(_lines(holder)), seconds=20, what='the loop of the child is busy')
            waits = await sent(app, apps.writes_at_its_start, apps.Trace(path=str(late)))
            await _until_running(app, waits)
            cancelled = await app.cancel(waits, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='its body waits for the loop')
            assert isinstance(cancelled, perennial.Applied), cancelled
            late_out = await end(app, waits, seconds=30)
            holder_out = await end(app, holds, seconds=30)
            await asyncio.sleep(1.0)
    assert isinstance(late_out, perennial.NotCompleted) and isinstance(late_out.reason, perennial.Cancelled), late_out
    assert holder_out == perennial.Completed(1), holder_out
    assert _lines(late) == [], 'the body ran after its attempt had ended'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_run_whose_asyncio_task_blocks_the_loop_is_blamed_for_it_and_its_neighbour_is_not(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path, beside_path = tmp_path / 'culprit', tmp_path / 'neighbour'
    async with running_worker(_locator('stops_app'), db_url) as worker:
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            beside = await sent(app, apps.neighbour, apps.Trace(path=str(beside_path), seconds=25.0))
            await until(lambda: bool(_lines(beside_path)), seconds=20, what='the neighbour runs')
            culprit = await sent(app, apps.a_task_of_the_body_blocks_the_loop, apps.Trace(path=str(path), seconds=30.0))
            culprit_out = await end(app, culprit, seconds=60)
            beside_out = await end(app, beside, seconds=60)
        worker.send_signal(signal.SIGTERM)
        _, log = await asyncio.to_thread(worker.communicate, timeout=60)
    assert failure_code(culprit_out) is perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP
    assert failure_code(beside_out) is perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP
    # The log of the worker names the line that holds the loop.
    assert re.search(r'did not turn at \S*body_stop_apps\.py:\d+ in _hold_the_thread; killing the child', log), log


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'workflow',
    [apps.a_durable_body_blocks_the_loop_once, apps.an_inline_step_blocks_the_loop_once],
    ids=['durable_body', 'inline_step'],
)
async def test_a_run_beside_a_wake_up_that_blocks_the_loop_ends_as_its_neighbour(
    db_url: str, tmp_path: pathlib.Path, workflow: perennial.DurableFunction[apps.Trace, int, Never]
) -> None:
    path, beside_path = tmp_path / 'durable', tmp_path / 'neighbour'
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            beside = await sent(app, apps.neighbour, apps.Trace(path=str(beside_path), seconds=25.0))
            await until(lambda: bool(_lines(beside_path)), seconds=20, what='the neighbour runs')
            started = await app.start(workflow, apps.Trace(path=str(path), seconds=30.0))
            assert isinstance(started, perennial.Started), started
            beside_out = await end(app, beside, seconds=60)
            await end(app, started.run, seconds=60)
    assert failure_code(beside_out) is perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP


# --- what a body reads of a stop request


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_thread_that_a_blocking_body_starts_reads_the_stop_request_of_the_attempt(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'lines'
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            run = await sent(app, apps.helper_thread_reads_the_stop, apps.Trace(path=str(path), seconds=20.0))
            await until(lambda: bool(_lines(path)), seconds=20, what='the helper thread runs')
            cancelled = await app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='stop it')
            assert isinstance(cancelled, perennial.Applied), cancelled
            await until(lambda: len(_lines(path)) >= 2, seconds=25, what='the helper thread read a stop request')
    # guarantee: X12
    assert _lines(path) == ['watching', perennial.StopCause.TASK_RUN_CANCEL.value]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_an_async_body_of_a_draining_worker_reads_the_cancel_that_comes_after_the_drain(
    db_url: str, tmp_path: pathlib.Path
) -> None:
    path = tmp_path / 'lines'
    async with running_worker(_locator('stops_app'), db_url) as worker:
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            run = await sent(app, apps.writes_each_stop_cause, apps.Trace(path=str(path), seconds=15.0))
            await until(lambda: 'running' in _lines(path), seconds=20, what='the body runs')
            worker.send_signal(signal.SIGTERM)
            await until(lambda: len(_lines(path)) >= 2, seconds=20, what='the body read the drain')
            cancelled = await app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='stop it')
            assert isinstance(cancelled, perennial.Applied), cancelled
            await asyncio.to_thread(worker.wait, 40)
    # guarantee: X12
    assert _lines(path) == [
        'running',
        perennial.StopCause.WORKER_DRAINING.value,
        perennial.StopCause.TASK_RUN_CANCEL.value,
    ]


# --- a body that returns before its deadline a value that needs time to encode


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'task',
    [apps.returns_a_slow_value, apps.thread_returns_a_slow_value, apps.isolated_returns_a_slow_value],
    ids=['shared_async', 'shared_thread', 'isolated'],
)
async def test_a_body_that_returns_before_its_deadline_completes_when_the_encode_of_its_value_passes_the_deadline(
    db_url: str, task: perennial.Task[int, apps.SlowToEncode, Never]
) -> None:
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            out = await end(app, await sent(app, task, 7), seconds=40)
    # guarantee: X8
    assert isinstance(out, perennial.Completed), out
    assert out.value.number == 7


# --- a body that ends the interpreter or stops the loop


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('task', [apps.async_exit, apps.thread_exit], ids=['async', 'def'])
async def test_a_body_that_calls_sys_exit_ends_its_attempt_as_an_unhandled_exception(
    db_url: str, task: perennial.Task[int, int, Never]
) -> None:
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            out = await end(app, await sent(app, task, 3), seconds=40)
    assert failure_code(out) is perennial.BuiltInCode.UNHANDLED_EXCEPTION
    assert isinstance(out, perennial.NotCompleted) and isinstance(out.reason, perennial.BuiltInFailure)
    assert out.reason.detail == 'SystemExit: 3'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'task',
    [apps.async_exit, apps.stops_the_loop, apps.leaves_a_task_that_exits],
    ids=['sys_exit_in_the_body', 'loop_stop_in_the_body', 'sys_exit_in_a_task_of_the_body'],
)
async def test_a_neighbour_in_the_shared_child_completes_when_a_body_exits_or_stops_the_loop(
    db_url: str, tmp_path: pathlib.Path, task: perennial.Task[int, int, Never]
) -> None:
    path = tmp_path / 'neighbour'
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            beside = await sent(app, apps.neighbour, apps.Trace(path=str(path), seconds=5.0))
            await until(lambda: bool(_lines(path)), seconds=20, what='the neighbour runs')
            _ = await end(app, await sent(app, task, 3), seconds=40)
            beside_out = await end(app, beside, seconds=40)
    assert isinstance(beside_out, perennial.Completed), beside_out


# --- a body that waits for its stop request

WAITS_FOR_THE_STOP = pytest.mark.parametrize(
    'task', [apps.shared_waits_for_the_stop, apps.isolated_waits_for_the_stop], ids=['shared', 'isolated']
)


@pytest.mark.e2e
@pytest.mark.asyncio
@WAITS_FOR_THE_STOP
async def test_a_cancel_wakes_a_body_that_waits_for_its_stop_request(
    db_url: str, tmp_path: pathlib.Path, task: perennial.Task[apps.Trace, int, Never]
) -> None:
    path = tmp_path / 'lines'
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            run = await sent(app, task, apps.Trace(path=str(path), seconds=50.0))
            await until(lambda: bool(_lines(path)), seconds=20, what='the body waits')
            cancel = await app.cancel(run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='wait test')
            assert isinstance(cancel, perennial.Applied), cancel
            out = await end(app, run, seconds=30)
    assert _lines(path) == ['waiting', perennial.StopCause.TASK_RUN_CANCEL.value]
    assert isinstance(out, perennial.NotCompleted) and isinstance(out.reason, perennial.Cancelled), out


@pytest.mark.e2e
@pytest.mark.asyncio
@WAITS_FOR_THE_STOP
async def test_a_body_that_cancels_its_wait_for_a_stop_request_completes(
    db_url: str, tmp_path: pathlib.Path, task: perennial.Task[apps.Trace, int, Never]
) -> None:
    path = tmp_path / 'lines'
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            out = await end(app, await sent(app, task, apps.Trace(path=str(path), seconds=0.2)), seconds=30)
    assert _lines(path) == ['waiting']
    assert out == perennial.Completed(1), out


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(
    'task', [apps.shared_leaves_a_wait_open, apps.isolated_leaves_a_wait_open], ids=['shared', 'isolated']
)
async def test_a_wait_for_a_stop_request_that_a_body_leaves_open_costs_no_grace_and_no_child_process(
    db_url: str, tmp_path: pathlib.Path, task: perennial.Task[apps.Trace, int, Never]
) -> None:
    trace = apps.Trace(path=str(tmp_path / 'lines'))
    within = apps.LONG_GRACE.total_seconds() / 2
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            first = await end(app, await sent(app, task, trace), seconds=within)
            second = await end(app, await sent(app, task, trace), seconds=within)
    assert isinstance(first, perennial.Completed) and isinstance(second, perennial.Completed), (first, second)
    assert first.value == second.value, 'the child process was replaced after the first run'


# --- what a library reads of the asyncio tasks of a body


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_state_and_the_stack_of_the_asyncio_tasks_of_a_body_can_be_read(db_url: str) -> None:
    async with running_worker(_locator('stops_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            out = await end(app, await sent(app, apps.reads_its_asyncio_tasks, 1), seconds=40)
    assert out == perennial.Completed(['CORO_RUNNING with a stack: True', 'CORO_SUSPENDED with a stack: True']), out


# --- a start hook that gives an awaitable


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_the_awaitable_of_a_start_hook_runs_on_the_loop_of_the_bodies(db_url: str) -> None:
    async with running_worker(_locator('awaitable_hook_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            out = await end(app, await sent(app, apps.runs_on_the_loop_of_the_start_hook, 1), seconds=40)
    assert out == perennial.Completed(True), out


# --- a start hook that sets a task factory


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_a_task_factory_whose_own_coroutine_awaits_each_task_runs_the_bodies_and_their_tasks(db_url: str) -> None:
    traced = perennial.Completed(['traced', 'traced _part_of_a_traced_body'])
    async with running_worker(_locator('tracing_hook_app'), db_url):
        async with producer(apps.STOP_DEFS, db_url) as app:
            await wait_for_live_worker(app)
            of_a_task = await end(app, await sent(app, apps.names_its_traced_tasks, 1), seconds=40)
            started = await app.start(apps.a_durable_body_names_its_traced_tasks, 1)
            assert isinstance(started, perennial.Started), started
            of_an_inline_step = await end(app, started.run, seconds=40)
    assert of_a_task == traced, of_a_task
    assert of_an_inline_step == traced, of_an_inline_step
