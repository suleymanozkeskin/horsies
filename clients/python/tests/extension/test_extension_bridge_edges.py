# pyright: reportPrivateUsage=false, reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Extension bridge edges: uvloop, thread counts, cancelled and abandoned writes, blocking and async parity, the fork rule."""

from __future__ import annotations

import asyncio
import os
import pathlib
import sys
import threading
import time
from collections.abc import Callable, Coroutine
from datetime import timedelta

import psutil
import psycopg
import pytest
import uvloop

import perennial

import perennial.sets
from tests.extension.test_extension_bridge_invariants import _EXT_DEFS, _ext_echo, _ext_flow, _run_py
from tests.give_up_bounds import CLOSED_PORT_GIVE_UP

PY_ROOT = pathlib.Path(__file__).resolve().parents[2]
CONCURRENT_AWAITS = 1_000


def _own_loop_in_a_thread[T](
    factory: Callable[[], asyncio.AbstractEventLoop], body: Callable[[], Coroutine[object, object, T]]
) -> T:
    """Runs `body()` (an async function) on a new event loop of `factory` in its own thread and gives its result."""
    results: list[T] = []
    errors: list[BaseException] = []

    def run() -> None:
        loop = factory()
        try:
            results.append(loop.run_until_complete(body()))
        except BaseException as error:  # the test thread re-raises it
            errors.append(error)
        finally:
            loop.close()

    thread = threading.Thread(target=run)
    thread.start()
    thread.join(timeout=120)
    assert not thread.is_alive(), 'the loop thread did not end'
    if errors:
        raise errors[0]
    return results[0]


LOOP_FACTORIES = [
    pytest.param(asyncio.new_event_loop, id='asyncio'),
    pytest.param(uvloop.new_event_loop, id='uvloop'),
]


async def _installed_database(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(_EXT_DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    return created.value


# --- futures and threads, on asyncio and on uvloop


@pytest.mark.asyncio
@pytest.mark.parametrize('factory', LOOP_FACTORIES)
async def test_an_async_call_returns_a_future_of_the_calling_loop_and_its_outcome_is_the_database_time(
    db_url: str, factory: Callable[[], asyncio.AbstractEventLoop]
) -> None:
    from perennial._catalog import wire_ops as wo

    async with await _installed_database(db_url):

        async def body() -> tuple[bool, bool, object]:
            created = perennial.AsyncPerennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
            assert isinstance(created, perennial.Ok), created
            async with created.value as app:
                meta, values = wo.encode_read_database_time(wo.ReadDatabaseTimeReq())
                future = app._core.run_wire_async(meta, values)
                same_loop = future.get_loop() is asyncio.get_running_loop()
                ok, _, _ = await future
                return same_loop, ok, await app.ops.database_time()

        same_loop, ok, read = await asyncio.to_thread(_own_loop_in_a_thread, factory, body)
    assert same_loop and ok, (same_loop, ok)
    assert isinstance(read, perennial.Found), read


@pytest.mark.asyncio
@pytest.mark.parametrize('factory', LOOP_FACTORIES)
async def test_a_thousand_concurrent_awaits_add_no_os_thread_and_every_outcome_is_the_database_time(
    db_url: str, factory: Callable[[], asyncio.AbstractEventLoop]
) -> None:
    async with await _installed_database(db_url):

        async def body() -> tuple[int, int, list[perennial.sets.DatabaseTimeOutcome]]:
            created = perennial.AsyncPerennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
            assert isinstance(created, perennial.Ok), created
            async with created.value as app:
                assert isinstance(await app.ops.database_time(), perennial.Found)
                before = psutil.Process().num_threads()
                results = list(await asyncio.gather(*(app.ops.database_time() for _ in range(CONCURRENT_AWAITS))))
                return before, psutil.Process().num_threads(), results

        before, after, results = await asyncio.to_thread(_own_loop_in_a_thread, factory, body)
    assert len(results) == CONCURRENT_AWAITS and all(isinstance(r, perennial.Found) for r in results)
    assert after <= before, f'{CONCURRENT_AWAITS} concurrent awaits grew the OS threads: {before} -> {after}'


_IDLE_PRODUCER_THREADS_SCRIPT = """
import asyncio
import psutil
import perennial
from tests.extension.test_extension_bridge_invariants import _EXT_DEFS, _ext_echo


async def main() -> None:
    created = await perennial.TestRuntime.create(_EXT_DEFS, url={url!r})
    assert isinstance(created, perennial.Ok), created
    async with created.value:
        producer_created = perennial.AsyncPerennial.create(_EXT_DEFS, database=perennial.Database(url={url!r}))
        assert isinstance(producer_created, perennial.Ok), producer_created
        async with producer_created.value as producer:
            assert isinstance(await producer.send(_ext_echo, 'first'), perennial.Sent)
            after_first = psutil.Process().num_threads()
            for n in range(25):
                assert isinstance(await producer.send(_ext_echo, f'burst-{{n}}'), perennial.Sent)
            await asyncio.sleep(0.5)
            idle = psutil.Process().num_threads()
    print('AFTER_FIRST', after_first)
    print('IDLE', idle)


asyncio.run(main())
"""


@pytest.mark.asyncio
async def test_a_producer_that_sent_once_and_then_sits_idle_keeps_exactly_the_core_threads(db_url: str) -> None:
    # A fresh process has the Python main thread, two runtime worker threads, and the log forwarder. A tokio
    # blocking-pool thread has a keep-alive and is runtime work, not a core thread; this child runs no blocking task
    # before the count, so no transient thread can end in the idle window.
    proc = await asyncio.to_thread(_run_py, _IDLE_PRODUCER_THREADS_SCRIPT.format(url=db_url), timeout=90.0)
    assert proc.returncode == 0, f'stdout={proc.stdout}\nstderr={proc.stderr}'
    reported: dict[str, int] = {}
    for line in proc.stdout.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0] in ('AFTER_FIRST', 'IDLE'):
            reported[parts[0]] = int(parts[1])
    assert reported == {'AFTER_FIRST': 4, 'IDLE': 4}, f'unexpected thread counts: {reported}; stdout={proc.stdout!r}; stderr={proc.stderr!r}'


# --- cancel of an awaited call


@pytest.mark.asyncio
async def test_a_cancel_reaches_an_awaited_write_and_the_write_runs_to_its_end_without_an_outcome_for_the_caller(
    db_url: str,
) -> None:
    async with await _installed_database(db_url) as rt:
        key = perennial.Once('edge-cancelled-write', keep=timedelta(minutes=5))
        started = time.monotonic()
        write = asyncio.create_task(rt.app.send_keyed(_ext_echo, 'cancelled', key=key))
        await asyncio.sleep(0)
        write.cancel()
        with pytest.raises(asyncio.CancelledError):
            await write
        elapsed = time.monotonic() - started
        assert await _until(lambda: _run_count(db_url) == 1, seconds=20), 'the cancelled write was never written'
        replay = await rt.app.send_keyed(_ext_echo, 'cancelled', key=key)
        read = asyncio.create_task(rt.app.wait(perennial.TaskRunRef.of_id(replay.run.id), max_wait=timedelta(seconds=3)))  # type: ignore[union-attr]  # SAFETY: the keyed send gave a `Sent` here: the first send of this test is written, so the replay is its run
        await asyncio.sleep(0.05)
        read.cancel()
        with pytest.raises(asyncio.CancelledError):
            await read
        later = await rt.app.ops.database_time()
        with psycopg.connect(db_url) as connection:
            runs = connection.execute('SELECT count(*) FROM perennial.perennial_task_runs').fetchall()  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
    assert elapsed < 2.0, f'the cancel took {elapsed:.2f}s'
    assert isinstance(replay, perennial.AlreadySent), 'the cancelled write was written'
    assert runs == [(1,)] and isinstance(later, perennial.Found)


# --- a caller that leaves a blocking call


_LEAVE_SCRIPT = """
import signal, sys, time
from datetime import timedelta
import perennial
from tests.extension.test_extension_bridge_invariants import _EXT_DEFS, _ext_echo

def _on_alarm(signum, frame):
    raise KeyboardInterrupt('the caller leaves')

signal.signal(signal.SIGALRM, _on_alarm)
created = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url={url!r}))
assert isinstance(created, perennial.Ok), created
with created.value as app:
    assert isinstance(app.ops.database_time(), perennial.Found)
    left_after = None
    for _ in range(40):
        started = time.monotonic()
        signal.setitimer(signal.ITIMER_REAL, 0.3)
        try:
            answer = app.send(_ext_echo, 'left-write')
        except KeyboardInterrupt:
            left_after = time.monotonic() - started
            break
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0.0)
        # a fresh database opens its id range at the first sends: a transient answer, then the write blocks
        assert isinstance(answer, perennial.NotSent) and isinstance(answer.reason, perennial.TransientError), answer
        assert answer.reason.code is perennial.TransientCode.ID_RANGE_NOT_OPEN, answer
        time.sleep(0.25)
    assert left_after is not None, 'the write never blocked'
    print('LEFT_WRITE', round(left_after, 3), flush=True)
    time.sleep({wait_seconds})
    assert isinstance(app.ops.database_time(), perennial.Found)
    print('LATER_CALL_WORKS', flush=True)
"""


@pytest.mark.asyncio
async def test_a_blocking_write_that_its_caller_leaves_by_a_signal_still_runs_to_its_end_and_a_later_call_works(
    db_url: str,
) -> None:
    async with await _installed_database(db_url):
        holder = await psycopg.AsyncConnection.connect(db_url)
        child: asyncio.subprocess.Process | None = None
        try:
            await holder.execute('LOCK TABLE perennial.perennial_task_runs IN ACCESS EXCLUSIVE MODE')
            script = _LEAVE_SCRIPT.format(url=db_url, wait_seconds=2.5)
            child = await asyncio.create_subprocess_exec(
                sys.executable, '-c', script, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
                env=dict(os.environ, PYTHONPATH=str(PY_ROOT), PYTHONDONTWRITEBYTECODE='1'), cwd=str(PY_ROOT),
            )
            assert child.stdout is not None
            waiting = await _until(lambda: _writes_waiting_for_the_lock(db_url) >= 1, seconds=60)
            assert waiting, 'no statement of the child waited for the lock on perennial_task_runs'
            lines: list[bytes] = []
            while not lines or not lines[-1].startswith(b'LEFT_WRITE'):
                line = await asyncio.wait_for(child.stdout.readline(), timeout=60)
                assert line, 'the child ended before it left the write'
                lines.append(line)
            still_waiting = _writes_waiting_for_the_lock(db_url)
            await holder.rollback()
            rest, err = await asyncio.wait_for(child.communicate(), timeout=60)
            out = b''.join(lines) + rest
            after = _run_count(db_url)
        finally:
            # the lock must be free before the database is dropped, also when an assertion above failed
            await holder.rollback()
            await holder.close()
            if child is not None and child.returncode is None:
                child.kill()
                await child.wait()
    assert still_waiting >= 1, 'the write did not wait for the lock after its caller had left'
    assert child is not None and child.returncode == 0, (out, err)
    assert b'LEFT_WRITE' in out and b'LATER_CALL_WORKS' in out, out
    left_after = float(out.split(b'LEFT_WRITE')[1].split()[0])
    assert left_after < 1.5, f'the signal took {left_after}s to end the blocked write'
    assert after == 1, 'the write that its caller left ran to its end once the lock was free'


def _writes_waiting_for_the_lock(db_url: str) -> int:
    """The number of lock requests on `perennial.perennial_task_runs` that are not granted (read from `pg_locks`, which takes no lock on the table)."""
    query = (
        'SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation '
        "JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'perennial' "
        "AND c.relname = 'perennial_task_runs' AND NOT l.granted"
    )
    with psycopg.connect(db_url) as connection:
        ((count,),) = connection.execute(query).fetchall()  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
    return int(count)


async def _until(condition: Callable[[], bool], *, seconds: float) -> bool:
    """Polls `condition()` every 50 ms for at most `seconds`; true when it held."""
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        await asyncio.sleep(0.05)
    return bool(condition())


def _run_count(db_url: str) -> int:
    with psycopg.connect(db_url) as connection:
        ((count,),) = connection.execute('SELECT count(*) FROM perennial.perennial_task_runs').fetchall()  # pyright: ignore[reportArgumentType]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
    return int(count)


@pytest.mark.asyncio
async def test_a_signal_ends_a_blocking_workflow_wait_and_the_run_stays_active_and_a_later_cancel_still_applies(
    db_url: str,
) -> None:
    async with await _installed_database(db_url) as rt:
        started = await rt.app.start(_ext_flow, 7)
        assert isinstance(started, perennial.Started), started
        script = f"""
import signal, time
from datetime import timedelta
import perennial
from tests.extension.test_extension_bridge_invariants import _EXT_DEFS, _ext_flow

def _on_alarm(signum, frame):
    raise KeyboardInterrupt('interrupt')

signal.signal(signal.SIGALRM, _on_alarm)
created = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url={db_url!r}))
assert isinstance(created, perennial.Ok), created
with created.value as app:
    wid = perennial.WorkflowRunId.parse({started.run.id.to_text()!r}).value
    ref = _ext_flow.ref(wid)
    t0 = time.monotonic()
    signal.setitimer(signal.ITIMER_REAL, 0.15)
    try:
        app.wait(ref, max_wait=timedelta(seconds=30))
        raise AssertionError('wait returned')
    except KeyboardInterrupt:
        print('ENDED_IN', round(time.monotonic() - t0, 3), flush=True)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0.0)
    state = app.state(ref)
    assert isinstance(state, perennial.Found), state
    print('STATE', type(state.value.state).__name__, flush=True)
    cancelled = app.cancel(ref, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='after the interrupt')
    print('CANCEL', type(cancelled).__name__, flush=True)
"""
        proc = await asyncio.to_thread(_run_py, script)
    assert proc.returncode == 0, (proc.stdout, proc.stderr)
    assert float(proc.stdout.split('ENDED_IN')[1].split()[0]) < 1.5, proc.stdout
    assert 'STATE WorkflowRunOpen' in proc.stdout and 'CANCEL Applied' in proc.stdout, proc.stdout


# --- the blocking form gives the outcome of the awaitable form


def _shape(outcome: object) -> str:  # SAFETY: the outcome of any call of the app, each call with its own outcome type
    """The class of an outcome, and the class and code of its reason: what the two forms must share."""
    reason = getattr(outcome, 'reason', None)
    if reason is None:
        return type(outcome).__name__
    return f'{type(outcome).__name__}({type(reason).__name__}:{getattr(reason, "code", None)})'


@pytest.mark.asyncio
async def test_each_blocking_call_on_a_workflow_gives_the_outcome_shape_of_its_awaitable_form(db_url: str) -> None:
    async with await _installed_database(db_url) as rt:
        started = await rt.app.start_keyed(_ext_flow, 3, key=perennial.Once('edge-wf', keep=timedelta(days=1)))
        assert isinstance(started, perennial.Started), started
        ref = started.run
        key = perennial.Once('edge-wf', keep=timedelta(days=1))

        def blocking() -> dict[str, str]:
            created = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
            assert isinstance(created, perennial.Ok), created
            with created.value as sync_app:
                return {
                    'keyed_same': _shape(sync_app.start_keyed(_ext_flow, 3, key=key)),
                    'keyed_conflict': _shape(sync_app.start_keyed(_ext_flow, 4, key=key)),
                    'state': _shape(sync_app.state(ref)),
                    'input': _shape(sync_app.input(ref)),
                    'steps': _shape(sync_app.steps(ref, page_size=10)),
                    'pause': _shape(sync_app.pause(ref, reason='edge')),
                    'resume': _shape(sync_app.resume(ref, reason='edge')),
                    'cancel': _shape(sync_app.cancel(ref, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='edge')),
                }

        sync_shapes = await asyncio.to_thread(blocking)
        await rt.run_until_idle(max_items=500)
        async_shapes = {
            'keyed_same': _shape(await rt.app.start_keyed(_ext_flow, 3, key=key)),
            'keyed_conflict': _shape(await rt.app.start_keyed(_ext_flow, 4, key=key)),
            'state': _shape(await rt.app.state(ref)),
            'input': _shape(await rt.app.input(ref)),
            'steps': _shape(await rt.app.steps(ref, page_size=10)),
        }
    for name, shape in async_shapes.items():
        assert sync_shapes[name] == shape, (name, sync_shapes[name], shape)
    assert sync_shapes['keyed_same'] == 'AlreadyStarted' and sync_shapes['keyed_conflict'] == 'KeyConflict'
    assert sync_shapes['pause'] == 'Applied' and sync_shapes['resume'] == 'Applied' and sync_shapes['cancel'] == 'Applied'


@pytest.mark.asyncio
async def test_each_blocking_read_and_command_on_a_run_that_does_not_exist_gives_the_outcome_shape_of_the_awaitable_form(
    db_url: str,
) -> None:
    async with await _installed_database(db_url) as rt:
        sent = await rt.app.start(_ext_flow, 1)
        assert isinstance(sent, perennial.Started), sent
        parsed_ghost = perennial.WorkflowRunId.parse(_unused_workflow_id())
        assert isinstance(parsed_ghost, perennial.Ok), parsed_ghost
        ghost = _ext_flow.ref(parsed_ghost.value)

        def blocking() -> dict[str, str]:
            created = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
            assert isinstance(created, perennial.Ok), created
            with created.value as sync_app:
                return {
                    'state': _shape(sync_app.state(ghost)),
                    'wait': _shape(sync_app.wait(ghost, max_wait=timedelta(seconds=1))),
                    'steps': _shape(sync_app.steps(ghost, page_size=5)),
                    'pause': _shape(sync_app.pause(ghost, reason='ghost')),
                    'resume': _shape(sync_app.resume(ghost, reason='ghost')),
                    'cancel': _shape(sync_app.cancel(ghost, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='ghost')),
                }

        sync_shapes = await asyncio.to_thread(blocking)
        async_shapes = {
            'state': _shape(await rt.app.state(ghost)),
            'wait': _shape(await rt.app.wait(ghost, max_wait=timedelta(seconds=1))),
            'steps': _shape(await rt.app.steps(ghost, page_size=5)),
            'pause': _shape(await rt.app.pause(ghost, reason='ghost')),
            'resume': _shape(await rt.app.resume(ghost, reason='ghost')),
            'cancel': _shape(await rt.app.cancel(ghost, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='ghost')),
        }
    assert sync_shapes == async_shapes, (sync_shapes, async_shapes)
    assert all('NotRead' in s or 'NotApplied' in s or 'NotCompleted' in s or 'NotFound' in s for s in sync_shapes.values()), sync_shapes


def _unused_workflow_id() -> str:
    """A well-formed workflow run id that no run has: the id of a run that was never committed."""
    import uuid

    from perennial import _core

    return _core.format_workflow_run_id(uuid.uuid4())


@pytest.mark.asyncio
async def test_each_blocking_monitoring_call_gives_the_outcome_shape_of_its_awaitable_form(db_url: str) -> None:
    async with await _installed_database(db_url) as rt:

        def blocking() -> dict[str, str]:
            created = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
            assert isinstance(created, perennial.Ok), created
            with created.value as sync_app:
                return {
                    'health': _shape(sync_app.ops.health()),
                    'database_time': _shape(sync_app.ops.database_time()),
                    'check_live': _shape(sync_app.ops.check_live()),
                    'list_runs': _shape(sync_app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=5)),
                    'queue': _shape(sync_app.queues.state('ext_q')),
                    'schedule': _shape(sync_app.schedules.state('no-such-schedule')),
                }

        sync_shapes = await asyncio.to_thread(blocking)
        app = rt.app
        async_shapes = {
            'health': _shape(await app.ops.health()),
            'database_time': _shape(await app.ops.database_time()),
            'check_live': _shape(await app.ops.check_live()),
            'list_runs': _shape(await app.ops.list_runs(perennial.RunFilter.open_task_runs(), page_size=5)),
            'queue': _shape(await app.queues.state('ext_q')),
            'schedule': _shape(await app.schedules.state('no-such-schedule')),
        }
    assert sync_shapes == async_shapes, (sync_shapes, async_shapes)


@pytest.mark.asyncio
async def test_each_blocking_form_on_an_unreachable_database_fails_with_the_class_and_code_of_the_awaitable_form(
    db_url: str,
) -> None:
    unreachable = perennial.Database(url='postgresql://postgres@127.0.0.1:1/x?connect_timeout=1')
    async with await _installed_database(db_url):

        def blocking() -> dict[str, str]:
            created = perennial.Perennial.create(_EXT_DEFS, database=unreachable, give_up_after=CLOSED_PORT_GIVE_UP)
            assert isinstance(created, perennial.Ok), created
            with created.value as sync_app:
                return {
                    'start': _shape(sync_app.start(_ext_flow, 1)),
                    'send': _shape(sync_app.send(_ext_echo, 'x')),
                    'database_time': _shape(sync_app.ops.database_time()),
                    'health': _shape(sync_app.ops.health()),
                    'check_live': _shape(sync_app.ops.check_live()),
                }

        sync_shapes = await asyncio.to_thread(blocking)
        created_async = perennial.AsyncPerennial.create(_EXT_DEFS, database=unreachable, give_up_after=CLOSED_PORT_GIVE_UP)
        assert isinstance(created_async, perennial.Ok), created_async
        async with created_async.value as app:
            async_shapes = {
                'start': _shape(await app.start(_ext_flow, 1)),
                'send': _shape(await app.send(_ext_echo, 'x')),
                'database_time': _shape(await app.ops.database_time()),
                'health': _shape(await app.ops.health()),
                'check_live': _shape(await app.ops.check_live()),
            }
    assert sync_shapes == async_shapes, (sync_shapes, async_shapes)
    assert all('DATABASE_UNREACHABLE' in shape for name, shape in sync_shapes.items() if name != 'health'), sync_shapes


# --- the fork rule


_FORK_SCRIPT = """
import asyncio, os
import perennial
import perennial._core as core
from tests.extension.test_extension_bridge_invariants import _EXT_DEFS

async def _async_call(app):
    return await app.ops.database_time()

def _answer(label, call):
    try:
        call()
        return label + ':RETURNED'
    except BaseException as error:
        args = getattr(error, 'args', ())
        return label + ':' + type(error).__name__ + ':' + ':'.join(str(a) for a in args[:2])

created = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url={url!r}))
assert isinstance(created, perennial.Ok), created
async_created = perennial.AsyncPerennial.create(_EXT_DEFS, database=perennial.Database(url={url!r}))
assert isinstance(async_created, perennial.Ok), async_created
async_app = async_created.value
with created.value as app:
    assert isinstance(app.ops.database_time(), perennial.Found)
    assert isinstance(asyncio.run(_async_call(async_app)), perennial.Found)
    parent_pid = os.getpid()
    read, write = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(read)
        answers = [
            _answer('pure', lambda: core.parse_task_run_id('tr_AQEBoohZBmZzXLk_OHQz-Ho86TGlyQ')),
            _answer('blocking', lambda: app.ops.database_time()),
            _answer('async', lambda: asyncio.run(_async_call(async_app))),
        ]
        os.write(write, ('state=' + core.core_state() + ' child=' + str(os.getpid()) + ' ' + ' '.join(answers)).encode())
        os._exit(0)
    os.close(write)
    reported = os.read(read, 4096).decode()
    os.waitpid(pid, 0)
    print('CHILD parent=' + str(parent_pid) + ' ' + reported, flush=True)
    assert core.core_state() == 'running'
    assert isinstance(app.ops.database_time(), perennial.Found)
    print('PARENT_PING_OK', flush=True)
"""


@pytest.mark.asyncio
async def test_a_fork_after_the_core_started_refuses_the_blocking_and_the_async_call_with_both_pids_and_the_parent_goes_on(
    db_url: str,
) -> None:
    async with await _installed_database(db_url):
        proc = await asyncio.to_thread(_run_py, _FORK_SCRIPT.format(url=db_url))
    assert proc.returncode == 0, (proc.stdout, proc.stderr)
    child = next(line for line in proc.stdout.splitlines() if line.startswith('CHILD'))
    fields = dict(part.split('=', 1) for part in child.split()[1:4])
    parent_pid, child_pid = fields['parent'], fields['child']
    assert fields['state'] == 'inherited', child
    assert 'pure:RETURNED' in child, 'a pure text-form call needs no core runtime and works after a fork'
    for label in ('blocking', 'async'):
        assert f'{label}:ForkedAfterCoreStart:{parent_pid}:{child_pid}' in child, child
    assert 'PARENT_PING_OK' in proc.stdout


_POOL_SCRIPT = """
import multiprocessing, os, time
import perennial
import perennial._core as core
from tests.extension.test_extension_bridge_invariants import _EXT_DEFS

APP = None

def work(_):
    state = core.core_state()
    try:
        APP.ops.database_time()
        return state, 'RETURNED', '', os.getpid()
    except BaseException as error:
        return state, type(error).__name__, ':'.join(str(a) for a in error.args[:2]), os.getpid()

created = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url={url!r}))
assert isinstance(created, perennial.Ok), created
with created.value as app:
    APP = app
    assert isinstance(app.ops.database_time(), perennial.Found)
    started = time.monotonic()
    with multiprocessing.get_context('fork').Pool(1) as pool:
        state, error_class, pids, worker_pid = pool.apply(work, (0,))
    elapsed = time.monotonic() - started
    print('POOL', state, error_class, pids, worker_pid, os.getpid(), round(elapsed, 2), flush=True)
    assert isinstance(app.ops.database_time(), perennial.Found)
    print('PARENT_PING_OK', flush=True)
"""


@pytest.mark.asyncio
async def test_a_fork_pool_worker_started_after_the_core_inherits_its_state_and_its_refusal_names_both_pids(
    db_url: str,
) -> None:
    async with await _installed_database(db_url):
        proc = await asyncio.to_thread(_run_py, _POOL_SCRIPT.format(url=db_url))
    assert proc.returncode == 0, (proc.stdout, proc.stderr)
    line = next(line for line in proc.stdout.splitlines() if line.startswith('POOL'))
    _, state, error_class, pids, worker_pid, parent_pid, elapsed = line.split()
    assert (state, error_class) == ('inherited', 'ForkedAfterCoreStart'), line
    assert pids == f'{parent_pid}:{worker_pid}', 'the refusal names the pid of the core and the pid of the worker'
    assert float(elapsed) < 10.0
    assert 'PARENT_PING_OK' in proc.stdout


@pytest.mark.asyncio
async def test_the_health_read_on_an_unreachable_database_is_not_read_with_a_transient_unreachable_reason() -> None:
    created = perennial.AsyncPerennial.create(
        _EXT_DEFS,
        database=perennial.Database(url='postgresql://postgres@127.0.0.1:1/x?connect_timeout=1'),
        give_up_after=CLOSED_PORT_GIVE_UP,
    )
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        outcome = await app.ops.health()
    assert isinstance(outcome, perennial.NotRead) and isinstance(outcome.reason, perennial.TransientError), outcome
    assert outcome.reason.code is perennial.TransientCode.DATABASE_UNREACHABLE, outcome


@pytest.mark.asyncio
async def test_closing_the_test_runtime_after_a_cancelled_wait_does_not_wait_for_the_max_wait_of_that_wait(
    db_url: str,
) -> None:
    runtime = await _installed_database(db_url)
    sent = await runtime.app.send(_ext_echo, 'never-run')
    assert isinstance(sent, perennial.Sent), sent
    waiter = asyncio.create_task(runtime.app.wait(sent.run, max_wait=timedelta(seconds=8)))
    await asyncio.sleep(0.1)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter
    started = time.monotonic()
    await runtime.close()
    closed_in = time.monotonic() - started
    assert closed_in < 3.0, f'close took {closed_in:.1f}s after a cancelled wait of 8 s'
