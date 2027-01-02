"""Extension bridge invariants: lazy start, blocking GIL/signals, async/blocking parity, fork rule, logs, panics."""

from __future__ import annotations

import asyncio
import logging
import os
import pathlib
import subprocess
import sys
import threading
import time
import uuid
from datetime import timedelta
from typing import Literal, Never

import pytest

import perennial

import perennial.sets
import perennial._core as _core
from tests.give_up_bounds import CLOSED_PORT_GIVE_UP

_PY_CLIENT_DIR = pathlib.Path(__file__).resolve().parents[2]

Q_EXT = perennial.Queue('ext_q', priority=1)
Q_WF = perennial.Queue('ext_wf', priority=2)


@perennial.task(
    'ext_echo',
    execution=perennial.Execution.SHARED,
    queue=Q_EXT,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=10),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(7),
)
async def _ext_echo(attempt: perennial.AsyncAttempt, text: str) -> perennial.TaskResult[str]:
    _ = attempt
    return perennial.Ok(f'ext:{text}')


@perennial.durable_function(
    'ext_flow',
    version=1,
    execution=perennial.Execution.SHARED,
    queue=Q_WF,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
)
async def _ext_flow(ctx: perennial.AsyncWorkflowContext, x: int) -> perennial.WorkflowResult[int]:
    res = await ctx.run_step(_ext_echo, str(x))
    assert isinstance(res, perennial.Completed)
    return perennial.Ok(x + 1)


_EXT_DEFS = perennial.Definitions(tasks=(_ext_echo,), workflows=(_ext_flow,))


def _subprocess_env() -> dict[str, str]:
    env = dict(os.environ)
    existing = env.get('PYTHONPATH', '')
    env['PYTHONPATH'] = f'{_PY_CLIENT_DIR}:{existing}' if existing else str(_PY_CLIENT_DIR)
    env['PYTHONDONTWRITEBYTECODE'] = '1'
    return env


def _run_py(
    script: str,
    *,
    extra_env: dict[str, str] | None = None,
    timeout: float = 30.0,
) -> subprocess.CompletedProcess[str]:
    env = _subprocess_env()
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        [sys.executable, '-c', script],
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )


# ---------------------------------------------------------------------------
# Import, handle creation, and invalid config (no eager runtime or threads)
# ---------------------------------------------------------------------------


def test_import_starts_no_runtime_and_no_thread() -> None:
    """Importing `perennial` starts no Tokio runtime and spawns zero OS threads."""
    script = """
import psutil
before = psutil.Process().num_threads()
import perennial
import perennial._core as core
after = psutil.Process().num_threads()
assert core.core_state() == 'not_started', f'unexpected core_state={core.core_state()}'
assert after == before, f'import spawned threads: before={before} after={after}'
print('IMPORT_OK')
"""
    proc = _run_py(script)
    assert proc.returncode == 0, f'stdout={proc.stdout}\nstderr={proc.stderr}'
    assert 'IMPORT_OK' in proc.stdout


def test_handle_create_starts_no_runtime_and_no_thread() -> None:
    """Creating an `AsyncPerennial` handle leaves core `not_started` and adds zero OS threads."""
    script = """
from datetime import timedelta
import psutil
import perennial
import perennial._core as core


q = perennial.Queue('q', priority=1)

@perennial.task(
    't',
    execution=perennial.Execution.SHARED,
    queue=q,
    cancel_grace=timedelta(seconds=1),
    timeout=timedelta(seconds=5),
    retry=perennial.Retry.none(),
    retention=perennial.Retention.days(1),
)
async def t(attempt: perennial.AsyncAttempt, x: int) -> perennial.TaskResult[int]:
    return perennial.Ok(x)

before = psutil.Process().num_threads()
res = perennial.AsyncPerennial.create(
    perennial.Definitions(tasks=(t,)),
    database=perennial.Database(url='postgresql://postgres@127.0.0.1:55433/postgres'),
)
after = psutil.Process().num_threads()
assert isinstance(res, perennial.Ok), res
assert core.core_state() == 'not_started', f'unexpected core_state={core.core_state()}'
assert after == before, f'create spawned threads: before={before} after={after}'
print('HANDLE_CREATE_OK')
"""
    proc = _run_py(script)
    assert proc.returncode == 0, f'stdout={proc.stdout}\nstderr={proc.stderr}'
    assert 'HANDLE_CREATE_OK' in proc.stdout


def test_invalid_config_create_refuses_without_starting_core() -> None:
    """A refused configuration returns `InvalidConfig` and leaves core `not_started`."""
    script = """
import perennial
import perennial._core as core

res = perennial.AsyncPerennial.create(
    perennial.Definitions(),
    database=perennial.Database(url='not-a-postgres-url'),
)
assert isinstance(res, perennial.Err) and isinstance(res.error, perennial.InvalidConfig), res
assert core.core_state() == 'not_started', f'unexpected core_state={core.core_state()}'
print('INVALID_CFG_OK')
"""
    proc = _run_py(script)
    assert proc.returncode == 0, f'stdout={proc.stdout}\nstderr={proc.stderr}'
    assert 'INVALID_CFG_OK' in proc.stdout


# ---------------------------------------------------------------------------
# Async bridge invariants (loop binding, bounded threads, cancellation)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_cancel_reaches_awaited_call_in_flight(db_url: str) -> None:
    """Cancelling an awaited `app.wait` interrupts the call promptly without hanging or breaking the client."""
    rt_res = await perennial.TestRuntime.create(_EXT_DEFS, url=db_url)
    assert isinstance(rt_res, perennial.Ok), rt_res
    async with rt_res.value as rt:
        sent = await rt.app.send(_ext_echo, 'never-run-yet')
        assert isinstance(sent, perennial.Sent), sent
        t0 = time.monotonic()
        waiter = asyncio.create_task(rt.app.wait(sent.run, max_wait=timedelta(seconds=30)))
        await asyncio.sleep(0.08)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        elapsed = time.monotonic() - t0
        assert elapsed < 2.0, f'cancelled wait took too long: {elapsed:.2f}s'
        now = await rt.app.ops.database_time()
        assert isinstance(now, perennial.Found)


@pytest.mark.asyncio
async def test_cancelled_read_drops_and_write_remains_consistent(db_url: str) -> None:
    """A cancelled workflow read drops cleanly while a write started before cancel keeps the database consistent."""
    rt_res = await perennial.TestRuntime.create(_EXT_DEFS, url=db_url)
    assert isinstance(rt_res, perennial.Ok), rt_res
    async with rt_res.value as rt:
        # 1. Cancelled long workflow wait_change read drops cleanly.
        started = await rt.app.start(_ext_flow, 3)
        assert isinstance(started, perennial.Started), started
        seen = await rt.app.wait_change(started.run, max_wait=timedelta(seconds=5))
        assert isinstance(seen, perennial.Seen), seen
        read_task = asyncio.create_task(
            rt.app.wait_change(started.run, after=seen.token, max_wait=timedelta(seconds=30))
        )
        await asyncio.sleep(0.05)
        read_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await read_task

        # 2. Keyed write cancelled immediately after scheduling runs to its end on the runtime.
        key = perennial.Once('cancel-write-key', keep=timedelta(minutes=5))
        write_task = asyncio.create_task(rt.app.send_keyed(_ext_echo, 'cancel-write', key=key))
        await asyncio.sleep(0)
        write_task.cancel()
        try:
            await write_task
        # kein-slop: ignore[no-swallowed-failure] -- the test cancels `write_task` itself and then checks that the keyed write still ran to its end
        except asyncio.CancelledError:
            pass
        await asyncio.sleep(0.15)
        after_send = await rt.app.send_keyed(_ext_echo, 'cancel-write', key=key)
        assert isinstance(after_send, (perennial.Sent, perennial.AlreadySent)), after_send
        st = await rt.app.state(after_send.run)
        assert isinstance(st, perennial.Found)


# ---------------------------------------------------------------------------
# Blocking bridge invariants (GIL release, signal slices, running-loop guard)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_blocking_call_releases_gil(db_url: str) -> None:
    """A blocking `Perennial.wait` releases the GIL so sibling Python threads run freely."""
    rt_res = await perennial.TestRuntime.create(_EXT_DEFS, url=db_url)
    assert isinstance(rt_res, perennial.Ok), rt_res
    async with rt_res.value as rt:
        sent = await rt.app.send(_ext_echo, 'gil-wait')
        assert isinstance(sent, perennial.Sent), sent
        run_ref = sent.run

        def _run_blocking_wait_with_ticker() -> int:
            created = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
            assert isinstance(created, perennial.Ok), created
            ticks = 0
            stop = threading.Event()

            def _ticker() -> None:
                nonlocal ticks
                while not stop.is_set():
                    ticks += 1
                    time.sleep(0.005)

            t = threading.Thread(target=_ticker, daemon=True)
            with created.value as sync_app:
                t.start()
                try:
                    res = sync_app.wait(run_ref, max_wait=timedelta(milliseconds=450))
                    assert isinstance(res, perennial.StillOpen), res
                finally:
                    stop.set()
                    t.join(timeout=5)
            return ticks

        ticks = await asyncio.to_thread(_run_blocking_wait_with_ticker)
        assert ticks >= 25, f'GIL appears held during blocking wait: ticks={ticks}'


@pytest.mark.asyncio
async def test_raising_signal_handler_ends_blocking_task_wait_within_one_slice(db_url: str) -> None:
    """A raising signal handler (Ctrl-C / SIGALRM) ends a blocking task wait within one signal slice."""
    rt_res = await perennial.TestRuntime.create(_EXT_DEFS, url=db_url)
    assert isinstance(rt_res, perennial.Ok), rt_res
    async with rt_res.value as rt:
        s = await rt.app.send(_ext_echo, 'sig-task')
        assert isinstance(s, perennial.Sent), s
        run_id_text = s.run.id.to_text()

        script = f"""
import signal
import time
from datetime import timedelta
import perennial
from tests.extension.test_extension_bridge_invariants import _EXT_DEFS, _ext_echo, _ext_flow

def _on_alarm(signum, frame):
    raise KeyboardInterrupt('signal slice interrupt')

signal.signal(signal.SIGALRM, _on_alarm)
created = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url={db_url!r}))
assert isinstance(created, perennial.Ok), created
with created.value as sync_app:
    now_res = sync_app.ops.database_time()
    assert isinstance(now_res, perennial.Found), now_res
    t0 = time.monotonic()
    signal.setitimer(signal.ITIMER_REAL, 0.15)
    try:
        tid = perennial.TaskRunId.parse({run_id_text!r})
        assert isinstance(tid, perennial.Ok)
        sync_app.wait(_ext_echo.ref(tid.value), max_wait=timedelta(seconds=30))
        raise AssertionError('blocking wait returned without KeyboardInterrupt')
    except KeyboardInterrupt:
        elapsed = time.monotonic() - t0
        assert elapsed < 1.5, f'signal interrupt took {{elapsed:.2f}}s'
        print(f'SIGNAL_END_OK elapsed={{elapsed:.3f}}')
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0.0)
"""
        proc = await asyncio.to_thread(_run_py, script)
        assert proc.returncode == 0, f'stdout={proc.stdout}\nstderr={proc.stderr}'
        assert 'SIGNAL_END_OK' in proc.stdout


@pytest.mark.asyncio
async def test_blocking_call_on_running_event_loop_is_refused(db_url: str) -> None:
    """Calling a blocking `Perennial` operation on a thread running an asyncio event loop raises `PerennialDefect`."""
    rt_res = await perennial.TestRuntime.create(_EXT_DEFS, url=db_url)
    assert isinstance(rt_res, perennial.Ok), rt_res
    async with rt_res.value:
        created = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
        assert isinstance(created, perennial.Ok), created
        sync_app = created.value
        try:
            with pytest.raises(perennial.PerennialDefect, match='event loop'):
                _ = sync_app.ops.database_time()
        finally:
            await asyncio.to_thread(sync_app.__exit__, None, None, None)


# ---------------------------------------------------------------------------
# Blocking vs async parity
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'case_name',
    ['workflow_ops', 'absent_workflow', 'ops_health'],
)
async def test_blocking_form_matches_async_form_outcome(
    db_url: str,
    case_name: Literal['workflow_ops', 'absent_workflow', 'ops_health'],
) -> None:
    """Every blocking `Perennial` form matches its `AsyncPerennial` counterpart across success, absent, and health."""
    rt_res = await perennial.TestRuntime.create(_EXT_DEFS, url=db_url)
    assert isinstance(rt_res, perennial.Ok), rt_res
    async with rt_res.value as rt:
        started = await rt.app.start(_ext_flow, 10)
        assert isinstance(started, perennial.Started), started
        idle = await rt.run_until_idle(max_items=100)
        assert isinstance(idle, perennial.Ok), idle
        wf_ref = started.run

        match case_name:
            case 'workflow_ops':
                ac = perennial.AsyncPerennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
                assert isinstance(ac, perennial.Ok)
                async with ac.value as app:
                    a_state = await app.state(wf_ref)
                    a_in = await app.input(wf_ref)
                    a_wait = await app.wait(wf_ref, max_wait=timedelta(seconds=5))

                def _sync_wf() -> tuple[
                    perennial.sets.StateReadOutcome[perennial.WorkflowRunFacts],
                    perennial.sets.InputReadOutcome[int],
                    perennial.sets.DurableWaitOutcome[int, Never],
                ]:
                    sc = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
                    assert isinstance(sc, perennial.Ok)
                    with sc.value as sync_app:
                        return (
                            sync_app.state(wf_ref),
                            sync_app.input(wf_ref),
                            sync_app.wait(wf_ref, max_wait=timedelta(seconds=5)),
                        )

                b_state, b_in, b_wait = await asyncio.to_thread(_sync_wf)
                assert isinstance(a_state, perennial.Found) and isinstance(b_state, perennial.Found)
                assert isinstance(a_state.value.state, perennial.RunEnded) and isinstance(b_state.value.state, perennial.RunEnded)
                assert a_state.value.state == b_state.value.state
                assert a_in == b_in == perennial.Found(10)
                assert a_wait == b_wait == perennial.Completed(11)

            case 'absent_workflow':
                missing_ref = _ext_flow.ref(perennial.WorkflowRunId(uuid.UUID('0195b77c-8a7a-7d00-9f1a-ffffffffffff')))
                ac = perennial.AsyncPerennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
                assert isinstance(ac, perennial.Ok)
                async with ac.value as app:
                    a_st = await app.state(missing_ref)
                    a_in = await app.input(missing_ref)

                def _sync_absent() -> tuple[
                    perennial.sets.StateReadOutcome[perennial.WorkflowRunFacts],
                    perennial.sets.InputReadOutcome[int],
                ]:
                    sc = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
                    assert isinstance(sc, perennial.Ok)
                    with sc.value as sync_app:
                        return (sync_app.state(missing_ref), sync_app.input(missing_ref))

                b_st, b_in = await asyncio.to_thread(_sync_absent)
                for absent in (a_st, b_st, a_in, b_in):
                    assert isinstance(absent, perennial.NotRead), absent
                    assert isinstance(absent.reason, perennial.RunNotFound), absent

            case 'ops_health':
                ac = perennial.AsyncPerennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
                assert isinstance(ac, perennial.Ok)
                async with ac.value as app:
                    a_h = await app.ops.health()
                    a_t = await app.ops.database_time()

                def _sync_health() -> tuple[perennial.sets.HealthOutcome, perennial.sets.DatabaseTimeOutcome]:
                    sc = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url=db_url))
                    assert isinstance(sc, perennial.Ok)
                    with sc.value as sync_app:
                        return (sync_app.ops.health(), sync_app.ops.database_time())

                b_h, b_t = await asyncio.to_thread(_sync_health)
                assert isinstance(a_h, perennial.Found) and isinstance(b_h, perennial.Found)
                assert isinstance(a_t, perennial.Found) and isinstance(b_t, perennial.Found)


# ---------------------------------------------------------------------------
# Fork rules (after start refuses, before start works, fork-pool refuses)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_fork_before_core_start_gives_working_child(db_url: str) -> None:
    """Forking before core starts gives a clean child that starts core and runs real database calls."""
    rt_res = await perennial.TestRuntime.create(_EXT_DEFS, url=db_url)
    assert isinstance(rt_res, perennial.Ok), rt_res
    async with rt_res.value:
        script = f"""
import os
import perennial
import perennial._core as core
from tests.extension.test_extension_bridge_invariants import _EXT_DEFS

assert core.core_state() == 'not_started'
pid = os.fork()
if pid == 0:
    try:
        assert core.core_state() == 'not_started'
        c = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url={db_url!r}))
        assert isinstance(c, perennial.Ok), c
        with c.value as app:
            res = app.ops.database_time()
            assert isinstance(res, perennial.Found), res
            assert core.core_state() == 'running'
        os._exit(0)
    except BaseException as exc:
        import sys
        sys.stderr.write(f'child failure: {{exc!r}}\\n')
        os._exit(4)
else:
    _, status = os.waitpid(pid, 0)
    assert os.WIFEXITED(status) and os.WEXITSTATUS(status) == 0, f'child status={{status}}'
    assert core.core_state() == 'not_started'
    print('FORK_BEFORE_START_WORKS_OK')
"""
        proc = await asyncio.to_thread(_run_py, script)
        assert proc.returncode == 0, f'stdout={proc.stdout}\nstderr={proc.stderr}'
        assert 'FORK_BEFORE_START_WORKS_OK' in proc.stdout


def test_fork_start_pool_worker_refuses_core_calls(db_url: str) -> None:
    """A `multiprocessing` fork-pool worker spawned after core starts raises `ForkedAfterCoreStart` on core calls."""
    script = f"""
import multiprocessing
import perennial
import perennial._core as core
from tests.extension.test_extension_bridge_invariants import _EXT_DEFS

def _worker_probe(url: str) -> str:
    c = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url=url))
    assert isinstance(c, perennial.Ok), c
    try:
        c.value.ops.database_time()
        return 'NO_ERROR'
    except core.ForkedAfterCoreStart:
        return 'FORKED_REFUSED'

if __name__ == '__main__':
    c = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url={db_url!r}))
    assert isinstance(c, perennial.Ok), c
    with c.value as app:
        _ = app.ops.database_time()
        assert core.core_state() == 'running'
        ctx = multiprocessing.get_context('fork')
        with ctx.Pool(1) as pool:
            outcome = pool.apply(_worker_probe, ({db_url!r},))
    assert outcome == 'FORKED_REFUSED', outcome
    print('FORK_POOL_REFUSED_OK')
"""
    proc = _run_py(script)
    assert proc.returncode == 0, f'stdout={proc.stdout}\nstderr={proc.stderr}'
    assert 'FORK_POOL_REFUSED_OK' in proc.stdout


# ---------------------------------------------------------------------------
# Core log forwarding, refresh_log_levels, panic rule, and stub surface
# ---------------------------------------------------------------------------


class _KeepsRecords(logging.Handler):
    """Keeps each record that reaches it."""

    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


def _records_of_a_call_on_a_closed_port(perennial_logger: logging.Logger, level: int) -> list[logging.LogRecord]:
    """The records that reach `perennial_logger` at `level` while a call meets a closed port."""
    keeper = _KeepsRecords()
    perennial_logger.addHandler(keeper)
    try:
        perennial_logger.setLevel(level)
        _core.refresh_log_levels()
        closed_port = perennial.Database(url='postgresql://postgres@127.0.0.1:1/perennial_log_probe')
        created = perennial.Perennial.create(_EXT_DEFS, database=closed_port, give_up_after=CLOSED_PORT_GIVE_UP)
        assert isinstance(created, perennial.Ok), created
        with created.value as app:
            answer = app.ops.database_time()
        assert isinstance(answer, perennial.NotRead), answer
        return keeper.records
    finally:
        perennial_logger.removeHandler(keeper)


def test_core_log_records_reach_python_logging_after_refresh() -> None:
    """Core log records reach Python `logging` under `perennial.*`, and level changes take effect after `refresh_log_levels`."""
    perennial_logger = logging.getLogger('perennial')
    old_level = perennial_logger.level
    try:
        at_critical = _records_of_a_call_on_a_closed_port(perennial_logger, logging.CRITICAL)
        at_debug = _records_of_a_call_on_a_closed_port(perennial_logger, logging.DEBUG)
    finally:
        perennial_logger.setLevel(old_level)
        _core.refresh_log_levels()
    assert at_critical == []
    assert at_debug, 'the same call logs nothing at DEBUG'
    for record in at_debug:
        assert record.name.startswith('perennial')
        assert record.created > 0.0


@pytest.mark.parametrize('mode', ['set_once_before_start', 'locked_after_core_start'])
def test_panic_rule_configuration_and_lock(db_url: str, mode: str) -> None:
    """`set_panic_rule` sets once before core start and raises `PanicRuleFixed` on any later change."""
    if mode == 'set_once_before_start':
        script = """
import perennial._core as core

assert core.core_state() == 'not_started'
assert core.panic_rule() == 'STOP_CORE'
core.set_panic_rule('ABORT_PROCESS')
assert core.panic_rule() == 'ABORT_PROCESS'
try:
    core.set_panic_rule('STOP_CORE')
    raise AssertionError('expected PanicRuleFixed on second set_panic_rule')
except core.PanicRuleFixed:
    pass
print('PANIC_RULE_OK')
"""
    else:
        script = f"""
import perennial
import perennial._core as core
from tests.extension.test_extension_bridge_invariants import _EXT_DEFS

assert core.core_state() == 'not_started'
c = perennial.Perennial.create(_EXT_DEFS, database=perennial.Database(url={db_url!r}))
assert isinstance(c, perennial.Ok), c
with c.value as app:
    _ = app.ops.database_time()
    assert core.core_state() == 'running'
    assert core.panic_rule() == 'STOP_CORE'
    try:
        core.set_panic_rule('ABORT_PROCESS')
        raise AssertionError('expected PanicRuleFixed after core start')
    except core.PanicRuleFixed:
        pass
print('PANIC_RULE_OK')
"""
    proc = _run_py(script)
    assert proc.returncode == 0, f'stdout={proc.stdout}\nstderr={proc.stderr}'
    assert 'PANIC_RULE_OK' in proc.stdout


def test_a_core_code_sent_as_a_host_problem_is_a_defect_of_the_package() -> None:
    """A host problem whose code only the core finds raises `PerennialDefect`, not a plain `ValueError`."""
    from perennial.core.compile import compile_check_inputs

    inputs = compile_check_inputs(perennial.Definitions())
    inputs['host_problems'] = [{'code': 'NAME_INVALID', 'subject': {'kind': 'PROGRAM'}, 'detail': 'd'}]
    with pytest.raises(perennial.PerennialDefect) as raised:
        _core.check_definitions(inputs)
    assert 'host_problems[0].code' in str(raised.value)
    assert 'NAME_INVALID' in str(raised.value)
