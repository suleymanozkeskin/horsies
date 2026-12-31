# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Tasks and worker apps for the live tests of task processes (`PERENNIAL_APP_LOCATOR` entry points)."""

from __future__ import annotations

import asyncio
import ctypes
import multiprocessing
import os
import pathlib
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import perennial
from opentelemetry import trace

from tests import environment

SECOND = timedelta(seconds=1)

Q_HIGH = perennial.Queue('lv_high', priority=1, cap=perennial.Cap.at_most(2))
Q_NORMAL = perennial.Queue('lv_normal', priority=5)


def append_line(path: str, text: str) -> None:
    with pathlib.Path(path).open('a', encoding='utf-8') as handle:
        handle.write(text + '\n')


@dataclass(frozen=True)
class Hold:
    """A task that records its process id in `path`, then waits `seconds`."""

    seconds: float
    path: str


@dataclass(frozen=True)
class PathOnly:
    path: str


@dataclass(frozen=True)
class Num:
    n: int


@dataclass(frozen=True)
class Traced:
    """A durable body takes `trace_id` (32 hex digits) as the trace that its sends continue."""

    trace_id: str
    value: int


@dataclass(frozen=True)
class LoopReport:
    pid: int
    loop_id: int


@dataclass(frozen=True)
class ThreadReport:
    pid: int
    no_loop_running: bool
    asyncio_run_result: int


class DeclaredFailure(perennial.Error, code='LV_DECLARED_FAILURE'):
    text: str


def _isolated(name: str, timeout_s: float, grace_s: float = 0.5, **kwargs: Any) -> perennial.TaskDecorator:
    return perennial.task(
        name,
        execution=perennial.Execution.ISOLATED,
        timeout=timedelta(seconds=timeout_s),
        cancel_grace=timedelta(seconds=grace_s),
        on_stop_request=perennial.OnStopRequest.KILL_AFTER_GRACE,
        retention=perennial.Retention.days(7),
        **kwargs,
    )


def _shared(name: str, timeout_s: float, **kwargs: Any) -> perennial.TaskDecorator:
    return perennial.task(
        name,
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=timeout_s),
        cancel_grace=timedelta(milliseconds=500),
        retention=perennial.Retention.days(7),
        **kwargs,
    )


def _shared_thread(name: str, timeout_s: float, **kwargs: Any) -> perennial.TaskDecorator:
    return perennial.task(
        name,
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=timeout_s),
        retention=perennial.Retention.days(7),
        **kwargs,
    )


# --- loops, sends, graphs


@_shared('lv_loop_report', 15)
async def loop_report(attempt: perennial.AsyncAttempt, hold_seconds: float) -> perennial.TaskResult[LoopReport]:
    _ = attempt
    await asyncio.sleep(hold_seconds)
    return perennial.Ok(LoopReport(pid=os.getpid(), loop_id=id(asyncio.get_running_loop())))


@_shared_thread('lv_thread_probe', 15)
def thread_probe(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[ThreadReport]:
    _ = attempt
    try:
        asyncio.get_running_loop()
        no_loop = False
    except RuntimeError:  # kein-slop: ignore[no-swallowed-failure] -- RuntimeError is the answer of get_running_loop() when no loop runs: it is the fact that the probe reports
        no_loop = True

    async def _coroutine() -> int:
        return value * 3

    return perennial.Ok(ThreadReport(pid=os.getpid(), no_loop_running=no_loop, asyncio_run_result=asyncio.run(_coroutine())))


@_shared('lv_double', 15)
async def double(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


@_isolated('lv_isolated_sends', 20)
async def isolated_sends(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[str]:
    sent = await attempt.app.send(double, value)
    assert isinstance(sent, perennial.Sent), sent
    return perennial.Ok(sent.run.id.to_text())


@_shared('lv_shared_sends', 20)
async def shared_sends(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[str]:
    sent = await attempt.app.send(double, value)
    assert isinstance(sent, perennial.Sent), sent
    return perennial.Ok(sent.run.id.to_text())


@_shared_thread('lv_def_step', 15)
def def_step(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n + 1)


@_isolated('lv_async_step', 15)
async def async_step(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(0.05)
    return perennial.Ok(value.n * 2)


@_shared_thread('lv_def_last_step', 15)
def def_last_step(attempt: perennial.Attempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n + 3)


@perennial.graph(
    'lv_chain',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
    check_inputs=(1, 2),
)
def chain_graph(g: perennial.GraphBuilder, value: int) -> perennial.GraphEnd[int]:
    first = g.task('first', def_step, Num(value))
    second = g.task('second', async_step, Num(first.value()), waits_for=perennial.AllOf(first))
    third = g.task('third', def_last_step, Num(second.value()), waits_for=perennial.AllOf(second))
    return g.end(output=third, completes_when=perennial.AllOf(third))


@_isolated('lv_leaves_work', 15, grace_s=5.0)
async def leaves_work(attempt: perennial.AsyncAttempt, marker: PathOnly) -> perennial.TaskResult[int]:
    _ = attempt

    async def _later() -> None:
        await asyncio.sleep(0.6)
        pathlib.Path(marker.path).write_text('ended', encoding='utf-8')

    asyncio.get_running_loop().create_task(_later())
    return perennial.Ok(os.getpid())


@_isolated('lv_reads_marker', 15)
async def reads_marker(attempt: perennial.AsyncAttempt, marker: PathOnly) -> perennial.TaskResult[str]:
    _ = attempt
    path = pathlib.Path(marker.path)
    return perennial.Ok(path.read_text(encoding='utf-8') if path.exists() else 'absent')


@perennial.graph(
    'lv_left_work_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
    check_inputs=(PathOnly(path='/tmp/unused'),),
)
def left_work_graph(g: perennial.GraphBuilder, marker: PathOnly) -> perennial.GraphEnd[str]:
    upstream = g.task('upstream', leaves_work, marker)
    reader = g.task('reader', reads_marker, marker, waits_for=perennial.AllOf(upstream))
    return g.end(output=reader, completes_when=perennial.AllOf(reader))


# --- timeouts, crashes, kills


@_isolated('lv_hold_isolated', 1.0)
async def hold_isolated_timeout_1s(attempt: perennial.AsyncAttempt, hold: Hold) -> perennial.TaskResult[int]:
    _ = attempt
    append_line(hold.path, str(os.getpid()))
    await asyncio.sleep(hold.seconds)
    return perennial.Ok(os.getpid())


HELD_BYTES: Final = 1 << 30
"""The memory that `hold_memory_timeout_3s` writes. The system frees it page by page when it kills the process, so the
process takes tens of milliseconds to exit. An end that Perennial writes before the exit is then visible."""


@_isolated('lv_hold_memory', 3.0)
async def hold_memory_timeout_3s(attempt: perennial.AsyncAttempt, hold: Hold) -> perennial.TaskResult[int]:
    _ = attempt
    held = b'\x01' * HELD_BYTES
    append_line(hold.path, str(os.getpid()))
    await asyncio.sleep(hold.seconds)
    return perennial.Ok(len(held))


@_isolated('lv_hold_def_isolated', 1.0)
def hold_def_isolated_timeout_1s(attempt: perennial.Attempt, hold: Hold) -> perennial.TaskResult[int]:
    _ = attempt
    append_line(hold.path, str(os.getpid()))
    time.sleep(hold.seconds)
    return perennial.Ok(os.getpid())


@_isolated('lv_hold_long', 120)
async def hold_long(attempt: perennial.AsyncAttempt, hold: Hold) -> perennial.TaskResult[int]:
    _ = attempt
    append_line(hold.path, str(os.getpid()))
    await asyncio.sleep(hold.seconds)
    return perennial.Ok(os.getpid())


@_isolated('lv_hold_gil_forever', 120)
def hold_gil_forever(attempt: perennial.Attempt, path: PathOnly) -> perennial.TaskResult[int]:
    _ = attempt
    append_line(path.path, str(os.getpid()))
    ctypes.PyDLL(None).sleep(100_000)  # PyDLL keeps the GIL while the C call runs
    return perennial.Ok(os.getpid())


@_isolated('lv_hold_gil_seconds', 120)
def hold_gil_seconds(attempt: perennial.Attempt, hold: Hold) -> perennial.TaskResult[int]:
    _ = attempt
    ctypes.PyDLL(None).usleep(int(hold.seconds * 1_000_000))
    return perennial.Ok(os.getpid())


@_isolated('lv_crash_body', 20)
async def crash_body(attempt: perennial.AsyncAttempt, path: PathOnly) -> perennial.TaskResult[int]:
    _ = attempt
    append_line(path.path, f'start:{os.getpid()}')
    os.kill(os.getpid(), signal.SIGKILL)
    return perennial.Ok(0)


CRASH_RETRY_ATTEMPTS: Final = 4
"""The most attempts of `crash_every_attempt`: its policy retries a crash until this many attempts have been made."""


CRASH_AND_LOSS_CODES: Final = (perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS, *perennial.PROCESS_LOSS_CODES)
"""A policy that retries the crash of its own child must name every process-loss code too (the check refuses it otherwise)."""


@_isolated('lv_crash_every_attempt', 20, retry=perennial.Retry.fixed(
    max_attempts=CRASH_RETRY_ATTEMPTS, delay=SECOND, on=CRASH_AND_LOSS_CODES))
async def crash_every_attempt(attempt: perennial.AsyncAttempt, path: PathOnly) -> perennial.TaskResult[int]:
    append_line(path.path, f'{attempt.number}:{os.getpid()}')
    os.kill(os.getpid(), signal.SIGKILL)
    return perennial.Ok(0)


@_isolated('lv_ok_after', 60)
async def ok_after(attempt: perennial.AsyncAttempt, seconds: float) -> perennial.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(seconds)
    return perennial.Ok(os.getpid())


@_isolated('lv_edge_of_deadline', 1.0)
async def edge_of_deadline(attempt: perennial.AsyncAttempt, seconds: float) -> perennial.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(seconds)
    return perennial.Ok(os.getpid())


def _spawn_sleeping_process() -> subprocess.Popen[bytes]:
    return subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(300)'])


def _block_the_thread(seconds: float) -> None:
    time.sleep(seconds)


@_isolated('lv_spawn_then_hang', 2.0)
async def spawn_then_hang(attempt: perennial.AsyncAttempt, path: PathOnly) -> perennial.TaskResult[int]:
    _ = attempt
    child = _spawn_sleeping_process()
    append_line(path.path, str(child.pid))
    await asyncio.sleep(300)
    return perennial.Ok(child.pid)


def _square(value: int) -> int:
    return value * value


@_isolated('lv_multiprocessing', 60)
def use_multiprocessing(attempt: perennial.Attempt, method: str) -> perennial.TaskResult[str]:
    _ = attempt
    context = multiprocessing.get_context(method)
    with context.Pool(1) as pool:
        squared = pool.apply(_square, (7,))
    return perennial.Ok(f'{method}:{squared}')


_ATTEMPT_OF_THE_TASK: list[perennial.Attempt] = []


def _send_in_pool_worker(value: int) -> str:
    try:
        sent = _ATTEMPT_OF_THE_TASK[0].app.send(double, value)
        return f'NO_ERROR|{sent!r}'
    except BaseException as error:  # the pool worker reports what the send raised
        return f'{os.getpid()}|{type(error).__name__}|{error}'


@_isolated('lv_fork_pool_send', 60)
def fork_pool_send(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[str]:
    _ATTEMPT_OF_THE_TASK.clear()
    _ATTEMPT_OF_THE_TASK.append(attempt)
    context = multiprocessing.get_context('fork')
    with context.Pool(1) as pool:
        report = pool.apply(_send_in_pool_worker, (value,))
    return perennial.Ok(f'{os.getpid()}|{report}')


class _NotBeforeError(Exception):
    pass


_HELD_BY_THE_CHILD: Final[list[bytearray]] = []
"""The memory that `raises_after_memory` leaves in its child: the child keeps it resident after the attempt ends, so
the RSS of the result is above the recycle limit however soon the body's exception is dropped."""


@_isolated('lv_raises_after_memory', 30)
async def raises_after_memory(attempt: perennial.AsyncAttempt, megabytes: int) -> perennial.TaskResult[int]:
    _ = attempt
    held = bytearray(megabytes * 1024 * 1024)
    for index in range(0, len(held), 4096):
        held[index] = 1
    _HELD_BY_THE_CHILD.append(held)
    raise _NotBeforeError(f'failed holding {len(held)} bytes')


class _RaisedByTheBodyError(Exception):
    pass


@_shared('lv_raises_unhandled', 15)
async def raises_unhandled(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = (attempt, value)
    raise _RaisedByTheBodyError('the body raised')


@_isolated('lv_pid', 30)
async def report_pid(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = (attempt, value)
    return perennial.Ok(os.getpid())


# --- timeouts of many tasks, a hung loop, neighbours


@_shared('lv_shared_timeout_2s', 2.0)
async def shared_timeout_2s(attempt: perennial.AsyncAttempt, hold: Hold) -> perennial.TaskResult[int]:
    _ = attempt
    append_line(hold.path, str(os.getpid()))
    await asyncio.sleep(hold.seconds)
    return perennial.Ok(os.getpid())


@_shared('lv_shared_sleep', 30)
async def shared_sleep(attempt: perennial.AsyncAttempt, hold: Hold) -> perennial.TaskResult[int]:
    _ = attempt
    append_line(hold.path, str(os.getpid()))
    await asyncio.sleep(hold.seconds)
    return perennial.Ok(os.getpid())


@_shared_thread('lv_thread_timeout_2s', 2.0)
def thread_timeout_2s(attempt: perennial.Attempt, hold: Hold) -> perennial.TaskResult[int]:
    _ = attempt
    append_line(hold.path, str(os.getpid()))
    time.sleep(hold.seconds)
    return perennial.Ok(os.getpid())


@_shared_thread('lv_thread_sleep', 30)
def thread_sleep(attempt: perennial.Attempt, hold: Hold) -> perennial.TaskResult[int]:
    _ = attempt
    append_line(hold.path, str(os.getpid()))
    time.sleep(hold.seconds)
    return perennial.Ok(os.getpid())


@_shared('lv_blocks_loop', 60, retry=perennial.Retry.fixed(
    max_attempts=2, delay=timedelta(seconds=1), on=(perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP,)))
async def blocks_loop(attempt: perennial.AsyncAttempt, hold: Hold) -> perennial.TaskResult[int]:
    append_line(hold.path, f'{attempt.number}:{os.getpid()}')
    if attempt.number == 1:
        _block_the_thread(hold.seconds)  # blocks the loop of the shared child
    return perennial.Ok(os.getpid())


@_shared('lv_stuck_once', 2.0, retry=perennial.Retry.fixed(
    max_attempts=2, delay=timedelta(seconds=1),
    on=(perennial.BuiltInCode.TASK_TIMEOUT, perennial.BuiltInCode.TASK_STUCK)))
async def stuck_once(attempt: perennial.AsyncAttempt, hold: Hold) -> perennial.TaskResult[int]:
    append_line(hold.path, f'{attempt.number}:{os.getpid()}')
    if attempt.number == 1:
        while True:  # ignores every cancel
            try:
                await asyncio.sleep(0.1)
            except asyncio.CancelledError:  # kein-slop: ignore[no-swallowed-failure] -- the task ignores every cancel on purpose: it must end only by the stuck-task kill
                continue
    return perennial.Ok(os.getpid())


@_isolated('lv_isolated_timeout_2s', 2.0)
async def isolated_timeout_2s(attempt: perennial.AsyncAttempt, hold: Hold) -> perennial.TaskResult[int]:
    _ = attempt
    append_line(hold.path, str(os.getpid()))
    await asyncio.sleep(hold.seconds)
    return perennial.Ok(os.getpid())


@_isolated('lv_slow_on_queue', 60, queue=Q_HIGH)
async def slow_on_high_queue(attempt: perennial.AsyncAttempt, seconds: float) -> perennial.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(seconds)
    return perennial.Ok(os.getpid())


@_isolated('lv_slow_on_normal_queue', 60, queue=Q_NORMAL)
async def slow_on_normal_queue(attempt: perennial.AsyncAttempt, seconds: float) -> perennial.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(seconds)
    return perennial.Ok(os.getpid())


@_isolated('lv_short_isolated', 30)
async def short_isolated(attempt: perennial.AsyncAttempt, seconds: float) -> perennial.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(seconds)
    return perennial.Ok(os.getpid())


@_shared_thread('lv_thread_value', 15)
def thread_value(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@_shared('lv_async_value', 15)
async def async_value(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@_isolated('lv_declared_failure', 15)
async def declared_failure(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[int, DeclaredFailure]:
    _ = attempt
    return perennial.Err(DeclaredFailure(text=value))


@_isolated('lv_child_hook_pid', 15)
async def child_hook_pid(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = (attempt, value)
    return perennial.Ok(os.getpid())


@perennial.graph(
    'lv_timeout_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
    check_inputs=(Hold(seconds=1, path='/tmp/unused'),),
)
def timeout_graph(g: perennial.GraphBuilder, hold: Hold) -> perennial.GraphEnd[int]:
    node = g.task('slow_node', hold_isolated_timeout_1s, hold)
    return g.end(output=node, completes_when=perennial.AllOf(node))


# The span that a durable body continues: the trace of its input and a fixed span id, made current for the body.
BODY_SPAN_ID = 0x00F067AA0BA902B7


@perennial.durable_function(
    'lv_trace_child',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
)
async def trace_child(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    stepped = await ctx.run_step(thread_value, value)
    assert isinstance(stepped, perennial.Completed), stepped
    return perennial.Ok(stepped.value)


@perennial.durable_function(
    'lv_trace_parent',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
)
async def trace_parent(ctx: perennial.AsyncWorkflowContext, traced: Traced) -> perennial.WorkflowResult[str]:
    """Sends a task and starts a workflow inside a span, with a step between them that suspends the body (the body
    runs again from its record, so the sends are not repeated). Gives the text of the id of the run that it started."""
    body_span = trace.NonRecordingSpan(
        trace.SpanContext(
            trace_id=int(traced.trace_id, 16),
            span_id=BODY_SPAN_ID,
            is_remote=True,
            trace_flags=trace.TraceFlags(trace.TraceFlags.SAMPLED),
        )
    )
    with trace.use_span(body_span):
        sent = await ctx.send(async_value, traced.value)
        assert isinstance(sent, perennial.Sent), sent
        stepped = await ctx.run_step(report_pid, traced.value)
        assert isinstance(stepped, perennial.Completed), stepped
        started = await ctx.start(trace_child, traced.value)
        assert isinstance(started, perennial.Started), started
    return perennial.Ok(started.run.id.to_text())


@perennial.durable_function(
    'lv_graph_under_durable',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=5)),
    retention=perennial.Retention.days(7),
)
async def graph_under_durable(ctx: perennial.AsyncWorkflowContext, value: int) -> perennial.WorkflowResult[int]:
    child = await ctx.run_child(chain_graph, value)
    assert isinstance(child, perennial.Completed), child
    return perennial.Ok(child.value)


LIVE_DEFS = perennial.Definitions(
    tasks=(
        loop_report,
        thread_probe,
        double,
        isolated_sends,
        shared_sends,
        def_step,
        async_step,
        def_last_step,
        leaves_work,
        reads_marker,
        hold_isolated_timeout_1s,
        hold_memory_timeout_3s,
        hold_def_isolated_timeout_1s,
        hold_long,
        hold_gil_forever,
        hold_gil_seconds,
        crash_body,
        crash_every_attempt,
        ok_after,
        edge_of_deadline,
        spawn_then_hang,
        use_multiprocessing,
        fork_pool_send,
        raises_after_memory,
        report_pid,
        shared_timeout_2s,
        shared_sleep,
        thread_timeout_2s,
        thread_sleep,
        blocks_loop,
        stuck_once,
        isolated_timeout_2s,
        slow_on_high_queue,
        slow_on_normal_queue,
        short_isolated,
        thread_value,
        async_value,
        declared_failure,
        child_hook_pid,
        raises_unhandled,
    ),
    workflows=(chain_graph, left_work_graph, timeout_graph, trace_parent, trace_child, graph_under_durable),
)


async def _hook_function() -> None:
    marker = environment.hook_marker_file()
    if marker is not None:
        append_line(marker, f'{os.getpid()}:{id(asyncio.get_running_loop())}')


def _build(
    name: str,
    *,
    isolated: int = 2,
    shared_async: int = 1,
    shared_thread: int = 1,
    shutdown_wait_limit: timedelta = timedelta(seconds=10),
    isolated_memory_bytes: int | None = None,
    telemetry: perennial.Telemetry | None = None,
    **worker_kwargs: Any,
) -> perennial.AsyncPerennial:
    worker = perennial.Worker(
        name,
        shared_async=perennial.SharedAsyncProcesses(count=shared_async, seats_per_process=4, max_drain_time=timedelta(seconds=5))
        if shared_async
        else None,
        shared_thread=perennial.SharedThreadProcesses(count=shared_thread, seats_per_process=2, max_drain_time=timedelta(seconds=5))
        if shared_thread
        else None,
        isolated=perennial.IsolatedProcesses(count=isolated, recycle_above_memory_bytes=isolated_memory_bytes),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
        shutdown_wait_limit=shutdown_wait_limit,
        **worker_kwargs,
    )
    created = perennial.AsyncPerennial.create(
        LIVE_DEFS,
        database=perennial.Database(url=environment.app_database_url()),
        worker=worker,
        telemetry=telemetry if telemetry is not None else perennial.Telemetry(),
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> Any:
    match name:
        case 'live_main_app':
            return _build('lv-main')
        case 'live_one_child_app':
            return _build('lv-one', isolated=1)
        case 'live_four_children_app':
            return _build('lv-four', isolated=4)
        case 'live_only_one_isolated_app':
            return _build('lv-only-one', isolated=1, shared_async=0, shared_thread=0)
        case 'live_spans_app':
            return _build(
                'lv-spans',
                isolated=1,
                telemetry=perennial.Telemetry(otlp_trace_endpoint=environment.otlp_endpoint()),
            )
        case 'live_drain_app':
            return _build('lv-drain', isolated=1, shutdown_wait_limit=timedelta(seconds=2))
        case 'live_slow_beat_app':
            return _build(
                'lv-beat',
                isolated=1,
                claim_lease=timedelta(seconds=3),
                beat_interval=timedelta(seconds=1),
                self_stop_after=timedelta(seconds=3),
                liveness_margin=timedelta(seconds=1),
            )
        case 'live_recycle_app':
            return _build('lv-recycle', isolated=1, isolated_memory_bytes=150 * 1024 * 1024)
        case 'live_hook_app':
            return _build(
                'lv-hook',
                isolated=1,
                child_process_start=perennial.ChildProcessStart(_hook_function, max_duration=timedelta(seconds=5)),
            )
        case _:
            raise AttributeError(name)

