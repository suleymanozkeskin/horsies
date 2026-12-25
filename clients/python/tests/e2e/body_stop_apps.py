"""Tasks and worker apps of the live tests of stopped bodies: a call in a thread that goes on after the cancel of its body, a
body that waits for a busy loop, a task of a body that blocks the loop, a stop request read in a helper thread and in a
draining worker, a body whose value is slow to encode, a body that ends the interpreter or stops the loop, a body that leaves
output for the end of its child, a start hook that gives an awaitable, a start hook that sets a task factory with a coroutine
of its own, a start hook that raises under a slow log handler, and an app that only a child cannot load."""

from __future__ import annotations

import asyncio
import atexit
import inspect
import logging
import os
import pathlib
import sys
import threading
import time
from collections.abc import Awaitable, Coroutine
from dataclasses import dataclass
from datetime import timedelta
from types import CoroutineType
from typing import Any, Final, cast

import pydantic

import horsies

from tests import environment
from tests.e2e.task_behaviour_apps import append_line

GRACE: Final[timedelta] = timedelta(milliseconds=500)
WEEK: Final[horsies.Retention] = horsies.Retention.days(7)
ONCE_MORE_AFTER_A_TIMEOUT: Final[horsies.Retry] = horsies.Retry.fixed(
    max_attempts=2,
    delay=timedelta(seconds=1),
    on=(horsies.BuiltInCode.TASK_TIMEOUT, horsies.BuiltInCode.TASK_STUCK),
)


@dataclass(frozen=True)
class Trace:
    """A body appends one line per fact to `path`; `seconds` is the length that the body needs."""

    path: str
    seconds: float = 0.0


def _shared(name: str, timeout_s: float, **options: Any) -> horsies.TaskDecorator:
    return horsies.task(
        name,
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=timeout_s),
        cancel_grace=GRACE,
        retention=WEEK,
        **options,
    )


def _shared_thread(name: str, timeout_s: float) -> horsies.TaskDecorator:
    return horsies.task(name, execution=horsies.Execution.SHARED, timeout=timedelta(seconds=timeout_s), retention=WEEK)


# --- a call in a thread that goes on after the cancel of its body, and a body whose loop was busy


def _write_lines(trace: Trace) -> None:
    """A blocking call: it writes a line of attempt 1 each 50 ms for `trace.seconds`."""
    until = time.time() + trace.seconds
    while time.time() < until:
        time.sleep(0.05)
        append_line(trace.path, f'1:{time.time()}')


@_shared('bs_awaits_a_call_in_a_thread', 1.0, retry=ONCE_MORE_AFTER_A_TIMEOUT)
async def awaits_a_call_in_a_thread(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    """Attempt 1 awaits a blocking call that goes on after its cancel. Attempt 2 writes a line and ends."""
    append_line(trace.path, f'{attempt.number}:{time.time()}')
    if attempt.number == 1:
        await asyncio.to_thread(_write_lines, trace)
    return horsies.Ok(attempt.number)


@_shared('bs_leaves_a_call_in_a_thread', 30.0)
async def leaves_a_call_in_a_thread(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    """Starts a blocking call in the default executor and returns while it runs."""
    _ = asyncio.get_running_loop().run_in_executor(None, _write_lines, trace)
    await asyncio.sleep(0.2)
    return horsies.Ok(attempt.number)


@_shared('bs_holds_the_loop', 30.0)
async def holds_the_loop(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    """Blocks the event loop of its child for `trace.seconds`, below the limit of a blocked loop."""
    append_line(trace.path, 'holds')
    time.sleep(trace.seconds)  # noqa: ASYNC251 -- the program under test blocks the loop of its child on purpose
    return horsies.Ok(attempt.number)


def _hold_the_thread(seconds: float) -> None:
    time.sleep(seconds)


async def _part_that_blocks(seconds: float) -> None:
    _hold_the_thread(seconds)


@_shared('bs_a_task_of_the_body_blocks_the_loop', 60.0)
async def a_task_of_the_body_blocks_the_loop(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    """The body waits for an asyncio task that it started. The task blocks the event loop for `trace.seconds`."""
    append_line(trace.path, 'running')
    async with asyncio.TaskGroup() as group:
        _ = group.create_task(_part_that_blocks(trace.seconds))
    return horsies.Ok(attempt.number)


def _hold_the_thread_once(trace: Trace) -> None:
    """Blocks the thread for `trace.seconds` at the first call for `trace.path`; a later call returns at once."""
    if not pathlib.Path(trace.path).exists():
        append_line(trace.path, 'running')
        _hold_the_thread(trace.seconds)


@horsies.durable_function(
    'bs_a_durable_body_blocks_the_loop_once',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=2),
    retention=WEEK,
)
async def a_durable_body_blocks_the_loop_once(ctx: horsies.AsyncWorkflowContext, trace: Trace) -> horsies.WorkflowResult[int]:
    """The first wake-up of the body blocks the event loop for `trace.seconds`. The next one ends the run."""
    _ = ctx
    _hold_the_thread_once(trace)
    return horsies.Ok(1)


@_shared('bs_inline_blocks_the_loop_once', 20.0)
async def inline_blocks_the_loop_once(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    _hold_the_thread_once(trace)
    return horsies.Ok(attempt.number)


@horsies.durable_function(
    'bs_an_inline_step_blocks_the_loop_once',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=2),
    retention=WEEK,
)
async def an_inline_step_blocks_the_loop_once(ctx: horsies.AsyncWorkflowContext, trace: Trace) -> horsies.WorkflowResult[int]:
    """The inline step blocks the event loop for `trace.seconds`, inside the wake-up of this run."""
    match await ctx.run_inline_step(inline_blocks_the_loop_once, trace):
        case horsies.Completed(number):
            return horsies.Ok(number)
        case horsies.NotCompleted() as failure:
            return failure


@_shared('bs_writes_at_its_start', 1.0)
async def writes_at_its_start(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    append_line(trace.path, f'started:{attempt.number}')
    return horsies.Ok(attempt.number)


# --- what a body reads of a stop request


def _stop_cause_now(attempt: horsies.Attempt | horsies.AsyncAttempt) -> str | None:
    """The name of the stop cause that the attempt reads now, `None` with no stop request, or the text of the defect."""
    try:
        request = attempt.stop_request()
    except horsies.HorsiesDefect as defect:  # kein-slop: ignore[no-swallowed-failure] -- the text is the fact that the test reads
        return f'defect: {defect}'
    return request.cause.value if isinstance(request, horsies.StopRequested) else None


@_shared_thread('bs_helper_thread_reads_the_stop', 60.0)
def helper_thread_reads_the_stop(attempt: horsies.Attempt, trace: Trace) -> horsies.TaskResult[int]:
    """A thread that the body starts reads the stop request of the attempt until it sees one."""

    def watch() -> None:
        append_line(trace.path, 'watching')
        until = time.monotonic() + trace.seconds
        while time.monotonic() < until:
            cause = _stop_cause_now(attempt)
            if cause is not None:
                append_line(trace.path, cause)
                return
            time.sleep(0.02)

    helper = threading.Thread(target=watch)
    helper.start()
    helper.join()
    return horsies.Ok(attempt.number)


@horsies.task(
    'bs_writes_each_stop_cause',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=60),
    on_stop_request=horsies.OnStopRequest.LEAVE_TO_BODY,
    retention=WEEK,
)
async def writes_each_stop_cause(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    """Writes each new stop cause that the attempt reads, until the cancel of its run or the end of `trace.seconds`."""
    append_line(trace.path, 'running')
    last: str | None = None
    until = time.monotonic() + trace.seconds
    while time.monotonic() < until and last != horsies.StopCause.TASK_RUN_CANCEL.value:
        cause = _stop_cause_now(attempt)
        if cause is not None and cause != last:
            last = cause
            append_line(trace.path, cause)
        await asyncio.sleep(0.02)
    return horsies.Ok(attempt.number)


async def _work_until_a_stop(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    """Sleeps for `trace.seconds` in one piece beside a wait for the stop request, and writes the cause of the stop."""
    append_line(trace.path, 'waiting')
    work = asyncio.create_task(asyncio.sleep(trace.seconds))
    stop = asyncio.create_task(attempt.wait_stop_request())
    _ = await asyncio.wait({work, stop}, return_when=asyncio.FIRST_COMPLETED)
    if not stop.done():
        _ = stop.cancel()
        return horsies.Ok(attempt.number)
    _ = work.cancel()
    append_line(trace.path, stop.result().cause.value)
    return stop.result()


@_shared('bs_shared_waits_for_the_stop', 60.0)
async def shared_waits_for_the_stop(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    return await _work_until_a_stop(attempt, trace)


@horsies.task(
    'bs_isolated_waits_for_the_stop',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=60),
    cancel_grace=GRACE,
    retention=WEEK,
)
async def isolated_waits_for_the_stop(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    return await _work_until_a_stop(attempt, trace)


LONG_GRACE: Final[timedelta] = timedelta(seconds=30)
"""A grace that a test notices: an attempt that waits for left work would end this much later."""


async def _leave_a_wait_open(attempt: horsies.AsyncAttempt) -> horsies.TaskResult[int]:
    """Starts a wait for the stop request, does not cancel it, and gives the id of its process."""
    wait = asyncio.create_task(attempt.wait_stop_request())
    await asyncio.sleep(0.1)
    assert not wait.done()
    return horsies.Ok(os.getpid())


@horsies.task(
    'bs_shared_leaves_a_wait_open',
    execution=horsies.Execution.SHARED,
    timeout=timedelta(seconds=60),
    cancel_grace=LONG_GRACE,
    retention=WEEK,
)
async def shared_leaves_a_wait_open(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    _ = trace
    return await _leave_a_wait_open(attempt)


@horsies.task(
    'bs_isolated_leaves_a_wait_open',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=60),
    cancel_grace=LONG_GRACE,
    retention=WEEK,
)
async def isolated_leaves_a_wait_open(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    _ = trace
    return await _leave_a_wait_open(attempt)


# --- a body that returns before its deadline a value that needs time to encode

RETURNS_AFTER_SECONDS: Final[float] = 0.6
ENCODE_SECONDS: Final[float] = 1.0
"""The body returns before its timeout of 1 second, and the encode of its value passes the timeout."""


class SlowToEncode(pydantic.BaseModel):
    """A value whose encode needs `ENCODE_SECONDS`, as the encode of a very large value does."""

    number: int

    @pydantic.model_serializer
    def _write(self) -> dict[str, int]:
        time.sleep(ENCODE_SECONDS)
        return {'number': self.number}


@_shared('bs_returns_a_value_that_is_slow_to_encode', 1.0)
async def returns_a_slow_value(attempt: horsies.AsyncAttempt, number: int) -> horsies.TaskResult[SlowToEncode]:
    _ = attempt
    await asyncio.sleep(RETURNS_AFTER_SECONDS)
    return horsies.Ok(SlowToEncode(number=number))


@_shared_thread('bs_thread_returns_a_value_that_is_slow_to_encode', 1.0)
def thread_returns_a_slow_value(attempt: horsies.Attempt, number: int) -> horsies.TaskResult[SlowToEncode]:
    _ = attempt
    time.sleep(RETURNS_AFTER_SECONDS)
    return horsies.Ok(SlowToEncode(number=number))


@horsies.task(
    'bs_isolated_returns_a_value_that_is_slow_to_encode',
    execution=horsies.Execution.ISOLATED,
    timeout=timedelta(seconds=1),
    cancel_grace=GRACE,
    retention=WEEK,
)
def isolated_returns_a_slow_value(attempt: horsies.Attempt, number: int) -> horsies.TaskResult[SlowToEncode]:
    _ = attempt
    time.sleep(RETURNS_AFTER_SECONDS)
    return horsies.Ok(SlowToEncode(number=number))


# --- a body that ends the interpreter or stops the loop


@_shared('bs_async_exit', 30.0)
async def async_exit(attempt: horsies.AsyncAttempt, code: int) -> horsies.TaskResult[int]:
    _ = attempt
    sys.exit(code)


@_shared_thread('bs_thread_exit', 30.0)
def thread_exit(attempt: horsies.Attempt, code: int) -> horsies.TaskResult[int]:
    _ = attempt
    sys.exit(code)


@_shared('bs_stops_the_loop', 30.0)
async def stops_the_loop(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt
    asyncio.get_running_loop().stop()
    await asyncio.sleep(0.2)
    return horsies.Ok(value)


@_shared('bs_leaves_a_task_that_exits', 30.0)
async def leaves_a_task_that_exits(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[int]:
    _ = attempt

    async def exits() -> None:
        await asyncio.sleep(0.1)
        sys.exit(4)

    left = asyncio.create_task(exits())
    await asyncio.sleep(0.3)
    return horsies.Ok(value + int(left.done()))


@_shared('bs_neighbour', 30.0)
async def neighbour(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[int]:
    _ = attempt
    append_line(trace.path, 'running')
    await asyncio.sleep(trace.seconds)
    return horsies.Ok(os.getpid())


# --- what a library reads of the asyncio tasks of a body


def _state_and_stack(task: asyncio.Task[Any] | None) -> str:
    """The state that `inspect` gives for the coroutine of `task`, and whether asyncio finds its stack."""
    assert task is not None
    # SAFETY: `inspect` reads only the `cr_*` members of a coroutine; the test checks that the coroutine of a task has them.
    coroutine = cast('CoroutineType[Any, Any, Any]', task.get_coro())
    return f'{inspect.getcoroutinestate(coroutine)} with a stack: {bool(task.get_stack())}'


@_shared('bs_reads_its_asyncio_tasks', 30.0)
async def reads_its_asyncio_tasks(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[list[str]]:
    """The facts of the asyncio task of the body, and of one that the body started and that sleeps."""
    _ = (attempt, value)
    started = asyncio.create_task(asyncio.sleep(0.2))
    await asyncio.sleep(0)
    facts = [_state_and_stack(asyncio.current_task()), _state_and_stack(started)]
    await started
    return horsies.Ok(facts)


# --- the last output of a child

PRINTED_BY_A_BODY: Final[str] = 'printed by a body with no flush'


def _leave_last_words(trace: Trace) -> None:
    """Print a line that stays in the buffer of the stream, and register a handler for the end of the process."""
    print(PRINTED_BY_A_BODY)
    _ = atexit.register(append_line, trace.path, 'the atexit handler ran')


@_shared('bs_leaves_last_words', 30.0)
async def leaves_last_words(attempt: horsies.AsyncAttempt, trace: Trace) -> horsies.TaskResult[None]:
    _ = attempt
    return horsies.Ok(_leave_last_words(trace))


@_shared_thread('bs_thread_leaves_last_words', 30.0)
def thread_leaves_last_words(attempt: horsies.Attempt, trace: Trace) -> horsies.TaskResult[None]:
    _ = attempt
    return horsies.Ok(_leave_last_words(trace))


@horsies.task(
    'bs_isolated_leaves_last_words', execution=horsies.Execution.ISOLATED, timeout=timedelta(seconds=30), retention=WEEK
)
def isolated_leaves_last_words(attempt: horsies.Attempt, trace: Trace) -> horsies.TaskResult[None]:
    _ = attempt
    return horsies.Ok(_leave_last_words(trace))


# --- a start hook that gives an awaitable


_LOOPS_OF_THE_START_HOOK: list[asyncio.AbstractEventLoop] = []


async def _open_a_resource_of_the_loop() -> None:
    _LOOPS_OF_THE_START_HOOK.append(asyncio.get_running_loop())


def start_hook_that_gives_an_awaitable() -> Awaitable[None]:
    return _open_a_resource_of_the_loop()


# SAFETY: asyncio calls a task factory with a coroutine of any type and with the keyword arguments of `asyncio.Task`; the factory passes them on.
def _traced_task[T](loop: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, T], **kwargs: Any) -> asyncio.Task[T]:
    """A task factory as tracing libraries set one: a coroutine of its own awaits the coroutine of each task."""

    async def traced() -> T:
        return await coro

    traced.__qualname__ = f'traced {coro.__qualname__}'
    return asyncio.Task(traced(), loop=loop, **kwargs)


async def start_hook_that_traces_each_task() -> None:
    asyncio.get_running_loop().set_task_factory(_traced_task)


def _name_of_the_task() -> str:
    """The name of the coroutine of the asyncio task that runs now."""
    task = asyncio.current_task()
    assert task is not None
    # SAFETY: each coroutine has a `__qualname__`; the stub of asyncio leaves it out.
    return cast('CoroutineType[Any, Any, Any]', task.get_coro()).__qualname__


async def _part_of_a_traced_body() -> str:
    await asyncio.sleep(0.01)
    return _name_of_the_task()


async def _names_of_the_traced_tasks() -> list[str]:
    """The name of the task of the body, and of a task that the body starts. The body sleeps between the two."""
    own = _name_of_the_task()
    return [own.partition(' ')[0], await asyncio.create_task(_part_of_a_traced_body())]


@_shared('bs_names_its_traced_tasks', 30.0)
async def names_its_traced_tasks(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[list[str]]:
    _ = (attempt, value)
    return horsies.Ok(await _names_of_the_traced_tasks())


@horsies.durable_function(
    'bs_a_durable_body_names_its_traced_tasks',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=timedelta(minutes=2),
    retention=WEEK,
)
async def a_durable_body_names_its_traced_tasks(ctx: horsies.AsyncWorkflowContext, value: int) -> horsies.WorkflowResult[list[str]]:
    """The names from an inline step: it runs inside the wake-up of this run."""
    match await ctx.run_inline_step(names_its_traced_tasks, value):
        case horsies.Completed(names):
            return horsies.Ok(names)
        case horsies.NotCompleted() as failure:
            return failure


HOOK_FAILURE_TEXT: Final[str] = 'the resource of the start hook is not there'
LOG_HANDLER_SECONDS: Final[float] = 0.3


class SlowStderrHandler(logging.Handler):
    """A log handler that needs `LOG_HANDLER_SECONDS` for each record, as a handler of a remote log service does."""

    def emit(self, record: logging.LogRecord) -> None:
        time.sleep(LOG_HANDLER_SECONDS)
        sys.stderr.write(f'slow handler: {record.getMessage()}\n')
        sys.stderr.flush()


def start_hook_that_raises() -> None:
    raise RuntimeError(HOOK_FAILURE_TEXT)


@_shared('bs_runs_on_the_loop_of_the_start_hook', 30.0)
async def runs_on_the_loop_of_the_start_hook(attempt: horsies.AsyncAttempt, value: int) -> horsies.TaskResult[bool]:
    _ = (attempt, value)
    return horsies.Ok(_LOOPS_OF_THE_START_HOOK == [asyncio.get_running_loop()])


STOP_DEFS = horsies.Definitions(
    tasks=(
        awaits_a_call_in_a_thread,
        leaves_a_call_in_a_thread,
        holds_the_loop,
        a_task_of_the_body_blocks_the_loop,
        inline_blocks_the_loop_once,
        writes_at_its_start,
        helper_thread_reads_the_stop,
        writes_each_stop_cause,
        shared_waits_for_the_stop,
        isolated_waits_for_the_stop,
        shared_leaves_a_wait_open,
        isolated_leaves_a_wait_open,
        returns_a_slow_value,
        thread_returns_a_slow_value,
        isolated_returns_a_slow_value,
        async_exit,
        thread_exit,
        stops_the_loop,
        leaves_a_task_that_exits,
        neighbour,
        reads_its_asyncio_tasks,
        leaves_last_words,
        thread_leaves_last_words,
        isolated_leaves_last_words,
        runs_on_the_loop_of_the_start_hook,
        names_its_traced_tasks,
    ),
    workflows=(
        a_durable_body_blocks_the_loop_once,
        an_inline_step_blocks_the_loop_once,
        a_durable_body_names_its_traced_tasks,
    ),
)


def _build(name: str, *, child_process_start: horsies.ChildProcessStart | None = None) -> horsies.AsyncHorsies:
    worker = horsies.Worker(
        name,
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=10)),
        shared_thread=horsies.SharedThreadProcesses(count=1, seats_per_process=2, max_drain_time=timedelta(seconds=10)),
        isolated=horsies.IsolatedProcesses(count=1),
        workflows=horsies.WorkflowPolicy(wake_up_crash_limit=3),
        child_process_start=child_process_start,
        shutdown_wait_limit=timedelta(seconds=30),
    )
    created = horsies.AsyncHorsies.create(
        STOP_DEFS, database=horsies.Database(url=environment.app_database_url()), worker=worker
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


CHILD_LOAD_FAILURE_TEXT: Final[str] = 'the module of the new release is not on this host'


def _runs_in_a_child() -> bool:
    """Whether this process is a child of `horsies worker`, which runs the module `horsies.core.worker.child_main`."""
    return pathlib.Path(sys.argv[0]).stem == 'child_main'


def __getattr__(name: str) -> horsies.AsyncHorsies:
    match name:
        case 'stops_app':
            return _build('body-stops')
        case 'awaitable_hook_app':
            return _build(
                'body-stops-hook',
                child_process_start=horsies.ChildProcessStart(
                    start_hook_that_gives_an_awaitable, max_duration=timedelta(seconds=10)
                ),
            )
        case 'tracing_hook_app':
            return _build(
                'body-stops-tracing-hook',
                child_process_start=horsies.ChildProcessStart(
                    start_hook_that_traces_each_task, max_duration=timedelta(seconds=10)
                ),
            )
        case 'raising_hook_app':
            horsies_logger = logging.getLogger('horsies')
            horsies_logger.addHandler(SlowStderrHandler())
            horsies_logger.propagate = False
            return _build(
                'body-stops-raising-hook',
                child_process_start=horsies.ChildProcessStart(start_hook_that_raises, max_duration=timedelta(seconds=10)),
            )
        case 'app_that_fails_to_load_in_a_child':
            if _runs_in_a_child():
                raise ImportError(CHILD_LOAD_FAILURE_TEXT)
            return _build('body-stops-child-load')
        case _:
            raise AttributeError(name)
