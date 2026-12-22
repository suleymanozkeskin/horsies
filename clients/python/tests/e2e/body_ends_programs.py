"""The programs of this client for the cases of how a body ends, and the workers that run them.

One program serves all cases of a kind of body: the input names what the first body does. Each later body, a retry or a next
wake-up, writes its lines for a moment and returns."""

from __future__ import annotations

import asyncio
import contextlib
import os
import time
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from pathlib import Path
from typing import Final, Never, assert_never

import horsies

from tests import environment
from tests.e2e.body_ends_cases import BodyKind, Case, Does, Stop
from tests.e2e.body_ends_lines import LineWriter, Mark

# --- times

A_MOMENT: Final[float] = 0.3
"""Seconds that a body works before it does what its case names, and that a later body needs."""
GOES_ON_FOR: Final[float] = 3.0
"""Seconds that a body goes on after its stop."""
LEFT_WORK_NEEDS: Final[float] = 1.0
"""Seconds that the work runs which a body leaves, whatever cancels come."""
PAST_THE_SUITE: Final[float] = 600.0
"""Seconds. A body that never ends, a blocked loop: only the end of the process ends them. The bound holds when it does not."""
TIMEOUT: Final[timedelta] = timedelta(seconds=1)
"""The timeout of the bodies that pass it."""
NO_TIMEOUT_IN_SIGHT: Final[timedelta] = timedelta(seconds=50)
"""The timeout of the other bodies. It is below the time limit of a wake-up, which `check` wants for an inline step."""
SHORT_GRACE: Final[timedelta] = timedelta(milliseconds=500)
"""The cancel grace of the bodies that go on past it."""
LONG_GRACE: Final[timedelta] = timedelta(seconds=5)
"""The cancel grace of the bodies, and of the work left by a body, that end in it."""
SLEEP_OF_A_SUSPEND: Final[timedelta] = timedelta(seconds=1)
SHORTER_THAN_LEFT_WORK: Final[timedelta] = timedelta(milliseconds=100)
WAKE_UP_TIME_LIMIT: Final[timedelta] = timedelta(seconds=3)
"""The time limit of the worker for the cases in which a wake-up passes it."""
WORK_BEFORE_THE_LONG_STEP: Final[float] = 1.0
"""Seconds that a durable body works before its long inline step: the step then passes the time limit of the wake-up before
its own timeout, which `check` wants below that limit."""
TIMEOUT_OF_THE_LONG_STEP: Final[timedelta] = timedelta(seconds=2.5)

PROCESS_LOSS_CODES: Final[tuple[horsies.BuiltInCode, ...]] = (
    horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER,
    horsies.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS,
    horsies.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS,
    horsies.BuiltInCode.ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED,
    horsies.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN,
    horsies.BuiltInCode.ATTEMPT_LOST_SEAT_LEASE_EXPIRED,
    horsies.BuiltInCode.ATTEMPT_LOST_SEAT_DEFECT,
    horsies.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP,
    horsies.BuiltInCode.NEIGHBOUR_STUCK,
)
"""A policy that retries a crash names the whole family."""
ONCE_MORE: Final[horsies.Retry] = horsies.Retry.fixed(
    max_attempts=2,
    delay=timedelta(seconds=1),
    on=(
        horsies.BuiltInCode.UNHANDLED_EXCEPTION,
        horsies.BuiltInCode.TASK_TIMEOUT,
        horsies.BuiltInCode.TASK_STUCK,
        horsies.BuiltInCode.TASK_BLOCKED_EVENT_LOOP,
        *PROCESS_LOSS_CODES,
    ),
)
WEEK: Final[horsies.Retention] = horsies.Retention.days(7)
RUN_DEADLINE: Final[timedelta] = timedelta(minutes=5)


# --- what a body does


@dataclass(frozen=True)
class Work:
    """The input of each program: the case, a name of its run, what its first body does, and the file of its lines."""

    case: str
    run: str
    does: Does
    path: str

    def writer(self, number: int) -> LineWriter:
        return LineWriter(Path(self.path), case=self.case, run=self.run, number=number)

    def writer_of_the_next_body(self) -> LineWriter:
        return LineWriter.of_the_next_body(Path(self.path), case=self.case, run=self.run)


class NotOfThisProgram(Exception):
    """The list has a case for this program that the program does not know."""

    def __init__(self, does: Does) -> None:
        super().__init__(f'this program has no body that {does.value}')


async def _work_and_end(lines: LineWriter) -> horsies.Ok[int]:
    with lines.until_the_end():
        await lines.run_for(A_MOMENT)
        return horsies.Ok(lines.number)


async def _stop_at_the_request(attempt: horsies.AsyncAttempt, lines: LineWriter) -> horsies.StopRequested | horsies.Ok[int]:
    until = time.monotonic() + PAST_THE_SUITE
    with lines.until_the_end():
        while time.monotonic() < until:
            await lines.run_for(A_MOMENT / 3)
            request = attempt.stop_request()
            if isinstance(request, horsies.StopRequested):
                return request
        return horsies.Ok(lines.number)


async def _run_until_a_cancel(lines: LineWriter) -> horsies.Ok[int]:
    with lines.until_the_end():
        await lines.run_for(PAST_THE_SUITE)
        return horsies.Ok(lines.number)


async def _run_on_and_end(lines: LineWriter, seconds: float) -> horsies.Ok[int]:
    with lines.until_the_end():
        await lines.run_on_for(seconds)
        return horsies.Ok(lines.number)


def _block_the_thread(seconds: float) -> None:
    time.sleep(seconds)


_LEFT_TASKS: Final[set[asyncio.Task[None]]] = set()
"""asyncio keeps no strong reference to a task: the tasks that a body leaves stay here until they end."""


async def _leave_a_task(lines: LineWriter, work_of_the_task: Coroutine[None, None, None]) -> horsies.Ok[int]:
    """Returns while an asyncio task of the body does `work_of_the_task`. That task writes the end."""

    async def left() -> None:
        with lines.until_the_end():
            await work_of_the_task

    task = asyncio.create_task(left())
    _LEFT_TASKS.add(task)
    task.add_done_callback(_LEFT_TASKS.discard)
    await asyncio.sleep(A_MOMENT)
    return horsies.Ok(lines.number)


def _work_on_a_thread(lines: LineWriter, seconds: float) -> None:
    with lines.until_the_end():
        lines.block_for(seconds)


async def _give_up_a_call_in_a_thread(lines: LineWriter) -> horsies.Ok[int]:
    """The body fails with the `TimeoutError` of `asyncio.wait_for`, and the call goes on: a thread cannot be cancelled."""
    await asyncio.wait_for(asyncio.to_thread(_work_on_a_thread, lines, LEFT_WORK_NEEDS), timeout=A_MOMENT)
    return horsies.Ok(lines.number)


async def _first_body_of_a_task(attempt: horsies.AsyncAttempt, work: Work, lines: LineWriter) -> horsies.TaskResult[int]:
    match work.does:
        case Does.RETURNS:
            return await _work_and_end(lines)
        case Does.RAISES:
            await _work_and_end(lines)
            raise RuntimeError('the first body of the case raises')
        case Does.ENDS_ITS_PROCESS:
            await lines.run_for(A_MOMENT)
            os._exit(3)
        case Does.STOPS_AT_THE_REQUEST:
            return await _stop_at_the_request(attempt, lines)
        case Does.ENDS_AT_THE_CANCEL:
            return await _run_until_a_cancel(lines)
        case Does.GOES_ON_FOR_A_TIME:
            return await _run_on_and_end(lines, TIMEOUT.total_seconds() + GOES_ON_FOR)
        case Does.NEVER_ENDS:
            return await _run_on_and_end(lines, PAST_THE_SUITE)
        case Does.BLOCKS_ITS_LOOP:
            _block_the_thread(PAST_THE_SUITE)
            return horsies.Ok(lines.number)
        case Does.LEAVES_WORK:
            return await _leave_a_task(lines, lines.run_on_for(LEFT_WORK_NEEDS))
        case Does.LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL:
            return await _leave_a_task(lines, lines.run_for(PAST_THE_SUITE))
        case _:
            assert_never(work.does)


async def _attempt_of_a_task(attempt: horsies.AsyncAttempt, work: Work) -> horsies.TaskResult[int]:
    lines = work.writer(attempt.number)
    lines.write(Mark.STARTS)
    if attempt.number > 1:
        return await _work_and_end(lines)
    return await _first_body_of_a_task(attempt, work, lines)


def _attempt_on_a_thread(attempt: horsies.Attempt, work: Work) -> horsies.TaskResult[int]:
    lines = work.writer(attempt.number)
    lines.write(Mark.STARTS)
    match work.does:
        case Does.RETURNS:
            _work_on_a_thread(lines, A_MOMENT)
        case Does.GOES_ON_FOR_A_TIME:
            _work_on_a_thread(lines, A_MOMENT if attempt.number > 1 else TIMEOUT.total_seconds() + GOES_ON_FOR)
        case _:
            raise NotOfThisProgram(work.does)
    return horsies.Ok(attempt.number)


FOLLOWER_NEEDS: Final[float] = 0.1
"""Seconds that a follower holds its seat."""


@horsies.task('be_follower', execution=horsies.Execution.SHARED, timeout=NO_TIMEOUT_IN_SIGHT, retention=WEEK)
async def follower(attempt: horsies.AsyncAttempt, work: Work) -> horsies.TaskResult[int]:
    """A short run that takes a free seat. The suite sends them all the time: a seat that is free too early gets one beside the
    body that still runs there, and each one wakes the worker, which then claims the retries and the wake-ups that are due."""
    return await _follow(attempt.number, work)


@horsies.task('be_isolated_follower', execution=horsies.Execution.ISOLATED, timeout=NO_TIMEOUT_IN_SIGHT, retention=WEEK)
async def isolated_follower(attempt: horsies.AsyncAttempt, work: Work) -> horsies.TaskResult[int]:
    return await _follow(attempt.number, work)


@horsies.task('be_thread_follower', execution=horsies.Execution.SHARED, timeout=NO_TIMEOUT_IN_SIGHT, retention=WEEK)
def thread_follower(attempt: horsies.Attempt, work: Work) -> horsies.TaskResult[int]:
    lines = work.writer(attempt.number)
    lines.write(Mark.STARTS)
    _work_on_a_thread(lines, FOLLOWER_NEEDS)
    return horsies.Ok(attempt.number)


async def _follow(number: int, work: Work) -> horsies.Ok[int]:
    lines = work.writer(number)
    lines.write(Mark.STARTS)
    with lines.until_the_end():
        await lines.run_for(FOLLOWER_NEEDS)
    return horsies.Ok(number)


# --- tasks, which are steps of the durable functions below too


@horsies.task(
    'be_shared_async_past_its_grace',
    execution=horsies.Execution.SHARED,
    timeout=TIMEOUT,
    cancel_grace=SHORT_GRACE,
    retry=ONCE_MORE,
    retention=WEEK,
)
async def shared_async_past_its_grace(attempt: horsies.AsyncAttempt, work: Work) -> horsies.TaskResult[int]:
    return await _attempt_of_a_task(attempt, work)


@horsies.task(
    'be_shared_async_in_its_grace',
    execution=horsies.Execution.SHARED,
    timeout=TIMEOUT,
    cancel_grace=LONG_GRACE,
    retry=ONCE_MORE,
    retention=WEEK,
)
async def shared_async_in_its_grace(attempt: horsies.AsyncAttempt, work: Work) -> horsies.TaskResult[int]:
    return await _attempt_of_a_task(attempt, work)


@horsies.task(
    'be_shared_async_with_time_and_a_short_grace',
    execution=horsies.Execution.SHARED,
    timeout=NO_TIMEOUT_IN_SIGHT,
    cancel_grace=SHORT_GRACE,
    retry=ONCE_MORE,
    retention=WEEK,
)
async def shared_async_with_time_and_a_short_grace(attempt: horsies.AsyncAttempt, work: Work) -> horsies.TaskResult[int]:
    return await _attempt_of_a_task(attempt, work)


@horsies.task(
    'be_shared_async_with_time_and_a_long_grace',
    execution=horsies.Execution.SHARED,
    timeout=NO_TIMEOUT_IN_SIGHT,
    cancel_grace=LONG_GRACE,
    retry=ONCE_MORE,
    retention=WEEK,
)
async def shared_async_with_time_and_a_long_grace(attempt: horsies.AsyncAttempt, work: Work) -> horsies.TaskResult[int]:
    return await _attempt_of_a_task(attempt, work)


@horsies.task(
    'be_shared_thread_past_its_timeout',
    execution=horsies.Execution.SHARED,
    timeout=TIMEOUT,
    retry=ONCE_MORE,
    retention=WEEK,
)
def shared_thread_past_its_timeout(attempt: horsies.Attempt, work: Work) -> horsies.TaskResult[int]:
    return _attempt_on_a_thread(attempt, work)


@horsies.task(
    'be_shared_thread_with_time',
    execution=horsies.Execution.SHARED,
    timeout=NO_TIMEOUT_IN_SIGHT,
    retry=ONCE_MORE,
    retention=WEEK,
)
def shared_thread_with_time(attempt: horsies.Attempt, work: Work) -> horsies.TaskResult[int]:
    return _attempt_on_a_thread(attempt, work)


async def _attempt_of_an_isolated_task(attempt: horsies.AsyncAttempt, work: Work) -> horsies.TaskResult[int]:
    """The work that an isolated body leaves is a call in a thread that the body gave up."""
    if work.does is Does.LEAVES_WORK and attempt.number == 1:
        lines = work.writer(attempt.number)
        lines.write(Mark.STARTS)
        return await _give_up_a_call_in_a_thread(lines)
    return await _attempt_of_a_task(attempt, work)


@horsies.task(
    'be_isolated_past_its_timeout',
    execution=horsies.Execution.ISOLATED,
    timeout=TIMEOUT,
    cancel_grace=SHORT_GRACE,
    retry=ONCE_MORE,
    retention=WEEK,
)
async def isolated_past_its_timeout(attempt: horsies.AsyncAttempt, work: Work) -> horsies.TaskResult[int]:
    return await _attempt_of_an_isolated_task(attempt, work)


@horsies.task(
    'be_isolated_with_time',
    execution=horsies.Execution.ISOLATED,
    timeout=NO_TIMEOUT_IN_SIGHT,
    cancel_grace=LONG_GRACE,
    retry=ONCE_MORE,
    retention=WEEK,
)
async def isolated_with_time(attempt: horsies.AsyncAttempt, work: Work) -> horsies.TaskResult[int]:
    return await _attempt_of_an_isolated_task(attempt, work)


# --- steps that run inside a wake-up


@horsies.database_step_task(
    'be_database_step',
    timeout=TIMEOUT,
    retry=horsies.Retry.fixed(max_attempts=2, delay=timedelta(seconds=1), on=(horsies.BuiltInCode.TASK_TIMEOUT,)),
)
async def database_step(tx: horsies.AsyncCallerTransaction, work: Work) -> horsies.TaskResult[int]:
    _ = tx
    lines = work.writer_of_the_next_body()
    lines.write(Mark.STARTS)
    if lines.number > 1:
        return await _work_and_end(lines)
    match work.does:
        case Does.GOES_ON_FOR_A_TIME:
            return await _run_on_and_end(lines, TIMEOUT.total_seconds() + GOES_ON_FOR)
        case _:
            raise NotOfThisProgram(work.does)


def _result_of(outcome: horsies.Completed[int] | horsies.NotCompleted) -> horsies.WorkflowResult[int]:
    match outcome:
        case horsies.Completed(number):
            return horsies.Ok(number)
        case horsies.NotCompleted() as failure:
            return failure


@horsies.durable_function(
    'be_runs_an_inline_step', version=1, execution=horsies.Execution.SHARED, deadline=RUN_DEADLINE, retention=WEEK
)
async def runs_an_inline_step(ctx: horsies.AsyncWorkflowContext, work: Work) -> horsies.WorkflowResult[int]:
    if work.does is Does.GOES_ON_FOR_A_TIME:
        return _result_of(await ctx.run_inline_step(shared_async_past_its_grace, work))
    return _result_of(await ctx.run_inline_step(shared_async_in_its_grace, work))


@horsies.durable_function(
    'be_suspends_after_an_inline_step', version=1, execution=horsies.Execution.SHARED, deadline=RUN_DEADLINE, retention=WEEK
)
async def suspends_after_an_inline_step(ctx: horsies.AsyncWorkflowContext, work: Work) -> horsies.WorkflowResult[int]:
    """The inline step of the first wake-up is the first body of the case. The next wake-up is due while the work that the step
    left still runs, and it is the second body."""
    lines = work.writer_of_the_next_body()
    is_a_body = lines.number > 1
    if is_a_body:
        lines.write(Mark.STARTS)
    outcome = await ctx.run_inline_step(shared_async_with_time_and_a_long_grace, work)
    await ctx.sleep(SHORTER_THAN_LEFT_WORK)
    if is_a_body:
        lines.write(Mark.ENDS)
    return _result_of(outcome)


@horsies.durable_function(
    'be_runs_a_blocking_inline_step', version=1, execution=horsies.Execution.SHARED, deadline=RUN_DEADLINE, retention=WEEK
)
def runs_a_blocking_inline_step(ctx: horsies.WorkflowContext, work: Work) -> horsies.WorkflowResult[int]:
    return _result_of(ctx.run_inline_step(shared_thread_past_its_timeout, work))


@horsies.durable_function(
    'be_runs_a_database_step', version=1, execution=horsies.Execution.SHARED, deadline=RUN_DEADLINE, retention=WEEK
)
async def runs_a_database_step(ctx: horsies.AsyncWorkflowContext, work: Work) -> horsies.WorkflowResult[int]:
    return _result_of(await ctx.run_database_step(database_step, work))


# --- durable bodies


def _start(work: Work) -> LineWriter:
    lines = work.writer_of_the_next_body()
    lines.write(Mark.STARTS)
    return lines


def _seconds_after_the_signal(work: Work) -> float:
    match work.does:
        case Does.GOES_ON_FOR_A_TIME:
            return GOES_ON_FOR
        case Does.NEVER_ENDS:
            return PAST_THE_SUITE
        case _:
            raise NotOfThisProgram(work.does)


async def _run_on_after_the_signal[T](call: Awaitable[T], lines: LineWriter, work: Work) -> T:
    """The answer of `call`. When a signal of the engine or a cancel ends the call, the body runs on before it lets the signal
    pass, as a body does that cleans up for a long time."""
    try:
        return await call
    except BaseException:
        await lines.run_on_for(_seconds_after_the_signal(work))
        raise


@horsies.durable_function(
    'be_durable_body', version=1, execution=horsies.Execution.SHARED, deadline=RUN_DEADLINE, retention=WEEK
)
async def durable_body(ctx: horsies.AsyncWorkflowContext, work: Work) -> horsies.WorkflowResult[int]:
    """Suspends in a sleep, or returns with work left."""
    lines = _start(work)
    if work.does is Does.LEAVES_WORK:
        return await _leave_a_task(lines, lines.run_on_for(LEFT_WORK_NEEDS))
    with lines.until_the_end():
        await lines.run_for(A_MOMENT)
        if work.does is Does.ENDS_AT_THE_CANCEL:
            await ctx.sleep(SLEEP_OF_A_SUSPEND)
        else:
            await _run_on_after_the_signal(ctx.sleep(SLEEP_OF_A_SUSPEND), lines, work)
        return horsies.Ok(lines.number)


@horsies.durable_function(
    'be_suspends_while_a_call_runs_in_a_thread',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=RUN_DEADLINE,
    retention=WEEK,
)
async def suspends_while_a_call_runs_in_a_thread(
    ctx: horsies.AsyncWorkflowContext, work: Work
) -> horsies.WorkflowResult[int]:
    """The first body gives up a call in a thread and suspends. The next wake-up is due while the call runs."""
    lines = _start(work)
    is_the_first = lines.number == 1
    if is_the_first:
        with contextlib.suppress(TimeoutError):
            _ = await _give_up_a_call_in_a_thread(lines)
    await ctx.sleep(SHORTER_THAN_LEFT_WORK)
    if not is_the_first:
        lines.write(Mark.ENDS)
    return horsies.Ok(lines.number)


def _block_on_after_the_signal[T](call: Callable[[], T], lines: LineWriter, work: Work) -> T:
    """`_run_on_after_the_signal` for a blocking body."""
    try:
        return call()
    except BaseException:
        lines.block_for(_seconds_after_the_signal(work))
        raise


@horsies.durable_function(
    'be_blocking_durable_body', version=1, execution=horsies.Execution.SHARED, deadline=RUN_DEADLINE, retention=WEEK
)
def blocking_durable_body(ctx: horsies.WorkflowContext, work: Work) -> horsies.WorkflowResult[int]:
    """Suspends in a sleep."""
    lines = _start(work)
    with lines.until_the_end():
        lines.block_for(A_MOMENT)
        _block_on_after_the_signal(lambda: ctx.sleep(SLEEP_OF_A_SUSPEND), lines, work)
        return horsies.Ok(lines.number)


@horsies.task(
    'be_sleeps_past_the_time_limit',
    execution=horsies.Execution.SHARED,
    timeout=TIMEOUT_OF_THE_LONG_STEP,
    cancel_grace=SHORT_GRACE,
    retention=WEEK,
)
async def sleeps_past_the_time_limit(attempt: horsies.AsyncAttempt, number: int) -> horsies.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(TIMEOUT_OF_THE_LONG_STEP.total_seconds() * 2)
    return horsies.Ok(number)


@horsies.durable_function(
    'be_durable_body_past_its_time_limit',
    version=1,
    execution=horsies.Execution.SHARED,
    deadline=RUN_DEADLINE,
    retention=WEEK,
)
async def durable_body_past_its_time_limit(ctx: horsies.AsyncWorkflowContext, work: Work) -> horsies.WorkflowResult[int]:
    """The time limit of the first wake-up passes in an inline step. The next wake-up reads the recorded end of that step."""
    lines = _start(work)
    with lines.until_the_end():
        await lines.run_for(WORK_BEFORE_THE_LONG_STEP)
        step = await _run_on_after_the_signal(ctx.run_inline_step(sleeps_past_the_time_limit, 1), lines, work)
        if isinstance(step, horsies.NotCompleted):
            horsies.ignore(step)
        return horsies.Ok(lines.number)


# --- which program and which worker a case has


class Crew(Enum):
    """The workers of the suite. Each one has a database of its own."""

    MAIN = 'MAIN'
    DRAINS = 'DRAINS'
    """It gets the signal to stop while the body runs."""
    SHORT_WAKE_UPS = 'SHORT_WAKE_UPS'
    """Its wake-ups have the time limit `WAKE_UP_TIME_LIMIT`."""


type TaskProgram = horsies.Task[Work, int, Never]
type DurableProgram = horsies.DurableFunction[Work, int, Never]


@dataclass(frozen=True)
class TaskRun:
    """The case is a task run: its bodies are the attempts."""

    task: TaskProgram


@dataclass(frozen=True)
class StepOfARun:
    """The case is the first step of a run of `function`: its bodies are the attempts of the step."""

    function: DurableProgram


@dataclass(frozen=True)
class DurableRun:
    """The case is a run of `function`: its bodies are the wake-ups."""

    function: DurableProgram


type Program = TaskRun | StepOfARun | DurableRun

_SHARED_ASYNC: Final[dict[tuple[Stop, Does], TaskProgram]] = {
    (Stop.NOTHING, Does.RETURNS): shared_async_with_time_and_a_long_grace,
    (Stop.NOTHING, Does.RAISES): shared_async_with_time_and_a_long_grace,
    (Stop.NOTHING, Does.BLOCKS_ITS_LOOP): shared_async_with_time_and_a_long_grace,
    (Stop.NOTHING, Does.LEAVES_WORK): shared_async_with_time_and_a_long_grace,
    (Stop.NOTHING, Does.LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL): shared_async_with_time_and_a_short_grace,
    (Stop.TIMEOUT, Does.STOPS_AT_THE_REQUEST): shared_async_in_its_grace,
    (Stop.TIMEOUT, Does.ENDS_AT_THE_CANCEL): shared_async_past_its_grace,
    (Stop.TIMEOUT, Does.GOES_ON_FOR_A_TIME): shared_async_past_its_grace,
    (Stop.TIMEOUT, Does.NEVER_ENDS): shared_async_past_its_grace,
    (Stop.OPERATOR_CANCEL, Does.STOPS_AT_THE_REQUEST): shared_async_with_time_and_a_long_grace,
    (Stop.OPERATOR_CANCEL, Does.GOES_ON_FOR_A_TIME): shared_async_with_time_and_a_short_grace,
    (Stop.WORKER_DRAIN, Does.GOES_ON_FOR_A_TIME): shared_async_with_time_and_a_short_grace,
}
_SHARED_THREAD: Final[dict[tuple[Stop, Does], TaskProgram]] = {
    (Stop.NOTHING, Does.RETURNS): shared_thread_with_time,
    (Stop.TIMEOUT, Does.GOES_ON_FOR_A_TIME): shared_thread_past_its_timeout,
    (Stop.OPERATOR_CANCEL, Does.GOES_ON_FOR_A_TIME): shared_thread_with_time,
}
_ISOLATED: Final[dict[tuple[Stop, Does], TaskProgram]] = {
    (Stop.NOTHING, Does.RETURNS): isolated_with_time,
    (Stop.NOTHING, Does.ENDS_ITS_PROCESS): isolated_with_time,
    (Stop.NOTHING, Does.LEAVES_WORK): isolated_with_time,
    (Stop.OPERATOR_CANCEL, Does.STOPS_AT_THE_REQUEST): isolated_with_time,
    (Stop.TIMEOUT, Does.NEVER_ENDS): isolated_past_its_timeout,
}
_INLINE_STEP: Final[dict[tuple[Stop, Does], DurableProgram]] = {
    (Stop.TIMEOUT, Does.STOPS_AT_THE_REQUEST): runs_an_inline_step,
    (Stop.TIMEOUT, Does.GOES_ON_FOR_A_TIME): runs_an_inline_step,
    (Stop.NOTHING, Does.LEAVES_WORK): suspends_after_an_inline_step,
}
_BLOCKING_INLINE_STEP: Final[dict[tuple[Stop, Does], DurableProgram]] = {
    (Stop.TIMEOUT, Does.GOES_ON_FOR_A_TIME): runs_a_blocking_inline_step,
}
_DATABASE_STEP: Final[dict[tuple[Stop, Does], DurableProgram]] = {
    (Stop.TIMEOUT, Does.GOES_ON_FOR_A_TIME): runs_a_database_step,
}
_DURABLE_BODY: Final[dict[tuple[Stop, Does], DurableProgram]] = {
    (Stop.NOTHING, Does.LEAVES_WORK): durable_body,
    (Stop.SUSPEND, Does.ENDS_AT_THE_CANCEL): durable_body,
    (Stop.SUSPEND, Does.GOES_ON_FOR_A_TIME): durable_body,
    (Stop.SUSPEND, Does.NEVER_ENDS): durable_body,
    (Stop.SUSPEND, Does.LEAVES_WORK): suspends_while_a_call_runs_in_a_thread,
    (Stop.WAKE_UP_TIME_LIMIT, Does.GOES_ON_FOR_A_TIME): durable_body_past_its_time_limit,
    (Stop.WAKE_UP_TIME_LIMIT, Does.NEVER_ENDS): durable_body_past_its_time_limit,
}
_BLOCKING_DURABLE_BODY: Final[dict[tuple[Stop, Does], DurableProgram]] = {
    (Stop.SUSPEND, Does.GOES_ON_FOR_A_TIME): blocking_durable_body,
}


def _task_run(task: TaskProgram | None) -> TaskRun | None:
    return None if task is None else TaskRun(task)


def _step_of_a_run(function: DurableProgram | None) -> StepOfARun | None:
    return None if function is None else StepOfARun(function)


def _durable_run(function: DurableProgram | None) -> DurableRun | None:
    return None if function is None else DurableRun(function)


def program_of(case: Case) -> Program | None:
    """The program that runs `case`, or `None` when this client has none for it yet."""
    asked = (case.stop, case.does)
    match case.body:
        case BodyKind.SHARED_ASYNC_TASK:
            return _task_run(_SHARED_ASYNC.get(asked))
        case BodyKind.SHARED_THREAD_TASK:
            return _task_run(_SHARED_THREAD.get(asked))
        case BodyKind.ISOLATED_TASK:
            return _task_run(_ISOLATED.get(asked))
        case BodyKind.INLINE_STEP:
            return _step_of_a_run(_INLINE_STEP.get(asked))
        case BodyKind.BLOCKING_INLINE_STEP:
            return _step_of_a_run(_BLOCKING_INLINE_STEP.get(asked))
        case BodyKind.DATABASE_STEP:
            return _step_of_a_run(_DATABASE_STEP.get(asked))
        case BodyKind.DURABLE_BODY:
            return _durable_run(_DURABLE_BODY.get(asked))
        case BodyKind.BLOCKING_DURABLE_BODY:
            return _durable_run(_BLOCKING_DURABLE_BODY.get(asked))
        case _:
            assert_never(case.body)


def crew_of(case: Case) -> Crew:
    """The worker that a case needs. A wake-up whose body never ends stops at its time limit."""
    if case.stop is Stop.WORKER_DRAIN:
        return Crew.DRAINS
    is_durable = case.body in (BodyKind.DURABLE_BODY, BodyKind.BLOCKING_DURABLE_BODY)
    if case.stop is Stop.WAKE_UP_TIME_LIMIT or (is_durable and case.does is Does.NEVER_ENDS):
        return Crew.SHORT_WAKE_UPS
    return Crew.MAIN


def needs_a_fresh_child(case: Case) -> bool:
    """Whether the first body of a case must be the first one of its child: the crash of a child that ran something before has
    another code."""
    return case.does is Does.ENDS_ITS_PROCESS


# --- the workers


def definitions_of(crew: Crew) -> horsies.Definitions:
    match crew:
        case Crew.MAIN:
            return horsies.Definitions(
                tasks=(
                    shared_async_past_its_grace,
                    shared_async_in_its_grace,
                    shared_async_with_time_and_a_short_grace,
                    shared_async_with_time_and_a_long_grace,
                    shared_thread_past_its_timeout,
                    shared_thread_with_time,
                    isolated_past_its_timeout,
                    isolated_with_time,
                    database_step,
                    follower,
                    isolated_follower,
                    thread_follower,
                ),
                workflows=(
                    runs_an_inline_step,
                    suspends_after_an_inline_step,
                    runs_a_blocking_inline_step,
                    runs_a_database_step,
                    durable_body,
                    suspends_while_a_call_runs_in_a_thread,
                    blocking_durable_body,
                ),
            )
        case Crew.DRAINS:
            return horsies.Definitions(tasks=(shared_async_with_time_and_a_short_grace,))
        case Crew.SHORT_WAKE_UPS:
            return horsies.Definitions(
                tasks=(sleeps_past_the_time_limit,), workflows=(durable_body, durable_body_past_its_time_limit)
            )
        case _:
            assert_never(crew)


@dataclass(frozen=True)
class Children:
    """The child processes of a worker. Each one has one seat, so two bodies in one process are two on one seat."""

    shared_async: int
    shared_thread: int
    isolated: int

    @property
    def count(self) -> int:
        return self.shared_async + self.shared_thread + self.isolated


def children_of(crew: Crew) -> Children:
    match crew:
        case Crew.MAIN:
            return Children(shared_async=14, shared_thread=4, isolated=4)
        case Crew.DRAINS:
            return Children(shared_async=1, shared_thread=1, isolated=1)
        case Crew.SHORT_WAKE_UPS:
            return Children(shared_async=3, shared_thread=1, isolated=2)
        case _:
            assert_never(crew)


def _wake_up_policy(crew: Crew) -> horsies.WorkflowPolicy:
    match crew:
        case Crew.MAIN | Crew.DRAINS:
            return horsies.WorkflowPolicy(wake_up_crash_limit=3)
        case Crew.SHORT_WAKE_UPS:
            # The slice and the linger together stay below the limit, which `check` wants.
            return horsies.WorkflowPolicy(
                wake_up_crash_limit=3,
                wake_up_time_limit=WAKE_UP_TIME_LIMIT,
                wake_up_time_slice=timedelta(seconds=1),
                linger=timedelta(seconds=1),
            )
        case _:
            assert_never(crew)


def _app_of(crew: Crew) -> horsies.AsyncHorsies:
    children = children_of(crew)
    max_drain_time = timedelta(seconds=20)
    worker = horsies.Worker(
        f'body-ends-{crew.value.lower()}',
        shared_async=horsies.SharedAsyncProcesses(
            count=children.shared_async, seats_per_process=1, max_drain_time=max_drain_time
        ),
        shared_thread=horsies.SharedThreadProcesses(
            count=children.shared_thread, seats_per_process=1, max_drain_time=max_drain_time
        ),
        isolated=horsies.IsolatedProcesses(count=children.isolated),
        workflows=_wake_up_policy(crew),
        shutdown_wait_limit=timedelta(seconds=30),
    )
    created = horsies.AsyncHorsies.create(
        definitions_of(crew), database=horsies.Database(url=environment.app_database_url()), worker=worker
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


def locator_of(crew: Crew) -> str:
    """The place of the app of `crew` for `horsies worker`."""
    return f'{__name__}:{crew.value}'


def __getattr__(name: str) -> horsies.AsyncHorsies:
    if name in Crew.__members__:
        return _app_of(Crew(name))
    raise AttributeError(name)
