"""The programs of this client for the cases of how a body ends, and the workers that run them.

One program serves all cases of a kind of body: the input names what the first body does. Each later body, a retry or a next
wake-up, writes its lines for a moment and returns."""

from __future__ import annotations

import asyncio
import contextlib
import os
import time
from collections.abc import Awaitable, Callable, Coroutine, Iterable
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from pathlib import Path
from typing import Final, LiteralString, Never, assert_never

import perennial

from tests import environment
from tests.e2e.body_ends_cases import Beside, BodyKind, Case, ChildAfter, Does, SeatKind, Stop, Then, seat_of
from tests.e2e.body_ends_lines import BETWEEN_TWO_LINES, LineWriter, Mark, lines_of

# --- times

A_MOMENT: Final[float] = 0.3
"""Seconds that a body works before it does what its case names, and that a later body needs."""
GOES_ON_FOR: Final[float] = 3.0
"""Seconds that a body goes on after its last stop."""
WAITS_FOR_ITS_STOP: Final[float] = 150.0
"""Seconds that such a body runs when no stop comes. The drain comes late: another worker starts before it, which takes long on
a machine with much to do."""
LEFT_WORK_NEEDS: Final[float] = 3.0
"""Seconds that the work of a body goes on after the return of the body, whatever cancels come. A retry starts 1 s after its
attempt ended, or later: work that ended before that would hide a retry that waits for nothing."""
NEIGHBOUR_NEEDS: Final[float] = 9.0
"""Seconds that the neighbour of a body runs. It starts first, and it is there when the body ends."""
PAST_THE_SUITE: Final[float] = 600.0
"""Seconds. A body that never ends, a blocked loop: only the end of the process ends them. The bound holds when it does not."""
PAST_EACH_GRACE: Final[float] = 60.0
"""Seconds that a given-up call runs which only the end of its process ends. The bound holds when that end does not come."""
TIMEOUT: Final[timedelta] = timedelta(seconds=1)
"""The timeout of the bodies that pass it."""
NO_TIMEOUT_IN_SIGHT: Final[timedelta] = timedelta(seconds=50)
"""The timeout of the other bodies. It is below the time limit of a wake-up, which `check` wants for an inline step."""
LONGER_THAN_THE_SUITE: Final[timedelta] = timedelta(minutes=10)
"""The timeout of the tasks, and the time limit of the wake-ups, that wait for a drain."""
SHORT_GRACE: Final[timedelta] = timedelta(milliseconds=500)
"""The cancel grace of the bodies that go on past it."""
LONG_GRACE: Final[timedelta] = timedelta(seconds=5)
"""The cancel grace of the bodies, and of the work left by a body, that end in it."""
SLEEP_OF_A_SUSPEND: Final[timedelta] = timedelta(seconds=1)
SHORTER_THAN_LEFT_WORK: Final[timedelta] = timedelta(milliseconds=100)
DRAIN_WAIT: Final[timedelta] = timedelta(seconds=6)
"""How long a worker waits at its signal for the bodies that run: longer than a body goes on for a time."""
WAKE_UP_TIME_LIMIT: Final[timedelta] = timedelta(seconds=3)
"""The time limit of the worker for the cases in which a wake-up passes it."""
WORK_BEFORE_THE_LONG_STEP: Final[float] = 1.0
"""Seconds that a durable body works before its long inline step: the step then passes the time limit of the wake-up before
its own timeout, which `check` wants below that limit."""
TIMEOUT_OF_THE_LONG_STEP: Final[timedelta] = timedelta(seconds=2.5)

PROCESS_LOSS_CODES: Final[tuple[perennial.BuiltInCode, ...]] = (
    perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER,
    perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS,
    perennial.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS,
    perennial.BuiltInCode.ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED,
    perennial.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN,
    perennial.BuiltInCode.ATTEMPT_LOST_SEAT_LEASE_EXPIRED,
    perennial.BuiltInCode.ATTEMPT_LOST_SEAT_DEFECT,
    perennial.BuiltInCode.ATTEMPT_LOST_SEAT_START_TIMED_OUT,
    perennial.BuiltInCode.ATTEMPT_LOST_SEAT_START_FAILED,
    perennial.BuiltInCode.ATTEMPT_LOST_BEFORE_BODY_START,
    perennial.BuiltInCode.ATTEMPT_LOST_AS_CHILD_PROCESS_ENDED,
    perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP,
    perennial.BuiltInCode.NEIGHBOUR_STUCK,
)
"""A policy that retries a crash names the whole family."""
RETRIES: Final[perennial.Retry] = perennial.Retry.fixed(
    max_attempts=3,
    delay=timedelta(seconds=1),
    on=(
        perennial.BuiltInCode.UNHANDLED_EXCEPTION,
        perennial.BuiltInCode.TASK_TIMEOUT,
        perennial.BuiltInCode.TASK_STUCK,
        perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP,
        *PROCESS_LOSS_CODES,
    ),
)
"""The suite uses two attempts. A third one stays left: the last attempt of an isolated task asks for a child that ran nothing
before, and a retry that is the last one would replace the child of the first body."""
WEEK: Final[perennial.Retention] = perennial.Retention.days(7)
RUN_DEADLINE: Final[timedelta] = timedelta(minutes=5)


# --- what a body does


@dataclass(frozen=True)
class Work:
    """The input of each program: the case, a name of its run, what stops its first body, what that body does, and the file of its
    lines."""

    case: str
    run: str
    stop: Stop
    does: Does
    path: str

    def writer(self, number: int) -> LineWriter:
        return LineWriter(Path(self.path), case=self.case, run=self.run, number=number)

    def first_line_of(self, attempt: perennial.AsyncAttempt | perennial.Attempt) -> LineWriter:
        """Writes the start of `attempt`. Its later lines say when it reads a stop request."""

        def stop_is_requested() -> bool:
            return isinstance(attempt.stop_request(), perennial.StopRequested)

        lines = LineWriter(
            Path(self.path), case=self.case, run=self.run, number=attempt.number, stop_is_requested=stop_is_requested
        )
        lines.starts()
        return lines

    @property
    def mark_of_the_cancel(self) -> Path:
        """The file that says that the cancel of the run is accepted."""
        return Path(self.path).with_suffix('.cancelled')

    def bodies_started(self) -> int:
        return sum(1 for line in lines_of(Path(self.path)) if line.mark is Mark.STARTS)

    def first_line_of_the_next_body(self) -> LineWriter:
        """Writes the start of a body that has no number of its own."""
        lines = LineWriter.of_the_next_body(Path(self.path), case=self.case, run=self.run)
        lines.starts()
        return lines


class NotOfThisProgram(Exception):
    """The list has a case for this program that the program does not know."""

    def __init__(self, does: Does) -> None:
        super().__init__(f'this program has no body that {does.value}')


async def _work_and_end(lines: LineWriter) -> perennial.Ok[int]:
    with lines.until_the_end():
        await lines.run_for(A_MOMENT)
        return perennial.Ok(lines.number)


async def _stop_at_the_request(attempt: perennial.AsyncAttempt, lines: LineWriter) -> perennial.StopRequested | perennial.Ok[int]:
    until = time.monotonic() + PAST_THE_SUITE
    with lines.until_the_end():
        while time.monotonic() < until:
            await lines.run_for(A_MOMENT / 3)
            request = attempt.stop_request()
            if isinstance(request, perennial.StopRequested):
                return request
        return perennial.Ok(lines.number)


async def _run_until_a_cancel(lines: LineWriter) -> perennial.Ok[int]:
    with lines.until_the_end():
        await lines.run_for(PAST_THE_SUITE)
        return perennial.Ok(lines.number)


async def _run_on_and_end(lines: LineWriter, seconds: float) -> perennial.Ok[int]:
    with lines.until_the_end():
        await lines.run_on_for(seconds)
        return perennial.Ok(lines.number)


async def _go_on_after_the_stop(lines: LineWriter) -> perennial.Ok[int]:
    with lines.until_the_end():
        await lines.run_on_after_its_stop(GOES_ON_FOR, at_most=WAITS_FOR_ITS_STOP)
        return perennial.Ok(lines.number)


def _block_the_thread(seconds: float) -> None:
    time.sleep(seconds)


_LEFT_TASKS: Final[set[asyncio.Task[None]]] = set()
"""asyncio keeps no strong reference to a task: the tasks that a body leaves stay here until they end."""


async def _leave_a_task(lines: LineWriter, work_of_the_task: Coroutine[None, None, None]) -> perennial.Ok[int]:
    """Returns while an asyncio task of the body does `work_of_the_task`. That task writes the end."""

    async def left() -> None:
        with lines.until_the_end():
            await work_of_the_task

    task = asyncio.create_task(left())
    _LEFT_TASKS.add(task)
    task.add_done_callback(_LEFT_TASKS.discard)
    await asyncio.sleep(A_MOMENT)
    lines.write(Mark.RETURNS)
    return perennial.Ok(lines.number)


def _work_on_a_thread(lines: LineWriter, seconds: float) -> None:
    with lines.until_the_end():
        lines.block_for(seconds)


async def _give_up_a_call_in_a_thread(lines: LineWriter, *, goes_on_for: float) -> perennial.Ok[int]:
    """The body fails with the `TimeoutError` of `asyncio.wait_for`, and the call goes on: a thread cannot be cancelled."""
    try:
        await asyncio.wait_for(asyncio.to_thread(_work_on_a_thread, lines, A_MOMENT + goes_on_for), timeout=A_MOMENT)
    finally:
        lines.write(Mark.RETURNS)
    return perennial.Ok(lines.number)


async def _first_body_of_a_task(attempt: perennial.AsyncAttempt, work: Work, lines: LineWriter) -> perennial.TaskResult[int]:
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
            return await _go_on_after_the_stop(lines)
        case Does.NEVER_ENDS:
            return await _run_on_and_end(lines, PAST_THE_SUITE)
        case Does.BLOCKS_ITS_LOOP:
            _block_the_thread(PAST_THE_SUITE)
            return perennial.Ok(lines.number)
        case Does.LEAVES_WORK:
            return await _leave_a_task(lines, lines.run_on_for(A_MOMENT + LEFT_WORK_NEEDS))
        case Does.LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL:
            return await _leave_a_task(lines, lines.run_for(PAST_THE_SUITE))
        case Does.LEAVES_WORK_THAT_NEVER_ENDS:
            return await _give_up_a_call_in_a_thread(lines, goes_on_for=PAST_EACH_GRACE)
        case _:
            assert_never(work.does)


async def _attempt_of_a_task(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    lines = work.first_line_of(attempt)
    if attempt.number > 1:
        return await _work_and_end(lines)
    return await _first_body_of_a_task(attempt, work, lines)


def _attempt_on_a_thread(attempt: perennial.Attempt, work: Work) -> perennial.TaskResult[int]:
    lines = work.first_line_of(attempt)
    if attempt.number > 1:
        _work_on_a_thread(lines, A_MOMENT)
        return perennial.Ok(attempt.number)
    match work.does:
        case Does.RETURNS:
            _work_on_a_thread(lines, A_MOMENT)
        case Does.GOES_ON_FOR_A_TIME:
            with lines.until_the_end():
                lines.block_after_its_stop(GOES_ON_FOR, at_most=WAITS_FOR_ITS_STOP)
        case Does.NEVER_ENDS:
            _work_on_a_thread(lines, PAST_THE_SUITE)
        case _:
            raise NotOfThisProgram(work.does)
    return perennial.Ok(attempt.number)


FOLLOWER_NEEDS: Final[float] = 0.1
"""Seconds that a follower holds its seat."""


@perennial.task('be_follower', execution=perennial.Execution.SHARED, timeout=NO_TIMEOUT_IN_SIGHT, retention=WEEK)
async def follower(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    """A short run that takes a free seat. The suite sends them all the time: a seat that is free too early gets one beside the
    body that still runs there, and each one wakes the worker, which then claims the retries and the wake-ups that are due."""
    return await _follow(attempt.number, work)


@perennial.task('be_isolated_follower', execution=perennial.Execution.ISOLATED, timeout=NO_TIMEOUT_IN_SIGHT, retention=WEEK)
async def isolated_follower(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    return await _follow(attempt.number, work)


@perennial.task('be_thread_follower', execution=perennial.Execution.SHARED, timeout=NO_TIMEOUT_IN_SIGHT, retention=WEEK)
def thread_follower(attempt: perennial.Attempt, work: Work) -> perennial.TaskResult[int]:
    lines = work.writer(attempt.number)
    lines.write(Mark.STARTS)
    _work_on_a_thread(lines, FOLLOWER_NEEDS)
    return perennial.Ok(attempt.number)


@perennial.task('be_neighbour', execution=perennial.Execution.SHARED, timeout=NO_TIMEOUT_IN_SIGHT, retention=WEEK)
async def neighbour(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    """A run that holds the other seat of a child. A child with a run that has time left is not killed when another body in it
    goes on after its cancel: that body then ends by itself."""
    return await _run_on_and_end(work.first_line_of(attempt), NEIGHBOUR_NEEDS)


@perennial.task('be_thread_neighbour', execution=perennial.Execution.SHARED, timeout=NO_TIMEOUT_IN_SIGHT, retention=WEEK)
def thread_neighbour(attempt: perennial.Attempt, work: Work) -> perennial.TaskResult[int]:
    _work_on_a_thread(work.first_line_of(attempt), NEIGHBOUR_NEEDS)
    return perennial.Ok(attempt.number)


async def _follow(number: int, work: Work) -> perennial.Ok[int]:
    lines = work.writer(number)
    lines.write(Mark.STARTS)
    with lines.until_the_end():
        await lines.run_for(FOLLOWER_NEEDS)
    return perennial.Ok(number)


# --- tasks, which are steps of the durable functions below too


@perennial.task(
    'be_shared_async_past_its_grace',
    execution=perennial.Execution.SHARED,
    timeout=TIMEOUT,
    cancel_grace=SHORT_GRACE,
    retry=RETRIES,
    retention=WEEK,
)
async def shared_async_past_its_grace(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    return await _attempt_of_a_task(attempt, work)


@perennial.task(
    'be_shared_async_in_its_grace',
    execution=perennial.Execution.SHARED,
    timeout=TIMEOUT,
    cancel_grace=LONG_GRACE,
    retry=RETRIES,
    retention=WEEK,
)
async def shared_async_in_its_grace(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    return await _attempt_of_a_task(attempt, work)


@perennial.task(
    'be_shared_async_with_time_and_a_short_grace',
    execution=perennial.Execution.SHARED,
    timeout=LONGER_THAN_THE_SUITE,
    cancel_grace=SHORT_GRACE,
    retry=RETRIES,
    retention=WEEK,
)
async def shared_async_with_time_and_a_short_grace(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    return await _attempt_of_a_task(attempt, work)


@perennial.task(
    'be_shared_async_with_time_and_a_long_grace',
    execution=perennial.Execution.SHARED,
    timeout=NO_TIMEOUT_IN_SIGHT,
    cancel_grace=LONG_GRACE,
    retry=RETRIES,
    retention=WEEK,
)
async def shared_async_with_time_and_a_long_grace(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    return await _attempt_of_a_task(attempt, work)


@perennial.task('be_quick', execution=perennial.Execution.SHARED, timeout=NO_TIMEOUT_IN_SIGHT, retention=WEEK)
async def quick(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    """A step that ends at once. It writes no line."""
    _ = attempt
    return perennial.Ok(number)


@perennial.task('be_counts_the_bodies', execution=perennial.Execution.SHARED, timeout=NO_TIMEOUT_IN_SIGHT, retention=WEEK)
async def counts_the_bodies(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    """A step that ends at once, with the count of the bodies that its run has started. It writes no line."""
    _ = attempt
    return perennial.Ok(work.bodies_started())


@perennial.task(
    'be_shared_thread_past_its_timeout',
    execution=perennial.Execution.SHARED,
    timeout=TIMEOUT,
    retry=RETRIES,
    retention=WEEK,
)
def shared_thread_past_its_timeout(attempt: perennial.Attempt, work: Work) -> perennial.TaskResult[int]:
    return _attempt_on_a_thread(attempt, work)


@perennial.task(
    'be_shared_thread_with_time',
    execution=perennial.Execution.SHARED,
    timeout=LONGER_THAN_THE_SUITE,
    retry=RETRIES,
    retention=WEEK,
)
def shared_thread_with_time(attempt: perennial.Attempt, work: Work) -> perennial.TaskResult[int]:
    return _attempt_on_a_thread(attempt, work)


async def _attempt_of_an_isolated_task(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    """The work that an isolated body leaves is a call in a thread that the body gave up."""
    if work.does is Does.LEAVES_WORK and attempt.number == 1:
        return await _give_up_a_call_in_a_thread(work.first_line_of(attempt), goes_on_for=LEFT_WORK_NEEDS)
    return await _attempt_of_a_task(attempt, work)


@perennial.task(
    'be_isolated_past_its_timeout',
    execution=perennial.Execution.ISOLATED,
    timeout=TIMEOUT,
    cancel_grace=SHORT_GRACE,
    retry=RETRIES,
    retention=WEEK,
)
async def isolated_past_its_timeout(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    return await _attempt_of_an_isolated_task(attempt, work)


@perennial.task(
    'be_isolated_in_its_grace',
    execution=perennial.Execution.ISOLATED,
    timeout=TIMEOUT,
    cancel_grace=LONG_GRACE,
    retry=RETRIES,
    retention=WEEK,
)
async def isolated_in_its_grace(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    return await _attempt_of_an_isolated_task(attempt, work)


@perennial.task(
    'be_isolated_with_time',
    execution=perennial.Execution.ISOLATED,
    timeout=NO_TIMEOUT_IN_SIGHT,
    cancel_grace=LONG_GRACE,
    retry=RETRIES,
    retention=WEEK,
)
async def isolated_with_time(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    return await _attempt_of_an_isolated_task(attempt, work)


# --- steps that run inside a wake-up


TABLE_OF_STATEMENTS: Final[LiteralString] = (
    'CREATE TABLE statements_of_bodies (run text NOT NULL, number bigint NOT NULL, at timestamptz NOT NULL DEFAULT now())'
)
"""The table that the database steps write to. The suite makes it in the database of the worker."""


async def _send_a_statement(tx: perennial.AsyncCallerTransaction, work: Work, lines: LineWriter) -> None:
    _ = await tx.connection.execute('INSERT INTO statements_of_bodies (run, number) VALUES ($1, $2)', (work.run, lines.number))


@perennial.database_step_task('be_database_step', timeout=TIMEOUT, retry=RETRIES)
async def database_step(tx: perennial.AsyncCallerTransaction, work: Work) -> perennial.DatabaseStepResult[int]:
    """The first body sends its one statement after its timeout: it must be refused. A later body sends its statement in time."""
    lines = work.first_line_of_the_next_body()
    if lines.number > 1:
        await _send_a_statement(tx, work, lines)
        return await _work_and_end(lines)
    match work.does:
        case Does.GOES_ON_FOR_A_TIME:
            with lines.until_the_end():
                await lines.run_on_for(TIMEOUT.total_seconds() + A_MOMENT)
                try:
                    await _send_a_statement(tx, work, lines)
                except perennial.DatabaseStatementFailed:
                    lines.is_stopped(Mark.REFUSED)
                await lines.run_on_for(GOES_ON_FOR)
                return perennial.Ok(lines.number)
        case _:
            raise NotOfThisProgram(work.does)


def _result_of(outcome: perennial.Completed[int] | perennial.NotCompleted) -> perennial.WorkflowResult[int]:
    match outcome:
        case perennial.Completed(number):
            return perennial.Ok(number)
        case perennial.NotCompleted() as failure:
            return failure


@perennial.durable_function(
    'be_runs_an_inline_step', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(RUN_DEADLINE), retention=WEEK
)
async def runs_an_inline_step(ctx: perennial.AsyncWorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    if work.does is Does.GOES_ON_FOR_A_TIME:
        return _result_of(await ctx.run_inline_step(shared_async_past_its_grace, work))
    return _result_of(await ctx.run_inline_step(shared_async_in_its_grace, work))


async def _run_a_step_and_sleep(ctx: perennial.AsyncWorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    outcome = await ctx.run_inline_step(shared_async_with_time_and_a_long_grace, work)
    await ctx.sleep(SHORTER_THAN_LEFT_WORK)
    return _result_of(outcome)


@perennial.durable_function(
    'be_suspends_after_an_inline_step', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(RUN_DEADLINE), retention=WEEK
)
async def suspends_after_an_inline_step(ctx: perennial.AsyncWorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    """The inline step of the first wake-up is the first body of the case. The next wake-up is due while the work that the step
    left still runs, and it is the second body."""
    if work.bodies_started() > 0:
        with work.first_line_of_the_next_body().until_the_end():
            return await _run_a_step_and_sleep(ctx, work)
    return await _run_a_step_and_sleep(ctx, work)


@perennial.durable_function(
    'be_runs_a_blocking_inline_step', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(RUN_DEADLINE), retention=WEEK
)
def runs_a_blocking_inline_step(ctx: perennial.WorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    return _result_of(ctx.run_inline_step(shared_thread_past_its_timeout, work))


@perennial.task(
    'be_inline_with_time_and_a_short_grace',
    execution=perennial.Execution.SHARED,
    timeout=NO_TIMEOUT_IN_SIGHT,
    cancel_grace=SHORT_GRACE,
    retry=RETRIES,
    retention=WEEK,
)
async def inline_with_time_and_a_short_grace(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    return await _attempt_of_a_task(attempt, work)


@perennial.task(
    'be_inline_on_a_thread_with_time',
    execution=perennial.Execution.SHARED,
    timeout=NO_TIMEOUT_IN_SIGHT,
    retry=RETRIES,
    retention=WEEK,
)
def inline_on_a_thread_with_time(attempt: perennial.Attempt, work: Work) -> perennial.TaskResult[int]:
    return _attempt_on_a_thread(attempt, work)


@perennial.durable_function(
    'be_runs_an_inline_step_with_time', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(RUN_DEADLINE), retention=WEEK
)
async def runs_an_inline_step_with_time(ctx: perennial.AsyncWorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    """Only the cancel of the run stops the step."""
    if work.does is Does.GOES_ON_FOR_A_TIME:
        return _result_of(await ctx.run_inline_step(inline_with_time_and_a_short_grace, work))
    return _result_of(await ctx.run_inline_step(shared_async_with_time_and_a_long_grace, work))


@perennial.durable_function(
    'be_runs_a_blocking_inline_step_with_time',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(RUN_DEADLINE),
    retention=WEEK,
)
def runs_a_blocking_inline_step_with_time(ctx: perennial.WorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    return _result_of(ctx.run_inline_step(inline_on_a_thread_with_time, work))


@perennial.durable_function(
    'be_runs_a_database_step', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(RUN_DEADLINE), retention=WEEK
)
async def runs_a_database_step(ctx: perennial.AsyncWorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    return _result_of(await ctx.run_database_step(database_step, work))


# --- durable bodies


def _seconds_after_the_signal(work: Work) -> float:
    match work.does:
        case Does.GOES_ON_FOR_A_TIME:
            return GOES_ON_FOR
        case Does.NEVER_ENDS:
            return PAST_THE_SUITE
        case _:
            raise NotOfThisProgram(work.does)


async def _up_to_the_signal[T](call: Awaitable[T], lines: LineWriter) -> T:
    """The answer of `call`. A signal of the engine, or a cancel, that ends the call goes on to the body."""
    try:
        return await call
    except BaseException:
        lines.is_stopped(Mark.CANCEL)
        raise


async def _run_on_after_the_signal[T](call: Awaitable[T], lines: LineWriter, work: Work) -> T:
    """The answer of `call`. After a signal of the engine, or a cancel, the body runs on before it lets the signal pass, as a
    body does that cleans up for a long time."""
    try:
        return await _up_to_the_signal(call, lines)
    except BaseException:
        await lines.run_on_for(_seconds_after_the_signal(work))
        raise


@perennial.durable_function(
    'be_durable_body', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(RUN_DEADLINE), retention=WEEK
)
async def durable_body(ctx: perennial.AsyncWorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    """Suspends in a sleep, or returns with work left."""
    lines = work.first_line_of_the_next_body()
    if work.does is Does.LEAVES_WORK:
        return await _leave_a_task(lines, lines.run_on_for(A_MOMENT + LEFT_WORK_NEEDS))
    with lines.until_the_end():
        await lines.run_for(A_MOMENT)
        if work.does is Does.ENDS_AT_THE_CANCEL:
            await _up_to_the_signal(ctx.sleep(SLEEP_OF_A_SUSPEND), lines)
        else:
            await _run_on_after_the_signal(ctx.sleep(SLEEP_OF_A_SUSPEND), lines, work)
        return perennial.Ok(lines.number)


@perennial.durable_function(
    'be_suspends_while_a_call_runs_in_a_thread',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(RUN_DEADLINE),
    retention=WEEK,
)
async def suspends_while_a_call_runs_in_a_thread(
    ctx: perennial.AsyncWorkflowContext, work: Work
) -> perennial.WorkflowResult[int]:
    """The first body gives up a call in a thread and suspends. The next wake-up is due while the call runs."""
    lines = work.first_line_of_the_next_body()
    if lines.number == 1:
        with contextlib.suppress(TimeoutError):
            _ = await _give_up_a_call_in_a_thread(lines, goes_on_for=LEFT_WORK_NEEDS)
        await ctx.sleep(SHORTER_THAN_LEFT_WORK)
        return perennial.Ok(lines.number)
    with lines.until_the_end():
        await ctx.sleep(SHORTER_THAN_LEFT_WORK)
        return perennial.Ok(lines.number)


@perennial.durable_function(
    'be_awaits_a_step', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(RUN_DEADLINE), retention=WEEK
)
async def awaits_a_step(ctx: perennial.AsyncWorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    """The step ends at once on another seat. So its end is there when the first body, or the work that it left, has ended, and
    the body runs again in the same wake-up."""
    lines = work.first_line_of_the_next_body()
    if lines.number == 1 and work.does is Does.LEAVES_WORK:
        _ = await _leave_a_task(lines, lines.run_on_for(A_MOMENT + LEFT_WORK_NEEDS))
        return _result_of(await ctx.run_step(quick, 1))
    with lines.until_the_end():
        return _result_of(await _run_on_after_the_signal(ctx.run_step(quick, 1), lines, work))


@perennial.durable_function(
    'be_leaves_work_and_starts_a_new_segment',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(RUN_DEADLINE),
    retention=WEEK,
)
async def leaves_work_and_starts_a_new_segment(
    ctx: perennial.AsyncWorkflowContext, work: Work
) -> perennial.WorkflowResult[int]:
    """The next segment is due at once, while the task that the first body left still runs."""
    lines = work.first_line_of_the_next_body()
    if lines.number > 1:
        return await _work_and_end(lines)
    _ = await _leave_a_task(lines, lines.run_on_for(A_MOMENT + LEFT_WORK_NEEDS))
    match ctx.new_segment(leaves_work_and_starts_a_new_segment, work):
        case perennial.Ok(segment):
            return segment
        case perennial.Err(refused):
            raise AssertionError(f'the body has no open step: {refused}')


@perennial.durable_function(
    'be_durable_body_with_no_call', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(RUN_DEADLINE), retention=WEEK
)
async def durable_body_with_no_call(ctx: perennial.AsyncWorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    """The first body runs in its own code, whatever comes. Only the end of its process ends it."""
    _ = ctx
    lines = work.first_line_of_the_next_body()
    return await _run_on_and_end(lines, PAST_THE_SUITE) if lines.number == 1 else await _work_and_end(lines)


CALLS_UNTIL_A_STOP: Final[int] = 500
"""The calls of a body that waits for its stop, one each `A_MOMENT`: 150 s, as `WAITS_FOR_ITS_STOP`. A segment holds 1,000 by
default."""


@perennial.durable_function(
    'be_durable_body_that_makes_calls', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(RUN_DEADLINE), retention=WEEK
)
async def durable_body_that_makes_calls(ctx: perennial.AsyncWorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    """The cancel of a run, and the drain of a worker, reach a body at its next call of the context. The first body then goes on
    before it lets the signal pass. The next body makes the recorded calls again, and ends at the first new one: its step sees
    two bodies.

    The first body makes no call before the cancel is accepted. A cancel that comes inside a call can end the run in the wake-up
    of that call, after the body; one that comes before a call suspends the wake-up at that call."""
    lines = work.first_line_of_the_next_body()
    with lines.until_the_end():
        while lines.number == 1 and work.stop is Stop.OPERATOR_CANCEL and not work.mark_of_the_cancel.exists():
            await lines.run_for(BETWEEN_TWO_LINES)
        for _ in range(CALLS_UNTIL_A_STOP):
            if lines.number == 1:
                await lines.run_for(A_MOMENT)
            step = await _run_on_after_the_signal(ctx.run_inline_step(counts_the_bodies, work), lines, work)
            if isinstance(step, perennial.NotCompleted):
                return step
            if step.value > 1:
                return perennial.Ok(lines.number)
        return perennial.Ok(lines.number)


def _block_on_after_the_signal[T](call: Callable[[], T], lines: LineWriter, work: Work) -> T:
    """`_run_on_after_the_signal` for a blocking body."""
    try:
        return call()
    except BaseException:
        lines.is_stopped(Mark.CANCEL)
        lines.block_for(_seconds_after_the_signal(work))
        raise


@perennial.durable_function(
    'be_blocking_durable_body', version=1, execution=perennial.Execution.SHARED, deadline=perennial.RunDeadline.after(RUN_DEADLINE), retention=WEEK
)
def blocking_durable_body(ctx: perennial.WorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    """Suspends in a sleep."""
    lines = work.first_line_of_the_next_body()
    with lines.until_the_end():
        lines.block_for(A_MOMENT)
        _block_on_after_the_signal(lambda: ctx.sleep(SLEEP_OF_A_SUSPEND), lines, work)
        return perennial.Ok(lines.number)


@perennial.task(
    'be_sleeps_past_the_time_limit',
    execution=perennial.Execution.SHARED,
    timeout=TIMEOUT_OF_THE_LONG_STEP,
    cancel_grace=SHORT_GRACE,
    retention=WEEK,
)
async def sleeps_past_the_time_limit(attempt: perennial.AsyncAttempt, number: int) -> perennial.TaskResult[int]:
    _ = attempt
    await asyncio.sleep(TIMEOUT_OF_THE_LONG_STEP.total_seconds() * 2)
    return perennial.Ok(number)


@perennial.durable_function(
    'be_durable_body_past_its_time_limit',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(RUN_DEADLINE),
    retention=WEEK,
)
async def durable_body_past_its_time_limit(ctx: perennial.AsyncWorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    """The time limit of the first wake-up passes in an inline step. The next wake-up reads the recorded end of that step."""
    lines = work.first_line_of_the_next_body()
    with lines.until_the_end():
        await lines.run_for(WORK_BEFORE_THE_LONG_STEP)
        step = await _run_on_after_the_signal(ctx.run_inline_step(sleeps_past_the_time_limit, 1), lines, work)
        if isinstance(step, perennial.NotCompleted):
            perennial.ignore(step)
        return perennial.Ok(lines.number)


@perennial.task(
    'be_blocks_past_the_time_limit',
    execution=perennial.Execution.SHARED,
    timeout=TIMEOUT_OF_THE_LONG_STEP,
    retention=WEEK,
)
def blocks_past_the_time_limit(attempt: perennial.Attempt, number: int) -> perennial.TaskResult[int]:
    """Returns at its stop request, because nothing can cancel a call in a thread."""
    until = time.monotonic() + TIMEOUT_OF_THE_LONG_STEP.total_seconds() * 2
    while time.monotonic() < until and isinstance(attempt.stop_request(), perennial.NoStopRequest):
        time.sleep(BETWEEN_TWO_LINES)
    return perennial.Ok(number)


@perennial.durable_function(
    'be_blocking_durable_body_past_its_time_limit',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(RUN_DEADLINE),
    retention=WEEK,
)
def blocking_durable_body_past_its_time_limit(ctx: perennial.WorkflowContext, work: Work) -> perennial.WorkflowResult[int]:
    """`durable_body_past_its_time_limit` with a blocking body and a blocking step."""
    lines = work.first_line_of_the_next_body()
    with lines.until_the_end():
        lines.block_for(WORK_BEFORE_THE_LONG_STEP)
        step = _block_on_after_the_signal(lambda: ctx.run_inline_step(blocks_past_the_time_limit, 1), lines, work)
        if isinstance(step, perennial.NotCompleted):
            perennial.ignore(step)
        return perennial.Ok(lines.number)


@perennial.task(
    'be_goes_on_past_the_time_limit',
    execution=perennial.Execution.SHARED,
    timeout=TIMEOUT_OF_THE_LONG_STEP,
    cancel_grace=SHORT_GRACE,
    retry=perennial.Retry.fixed(
        max_attempts=3,
        delay=timedelta(seconds=1),
        on=(perennial.BuiltInCode.INLINE_STEP_STOPPED_BY_WAKE_UP_TIME_LIMIT, perennial.BuiltInCode.TASK_STUCK),
    ),
    retention=WEEK,
)
async def goes_on_past_the_time_limit(attempt: perennial.AsyncAttempt, work: Work) -> perennial.TaskResult[int]:
    return await _attempt_of_a_task(attempt, work)


async def _work_before_the_long_step() -> None:
    """The own code of a durable body, which only takes time."""
    await asyncio.sleep(WORK_BEFORE_THE_LONG_STEP)


@perennial.durable_function(
    'be_runs_an_inline_step_past_the_time_limit',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(RUN_DEADLINE),
    retention=WEEK,
)
async def runs_an_inline_step_past_the_time_limit(
    ctx: perennial.AsyncWorkflowContext, work: Work
) -> perennial.WorkflowResult[int]:
    """The time limit of the first wake-up passes in the first attempt of the step, before the timeout of that attempt."""
    if work.bodies_started() == 0:
        await _work_before_the_long_step()
    return _result_of(await ctx.run_inline_step(goes_on_past_the_time_limit, work))


# --- which program and which worker a case has


class Crew(Enum):
    """The workers of the suite. Each one has a database of its own."""

    MAIN = 'MAIN'
    """Many children with one seat each, so a second body that starts too early finds a seat."""
    ONE_SEAT = 'ONE_SEAT'
    """One child with one seat for each kind. Other runs always wait for each seat."""
    TWO_SEATS = 'TWO_SEATS'
    """One child with two seats for each shared kind. Other runs always wait for the seats."""
    DRAINS = 'DRAINS'
    """It gets the signal to stop while the bodies run, and waits for them for `DRAIN_WAIT`. Another worker serves then."""
    SHORT_WAKE_UPS = 'SHORT_WAKE_UPS'
    """Its wake-ups have the time limit `WAKE_UP_TIME_LIMIT`."""


type TaskProgram = perennial.Task[Work, int, Never]
type DurableProgram = perennial.DurableFunction[Work, int, Never]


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
    (Stop.NOTHING, Does.LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL): shared_async_with_time_and_a_long_grace,
    (Stop.NOTHING, Does.LEAVES_WORK_THAT_NEVER_ENDS): shared_async_with_time_and_a_short_grace,
    (Stop.TIMEOUT, Does.STOPS_AT_THE_REQUEST): shared_async_in_its_grace,
    (Stop.TIMEOUT, Does.ENDS_AT_THE_CANCEL): shared_async_past_its_grace,
    (Stop.TIMEOUT, Does.GOES_ON_FOR_A_TIME): shared_async_past_its_grace,
    (Stop.TIMEOUT, Does.NEVER_ENDS): shared_async_past_its_grace,
    (Stop.OPERATOR_CANCEL, Does.STOPS_AT_THE_REQUEST): shared_async_with_time_and_a_long_grace,
    (Stop.OPERATOR_CANCEL, Does.GOES_ON_FOR_A_TIME): shared_async_with_time_and_a_short_grace,
    (Stop.WORKER_DRAIN, Does.GOES_ON_FOR_A_TIME): shared_async_with_time_and_a_short_grace,
    (Stop.WORKER_DRAIN, Does.NEVER_ENDS): shared_async_with_time_and_a_short_grace,
}
_SHARED_THREAD: Final[dict[tuple[Stop, Does], TaskProgram]] = {
    (Stop.NOTHING, Does.RETURNS): shared_thread_with_time,
    (Stop.TIMEOUT, Does.GOES_ON_FOR_A_TIME): shared_thread_past_its_timeout,
    (Stop.OPERATOR_CANCEL, Does.GOES_ON_FOR_A_TIME): shared_thread_with_time,
    (Stop.WORKER_DRAIN, Does.NEVER_ENDS): shared_thread_with_time,
}
_ISOLATED: Final[dict[tuple[Stop, Does], TaskProgram]] = {
    (Stop.NOTHING, Does.RETURNS): isolated_with_time,
    (Stop.NOTHING, Does.ENDS_ITS_PROCESS): isolated_with_time,
    (Stop.NOTHING, Does.LEAVES_WORK): isolated_with_time,
    (Stop.OPERATOR_CANCEL, Does.STOPS_AT_THE_REQUEST): isolated_with_time,
    (Stop.TIMEOUT, Does.STOPS_AT_THE_REQUEST): isolated_in_its_grace,
    (Stop.TIMEOUT, Does.NEVER_ENDS): isolated_past_its_timeout,
}
_INLINE_STEP: Final[dict[tuple[Stop, Does], DurableProgram]] = {
    (Stop.TIMEOUT, Does.STOPS_AT_THE_REQUEST): runs_an_inline_step,
    (Stop.TIMEOUT, Does.GOES_ON_FOR_A_TIME): runs_an_inline_step,
    (Stop.OPERATOR_CANCEL, Does.STOPS_AT_THE_REQUEST): runs_an_inline_step_with_time,
    (Stop.OPERATOR_CANCEL, Does.GOES_ON_FOR_A_TIME): runs_an_inline_step_with_time,
    (Stop.NOTHING, Does.LEAVES_WORK): suspends_after_an_inline_step,
    (Stop.WAKE_UP_TIME_LIMIT, Does.GOES_ON_FOR_A_TIME): runs_an_inline_step_past_the_time_limit,
    (Stop.WAKE_UP_TIME_LIMIT, Does.NEVER_ENDS): runs_an_inline_step_past_the_time_limit,
}
_BLOCKING_INLINE_STEP: Final[dict[tuple[Stop, Does], DurableProgram]] = {
    (Stop.TIMEOUT, Does.GOES_ON_FOR_A_TIME): runs_a_blocking_inline_step,
    (Stop.OPERATOR_CANCEL, Does.GOES_ON_FOR_A_TIME): runs_a_blocking_inline_step_with_time,
}
_DATABASE_STEP: Final[dict[tuple[Stop, Does], DurableProgram]] = {
    (Stop.TIMEOUT, Does.GOES_ON_FOR_A_TIME): runs_a_database_step,
}
_DURABLE_BODY: Final[dict[tuple[Stop, Does], DurableProgram]] = {
    (Stop.NOTHING, Does.LEAVES_WORK): durable_body,
    (Stop.NEW_SEGMENT, Does.LEAVES_WORK): leaves_work_and_starts_a_new_segment,
    (Stop.SUSPEND, Does.ENDS_AT_THE_CANCEL): durable_body,
    (Stop.SUSPEND, Does.GOES_ON_FOR_A_TIME): durable_body,
    (Stop.SUSPEND, Does.NEVER_ENDS): durable_body,
    (Stop.SUSPEND, Does.LEAVES_WORK): suspends_while_a_call_runs_in_a_thread,
    (Stop.WAIT_FOR_A_STEP, Does.GOES_ON_FOR_A_TIME): awaits_a_step,
    (Stop.WAIT_FOR_A_STEP, Does.LEAVES_WORK): awaits_a_step,
    (Stop.OPERATOR_CANCEL, Does.GOES_ON_FOR_A_TIME): durable_body_that_makes_calls,
    (Stop.WORKER_DRAIN, Does.GOES_ON_FOR_A_TIME): durable_body_that_makes_calls,
    (Stop.WORKER_DRAIN, Does.NEVER_ENDS): durable_body_with_no_call,
    (Stop.WAKE_UP_TIME_LIMIT, Does.GOES_ON_FOR_A_TIME): durable_body_past_its_time_limit,
    (Stop.WAKE_UP_TIME_LIMIT, Does.NEVER_ENDS): durable_body_past_its_time_limit,
}
_BLOCKING_DURABLE_BODY: Final[dict[tuple[Stop, Does], DurableProgram]] = {
    (Stop.SUSPEND, Does.GOES_ON_FOR_A_TIME): blocking_durable_body,
    (Stop.WAKE_UP_TIME_LIMIT, Does.GOES_ON_FOR_A_TIME): blocking_durable_body_past_its_time_limit,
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


_LEAVES_WORK: Final[frozenset[Does]] = frozenset(
    {Does.LEAVES_WORK, Does.LEAVES_WORK_THAT_ENDS_AT_ITS_CANCEL, Does.LEAVES_WORK_THAT_NEVER_ENDS}
)


def crews_of(case: Case) -> tuple[Crew, ...]:
    """The workers that run `case`.

    A body with a neighbour needs a child with two seats. A wake-up whose body never ends stops at its time limit, so its
    worker has a short one. A second body, and the step that a body waits for, need another seat that is free. A case with no
    second body, or with work that its body leaves, needs a seat that other runs always want."""
    if case.beside is Beside.A_RUN_WITH_TIME:
        return (Crew.TWO_SEATS,)
    if case.stop is Stop.WORKER_DRAIN:
        return (Crew.DRAINS,)
    is_durable = case.body in (BodyKind.DURABLE_BODY, BodyKind.BLOCKING_DURABLE_BODY)
    if case.stop is Stop.WAKE_UP_TIME_LIMIT or (is_durable and case.does is Does.NEVER_ENDS):
        return (Crew.SHORT_WAKE_UPS,)
    if case.then in (Then.NOTHING, Then.NEXT_WAKE_UP_WITH_NO_BODY):
        return (Crew.ONE_SEAT,)
    return (Crew.MAIN, Crew.ONE_SEAT) if case.does in _LEAVES_WORK and case.then is not Then.SAME_WAKE_UP else (Crew.MAIN,)


def cases_that_leave_work_in_a_child_that_stays(cases: Iterable[Case]) -> tuple[Case, ...]:
    """The cases that show most of a child with more seats: the body is over, its work goes on, and the child serves on."""
    return tuple(
        case
        for case in cases
        if case.does is Does.LEAVES_WORK
        and case.then is Then.NOTHING
        and case.child is ChildAfter.STAYS
        and seat_of(case.body) is SeatKind.ASYNC
    )


def seat_of_the_second_body(case: Case) -> SeatKind:
    """The kind of seat that the next body of `case` runs on. After a wake-up that passed its time limit it is an isolated one."""
    return SeatKind.ISOLATED if case.stop is Stop.WAKE_UP_TIME_LIMIT else seat_of(case.body)


FOLLOWERS: Final[dict[SeatKind, TaskProgram]] = {
    SeatKind.ASYNC: follower,
    SeatKind.THREAD: thread_follower,
    SeatKind.ISOLATED: isolated_follower,
}
"""The short runs for each kind of seat."""


def needs_a_fresh_child(case: Case) -> bool:
    """Whether the first body of a case must be the first one of its child: the crash of a child that ran something before has
    another code."""
    return case.does is Does.ENDS_ITS_PROCESS


def keeps_its_isolated_child(case: Case) -> bool:
    """Whether the isolated child of a case stays. The worker ends an idle isolated child that ran something when a run waits
    that needs a new one, so no case beside this one may have such a run."""
    return seat_of(case.body) is SeatKind.ISOLATED and case.child is ChildAfter.STAYS


# --- the workers


_ALL_FOLLOWERS: Final = (follower, isolated_follower, thread_follower)


def definitions_of(crew: Crew) -> perennial.Definitions:
    match crew:
        case Crew.MAIN | Crew.ONE_SEAT | Crew.TWO_SEATS:
            return perennial.Definitions(
                tasks=(
                    shared_async_past_its_grace,
                    shared_async_in_its_grace,
                    shared_async_with_time_and_a_short_grace,
                    shared_async_with_time_and_a_long_grace,
                    inline_with_time_and_a_short_grace,
                    inline_on_a_thread_with_time,
                    quick,
                    counts_the_bodies,
                    shared_thread_past_its_timeout,
                    shared_thread_with_time,
                    isolated_past_its_timeout,
                    isolated_in_its_grace,
                    isolated_with_time,
                    database_step,
                    neighbour,
                    thread_neighbour,
                    *_ALL_FOLLOWERS,
                ),
                workflows=(
                    runs_an_inline_step,
                    runs_an_inline_step_with_time,
                    suspends_after_an_inline_step,
                    runs_a_blocking_inline_step,
                    runs_a_blocking_inline_step_with_time,
                    runs_a_database_step,
                    durable_body,
                    suspends_while_a_call_runs_in_a_thread,
                    awaits_a_step,
                    leaves_work_and_starts_a_new_segment,
                    durable_body_that_makes_calls,
                    blocking_durable_body,
                ),
            )
        case Crew.DRAINS:
            return perennial.Definitions(
                tasks=(
                    shared_async_with_time_and_a_short_grace,
                    shared_thread_with_time,
                    counts_the_bodies,
                    *_ALL_FOLLOWERS,
                ),
                workflows=(durable_body_with_no_call, durable_body_that_makes_calls),
            )
        case Crew.SHORT_WAKE_UPS:
            return perennial.Definitions(
                tasks=(
                    sleeps_past_the_time_limit,
                    blocks_past_the_time_limit,
                    goes_on_past_the_time_limit,
                    *_ALL_FOLLOWERS,
                ),
                workflows=(
                    durable_body,
                    durable_body_past_its_time_limit,
                    blocking_durable_body_past_its_time_limit,
                    runs_an_inline_step_past_the_time_limit,
                ),
            )
        case _:
            assert_never(crew)


@dataclass(frozen=True)
class Children:
    """The child processes of a worker. `seats`: the seats of each shared child. An isolated child has one."""

    shared_async: int
    shared_thread: int
    isolated: int
    seats: int = 1

    @property
    def count(self) -> int:
        return self.shared_async + self.shared_thread + self.isolated


def children_of(crew: Crew) -> Children:
    match crew:
        case Crew.MAIN:
            return Children(shared_async=9, shared_thread=4, isolated=5)
        case Crew.ONE_SEAT:
            return Children(shared_async=1, shared_thread=1, isolated=1)
        case Crew.TWO_SEATS:
            return Children(shared_async=1, shared_thread=1, isolated=1, seats=2)
        case Crew.DRAINS:
            return Children(shared_async=5, shared_thread=2, isolated=1)
        case Crew.SHORT_WAKE_UPS:
            return Children(shared_async=7, shared_thread=2, isolated=6)
        case _:
            assert_never(crew)


def idle_in_transaction_timeout_of(crew: Crew) -> str:
    """The `idle_in_transaction_session_timeout` of the database of a worker. The database step that goes on after its timeout
    sends no statement for longer than 3 s, and the server must not end its session in that time. `check` wants the timeout
    below the time limit of a wake-up."""
    return '2s' if crew is Crew.SHORT_WAKE_UPS else '8s'


def _wake_up_policy(crew: Crew) -> perennial.WorkflowPolicy:
    match crew:
        case Crew.MAIN | Crew.TWO_SEATS:
            return perennial.WorkflowPolicy(wake_up_crash_limit=3)
        case Crew.ONE_SEAT:
            # A wake-up that lingers can end a cancelled run itself. With no linger, each suspend ends its wake-up.
            return perennial.WorkflowPolicy(wake_up_crash_limit=3, linger=timedelta(0))
        case Crew.DRAINS:
            return perennial.WorkflowPolicy(wake_up_crash_limit=3, wake_up_time_limit=LONGER_THAN_THE_SUITE)
        case Crew.SHORT_WAKE_UPS:
            # The slice and the linger together stay below the limit, which `check` wants.
            return perennial.WorkflowPolicy(
                wake_up_crash_limit=3,
                wake_up_time_limit=WAKE_UP_TIME_LIMIT,
                wake_up_time_slice=timedelta(seconds=1),
                linger=timedelta(seconds=1),
            )
        case _:
            assert_never(crew)


SERVES_AFTER_THE_DRAIN: Final[Children] = Children(shared_async=2, shared_thread=1, isolated=1)
"""The children of the worker that takes the runs of a drained one. It has few, so it starts soon."""


def _app_of(crew: Crew, children: Children) -> perennial.AsyncPerennial:
    max_drain_time = timedelta(seconds=20)
    worker = perennial.Worker(
        f'body-ends-{crew.value.lower()}',
        shared_async=perennial.SharedAsyncProcesses(
            count=children.shared_async, seats_per_process=children.seats, max_drain_time=max_drain_time
        ),
        shared_thread=perennial.SharedThreadProcesses(
            count=children.shared_thread, seats_per_process=children.seats, max_drain_time=max_drain_time
        ),
        isolated=perennial.IsolatedProcesses(count=children.isolated),
        workflows=_wake_up_policy(crew),
        shutdown_wait_limit=DRAIN_WAIT if crew is Crew.DRAINS else timedelta(seconds=30),
    )
    created = perennial.AsyncPerennial.create(
        definitions_of(crew), database=perennial.Database(url=environment.app_database_url()), worker=worker
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def locator_of(crew: Crew) -> str:
    """The place of the app of `crew` for `perennial worker`."""
    return f'{__name__}:{crew.value}'


WORKER_AFTER_THE_DRAIN: Final[str] = f'{__name__}:AFTER_THE_DRAIN'
"""The place of the app of the worker that serves after the drain."""


def __getattr__(name: str) -> perennial.AsyncPerennial:
    if name in Crew.__members__:
        return _app_of(Crew(name), children_of(Crew(name)))
    if name == 'AFTER_THE_DRAIN':
        return _app_of(Crew.DRAINS, SERVES_AFTER_THE_DRAIN)
    raise AttributeError(name)
