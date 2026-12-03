"""The watchdog of the event loop of a shared async child.

Every task of a shared async child runs on one event loop. A task that blocks
it, with ``time.sleep()``, a sync client or long CPU work, stops every task of
the child, and no deadline can act during the block. A thread that is not the
loop thread watches the loop: a timer on the loop records each turn, and the
thread checks that record. When task code has held the loop for
``LOOP_BLOCK_LIMIT_MS`` since its last turn, the thread names the run that
holds the loop and reports it to the parent through the frame writer, before
anything else. The parent then kills the child at once.

The time that the thread compares with the limit is the time charged to task
code. The work of horsies on the result of a task, after its body returned
(the checks, the JSON text and its UTF-8 check, and the validation and
dump of a result type that runs no task code), is not task code. The loop
thread brackets it as an excluded span (``LoopWatchdog.excluded``), and the
time of a span is not charged. A step that can run task code (a validator or
a serializer of the result type) stays outside the span. A span does not
move the loop for the time of one slice: the encode of a result runs in
slices (``end_path``), and the loop turns between two slices. The loop holds
for the whole time of one slice.

The facts of a turn (its number, its time, the excluded time of the closed
spans since it, and the open span) live in one frozen record. The loop thread
replaces the record whole, with one attribute store, and the watchdog thread
reads it once per poll, so it never sees one fact of a span change without
the others.

The thread names a run only when one run held the loop for the whole
block: at each poll past ``CULPRIT_SAMPLE_AFTER_MS`` without a turn, and at
the report, it reads the task that the loop thread runs
(``asyncio.current_task``) and keeps the run mark of that task, never the
task: a finished task would keep its result. When every such sample saw the
same run, that run is the culprit. Samples that saw different runs (many
short steps of many runs in one turn, a garbage collection in another
task), code that belongs to no task, or a task with no mark give
``CulpritUnknown``. No sample is taken while a span is open.

A C call that holds the GIL stops this thread as well, so no sample is taken
during the call. When the call returns before the parent's backstop timer,
this thread runs again while the same task goes on, takes its sample, and
reports that task as the culprit. A call that does not return in time gives
no report, and that timer ends the child.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import sys
import threading
import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass, replace
from typing import Any, Final, NoReturn, assert_never

from horsies.core.codec.excluded_spans import ExcludedSpans
from horsies.core.logging import get_logger
from horsies.core.models.boot_failure import ThreadStartRefused
from horsies.core.types.result import Err, Ok, Result
from horsies.core.worker.child_frames import (
    MAX_BLOCKED_WHERE_CHARS,
    BlockingRun,
    BootFailedFrame,
    CulpritUnknown,
    LoopBlockedFrame,
    LoopCulprit,
    boot_failed_frame,
)
from horsies.core.worker.run_mark import RunMark, Unmarked, mark_of

logger = get_logger('worker')

LOOP_BLOCK_LIMIT_MS: Final = 5_000
"""The longest time the loop of a shared async child may go without a turn.

The longest common CPU burst measured on one call was 674 ms (a backtracking
``re.findall`` over 10 MB of text); a full garbage collection of about one
million objects took 258 ms; stalls with no burst stayed under 149 ms. This
limit is 7.4 times the longest burst. During a block no timer of the loop
runs, so each deadline of the child can be late by up to this limit, and
longer by the excluded time of a result that horsies encodes (``excluded``).
The limit applies to the time charged to task code (``blocked_ms`` of the
report).
"""

LOOP_TURN_TICK_S: Final = 0.1
"""How often the loop records a turn. The timer also wakes an idle loop."""

WATCHDOG_POLL_S: Final = 0.1
"""How often the watchdog thread reads the record of the last turn."""

CULPRIT_SAMPLE_AFTER_MS: Final = 2 * int(LOOP_TURN_TICK_S * 1000)
"""A sample of the task that runs counts only when the loop has not turned
for this long. A loop with nothing to run still turns at each tick, so past
two ticks the loop thread is busy in one turn, and a sample sees code of the
block, not an idle wait before it."""

assert (
    LOOP_BLOCK_LIMIT_MS > CULPRIT_SAMPLE_AFTER_MS
), 'the block limit must leave room for samples of the culprit'

WATCHDOG_STOP_WAIT_S: Final = 1.0
"""The longest wait for the watchdog thread at the stop of the child."""


def describe_loop_thread(thread_id: int) -> str:
    """The innermost source line that thread ``thread_id`` runs, as
    ``file:line in function``, at most ``MAX_BLOCKED_WHERE_CHARS``
    characters. Reads the frames of another thread, so the line can be one
    step past the block when the block ends during the read."""
    frame = sys._current_frames().get(thread_id)
    match frame:
        case None:
            where = 'the loop thread has no frame'
        case _:
            code = frame.f_code
            where = f'{code.co_filename}:{frame.f_lineno} in {code.co_name}'
    safe = where.encode('utf-8', 'backslashreplace').decode('utf-8')
    return safe[:MAX_BLOCKED_WHERE_CHARS]


@dataclass(frozen=True, slots=True)
class _NoSample:
    """No sample of the current block yet."""


@dataclass(frozen=True, slots=True)
class _OneRun:
    """Every sample of the current block saw a task of the run ``mark``."""

    mark: RunMark


@dataclass(frozen=True, slots=True)
class _NotOneRun:
    """Two samples of the current block saw different runs, or one saw no
    task or a task with no mark: no single run held the loop."""


type _BlockSamples = _NoSample | _OneRun | _NotOneRun
"""What the samples of the task that runs saw during the current block."""


def _with_sample(
    samples: _BlockSamples,
    task: asyncio.Task[Any] | None,
) -> _BlockSamples:
    """``samples`` with one more sample, ``task`` (None: no task runs). Only
    the run mark of ``task`` is kept. Pure."""
    match task:
        case None:
            return _NotOneRun()
        case _:
            pass
    match mark_of(task):
        case RunMark() as mark:
            pass
        case Unmarked():
            return _NotOneRun()
        case _ as unreachable:
            assert_never(unreachable)
    match samples:
        case _NoSample():
            return _OneRun(mark)
        case _OneRun(mark=seen) if seen == mark:
            return samples
        case _OneRun() | _NotOneRun():
            return _NotOneRun()
        case _ as unreachable:
            assert_never(unreachable)


def culprit_of(samples: _BlockSamples) -> LoopCulprit:
    """The run that held the loop for the whole block: the mark that every
    sample saw. Pure."""
    match samples:
        case _OneRun(mark=RunMark(dispatch=dispatch, task_id=task_id)):
            return BlockingRun(dispatch=dispatch, task_id=task_id)
        case _NoSample() | _NotOneRun():
            return CulpritUnknown()
        case _ as unreachable:
            assert_never(unreachable)


NS_PER_MS: Final = 1_000_000


@dataclass(frozen=True, slots=True)
class _OpenSpan:
    """An excluded span began at ``since_ns`` and has not ended."""

    since_ns: int


@dataclass(frozen=True, slots=True)
class _NoOpenSpan:
    """No excluded span is open."""


_NO_OPEN_SPAN: Final = _NoOpenSpan()


@dataclass(frozen=True, slots=True)
class _LoopMeasure:
    """The facts of one turn of the loop, all in one value.

    ``turn`` numbers the turns. ``turned_at_ns`` is the time of the turn.
    ``excluded_ns`` is the time of the excluded spans that ended since the
    turn. ``span`` is the span that is open now."""

    turn: int
    turned_at_ns: int
    excluded_ns: int
    span: _OpenSpan | _NoOpenSpan

    def charged_ms(self, now_ns: int) -> int:
        """The milliseconds since the turn that count against the block
        limit: the time since the turn, less the closed and the open
        excluded time. ``now_ns`` must not be before any time in this
        record. Pure."""
        match self.span:
            case _OpenSpan(since_ns=since_ns):
                open_ns = now_ns - since_ns
            case _NoOpenSpan():
                open_ns = 0
            case _ as unreachable:
                assert_never(unreachable)
        return (now_ns - self.turned_at_ns - self.excluded_ns - open_ns) // NS_PER_MS


@dataclass(frozen=True, slots=True)
class _Block:
    """Task code held the loop for ``blocked_ms``, at or past the limit."""

    blocked_ms: int


@dataclass(frozen=True, slots=True)
class _NoBlock:
    """The time charged to task code is below the limit."""


class LoopWatchdog(ExcludedSpans):
    """Watches one event loop from a thread of its own.

    ``start`` and ``stop`` run on the loop's thread, and so do ``excluded``
    and the turn callback. ``report`` gets the one ``LoopBlockedFrame`` of
    this child, on the watchdog thread; it must not block (the frame writer
    queues the frame). After a report the thread ends: the parent kills the
    child. ``end_child`` ends the process with its message when the loop
    turns while a span is open, or a span begins inside a span: a defect of
    the code that brackets the span. ``clock`` gives monotonic nanoseconds.
    """

    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        report: Callable[[LoopBlockedFrame], None],
        *,
        end_child: Callable[[str], NoReturn],
        clock: Callable[[], int] = time.monotonic_ns,
    ) -> None:
        self._loop = loop
        self._report = report
        self._end_child = end_child
        self._clock = clock
        self._measure = _LoopMeasure(
            turn=0,
            turned_at_ns=clock(),
            excluded_ns=0,
            span=_NO_OPEN_SPAN,
        )
        # Read and written by the watchdog thread only.
        self._samples_of_turn = self._measure.turn
        self._samples: _BlockSamples = _NoSample()
        self._loop_thread_id = threading.get_ident()
        self._stopped = threading.Event()
        # Set by ``start``: no timer runs on the loop before it.
        self._tick: asyncio.TimerHandle | None = None
        self._thread = threading.Thread(
            target=self._watch,
            name='horsies-loop-watchdog',
            daemon=True,
        )

    def start(self) -> Result[None, BootFailedFrame]:
        """Start the thread. ``Err``: the OS refused it (``ThreadStartRefused``)."""
        self._begin_turn()
        self._tick = self._loop.call_later(LOOP_TURN_TICK_S, self._turn)
        try:
            self._thread.start()
        except RuntimeError as exc:
            self._cancel_tick()
            return Err(
                boot_failed_frame(ThreadStartRefused(), type(exc).__name__, str(exc)),
            )
        return Ok(None)

    def stop(self) -> None:
        """End the timer and the thread, bounded by ``WATCHDOG_STOP_WAIT_S``."""
        self._cancel_tick()
        self._stopped.set()
        if self._thread.is_alive():
            self._thread.join(WATCHDOG_STOP_WAIT_S)

    def _cancel_tick(self) -> None:
        match self._tick:
            case asyncio.TimerHandle() as tick:
                tick.cancel()
            case None:
                pass
            case _ as unreachable:
                assert_never(unreachable)

    @contextmanager
    def excluded(self) -> Generator[None, None, None]:
        """A span of work of horsies on a result, with no task code in it
        (``ExcludedSpans``). Run it on the loop thread, with no ``await``
        inside. The span ends when the block ends, also by an exception."""
        self._open_span()
        try:
            yield
        finally:
            self._close_span()

    def _store(self, measure: _LoopMeasure) -> None:
        """Replace the record of the loop with ``measure``: one attribute
        store, which the watchdog thread sees whole or not at all."""
        self._measure = measure

    def _begin_turn(self) -> None:
        previous = self._measure
        self._store(
            _LoopMeasure(
                turn=previous.turn + 1,
                turned_at_ns=self._clock(),
                excluded_ns=0,
                span=_NO_OPEN_SPAN,
            ),
        )

    def _open_span(self) -> None:
        measure = self._measure
        match measure.span:
            case _OpenSpan():
                self._end_child('an excluded span began inside an excluded span')
            case _NoOpenSpan():
                self._store(replace(measure, span=_OpenSpan(since_ns=self._clock())))
            case _ as unreachable:
                assert_never(unreachable)

    def _close_span(self) -> None:
        measure = self._measure
        match measure.span:
            case _NoOpenSpan():
                self._end_child('an excluded span ended with no span open')
            case _OpenSpan(since_ns=since_ns):
                closed = replace(
                    measure,
                    excluded_ns=measure.excluded_ns + (self._clock() - since_ns),
                    span=_NO_OPEN_SPAN,
                )
                self._store(closed)
            case _ as unreachable:
                assert_never(unreachable)

    def _turn(self) -> None:
        match self._measure.span:
            case _OpenSpan():
                self._end_child('the loop turned while an excluded span was open')
            case _NoOpenSpan():
                self._begin_turn()
                self._tick = self._loop.call_later(LOOP_TURN_TICK_S, self._turn)
            case _ as unreachable:
                assert_never(unreachable)

    def _watch(self) -> None:
        while not self._stopped.wait(WATCHDOG_POLL_S):
            match self._poll():
                case _Block(blocked_ms=blocked_ms):
                    self._report_block(blocked_ms)
                    return
                case _NoBlock():
                    pass
                case _ as unreachable:
                    assert_never(unreachable)

    def _poll(self) -> _Block | _NoBlock:
        """One look at the record of the loop. Takes a sample of the task
        that runs when the time charged to task code is past
        ``CULPRIT_SAMPLE_AFTER_MS`` and no span is open (also at a block). Drops
        the samples of an earlier turn. ``_Block``: the charged time is at the limit."""
        measure = self._measure
        if measure.turn != self._samples_of_turn:
            # The samples belong to an earlier turn: a block of this turn
            # must not name their run, also when no sample is taken now
            # (a span is open).
            self._samples_of_turn = measure.turn
            self._samples = _NoSample()
        charged_ms = measure.charged_ms(self._clock())
        match measure.span:
            case _OpenSpan():
                sampling = False
            case _NoOpenSpan():
                sampling = True
            case _ as unreachable:
                assert_never(unreachable)
        if charged_ms >= LOOP_BLOCK_LIMIT_MS:
            if sampling:
                self._sample(measure.turn)
            return _Block(blocked_ms=charged_ms)
        if sampling and charged_ms >= CULPRIT_SAMPLE_AFTER_MS:
            self._sample(measure.turn)
        return _NoBlock()

    def _sample(self, turn: int) -> None:
        """Add the run of the task that the loop thread runs to the samples
        of the block that started at turn ``turn``. A turn since the last
        sample starts a new block; a turn during this read drops the
        sample."""
        if turn != self._samples_of_turn:
            self._samples_of_turn = turn
            self._samples = _NoSample()
        task = asyncio.current_task(self._loop)
        if self._measure.turn != turn:
            return
        self._samples = _with_sample(self._samples, task)

    def _report_block(self, blocked_ms: int) -> None:
        """Name the culprit, send the report, then log it."""
        frame = LoopBlockedFrame(
            culprit=culprit_of(self._samples),
            blocked_ms=blocked_ms,
            where=describe_loop_thread(self._loop_thread_id),
        )
        self._report(frame)
        match frame.culprit:
            case BlockingRun(dispatch=dispatch, task_id=task_id):
                culprit = f'run {dispatch} (task {task_id})'
            case CulpritUnknown():
                culprit = 'code that belongs to no task'
            case _ as unreachable:
                assert_never(unreachable)
        logger.critical(
            'Task code has held the event loop of this shared async child for %s ms '
            'without a turn: %s holds it at %s; the worker ends the child',
            blocked_ms,
            culprit,
            frame.where,
        )
