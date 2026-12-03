"""The serve loop of a shared async child.

A shared async child runs its task loop on its main thread from its start
steps to its stop frame. Run frames arrive while the loop runs: the control
thread hands each frame to the loop through ``ParentFrameInbox``, and the
task starts at once on a free seat, as an asyncio task. Up to ``seats``
tasks run at once.

Each run runs in a context that holds its mark (``run_mark``), so each task
and each default executor item that the run starts carries the mark. A run
ends when its coroutine has ended and no work with its mark is alive; only
then does the child report the end with ``SharedResultFrame``. A
``SeatRefusal`` runs no task code and has no deadline.

The child holds the deadline of each task. The stop of a run, in order:

- T (``timeout_ms`` after the start): cancel the task, report
  ``DeadlineFiredFrame``. The child then waits for the coroutine and for the
  marked work. From here the end is ``SeatTimedOut``, whatever the task
  returned.
- T + G (``cancel_grace_ms`` later), when anything of the run is alive:
  report ``SecondCancelFrame``, cancel the task and its marked asyncio
  tasks, then cancel the marked tasks found again in ``EXTRA_CANCEL_ROUNDS``
  more rounds, ``CANCEL_ROUND_INTERVAL_S`` apart.
- When anything of the run is still alive one interval after the last
  round: report ``RunStuckFrame``. The run keeps its seat. The parent
  closes the child, and kills it when every run left in it is stuck.

A coroutine that returns before its deadline (a value, or an exception that
the mapper of the task turned into a result) while marked work is alive
ends the deadline of the run. The end is then what the coroutine returned,
whatever happens to that work:

- R (the return): wait up to ``cancel_grace_ms`` for that work.
- R + G, when that work is alive: report ``LeftoverCancelFrame``, with what
  the coroutine returned, and cancel it in the cancel rounds above. The parent closes the child: cancelled code
  can leave broken state in the process.
- When that work is still alive one interval after the last round: report
  ``LeftoverStuckFrame``, with what the coroutine returned. The run keeps its
  seat; the parent kills the child when every run left in it is stuck.

One log line names the work that each such run left, and how it ended: within
the grace, after a cancel, or stuck.

A run that set its row RUNNING and ended without a cancel, before its
deadline, writes its finalizing marker at its end, after its coroutine and
its marked work, and the child reports the end after the marker. The marker
has the bound of the core handle of the child. Until the worker reads the
end, its runner heartbeats cover the row. A run that timed out, needed a
cancel or ended after its deadline reports its end at once, with no marker
(``_marker_at_end``).

An operator cancel of a run (``core.CancelRunFrame``, ``run_cancel``) before
its deadline, while its coroutine runs:

- C (the cancel), with the body running: cancel the task, report
  ``CancelFiredFrame``. The deadline of the run no longer applies. From here
  the end is ``SeatCancelled`` with the body ``RAN``, whatever the task
  returned.
- C + G (``cancel_grace_ms`` later), when anything of the run is alive: the
  same second cancel, cancel rounds and stuck report as after a deadline.
- With the start write still in flight, the task is not cancelled: the body
  does not start when the start write returns, and the run reports
  ``CancelFiredFrame`` and ``SeatCancelled`` with the body ``NOT_STARTED``.
  A start that ends the run another way reports that end.

A cancel of a run that is past its deadline, whose coroutine returned, or
that the child does not run, is ignored: the worker writes nothing for that
end (the row is in history). A run that an operator cancelled writes no
finalizing marker.

A ``LoopWatchdog`` thread reports a loop that task code has held for the block
limit without a turn (``LoopBlockedFrame``); the parent kills the child at
once. The encode of the result of a run, after its body returned, is work of
horsies: the watchdog does not charge it to the task, except the time of a
validator or a serializer of the result type, which is task code.

The encode runs in slices (``end_path``): no frame write and no result
encode holds the loop for more than one slice (``END_SLICE_VALUES`` credits,
``END_SLICE_BYTES`` bytes), one unit that the plan gives to pydantic, or the
read of the entries of one dict or record. The body of a run that returned
before any stop takes the latch (``RunCancel.enter_end_path``) in the step
that it returned in: ``Latched`` turns the stop state of the run to
``_Stop.END_PATH``. The deadline of the run no longer applies; an operator
cancel or a lost claim still does (``SeatLoop._parent_stop``): the run
reports ``CancelFiredFrame`` at once and the encode stops at its next
slice. ``AlreadyStopped``: a stop came first, and the result is not encoded.
While the encode works, the run sets a progress entry at most once per
``END_PROGRESS_INTERVAL_S`` (``FrameWriter.set_progress``).

No frame write blocks the loop. The loop hands each frame to a writer thread
(``FrameWriter``), and that thread writes it with the GIL released, from the
text that the frame holds (``write_child_frame``). The writer has a body lane,
a control lane and a progress slot, with the order rule that the progress
entry of a run is cleared before a later frame of that run is queued. Each
run gives at most ``FRAMES_PER_SEAT`` frames to the two lanes, and the parent
sends a run only to a seat that it saw free, so the lanes hold at most that
many frames per seat, and ``FRAMES_PER_CHILD`` more. The slot is outside that
bound and holds one entry per run.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import contextvars
import functools
import gc
import logging
import os
import socket
import threading
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from typing import Any, Final, NoReturn, Protocol, assert_never

from horsies import _core as core
from horsies.core.codec.excluded_spans import NO_EXCLUDED_SPANS, ExcludedSpans
from horsies.core.logging import get_logger
from horsies.core.models.boot_failure import ThreadStartRefused
from horsies.core.telemetry.attempt_span import (
    BodyEndOrder,
    BodyFirst,
    DeadlineFirst,
    ParentStopFirst,
)
from horsies.core.types.result import Err, Ok, Result
from horsies.core.worker.child_inbox import NoFrameYet, ParentFrameInbox
from horsies.core.worker.run_lease import RunCount
from horsies.core.worker.child_main import (
    BAD_PARENT_FRAME_EXIT_CODE,
    bounded_end,
    bounded_envelope,
    end_shared_child_after_frame,
    _read_rss,
    write_child_frame,
    exit_after_stop,
    fail_boot,
    flush_output,
)
from horsies.core.worker.child_frames import (
    MAX_LEFTOVER_TASK_NAMES,
    BootFailedFrame,
    AttemptStart,
    CancelFiredFrame,
    ChildFrame,
    DeadlineFiredFrame,
    EndProgressFrame,
    LeftoverCancelFrame,
    LeftoverStuckFrame,
    ReadyFrame,
    RssReading,
    RunStuckFrame,
    SeatCancelled,
    SecondCancelFrame,
    SeatEnd,
    SeatTimedOut,
    SharedResultFrame,
    StartNotReported,
    StartReported,
    boot_failed_frame,
)
from horsies.core.worker.loop_watchdog import LoopWatchdog
from horsies.core.worker.run_return import (
    CancelledBody,
    CoreStoppedAfterBody,
    CoreStoppedBeforeStart,
    MarkerEnd,
    ResultEnvelope,
    RunCancelled,
    SetRunning as SetRunning,
    StoppedBeforeRunning as StoppedBeforeRunning,
    end_after_marker,
)
from horsies.core.worker.run_cancel import (
    CancelAfterBody,
    CancelAfterEnd,
    CancelEarlierCause,
    CancelInEndPath,
    CancelKept,
    EndPathLatch,
    Latched,
    CancelToBody,
    EndCancelled,
    EndNotCancelled,
    NoParentStop,
    ParentStopCause,
    RunCancel,
    parent_stop_by,
    parent_stop_cause,
)
from horsies.core.worker.child_runner import CHILD_HOOK_FAILURE_EXIT_CODE
from horsies.core.worker.end_path import (
    EndPath,
    EndPathStop,
    NoEndPath,
    stop_of,
)
from horsies.core.worker.run_mark import (
    RUN_MARK,
    UNMARKED,
    AliveWork,
    ExecutorKept,
    ExecutorNotThreadPool,
    HookExecutorTracked,
    MarkedWork,
    RunMark,
    ScanWhen,
)
from horsies.core.worker.task_loop import (
    CANCEL_ROUND_INTERVAL_S,
    EXTRA_CANCEL_ROUNDS,
    TaskLoop,
    _coroutine_name,
)

logger = get_logger('worker')

FRAMES_PER_SEAT: Final = 4
"""The most frames that one run gives: a deadline report (or a cancel
report, after an operator cancel), a second cancel report, a stuck report,
and a result. A run that returned before its deadline gives at most a
leftover cancel report, a leftover stuck report, and a result. A run that
an operator cancel or a lost claim stopped in its end path gives the same
frames as one stopped in its body: a cancel report, a second cancel report,
a stuck report and a result. Progress entries are not frames of this
bound: they go through the slot of the writer."""

FRAMES_PER_CHILD: Final = 2
"""The frames of a child outside its runs: the ready frame, and one report of
a blocked loop."""

WRITER_CLOSE_TIMEOUT_S: Final = 1.0
"""The longest wait for the writer thread at the stop. The parent read every
result before it sent the stop frame, so the queue is empty then."""

CHILD_DEFECT_EXIT_CODE: Final = 1
"""A defect inside the child, as when a task escapes the task runner."""


type SeatReturn = SetRunning | StoppedBeforeRunning | CoreStoppedBeforeStart | RunCancelled
"""What the coroutine of one run returns. ``CoreStoppedBeforeStart``: the
core of the child stopped before the start; the run reports
``OWNERSHIP_UNCONFIRMED``, and the child ends itself once that frame is
written (``FrameWriter``). ``RunCancelled``: an operator cancel came before
the body, which did not start (``NOT_STARTED``)."""


@dataclass(frozen=True, slots=True)
class MarkerDue:
    """The end report of a run waits for its finalizing marker, which has the
    bound of the core handle of the child."""


@dataclass(frozen=True, slots=True)
class NoMarker:
    """The end of a run writes no finalizing marker."""


class StartedSeats(Protocol):
    """The seats of a shared async child after its start steps."""

    async def run(
        self,
        frame: core.SharedRunFrame,
        body_end: Callable[[], BodyEndOrder],
        cancel: RunCancel,
        spans: ExcludedSpans,
        end_path: EndPath | NoEndPath,
    ) -> SeatReturn:
        """Run the task of ``frame`` on a seat, up to its result. Writes no
        finalizing marker. ``body_end`` gives, when the steps of the run
        return inside its attempt span, whether its deadline came first
        (``SeatLoop._body_end``). ``cancel`` is the cancel of the run: the
        run marks its body with it (``RunCancel.begin_body``,
        ``RunCancel.end_body``), skips the body after an operator cancel
        that came first (``RunCancelled``), and its runtime reads its cell.
        ``spans`` brackets the work of horsies on the result that the loop
        watchdog does not charge to the task (``LoopWatchdog.excluded``).
        ``end_path`` is the end path of the run (``SeatLoop``): the latch at
        the return of the body, the stop check, and the progress of the
        encode of the result.

        A cancel of the calling task ends the run: the cancel propagates, or
        the run returns, whichever the task body does. Any other exception
        that escapes is a defect.
        """
        ...

    async def mark_finalizing(self, frame: core.SharedRunFrame) -> MarkerEnd:
        """Write the finalizing marker of the run of ``frame``, which ended.
        A failed, skipped or late write is logged only: nothing escapes.
        ``MarkerMetStoppedCore``: the core of the child stopped; the run
        reports its result, and the child then ends itself. Runs as a task
        with no run mark."""
        ...


class SeatProgram(Protocol):
    """How a shared async child starts its seats, on its task loop."""

    async def start(self) -> Result[StartedSeats, BootFailedFrame]:
        """Run the start steps on the task loop, before the ready frame.

        ``Err``: the boot fails with this frame. A start hook that fails
        ends the process itself, as at the sync boot.
        """
        ...


def _exit_for_defect(message: str, exit_code: int) -> NoReturn:
    """Log a defect, flush, and end the process at once."""
    logger.critical(message)
    logging.shutdown()
    flush_output()
    os._exit(exit_code)


type FrameWithResult = SharedResultFrame | LeftoverCancelFrame | LeftoverStuckFrame
"""A child frame that carries what the task of a run returned."""


@dataclass(frozen=True, slots=True)
class _ResultToWrite:
    """A frame with a result, and the name of its task for the size bound."""

    task_name: str
    frame: FrameWithResult


def bounded_result_frame(task_name: str, frame: FrameWithResult) -> FrameWithResult:
    """Make a frame with a result safe to write: a result too large to store
    becomes a typed failure, as for an isolated child (``bounded_envelope``).
    A stop or a timed-out end has no result and passes unchanged."""
    match frame:
        case SharedResultFrame():
            return _bounded_shared_result(task_name, frame)
        case LeftoverCancelFrame(returned=returned):
            return LeftoverCancelFrame(
                dispatch=frame.dispatch,
                task_id=frame.task_id,
                returned=bounded_envelope(task_name, returned),
                started_at=frame.started_at,
            )
        case LeftoverStuckFrame(returned=returned):
            return LeftoverStuckFrame(
                dispatch=frame.dispatch,
                task_id=frame.task_id,
                tasks=frame.tasks,
                executor_items=frame.executor_items,
                names=frame.names,
                returned=bounded_envelope(task_name, returned),
                started_at=frame.started_at,
            )
        case _ as unreachable:
            assert_never(unreachable)


def _bounded_shared_result(
    task_name: str, frame: SharedResultFrame
) -> SharedResultFrame:
    match frame.end:
        case (
            ResultEnvelope()
            | StoppedBeforeRunning()
            | CoreStoppedBeforeStart()
            | CoreStoppedAfterBody()
        ) as finished:
            return SharedResultFrame(
                dispatch=frame.dispatch,
                task_id=frame.task_id,
                end=bounded_end(task_name, finished),
                started=frame.started,
                rss=frame.rss,
            )
        case SeatTimedOut() | SeatCancelled():
            return frame
        case _ as unreachable:
            assert_never(unreachable)


class FrameWriter:
    """Writes child frames from a thread of its own.

    ``send`` and ``send_result`` queue a frame and return at once. The thread
    bounds each result, then writes each frame with ``write`` (in a child,
    ``write_child_frame``: the core encodes the head of the frame and writes
    it and the result text with the GIL released), so no write of a large
    result holds the loop or the GIL. The encode of the result itself runs
    before the frame is queued, in slices (``end_path``). A full queue is a
    defect of the caller: the process ends at once. A failed write ends the
    process in ``write`` (the parent is gone). Once a result frame of a run
    that met the stopped core of the child is written, the thread ends the
    process (``end_shared_child_after_frame``). The thread keeps no reference
    to a frame that it wrote: a written result is freed before the thread
    waits for the next frame.

    One ``threading.Condition`` guards three places, so a sender never waits
    for the writer:

    - The body lane: frames that carry a returned value, frames of the whole
      child, and every frame of a run that has a frame in the body lane or in
      write. First in, first out.
    - The control lane: the frames of one run with no returned value
      (``DeadlineFiredFrame``, ``CancelFiredFrame``, ``SecondCancelFrame``,
      ``RunStuckFrame``). First in, first out.
    - The progress slot: one ``EndProgressFrame`` per run, set by
      ``set_progress``. A new entry replaces the old one.

    After each frame it writes, and when it wakes, the thread writes every
    progress entry, then every control frame, then one frame of the body
    lane. So a control frame or a progress entry waits for one frame of the
    body lane at most: the one in write when it was queued. The two lanes
    hold ``capacity`` frames together; the slot is outside that bound and
    holds one entry per run.

    Order rule: the progress entry of a run is cleared, under the lock,
    before any later frame of that run is queued (``send``, ``send_result``,
    ``clear_progress``). So a progress frame never reaches the parent after a
    later frame of its run.
    """

    def __init__(self, write: Callable[[ChildFrame], None], capacity: int) -> None:
        assert capacity >= 1, f'a frame writer holds at least one frame, got {capacity}'
        self._write = write
        self._capacity = capacity
        self._wake = threading.Condition()
        self._body: deque[ChildFrame | _ResultToWrite] = deque()
        self._control: deque[ChildFrame] = deque()
        self._progress: dict[int, EndProgressFrame] = {}
        self._last_work: dict[int, int] = {}
        self._body_runs: dict[int, int] = {}
        self._closing = False
        self._thread = threading.Thread(
            target=self._run,
            name='horsies-child-writer',
            daemon=True,
        )

    def start(self) -> Result[None, BootFailedFrame]:
        """Start the thread. ``Err``: the OS refused it (``ThreadStartRefused``)."""
        try:
            self._thread.start()
        except RuntimeError as exc:
            return Err(
                boot_failed_frame(ThreadStartRefused(), type(exc).__name__, str(exc)),
            )
        return Ok(None)

    def send(self, frame: ChildFrame) -> None:
        """Queue one frame. Never blocks."""
        self._put(frame)

    def send_result(self, task_name: str, frame: FrameWithResult) -> None:
        """Queue one frame with a result of task ``task_name``. Never blocks."""
        self._put(_ResultToWrite(task_name, frame))

    def set_progress(self, frame: EndProgressFrame) -> None:
        """Set the progress entry of the run of ``frame``. Never blocks, and
        never fills a lane. Dropped when its ``work`` is not larger than the
        work of the entry that this run set last."""
        with self._wake:
            if frame.work <= self._last_work.get(frame.dispatch, 0):
                return
            self._last_work[frame.dispatch] = frame.work
            self._progress[frame.dispatch] = frame
            self._wake.notify()

    def clear_progress(self, dispatch: int) -> None:
        """Drop the progress entry of run ``dispatch``, and forget its last
        work. The run of a stop calls it before it queues a frame of its own
        (the order rule)."""
        with self._wake:
            self._forget_progress(dispatch)

    def _forget_progress(self, dispatch: int) -> None:
        _ = self._progress.pop(dispatch, None)
        _ = self._last_work.pop(dispatch, None)

    def _put(self, item: ChildFrame | _ResultToWrite) -> None:
        frame = item.frame if isinstance(item, _ResultToWrite) else item
        dispatch = _dispatch_of(frame)
        with self._wake:
            if len(self._body) + len(self._control) >= self._capacity:
                full = True
            else:
                full = False
                if dispatch is not None:
                    self._forget_progress(dispatch)
                self._queue_in_lane(item, frame, dispatch)
                self._wake.notify()
        if full:
            _exit_for_defect(
                f'the frame writer holds {self._capacity} frames, its bound',
                CHILD_DEFECT_EXIT_CODE,
            )

    def _queue_in_lane(
        self,
        item: ChildFrame | _ResultToWrite,
        frame: ChildFrame,
        dispatch: int | None,
    ) -> None:
        """Queue ``item`` in its lane. Call it with the lock held."""
        match _lane_of(frame), dispatch:
            case _Lane.CONTROL, int() if self._body_runs.get(dispatch, 0) == 0:
                assert not isinstance(item, _ResultToWrite)
                self._control.append(item)
            case _:
                if dispatch is not None:
                    self._body_runs[dispatch] = self._body_runs.get(dispatch, 0) + 1
                self._body.append(item)

    def close(self, timeout_s: float) -> None:
        """Write what is queued, then end the thread. Waits at most ``timeout_s``."""
        with self._wake:
            self._closing = True
            self._wake.notify()
        self._thread.join(timeout_s)

    def _run(self) -> None:
        """Write what the lanes hold, in the order of the class doc, until
        close. ``body`` is the only local that refers to a frame of the body
        lane, and it is deleted after the write."""
        while True:
            with self._wake:
                while not (
                    self._progress or self._control or self._body or self._closing
                ):
                    _ = self._wake.wait()
                progress = list(self._progress.values())
                self._progress.clear()
                control = list(self._control)
                self._control.clear()
                body = self._body.popleft() if self._body else None
                if not (progress or control or body is not None):
                    return
            for frame in progress:
                self._write(frame)
            for frame in control:
                self._write(frame)
            del progress, control
            if body is None:
                continue
            self._write_body(body)
            del body

    def _write_body(self, item: ChildFrame | _ResultToWrite) -> None:
        """Write one frame of the body lane, then release its run."""
        match item:
            case _ResultToWrite():
                self._write_result(item)
                dispatch = _dispatch_of(item.frame)
            case _:
                self._write(item)
                dispatch = _dispatch_of(item)
        if dispatch is not None:
            with self._wake:
                left = self._body_runs[dispatch] - 1
                if left == 0:
                    del self._body_runs[dispatch]
                else:
                    self._body_runs[dispatch] = left

    def _write_result(self, item: _ResultToWrite) -> None:
        """Bound, encode and write one frame with a result, then end the
        child when its run met the stopped core (``_end_after_written``)."""
        self._write(bounded_result_frame(item.task_name, item.frame))
        _end_after_written(item.frame)


class _Lane(Enum):
    """The lane of a frame in the writer."""

    CONTROL = 'control'
    BODY = 'body'


def _lane_of(frame: ChildFrame) -> _Lane:
    """The lane of ``frame``: the frames of one run with no returned value go
    in the control lane; every other frame goes in the body lane. Pure."""
    match frame:
        case (
            DeadlineFiredFrame()
            | CancelFiredFrame()
            | SecondCancelFrame()
            | RunStuckFrame()
        ):
            return _Lane.CONTROL
        case _:
            return _Lane.BODY


def _dispatch_of(frame: ChildFrame) -> int | None:
    """The run that ``frame`` belongs to; ``None`` for a frame of the whole
    child. Pure."""
    match frame:
        case (
            DeadlineFiredFrame(dispatch=dispatch)
            | CancelFiredFrame(dispatch=dispatch)
            | SecondCancelFrame(dispatch=dispatch)
            | RunStuckFrame(dispatch=dispatch)
            | SharedResultFrame(dispatch=dispatch)
            | LeftoverCancelFrame(dispatch=dispatch)
            | LeftoverStuckFrame(dispatch=dispatch)
            | EndProgressFrame(dispatch=dispatch)
        ):
            return dispatch
        case _:
            return None


def _end_after_written(frame: FrameWithResult) -> None:
    """After the write of ``frame``: end the child when the run that it
    reports met the stopped core of the child (``end_shared_child_after_frame``).
    Every other frame returns."""
    match frame:
        case SharedResultFrame(task_id=task_id, end=end):
            end_shared_child_after_frame(end, task_id)
        case LeftoverCancelFrame() | LeftoverStuckFrame():
            return
        case _ as unreachable:
            assert_never(unreachable)


class _Stop(Enum):
    """How far the stop of a run went. A run with a deadline moves forward
    through these, one step at a time; a refusal stays ``NO_DEADLINE``. A
    run whose coroutine returned before its deadline with marked work alive
    leaves ``BEFORE_DEADLINE`` for the leftover steps instead."""

    NO_DEADLINE = 'no_deadline'
    BEFORE_DEADLINE = 'before_deadline'
    END_PATH = 'end_path'
    """The body returned before any stop (the latch answered ``Latched``): the
    result is encoded in slices. The deadline no longer applies; an operator
    cancel or a lost claim still does."""
    CANCELLED = 'cancelled'
    SECOND_CANCEL = 'second_cancel'
    STUCK = 'stuck'


@dataclass(frozen=True, slots=True)
class _LeftWork:
    """The marked work of a run that was alive when its coroutine returned:
    ``tasks`` asyncio tasks, the coroutine names of up to
    ``MAX_LEFTOVER_TASK_NAMES`` of them in ``names``, sorted, and
    ``executor_items`` work items in the default executor."""

    tasks: int
    names: tuple[str, ...]
    executor_items: int

    def describe(self) -> str:
        """The work as text, for the log line of the run."""
        left_out = self.tasks - len(self.names)
        match left_out:
            case 0:
                named = ', '.join(self.names) or 'none'
            case _:
                named = f'{", ".join(self.names)}, and {left_out} more'
        return f'asyncio tasks: {named}; executor items: {self.executor_items}'


@dataclass(frozen=True, slots=True)
class _LeftoverGrace:
    """The coroutine returned before its deadline while ``left`` was alive.
    The run waits up to its cancel grace for that work."""

    left: _LeftWork


@dataclass(frozen=True, slots=True)
class _LeftoverCancel:
    """The work that the run left was alive at the end of its cancel grace:
    the child cancels it in rounds."""

    left: _LeftWork


@dataclass(frozen=True, slots=True)
class _LeftoverStuck:
    """The work that the run left was alive after the last cancel round."""

    left: _LeftWork


@dataclass(frozen=True, slots=True)
class _Finalizing:
    """The body of the run finished with ``end``. Its finalizing marker is
    in flight, and the end report follows it."""

    end: ResultEnvelope


class _Cancelled(Enum):
    """How far the stop of a run that an operator cancelled went. The run
    left ``BEFORE_DEADLINE`` (or ``NO_DEADLINE``) for these steps; its
    deadline no longer applies."""

    SIGNALLED = 'signalled'
    """The cancel went to the body, or waits for the start write; the
    cancel grace runs once the body had the cancel."""

    SECOND_CANCEL = 'second_cancel'
    STUCK = 'stuck'


type _RunStop = (
    _Stop | _Cancelled | _LeftoverGrace | _LeftoverCancel | _LeftoverStuck | _Finalizing
)
"""The step of the stop of a run: on the deadline path (``_Stop``), on the
path of an operator cancel (``_Cancelled``), on the path of the work that a
run left after its return, or after the end of a run, while its marker is
in flight."""


@dataclass(frozen=True, slots=True)
class _DeadlineAt:
    """The deadline of a run is at ``at``, on the clock of the loop."""

    at: float


@dataclass(frozen=True, slots=True)
class _NoDeadline:
    """The run of stored options that the worker refused
    (``core.StoredOptionsRefused``): no task code runs, so no deadline."""


class _LeftWorkEnd(Enum):
    """How the work that a run left after its return ended, for its log line."""

    IN_GRACE = 'ended within the cancel grace'
    CANCELLED = 'was cancelled after the cancel grace'
    STUCK = 'did not stop after the cancel rounds'


@dataclass(frozen=True, slots=True)
class _NoTimer:
    """No step of the stop of the run is due."""


@dataclass(slots=True)
class _Seat:
    """One run in flight.

    ``stop`` moves forward only. ``timer`` is the next step of the stop.
    ``watched`` holds the marked tasks whose end the run waits for: a task
    leaves it when it ends, and the run checks its end when it is empty.
    ``program`` runs the task and writes its finalizing marker. ``cancel``
    is the cancel of the run, which its runtime reads.
    """

    frame: core.SharedRunFrame
    mark: RunMark
    task: asyncio.Task[SeatReturn]
    deadline: _DeadlineAt | _NoDeadline
    program: StartedSeats
    stop: _RunStop
    timer: asyncio.TimerHandle | _NoTimer
    watched: set[asyncio.Task[Any]]
    cancel: RunCancel


class _SeatEndPath:
    """The end path of one run of a ``SeatLoop`` (``EndPath``). Every call runs
    on the task loop, in the seat task of the run."""

    def __init__(self, owner: SeatLoop, dispatch: int, cancel: RunCancel) -> None:
        self._owner = owner
        self._dispatch = dispatch
        self._cancel = cancel

    def latch(self) -> EndPathLatch:
        answer = self._cancel.enter_end_path()
        match answer:
            case Latched():
                self._owner._latched(self._dispatch)
            case _:
                pass
        return answer

    def stop(self) -> EndPathStop:
        return stop_of(self._cancel.parent_stop())

    def report_work(self, work: int) -> None:
        self._owner._progress(self._dispatch, work)

    def walk_stopped(self, cause: ParentStopCause) -> None:
        """The stop reported ``CancelFiredFrame`` when it came
        (``SeatLoop._parent_stop``)."""


class SeatLoop:
    """The runs of one shared async child, on its task loop.

    Build it on the running task loop. ``seats`` is the most runs at once.
    ``executor_threads`` is the size of the default executor of the loop.
    ``read_rss`` reads the RSS of the child for each result frame. Each run
    counts in ``runs`` for the run lease from the take of its frame until
    its seat is freed, before its end is queued. ``spans`` is given to each
    run, to bracket the work of horsies on its result for the loop
    watchdog.
    ``install_marks`` sets the task factory and the default executor that
    mark the work of each run: call it once, before the start hooks, and
    ``keep_marks_after_hooks`` once after them.
    """

    def __init__(
        self,
        seats: int,
        executor_threads: int,
        writer: FrameWriter,
        read_rss: Callable[[], RssReading],
        runs: RunCount,
        spans: ExcludedSpans = NO_EXCLUDED_SPANS,
    ) -> None:
        self._capacity = seats
        self._runs = runs
        self._spans = spans
        self._writer = writer
        self._read_rss = read_rss
        self._loop = asyncio.get_running_loop()
        self._marked = MarkedWork(self._loop, self._item_done, executor_threads)
        self._seats: dict[int, _Seat] = {}

    def install_marks(self) -> None:
        """Mark the work of each run from now on (``MarkedWork.install``)."""
        self._marked.install()

    def keep_marks_after_hooks(self) -> None:
        """Keep the work items of each run recorded after the start hooks
        (``MarkedWork.track_executor_after_hooks``). A hook that set its own
        default executor is logged; a default executor that is not a
        ``ThreadPoolExecutor`` fails the start of the child as a failed hook
        does, with ``CHILD_HOOK_FAILURE_EXIT_CODE``."""
        match self._marked.track_executor_after_hooks():
            case ExecutorKept():
                pass
            case HookExecutorTracked(executor_type=executor_type):
                logger.info(
                    'A start hook set the default executor of the loop '
                    '(%s); the child tracks the work of each task in it',
                    executor_type,
                )
            case ExecutorNotThreadPool(executor_type=executor_type):
                _exit_for_defect(
                    'the default executor of the loop is a '
                    f'{executor_type}, not a ThreadPoolExecutor, after the '
                    'on_shared_async_child_start hooks: the work of a task in '
                    'it cannot be tracked. Set it with '
                    'loop.set_default_executor()',
                    CHILD_HOOK_FAILURE_EXIT_CODE,
                )
            case _ as unreachable:
                assert_never(unreachable)

    async def serve(self, inbox: ParentFrameInbox, started: StartedSeats) -> None:
        """Take frames from ``inbox`` until the stop frame. Returns then.

        Each run frame runs on ``started``. A cancel frame goes to its run
        (``_parent_stop``). A run frame when every seat is taken, a
        dispatch number in use, a stop frame while runs are in flight, or a
        frame of an isolated child is a parent defect: the process ends with
        ``BAD_PARENT_FRAME_EXIT_CODE``.
        """
        arrived = asyncio.Event()
        inbox.call_on_put(
            functools.partial(_wake_from_thread, self._loop, arrived),
        )
        while True:
            frame = await _next_frame(inbox, arrived)
            match frame:
                case core.SharedRunFrame():
                    self._start(frame, started)
                case core.CancelRunFrame():
                    self._parent_stop(frame)
                case core.StopFrame():
                    if self._seats:
                        _exit_for_defect(
                            f'parent sent a stop frame while {len(self._seats)} '
                            'runs are in flight',
                            BAD_PARENT_FRAME_EXIT_CODE,
                        )
                    return
                case core.RunFrame():
                    _exit_for_defect(
                        'parent sent an isolated run frame to a shared async child',
                        BAD_PARENT_FRAME_EXIT_CODE,
                    )
                case _ as unreachable:
                    assert_never(unreachable)
            # The loop waits for the next frame without the last one.
            del frame

    def _start(self, frame: core.SharedRunFrame, started: StartedSeats) -> None:
        """Start the run of ``frame`` on a free seat, in a context with its
        mark, with the deadline of a task (``core.AsyncTaskWork``)."""
        if len(self._seats) >= self._capacity:
            _exit_for_defect(
                f'parent sent run {frame.dispatch} while all {self._capacity} '
                'seats are taken',
                BAD_PARENT_FRAME_EXIT_CODE,
            )
        if frame.dispatch in self._seats:
            _exit_for_defect(
                f'parent sent run {frame.dispatch} twice',
                BAD_PARENT_FRAME_EXIT_CODE,
            )
        mark = RunMark(dispatch=frame.dispatch, task_id=frame.task_id)
        self._marked.open(mark)
        context = contextvars.copy_context()
        _ = context.run(RUN_MARK.set, mark)
        cancel = RunCancel()
        task = self._loop.create_task(
            started.run(
                frame,
                functools.partial(self._body_end, frame.dispatch),
                cancel,
                self._spans,
                _SeatEndPath(self, frame.dispatch, cancel),
            ),
            name=f'horsies-seat-{frame.dispatch}',
            context=context,
        )
        stop: _Stop
        deadline: _DeadlineAt | _NoDeadline
        timer: asyncio.TimerHandle | _NoTimer
        match frame.work:
            case core.AsyncTaskWork(timeout_ms=timeout_ms):
                stop = _Stop.BEFORE_DEADLINE
                deadline = _DeadlineAt(self._loop.time() + timeout_ms / 1000.0)
                timer = self._loop.call_at(deadline.at, self._fire, frame.dispatch)
            case core.StoredOptionsRefused():
                stop = _Stop.NO_DEADLINE
                deadline = _NoDeadline()
                timer = _NoTimer()
            case core.ThreadTaskWork():
                _exit_for_defect(
                    f'parent sent run {frame.dispatch} of a shared thread child '
                    'to a shared async child',
                    BAD_PARENT_FRAME_EXIT_CODE,
                )
            case _ as unreachable:
                assert_never(unreachable)
        self._runs.begin_run()
        self._seats[frame.dispatch] = _Seat(
            frame=frame,
            mark=mark,
            task=task,
            deadline=deadline,
            program=started,
            stop=stop,
            timer=timer,
            watched=set(),
            cancel=cancel,
        )
        task.add_done_callback(functools.partial(self._finish, frame.dispatch))

    def _parent_stop(self, frame: core.CancelRunFrame) -> None:
        """The parent stopped a run: an operator cancelled its task, or its
        claim is lost (``frame.cause``).

        A run before its deadline whose coroutine has not returned takes
        the cancel with its cause (``RunCancel.request_stop``): with its body running,
        its task is cancelled, ``CancelFiredFrame`` goes out, and the cancel
        grace starts; with its result in the end path, the task is not
        cancelled: ``CancelFiredFrame`` goes out, the cancel grace starts, and
        the encode stops at its next slice; with its start write in flight,
        the body will not start. The progress entry of the run is dropped
        first (``FrameWriter.clear_progress``). Its deadline no longer applies. Any other run ignores the
        cancel: a deadline came first, its coroutine returned, or the child
        does not run it. The cancel of an isolated run is a parent defect:
        the process ends with ``BAD_PARENT_FRAME_EXIT_CODE``.
        """
        match frame.target:
            case core.SharedCancelTarget(dispatch=dispatch, task_id=task_id):
                pass
            case core.IsolatedCancelTarget(task_id=isolated_task):
                _exit_for_defect(
                    f'parent sent the cancel of isolated task {isolated_task} to a '
                    'shared async child',
                    BAD_PARENT_FRAME_EXIT_CODE,
                )
            case _ as unreachable:
                assert_never(unreachable)
        seat = self._seats.get(dispatch)
        if seat is None or seat.frame.task_id != task_id:
            logger.debug('The cancel of run %s (task %s) found no such run', dispatch, task_id)
            return
        match seat.stop:
            case (
                _Stop.BEFORE_DEADLINE | _Stop.NO_DEADLINE | _Stop.END_PATH
            ) if not seat.task.done():
                pass
            case _:
                logger.debug(
                    'The cancel of run %s (task %s) came at step %s; it is ignored',
                    dispatch,
                    task_id,
                    seat.stop,
                )
                return
        cause = parent_stop_cause(frame.cause)
        self._writer.clear_progress(dispatch)
        match seat.cancel.request_stop(cause):
            case CancelToBody():
                seat.task.cancel()
                self._signalled(dispatch, seat, cause)
            case CancelAfterBody() | CancelInEndPath():
                self._signalled(dispatch, seat, cause)
            case CancelKept():
                _cancel_timer(seat)
                seat.stop = _Cancelled.SIGNALLED
                logger.info(
                    'Task %s (run %s) was cancelled before its body started',
                    task_id,
                    dispatch,
                )
            case CancelEarlierCause() | CancelAfterEnd():
                logger.debug('The cancel of run %s found an earlier cancel', dispatch)
            case _ as unreachable:
                assert_never(unreachable)

    def _signalled(self, dispatch: int, seat: _Seat, cause: ParentStopCause) -> None:
        """The stop of ``cause`` reached the body of run ``dispatch``: report
        it, end the deadline, and start the cancel grace when the run has
        one."""
        _cancel_timer(seat)
        seat.stop = _Cancelled.SIGNALLED
        self._writer.send(CancelFiredFrame(dispatch=dispatch, task_id=seat.frame.task_id))
        logger.info(
            'Task %s (run %s) was cancelled %s',
            seat.frame.task_id,
            dispatch,
            parent_stop_by(cause),
        )
        match seat.deadline:
            case _DeadlineAt():
                seat.timer = self._loop.call_later(
                    _grace_s(seat.frame),
                    self._cancel_grace_over,
                    dispatch,
                )
            case _NoDeadline():
                pass
            case _ as unreachable:
                assert_never(unreachable)

    def _cancel_grace_over(self, dispatch: int) -> None:
        """The cancel grace after an operator cancel of run ``dispatch`` ran
        out (C + G). When anything of the run is alive: report it, and start
        the cancel rounds."""
        seat = self._seats[dispatch]
        seat.timer = _NoTimer()
        if self._ended(seat):
            self._check_end(dispatch)
            return
        seat.stop = _Cancelled.SECOND_CANCEL
        self._writer.send(
            SecondCancelFrame(dispatch=dispatch, task_id=seat.frame.task_id),
        )
        self._cancel_round(dispatch, 0)

    def _ended(self, seat: _Seat) -> bool:
        """Whether the coroutine of the run and all its marked work ended."""
        return (
            seat.task.done()
            and self._marked.alive(
                seat.mark,
                seat.task,
                ScanWhen.RECORD_EMPTY,
            ).is_empty()
        )

    def _body_end(self, dispatch: int) -> BodyEndOrder:
        """Whether the deadline of run ``dispatch`` came before the end of
        its steps, read when the steps return in the seat task
        (``run_in_attempt_span_async``): ``DeadlineFirst`` once ``_fire``
        cancelled the task, the run whose end is ``SeatTimedOut``
        (``_end_of``). The seat task ends in the same step of the loop as
        its steps, so ``_fire`` cannot come between the two: a deadline
        that fires later finds the task done and keeps what it returned. A run
        whose body returned before any stop took the latch first
        (``_latched``): its deadline timer ended, so the step is
        ``_Stop.END_PATH`` and the order is ``BodyFirst``, however long its
        result took to encode."""
        seat = self._seats[dispatch]
        match seat.stop:
            case _Stop.CANCELLED | _Stop.SECOND_CANCEL | _Stop.STUCK:
                return DeadlineFirst()
            case _Cancelled():
                return _parent_stop_first(dispatch, seat.cancel)
            case (
                _Stop.NO_DEADLINE
                | _Stop.BEFORE_DEADLINE
                | _Stop.END_PATH
                | _LeftoverGrace()
                | _LeftoverCancel()
                | _LeftoverStuck()
                | _Finalizing()
            ):
                return BodyFirst()
            case _ as unreachable:
                assert_never(unreachable)

    def _latched(self, dispatch: int) -> None:
        """The body of run ``dispatch`` returned before any stop (the latch
        answered ``Latched``): its deadline no longer applies. Runs in the
        seat task, in the step that the body returned in, so no step of the
        stop came between the return and this call."""
        seat = self._seats[dispatch]
        assert seat.stop is _Stop.BEFORE_DEADLINE, (
            f'run {dispatch} latched at step {seat.stop}'
        )
        _cancel_timer(seat)
        seat.stop = _Stop.END_PATH

    def _progress(self, dispatch: int, work: int) -> None:
        """Set the progress entry of run ``dispatch``: the work of its encode
        so far. The walk asks for the stop and then reports in one step of the
        seat task, so no stop of the run came between: a run that is not in its
        end path with no stop is a defect. Never blocks."""
        seat = self._seats[dispatch]
        assert seat.stop is _Stop.END_PATH, (
            f'run {dispatch} reported end path work at step {seat.stop}'
        )
        self._writer.set_progress(
            EndProgressFrame(dispatch=dispatch, task_id=seat.frame.task_id, work=work),
        )

    def _fire(self, dispatch: int) -> None:
        """The deadline of run ``dispatch`` (T): cancel its task, report the
        cancel, and start the cancel grace.

        A coroutine that already returned returned before its deadline, also
        when its done callback has not run yet: the run takes the path of a
        return (``_returned``) and keeps what it returned.
        """
        seat = self._seats[dispatch]
        assert seat.stop is _Stop.BEFORE_DEADLINE, f'run {dispatch} fired twice'
        seat.timer = _NoTimer()
        if seat.task.done():
            self._returned(dispatch)
            return
        seat.stop = _Stop.CANCELLED
        _ = seat.cancel.request_deadline()
        seat.task.cancel()
        self._writer.send(
            DeadlineFiredFrame(dispatch=dispatch, task_id=seat.frame.task_id),
        )
        seat.timer = self._loop.call_later(
            _grace_s(seat.frame),
            self._second_cancel,
            dispatch,
        )

    def _second_cancel(self, dispatch: int) -> None:
        """The cancel grace of run ``dispatch`` ran out (T + G). When anything
        of the run is alive: report it, and start the cancel rounds."""
        seat = self._seats[dispatch]
        if self._ended(seat):
            seat.timer = _NoTimer()
            self._check_end(dispatch)
            return
        seat.stop = _Stop.SECOND_CANCEL
        self._writer.send(
            SecondCancelFrame(dispatch=dispatch, task_id=seat.frame.task_id),
        )
        self._cancel_round(dispatch, 0)

    def _returned(self, dispatch: int) -> None:
        """The coroutine of run ``dispatch`` returned before its deadline
        (R). A cancel or an exception that escaped the seat runner is a
        defect. With no marked work alive, report the end. Else end the
        deadline, and wait up to the cancel grace for that work. The end of
        the run is what the coroutine returned in both cases."""
        seat = self._seats[dispatch]
        _exit_for_end_defect(seat, seat.task)
        alive = self._marked.alive(seat.mark, seat.task, ScanWhen.TURN)
        if alive.is_empty():
            self._report_end(dispatch, seat)
            return
        _cancel_timer(seat)
        seat.stop = _LeftoverGrace(_left_work(alive))
        seat.timer = self._loop.call_later(
            _grace_s(seat.frame),
            self._leftover_grace_over,
            dispatch,
        )
        self._watch(dispatch, seat, alive.tasks)

    def _leftover_grace_over(self, dispatch: int) -> None:
        """The cancel grace after the return of run ``dispatch`` ran out
        (R + G). When the work that it left is alive: report it, and cancel
        that work in the cancel rounds."""
        seat = self._seats[dispatch]
        seat.timer = _NoTimer()
        match seat.stop:
            case _LeftoverGrace(left=left):
                pass
            case _Stop() | _Cancelled() | _LeftoverCancel() | _LeftoverStuck() | _Finalizing():
                raise AssertionError(
                    f'the leftover grace of run {dispatch} ended at step {seat.stop}',
                )
            case _ as unreachable:
                assert_never(unreachable)
        if self._ended(seat):
            self._check_end(dispatch)
            return
        seat.stop = _LeftoverCancel(left)
        returned = _returned_run(seat)
        self._writer.send_result(
            seat.frame.task_name,
            LeftoverCancelFrame(
                dispatch=dispatch,
                task_id=seat.frame.task_id,
                returned=returned.result,
                started_at=returned.started_at,
            ),
        )
        self._cancel_round(dispatch, 0)

    def _cancel_round(self, dispatch: int, rounds_sent: int) -> None:
        """Cancel the task of the run, when it has not ended, and the marked
        tasks alive now. The rounds after the second cancel, or after the
        leftover cancel, are bounded by ``EXTRA_CANCEL_ROUNDS``; the stuck
        check follows the last one."""
        seat = self._seats[dispatch]
        alive = self._marked.alive(seat.mark, seat.task, ScanWhen.ALWAYS)
        if seat.task.done() and alive.is_empty():
            seat.timer = _NoTimer()
            self._check_end(dispatch)
            return
        if not seat.task.done():
            seat.task.cancel()
        for task in alive.tasks:
            task.cancel()
        self._watch(dispatch, seat, alive.tasks)
        if rounds_sent < EXTRA_CANCEL_ROUNDS:
            seat.timer = self._loop.call_later(
                CANCEL_ROUND_INTERVAL_S,
                self._cancel_round,
                dispatch,
                rounds_sent + 1,
            )
        else:
            seat.timer = self._loop.call_later(
                CANCEL_ROUND_INTERVAL_S,
                self._declare_stuck,
                dispatch,
            )

    def _declare_stuck(self, dispatch: int) -> None:
        """After the last cancel round: report a run that is still alive as
        stuck. It keeps its seat until it ends or the child is killed. A run
        that returned before its deadline reports what it returned
        (``LeftoverStuckFrame``)."""
        seat = self._seats[dispatch]
        seat.timer = _NoTimer()
        alive = self._marked.alive(seat.mark, seat.task, ScanWhen.ALWAYS)
        own = () if seat.task.done() else (seat.task,)
        tasks = (*own, *alive.tasks)
        if not tasks and alive.executor_items == 0:
            self._check_end(dispatch)
            return
        names = tuple(sorted(_coroutine_name(task) for task in tasks))
        bounded_names = names[:MAX_LEFTOVER_TASK_NAMES]
        match seat.stop:
            case _Stop.SECOND_CANCEL | _Cancelled.SECOND_CANCEL:
                seat.stop = _stuck_after(seat.stop)
                self._writer.send(
                    RunStuckFrame(
                        dispatch=dispatch,
                        task_id=seat.frame.task_id,
                        tasks=len(tasks),
                        executor_items=alive.executor_items,
                        names=bounded_names,
                    ),
                )
            case _LeftoverCancel(left=left):
                seat.stop = _LeftoverStuck(left)
                _log_left_work(seat.frame, left, _LeftWorkEnd.STUCK)
                returned = _returned_run(seat)
                self._writer.send_result(
                    seat.frame.task_name,
                    LeftoverStuckFrame(
                        dispatch=dispatch,
                        task_id=seat.frame.task_id,
                        tasks=len(tasks),
                        executor_items=alive.executor_items,
                        names=bounded_names,
                        returned=returned.result,
                        started_at=returned.started_at,
                    ),
                )
            case (
                _Stop.NO_DEADLINE
                | _Stop.BEFORE_DEADLINE
                | _Stop.END_PATH
                | _Stop.CANCELLED
                | _Stop.STUCK
                | _Cancelled.SIGNALLED
                | _Cancelled.STUCK
                | _LeftoverGrace()
                | _LeftoverStuck()
                | _Finalizing()
            ):
                raise AssertionError(
                    f'run {dispatch} reached the stuck check at step {seat.stop}',
                )
            case _ as unreachable:
                assert_never(unreachable)

    def _watch(
        self,
        dispatch: int,
        seat: _Seat,
        tasks: frozenset[asyncio.Task[Any]],
    ) -> None:
        """Wait for the end of each of ``tasks`` that is not watched yet."""
        for task in tasks - seat.watched:
            seat.watched.add(task)
            task.add_done_callback(functools.partial(self._watched_done, dispatch))

    def _watched_done(self, dispatch: int, task: asyncio.Task[Any]) -> None:
        """A watched task ended. A run that is no longer in flight ended
        before this callback ran."""
        seat = self._seats.get(dispatch)
        if seat is None:
            return
        seat.watched.discard(task)
        if not seat.watched:
            self._check_end(dispatch)

    def _item_done(self, mark: RunMark) -> None:
        """A marked work item ended (``MarkedWork``)."""
        seat = self._seats.get(mark.dispatch)
        if seat is None or seat.mark != mark:
            return
        if not seat.watched:
            self._check_end(mark.dispatch)

    def _finish(self, dispatch: int, task: asyncio.Task[SeatReturn]) -> None:
        """The task of run ``dispatch`` has ended. Before its deadline it
        returned (``_returned``); for a refusal, a cancel or an exception
        that escaped the seat runner is a defect. A step of the stop can
        report the run, or take the path of the return, before this
        callback runs."""
        seat = self._seats.get(dispatch)
        if seat is None:
            return
        match seat.stop:
            case _Stop.NO_DEADLINE:
                _exit_for_end_defect(seat, task)
                self._check_end(dispatch)
            case _Stop.BEFORE_DEADLINE | _Stop.END_PATH:
                self._returned(dispatch)
            case _Stop.CANCELLED | _Stop.SECOND_CANCEL | _Stop.STUCK | _Cancelled():
                self._check_end(dispatch)
            case (
                _LeftoverGrace()
                | _LeftoverCancel()
                | _LeftoverStuck()
                | _Finalizing()
            ):
                # The deadline found the coroutine returned and took the
                # path of the return; that path reports the end.
                pass
            case _ as unreachable:
                assert_never(unreachable)

    def _check_end(self, dispatch: int) -> None:
        """Report the end of run ``dispatch`` when its coroutine has ended
        and no marked work of it is alive; else wait for that work. A run
        that is no longer in flight was reported already, and a run whose
        marker is in flight has ended already."""
        seat = self._seats.get(dispatch)
        if seat is None or isinstance(seat.stop, _Finalizing) or not seat.task.done():
            return
        alive = self._marked.alive(seat.mark, seat.task, ScanWhen.RECORD_EMPTY)
        if not alive.is_empty():
            self._watch(dispatch, seat, alive.tasks)
            return
        self._report_end(dispatch, seat)

    def _report_end(self, dispatch: int, seat: _Seat) -> None:
        """The coroutine and the marked work of run ``dispatch`` ended.

        Drop the records of the run, and log how the work that it left after
        its return ended; a stuck report logged it already. Then report the
        end, after the finalizing marker when one is due
        (``_marker_at_end``). The run keeps its seat while its marker is in
        flight."""
        _cancel_timer(seat)
        self._marked.close(seat.mark)
        match seat.stop:
            case _LeftoverGrace(left=left):
                _log_left_work(seat.frame, left, _LeftWorkEnd.IN_GRACE)
            case _LeftoverCancel(left=left):
                _log_left_work(seat.frame, left, _LeftWorkEnd.CANCELLED)
            case _Stop() | _Cancelled() | _LeftoverStuck():
                pass
            case _Finalizing():
                raise AssertionError(f'run {dispatch} ended twice')
            case _ as unreachable:
                assert_never(unreachable)
        end = _end_of(seat)
        match end, _marker_at_end(seat, self._loop.time()):
            case _, NoMarker():
                self._send_end(dispatch, seat, end)
            case ResultEnvelope() as finished, MarkerDue():
                seat.stop = _Finalizing(finished)
                self._start_marker(dispatch, seat)
            case (
                StoppedBeforeRunning() | CoreStoppedBeforeStart() | CoreStoppedAfterBody(),
                MarkerDue(),
            ):
                raise AssertionError(
                    f'run {dispatch} did not finish a body and has a marker due',
                )
            case SeatTimedOut(), MarkerDue():
                raise AssertionError(
                    f'run {dispatch} timed out and has a marker due',
                )
            case SeatCancelled(), MarkerDue():
                raise AssertionError(
                    f'run {dispatch} was cancelled and has a marker due',
                )
            case _ as unreachable:
                assert_never(unreachable)

    def _start_marker(self, dispatch: int, seat: _Seat) -> None:
        """Write the finalizing marker of run ``dispatch`` in a task with no
        run mark, so the cancel rounds and the end checks of runs never see
        it. ``_marker_done`` reports the end."""
        context = contextvars.copy_context()
        _ = context.run(RUN_MARK.set, UNMARKED)
        marker = self._loop.create_task(
            seat.program.mark_finalizing(seat.frame),
            name=f'horsies-marker-{dispatch}',
            context=context,
        )
        marker.add_done_callback(functools.partial(self._marker_done, dispatch))

    def _marker_done(self, dispatch: int, marker: asyncio.Task[MarkerEnd]) -> None:
        """The marker of run ``dispatch`` ended: report the end of the run,
        with the result of its body (``end_after_marker``). A marker that
        met the stopped core of the child gives ``CoreStoppedAfterBody``:
        the writer ends the child once that frame is written. A marker that
        raised or was cancelled is a defect of the seat program, whose
        marker logs every failure."""
        seat = self._seats[dispatch]
        match seat.stop:
            case _Finalizing(end=end):
                pass
            case (
                _Stop() | _Cancelled() | _LeftoverGrace() | _LeftoverCancel() | _LeftoverStuck()
            ):
                raise AssertionError(
                    f'the marker of run {dispatch} ended at step {seat.stop}',
                )
            case _ as unreachable:
                assert_never(unreachable)
        if marker.cancelled() or marker.exception() is not None:
            _exit_for_defect(
                f'the finalizing marker of task {seat.frame.task_id} did not '
                'end on its own',
                CHILD_DEFECT_EXIT_CODE,
            )
        self._send_end(dispatch, seat, end_after_marker(end, marker.result()))

    def _send_end(self, dispatch: int, seat: _Seat, end: SeatEnd) -> None:
        """Free the seat of run ``dispatch`` and report its end. A run whose
        body an operator cancel skipped reports ``CancelFiredFrame`` first:
        the cancel report comes before every cancelled end."""
        del self._seats[dispatch]
        self._runs.end_run()
        match end:
            case SeatCancelled(body=CancelledBody.NOT_STARTED):
                self._writer.send(CancelFiredFrame(dispatch=dispatch, task_id=seat.frame.task_id))
            case (
                SeatCancelled()
                | SeatTimedOut()
                | ResultEnvelope()
                | StoppedBeforeRunning()
                | CoreStoppedBeforeStart()
                | CoreStoppedAfterBody()
            ):
                pass
            case _ as unreachable:
                assert_never(unreachable)
        self._writer.send_result(
            seat.frame.task_name,
            SharedResultFrame(
                dispatch=dispatch,
                task_id=seat.frame.task_id,
                end=end,
                started=_start_of(seat),
                rss=self._read_rss(),
            ),
        )


async def _next_frame(
    inbox: ParentFrameInbox,
    arrived: asyncio.Event,
) -> core.SharedRunFrame | core.CancelRunFrame | core.StopFrame | core.RunFrame:
    """The next frame of the inbox. Waits on ``arrived``, which each later
    ``put`` sets, so no frame is missed between the check and the wait."""
    while True:
        match inbox.take():
            case NoFrameYet():
                arrived.clear()
                match inbox.take():
                    case NoFrameYet():
                        await arrived.wait()
                    case (
                        core.SharedRunFrame()
                        | core.CancelRunFrame()
                        | core.StopFrame()
                        | core.RunFrame()
                    ) as frame:
                        return frame
                    case _ as unreachable:
                        assert_never(unreachable)
            case (
                core.SharedRunFrame() | core.CancelRunFrame() | core.StopFrame() | core.RunFrame()
            ) as frame:
                return frame
            case _ as unreachable:
                assert_never(unreachable)


def _parent_stop_first(dispatch: int, cancel: RunCancel) -> ParentStopFirst:
    """The order of run ``dispatch``, whose stop step says that the parent
    stopped it: the stop that its cancel records came first. The step is
    set only after the cancel recorded the stop, so a cancel with none is a
    defect."""
    match cancel.parent_stop():
        case NoParentStop():
            raise AssertionError(
                f'run {dispatch} was stopped by the parent, and its cancel records no such stop',
            )
        case cause:
            return ParentStopFirst(cause=cause)


def _stuck_after(stop: _RunStop) -> _RunStop:
    """The stuck step that follows the second cancel of a run: on the
    deadline path, or on the path of an operator cancel. Pure."""
    match stop:
        case _Stop.SECOND_CANCEL:
            return _Stop.STUCK
        case _Cancelled.SECOND_CANCEL:
            return _Cancelled.STUCK
        case _:
            raise AssertionError(f'a run became stuck at step {stop}')


def _grace_s(frame: core.SharedRunFrame) -> float:
    """The cancel grace of a run with a deadline, in seconds."""
    match frame.work:
        case core.AsyncTaskWork(cancel_grace_ms=cancel_grace_ms):
            return cancel_grace_ms / 1000.0
        case core.StoredOptionsRefused() | core.ThreadTaskWork():
            raise AssertionError(
                f'run {frame.dispatch} has no cancel grace on a shared async child',
            )
        case _ as unreachable:
            assert_never(unreachable)


def _exit_for_end_defect(seat: _Seat, task: asyncio.Task[SeatReturn]) -> None:
    """End the process when the task of a run before its deadline was
    cancelled, or when an exception escaped the seat runner: both are
    defects."""
    if task.cancelled():
        _exit_for_defect(
            f'run {seat.frame.dispatch} (task {seat.frame.task_id}) was cancelled '
            'without its deadline',
            CHILD_DEFECT_EXIT_CODE,
        )
    error = task.exception()
    if error is not None:
        _exit_for_defect(
            f'task {seat.frame.task_id} escaped the seat runner: '
            f'{type(error).__name__}: {error}',
            CHILD_DEFECT_EXIT_CODE,
        )


def _end_of(seat: _Seat) -> SeatEnd:
    """The end of a run whose coroutine and marked work ended; it fixes the
    cancel of the run (``RunCancel.fix_end``). After an operator cancel that
    reached the run, the end is ``SeatCancelled``, also when the task
    returned a value. After a deadline that fired, the end is the timeout,
    also when the task returned a value. A coroutine that returned before
    its deadline ends the run with what it returned, also when the work that
    it left needed a cancel."""
    match seat.cancel.fix_end():
        case EndCancelled(body=body):
            # The start write returned: a defect that left the coroutine
            # ends the process here.
            _ = _seat_return(seat)
            return SeatCancelled(body=body)
        case EndNotCancelled():
            pass
        case _ as unreachable:
            assert_never(unreachable)
    match seat.stop:
        case _Stop.CANCELLED | _Stop.SECOND_CANCEL | _Stop.STUCK:
            return SeatTimedOut()
        case (
            _Stop.NO_DEADLINE
            | _Stop.BEFORE_DEADLINE
            | _Stop.END_PATH
            | _Cancelled()
            | _LeftoverGrace()
            | _LeftoverCancel()
            | _LeftoverStuck()
        ):
            return _returned_end(seat)
        case _Finalizing(end=end):
            return end
        case _ as unreachable:
            assert_never(unreachable)


def _seat_return(seat: _Seat) -> SeatReturn:
    """What the coroutine of a run returned. A cancel or an exception that
    escaped the seat runner is a defect: the process ends."""
    _exit_for_end_defect(seat, seat.task)
    return seat.task.result()


def _returned_end(
    seat: _Seat,
) -> ResultEnvelope | StoppedBeforeRunning | CoreStoppedBeforeStart:
    """The end of a run with what its coroutine returned (``_seat_return``):
    its result envelope, or its stop before its start."""
    match _seat_return(seat):
        case SetRunning(result=result):
            return result
        case StoppedBeforeRunning() | CoreStoppedBeforeStart() as stopped:
            return stopped
        case RunCancelled():
            raise AssertionError(
                f'run {seat.frame.dispatch} skipped its body and did not end as cancelled',
            )
        case _ as unreachable:
            assert_never(unreachable)


def _returned_run(seat: _Seat) -> SetRunning:
    """The return of a run whose body returned and left work: its result
    envelope and the time of its start write. A run that stopped before its
    start ran no task code and left no work, so a stop here is a defect:
    ``AssertionError``."""
    match _seat_return(seat):
        case SetRunning() as returned:
            return returned
        case StoppedBeforeRunning() as stopped:
            raise AssertionError(
                f'run {seat.frame.dispatch} stopped before running ({stopped.reason}) '
                'and left work',
            )
        case CoreStoppedBeforeStart():
            raise AssertionError(
                f'run {seat.frame.dispatch} stopped before running (its core '
                'stopped) and left work',
            )
        case RunCancelled():
            raise AssertionError(
                f'run {seat.frame.dispatch} skipped its body and left work',
            )
        case _ as unreachable:
            assert_never(unreachable)


def _start_of(seat: _Seat) -> AttemptStart:
    """The start of a run whose coroutine ended: the time of its start
    write when it set its row RUNNING. A run that stopped before its start
    has none, and neither has a run whose deadline cancelled its coroutine
    during the start write (the cancel then leaves the coroutine; after the
    start, the seat runner maps it into the end of the body)."""
    task = seat.task
    if task.cancelled() or task.exception() is not None:
        return StartNotReported()
    match task.result():
        case SetRunning(started_at=started_at) | RunCancelled(started_at=started_at):
            return StartReported(started_at)
        case StoppedBeforeRunning() | CoreStoppedBeforeStart():
            return StartNotReported()
        case _ as unreachable:
            assert_never(unreachable)


def _marker_at_end(seat: _Seat, now: float) -> MarkerDue | NoMarker:
    """Whether the end report of a run that ended waits for its finalizing
    marker. ``now`` is the time on the clock of the loop.

    The marker tells the reaper and the runner heartbeat that the attempt
    ended and waits for the worker: the beats of the row stop, and stale
    recovery waits ``finalizing_stale_threshold_ms`` from the marker. It is
    written only at the end of the run, after its coroutine and its marked
    work, so the beats cover all work of the attempt. A run writes it only
    when it set its row RUNNING and ended without a cancel: its coroutine
    returned before its deadline, or it had none, and the work that it left
    ended within the cancel grace, before the deadline. The marker has the
    bound of the core handle, ``FINALIZING_MARKER_TIMEOUT_S``. A run that
    timed out, needed a cancel or ended after its deadline reports its end
    at once: the worker writes its outcome after the read, as at a kill,
    while its beats cover the row until then.
    """
    match seat.stop:
        case _Stop.NO_DEADLINE | _Stop.BEFORE_DEADLINE | _Stop.END_PATH | _LeftoverGrace():
            pass
        case (
            _Stop.CANCELLED
            | _Stop.SECOND_CANCEL
            | _Stop.STUCK
            | _Cancelled()
            | _LeftoverCancel()
            | _LeftoverStuck()
        ):
            return NoMarker()
        case _Finalizing():
            raise AssertionError(
                f'run {seat.frame.dispatch} asked for a second marker',
            )
        case _ as unreachable:
            assert_never(unreachable)
    match _seat_return(seat), seat.deadline:
        case StoppedBeforeRunning() | CoreStoppedBeforeStart() | RunCancelled(), _:
            return NoMarker()
        case SetRunning(), _NoDeadline():
            return MarkerDue()
        case SetRunning(), _DeadlineAt(at=at) if at > now:
            return MarkerDue()
        case SetRunning(), _DeadlineAt():
            return NoMarker()
        case _ as unreachable:
            assert_never(unreachable)


def _cancel_timer(seat: _Seat) -> None:
    """Cancel the pending step of the stop of a run, if any."""
    match seat.timer:
        case asyncio.TimerHandle():
            seat.timer.cancel()
        case _NoTimer():
            pass
        case _ as unreachable:
            assert_never(unreachable)
    seat.timer = _NoTimer()


def _left_work(alive: AliveWork) -> _LeftWork:
    """The work that a run left, named for its log line, bounded by
    ``MAX_LEFTOVER_TASK_NAMES``."""
    names = sorted(_coroutine_name(task) for task in alive.tasks)
    return _LeftWork(
        tasks=len(alive.tasks),
        names=tuple(names[:MAX_LEFTOVER_TASK_NAMES]),
        executor_items=alive.executor_items,
    )


def _log_left_work(frame: core.SharedRunFrame, left: _LeftWork, end: _LeftWorkEnd) -> None:
    """One log line for a run that returned before its deadline and left
    work: the task, the run, that work, and how it ended."""
    match end:
        case _LeftWorkEnd.IN_GRACE:
            level = logging.INFO
            then = 'the outcome is what the task returned'
        case _LeftWorkEnd.CANCELLED:
            level = logging.WARNING
            then = (
                'the outcome is what the task returned, and the child is '
                'replaced: cancelled code can leave broken state in it'
            )
        case _LeftWorkEnd.STUCK:
            level = logging.WARNING
            then = (
                'the outcome is what the task returned, and the child is '
                'killed when no task in it has time left'
            )
        case _ as unreachable:
            assert_never(unreachable)
    logger.log(
        level,
        'Task %s (%s, run %s) returned and left work that %s (%s); %s',
        frame.task_name,
        frame.task_id,
        frame.dispatch,
        end.value,
        left.describe(),
        then,
    )


def _wake_from_thread(loop: asyncio.AbstractEventLoop, arrived: asyncio.Event) -> None:
    """Set ``arrived`` on ``loop`` from the control thread. A closed loop
    means the child is past its stop: nothing waits any more."""
    try:
        loop.call_soon_threadsafe(arrived.set)
    except RuntimeError:
        return


def _end_child_over_span_defect(message: str) -> NoReturn:
    """End the process: the code that brackets the work of horsies on a
    result broke its rule (``LoopWatchdog.excluded``). A defect of the
    child."""
    _exit_for_defect(message, CHILD_DEFECT_EXIT_CODE)


async def _live(
    sock: socket.socket,
    work: ParentFrameInbox,
    kind: core.SharedAsyncChildKind,
    program: SeatProgram,
    writer: FrameWriter,
    runs: RunCount,
) -> None:
    """Mark the work of each run, start the seats (the start hooks run
    there), keep the marks of a default executor that a hook set, start the
    loop watchdog, report ready, serve until the stop frame, then stop the
    watchdog. The runs that hold a seat count in ``runs`` for the claim
    lease.
    Runs on the task loop for the whole life of the child."""
    watchdog = LoopWatchdog(
        asyncio.get_running_loop(),
        writer.send,
        end_child=_end_child_over_span_defect,
    )
    seat_loop = SeatLoop(
        kind.seats, kind.executor_threads, writer, _read_rss, runs, watchdog,
    )
    seat_loop.install_marks()
    match await program.start():
        case Ok(started):
            pass
        case Err(failed):
            fail_boot(sock, failed)
    seat_loop.keep_marks_after_hooks()
    gc.collect()
    match watchdog.start():
        case Ok():
            pass
        case Err(failed):
            fail_boot(sock, failed)
    writer.send(ReadyFrame(pid=os.getpid(), rss=_read_rss()))
    await seat_loop.serve(work, started)
    watchdog.stop()


def serve_shared(
    sock: socket.socket,
    init: core.InitFrame,
    work: ParentFrameInbox,
    task_loop: TaskLoop,
    kind: core.SharedAsyncChildKind,
    program: SeatProgram,
    runs: RunCount,
) -> NoReturn:
    """Run a shared async child from its start steps to its exit.

    ``kind`` gives the seats and the default executor size of the child.

    ``task_loop`` is open. The writer thread starts first; a refused thread
    fails the boot (``ThreadStartRefused``). The marks of the runs are set
    before ``program.start``, which runs on the loop; an ``Err`` fails the
    boot, before the ready frame, and so does a refused watchdog thread.
    After the stop frame the watchdog stops, the loop closes
    (bounded as for an isolated child), the writer drains, bounded by
    ``WRITER_CLOSE_TIMEOUT_S``, and ``exit_after_stop`` ends the process.
    The sync boot read ``init`` (``child_main.boot_app``); it is not read
    again. The runs that hold a seat count in ``runs`` for the run lease.
    """
    _ = init
    writer = FrameWriter(
        functools.partial(write_child_frame, sock),
        capacity=FRAMES_PER_SEAT * kind.seats + FRAMES_PER_CHILD,
    )
    match writer.start():
        case Ok():
            pass
        case Err(failed):
            fail_boot(sock, failed)
    task_loop.run(_live(sock, work, kind, program, writer, runs))
    executor = task_loop.close()
    writer.close(WRITER_CLOSE_TIMEOUT_S)
    exit_after_stop(executor)
