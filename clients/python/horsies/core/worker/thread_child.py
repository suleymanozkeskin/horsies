"""The serve loop of a shared thread child.

A shared thread child runs up to ``seats`` ``def`` tasks of
``Execution.SHARED_THREAD`` at once. Its main thread takes the frames that
the control thread hands over (``ParentFrameInbox``) and gives each run to a
seat: one of ``seats`` threads that the child starts at boot. A seat that
ends its run takes the next one at once.

The child holds the deadline of each run, on one deadline thread. A thread
cannot be cancelled: at ``timeout_ms`` the child reports the deadline with
``DeadlineFiredFrame``, and the run goes on. The parent then places no new
run on the child, and kills it when no run in it has time left. The end of a
run is fixed when the steps of its body return, in its attempt span
(``ThreadRunTable.body_ended``), or when its task returns for a run whose
body did not start: ``SeatTimedOut`` after a deadline that fired, whatever
the task returned, else ``SeatFinished``: a task that returns at or past its
deadline before the deadline thread fired it keeps what it returned. The
attempt span ends with the same order, so a span of a run that timed out
has the timeout. A run whose body ended has no deadline left. The body of a run that returned
before its deadline fired and before any stop takes the latch first
(``ThreadRunTable.enter_end_path``), under the lock of the table: its state
turns ``_EndPath``, the deadline no longer fires, and its seat thread encodes
the result in slices, giving the GIL to the other threads between two slices
(``end_path``). A stop of the parent in the end path ends the encode at its
next slice and drops the progress entry of the run; the child reports
``CancelFiredFrame`` after the encode stopped (``walk_stopped``). While the
encode works, the seat sets a progress entry (``end_path_work``) under the
lock of the table. A deadline that fired before the latch gives
``AlreadyStopped``: the result is not encoded. A
``SeatRefusal`` runs no task code and has no deadline.

A seat thread does not start the task of a run whose deadline passed:
right before the RUNNING update it asks the table (``start_check``) for the
time left, and the core checks that time again once the pool gave a
connection. The row stays CLAIMED for the worker to return to the queue.

After the return, a run that set its row RUNNING and returned before its
deadline writes its finalizing marker, with the bound of the core handle of
the child; the seat reports the end after it. A run that timed out writes
none: the runner heartbeats of the worker cover the row until the worker
reads the end.

Frames leave through the writer thread of ``FrameWriter``. A seat and the
deadline thread queue the frames of a run while they hold the lock of the
run table, so the deadline report of a run always comes before its result.

An operator cancel of a run (``core.CancelRunFrame``, ``run_cancel``) before
its deadline and before its body returned sets the cancel state of the run
to ``OPERATOR``: the body reads it (``TaskRuntime.cancel_state``) and runs on
until it returns. The child reports ``CancelFiredFrame`` at once, the
deadline of the run no longer applies, and the end is ``SeatCancelled`` with
the body ``RAN``, whatever the task returned, with no marker. A cancel that
came while the start write ran skips the body: ``CancelFiredFrame`` and
``SeatCancelled`` with ``NOT_STARTED`` at the end. A cancel after the
deadline fired, or after the body returned, is ignored. The deadline sets
the cancel state of a run to ``DEADLINE``, so a ``def`` body can stop at its
timeout.

C code that holds the GIL stops every thread of the child, the deadline
thread and the writer too: no report leaves the child, and the backstop
timer of the parent kills it.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import functools
import gc
import math
import os
import queue
import socket
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum
from typing import Final, NoReturn, Protocol, assert_never

from horsies.core.logging import get_logger
from horsies.core.task_runtime import CancelCause
from horsies.core.models.boot_failure import ThreadStartRefused
from horsies.core.telemetry.attempt_span import (
    BodyEndOrder,
    BodyFirst,
    DeadlineFirst,
    ParentStopFirst,
)
from horsies.core.types.result import Err, Ok, Result
from horsies.core.worker.child_inbox import ParentFrameInbox
from horsies.core.worker.run_lease import RunCount
from horsies.core.worker.child_main import (
    BAD_PARENT_FRAME_EXIT_CODE,
    _read_rss,
    write_child_frame,
    exit_after_stop,
    fail_boot,
)
from horsies import _core as core
from horsies.core.worker.child_frames import (
    AttemptStart,
    BootFailedFrame,
    CancelFiredFrame,
    ChildFrame,
    DeadlineFiredFrame,
    EndProgressFrame,
    ReadyFrame,
    RssReading,
    SeatCancelled,
    SeatEnd,
    SeatTimedOut,
    SharedResultFrame,
    StartNotReported,
    StartReported,
    ThreadSeatWork,
    boot_failed_frame,
)
from horsies.core.worker.run_return import (
    CancelledBody,
    CoreStoppedAfterBody,
    CoreStoppedBeforeStart,
    MarkerEnd,
    ResultEnvelope,
    RunCancelled,
    end_after_marker,
)
from horsies.core.worker.run_cancel import (
    CancelAfterBody,
    CancelAfterEnd,
    AlreadyStopped,
    CancelEarlierCause,
    CancelInEndPath,
    CancelKept,
    CancelToBody,
    EndCancelled,
    EndNotCancelled,
    EndPathLatch,
    Latched,
    ParentStopCause,
    RunCancel,
    parent_stop_by,
    parent_stop_cause,
)
from horsies.core.worker.shared_child import (
    CHILD_DEFECT_EXIT_CODE,
    FRAMES_PER_SEAT,
    WRITER_CLOSE_TIMEOUT_S,
    FrameWriter,
    MarkerDue,
    NoMarker,
    SetRunning,
    StoppedBeforeRunning,
    _exit_for_defect,
)
from horsies.core.worker.child_runner import (
    DeadlineBeforeStart,
    StartAllowed,
    StartCheck,
    StartWithin,
)
from horsies.core.worker.end_path import EndPath, EndPathStop, NoEndPath, stop_of
from horsies.core.worker.task_loop import TaskLoop

logger = get_logger('worker')

DEADLINE_WAIT_MAX_S: Final = 5.0
"""The longest wait of the deadline thread before it reads the run table
again. A run that is added or that ends wakes it earlier."""

THREAD_STOP_WAIT_S: Final = 1.0
"""The longest wait for the deadline thread, and for each seat thread, to end
at the stop. They are idle then: the parent sends the stop frame only to a
child with no run in flight."""


class FrameSink(Protocol):
    """Where the run table queues frames: ``FrameWriter``. Neither call blocks."""

    def send(self, frame: ChildFrame) -> None: ...

    def send_result(self, task_name: str, frame: SharedResultFrame) -> None: ...

    def set_progress(self, frame: EndProgressFrame) -> None: ...

    def clear_progress(self, dispatch: int) -> None: ...


type ThreadSeatReturn = (
    SetRunning
    | StoppedBeforeRunning
    | DeadlineBeforeStart
    | CoreStoppedBeforeStart
    | RunCancelled
)
"""What the run of one task on a seat thread returns. ``DeadlineBeforeStart``:
the deadline of the run fired while it waited for a pooled connection, and
the run did not start. ``CoreStoppedBeforeStart``: the core of the child
stopped before the start; the run reports ``OWNERSHIP_UNCONFIRMED``, and the
child ends itself once that frame is written (``FrameWriter``).
``RunCancelled``: an operator cancel came before the body, which did not
start (``NOT_STARTED``)."""


class ThreadSeatProgram(Protocol):
    """How a shared thread child runs one task, on the calling seat thread."""

    def run(
        self,
        frame: core.SharedRunFrame,
        work: ThreadSeatWork,
        start_check: Callable[[], StartCheck],
        body_end: Callable[[], BodyEndOrder],
        cancel: RunCancel,
        end_path: EndPath | NoEndPath,
    ) -> ThreadSeatReturn:
        """Run the task of ``frame``, whose work is ``work``, up to its
        result; write no finalizing marker. ``start_check`` tells, right
        before the RUNNING update, whether the deadline of the run fired.
        ``body_end`` fixes, when the steps of the body return in the attempt
        span, whether the deadline came first (``ThreadRunTable.body_ended``).
        ``cancel`` is the cancel of the run: the run marks its body with it,
        skips the body after an operator cancel that came first
        (``RunCancelled``), and its runtime reads its cell. ``end_path`` is
        the end path of the run (``ThreadRunTable.enter_end_path``). An
        exception that escapes is a defect: the child ends at once with
        ``CHILD_DEFECT_EXIT_CODE``."""
        ...

    def mark_finalizing(self, frame: core.SharedRunFrame) -> MarkerEnd:
        """Write the finalizing marker of the run of ``frame``, whose task
        returned. A failed or skipped write is logged only.
        ``MarkerMetStoppedCore``: the core of the child stopped; the run
        reports its result, and the child then ends itself. An exception
        that escapes is a defect, as for ``run``."""
        ...


class _Deadline(Enum):
    """Whether the deadline of a run has fired."""

    PENDING = 'pending'
    FIRED = 'fired'


@dataclass(frozen=True, slots=True)
class _NoDeadline:
    """The run of a ``SeatRefusal``: no task code runs, so no deadline."""


@dataclass(frozen=True, slots=True)
class _DeadlineAt:
    """The deadline of a run fires at ``seconds`` on the clock of the table."""

    seconds: float


@dataclass(frozen=True, slots=True)
class _BodyEnded:
    """The steps of the body of the run returned before its deadline fired:
    the run has no deadline left, and its end is what the task returns."""


@dataclass(frozen=True, slots=True)
class _EndPath:
    """The body of the run returned before any stop and before its deadline
    fired (``ThreadRunTable.enter_end_path``): its result is encoded in
    slices. The run has no deadline left. A stop of the parent still ends the
    encode."""


@dataclass(frozen=True, slots=True)
class _EndPathStopped:
    """A stop of the parent for ``cause`` reached the run in its end path.
    The walk stops at its next slice; ``CancelFiredFrame`` goes out after it
    stopped (``ThreadRunTable.walk_stopped``), or with the end of the body."""

    cause: ParentStopCause


@dataclass(frozen=True, slots=True)
class _EndPathStopReported:
    """The walk of a run stopped for ``cause``, and ``CancelFiredFrame`` went
    out."""

    cause: ParentStopCause


@dataclass(frozen=True, slots=True)
class _StoppedByParent:
    """A stop that the parent sent for ``cause`` (an operator cancel, or a
    lost claim) reached the run before its deadline and before its body
    returned: the run has no deadline left, and its end is ``SeatCancelled``
    (or the end of a start that ended the run first)."""

    cause: ParentStopCause


@dataclass(frozen=True, slots=True)
class _Returned:
    """The task of the run returned, and ``end`` is the end of the run;
    ``started`` is the start of its attempt. The run has no deadline left; it
    ends when its seat ends it."""

    end: SeatEnd
    started: AttemptStart


def _start_at_return(returned: ThreadSeatReturn) -> AttemptStart:
    """The start of a run whose task returned ``returned``: the time of its
    start write when it set its row RUNNING, else none. A run that timed out
    keeps the start of its return. Pure."""
    match returned:
        case SetRunning(started_at=started_at) | RunCancelled(started_at=started_at):
            return StartReported(started_at)
        case StoppedBeforeRunning() | CoreStoppedBeforeStart() | DeadlineBeforeStart():
            return StartNotReported()
        case _ as unreachable:
            assert_never(unreachable)


@dataclass(slots=True)
class _ThreadRun:
    """One run in flight. ``state`` turns ``FIRED`` once, and only for a run
    with a deadline, or ``_EndPath`` once, when the body returns first (the
    latch); then ``_BodyEnded`` when the steps of its body return, or
    ``_EndPathStopped`` and ``_EndPathStopReported`` at a stop of the parent in
    the end path; or ``_StoppedByParent`` once, at a stop of the parent that
    came first; then ``_Returned`` once, when its task returns.
    ``cancel`` is the cancel of the run, which its runtime reads."""

    frame: core.SharedRunFrame
    deadline_at: _DeadlineAt | _NoDeadline
    state: (
        _Deadline
        | _BodyEnded
        | _EndPath
        | _EndPathStopped
        | _EndPathStopReported
        | _StoppedByParent
        | _Returned
    )
    cancel: RunCancel


class _TableState(Enum):
    """Whether the deadline thread serves the table."""

    SERVING = 'serving'
    STOPPED = 'stopped'


def _deadline_at(work: ThreadSeatWork, now: float) -> _DeadlineAt | _NoDeadline:
    """The time on the table clock at which the deadline of ``work`` fires."""
    match work:
        case core.ThreadTaskWork(timeout_ms=timeout_ms):
            return _DeadlineAt(now + timeout_ms / 1000.0)
        case core.StoredOptionsRefused():
            return _NoDeadline()
        case _ as unreachable:
            assert_never(unreachable)


def _milliseconds_left(seconds: float) -> int:
    """The time left before a deadline in whole milliseconds, rounded up and
    1 at least: the core's check of the start then never passes before the
    deadline on the clock of the table, which is the monotonic clock that
    the core reads too. Pure."""
    return max(1, math.ceil(seconds * 1000.0))


type _EndAtReturn = (
    ResultEnvelope
    | StoppedBeforeRunning
    | CoreStoppedBeforeStart
    | SeatTimedOut
    | SeatCancelled
)
"""The end of a run at the return of its task, before its finalizing
marker."""


def _end_at_return(run: _ThreadRun, returned: ThreadSeatReturn) -> _EndAtReturn:
    """The end of a run whose task returned ``returned``; it fixes the
    cancel of the run (``RunCancel.fix_end``). ``SeatCancelled`` after an
    operator cancel that reached the run, also when the task returned a
    value; the timeout after a deadline that fired, also when the task
    returned a value; else what the task returned. A second return is a
    defect, and so is a run that did not start for a deadline that has not
    fired."""
    match run.cancel.fix_end(), run.state:
        case EndCancelled(body=body), _StoppedByParent():
            return SeatCancelled(body=body)
        case EndCancelled(), (
            _Deadline()
            | _BodyEnded()
            | _EndPath()
            | _EndPathStopped()
            | _EndPathStopReported()
            | _Returned()
        ):
            raise AssertionError(
                f'run {run.frame.dispatch} ended cancelled with no operator cancel step',
            )
        case EndNotCancelled(), _:
            pass
        case _ as unreachable:
            assert_never(unreachable)
    match run.state, returned:
        case _StoppedByParent(), (StoppedBeforeRunning() | CoreStoppedBeforeStart()) as stopped:
            return stopped
        case _StoppedByParent(), DeadlineBeforeStart():
            # The start did not run before the deadline: the end of a run
            # whose deadline fired before its start.
            return SeatTimedOut()
        case _StoppedByParent(), (SetRunning() | RunCancelled()):
            raise AssertionError(
                f'run {run.frame.dispatch} took an operator cancel and did not end cancelled',
            )
        case _, RunCancelled():
            raise AssertionError(
                f'run {run.frame.dispatch} skipped its body with no operator cancel step',
            )
        case _Deadline.FIRED, _:
            return SeatTimedOut()
        case _Deadline.PENDING, DeadlineBeforeStart():
            raise AssertionError(
                f'run {run.frame.dispatch} did not start before a deadline '
                'that has not fired',
            )
        case _Deadline.PENDING | _BodyEnded(), SetRunning(result=result):
            return result
        case _Deadline.PENDING, StoppedBeforeRunning() | CoreStoppedBeforeStart() as stopped:
            return stopped
        case _BodyEnded(), (
            DeadlineBeforeStart() | StoppedBeforeRunning() | CoreStoppedBeforeStart()
        ):
            raise AssertionError(
                f'run {run.frame.dispatch} ended a body that did not start',
            )
        case _EndPath() | _EndPathStopped() | _EndPathStopReported(), _:
            raise AssertionError(
                f'run {run.frame.dispatch} returned in its end path, before its '
                'steps ended',
            )
        case _Returned(), _:
            raise AssertionError(f'run {run.frame.dispatch} returned twice')
        case _ as unreachable:
            assert_never(unreachable)


def _marker_at_return(
    run: _ThreadRun,
    returned: ThreadSeatReturn,
    end: _EndAtReturn,
    now: float,
) -> MarkerDue | NoMarker:
    """Whether the seat writes the finalizing marker of a run whose task
    returned. ``now`` is on the clock of the table.

    Only a run that set its row RUNNING and returned before its deadline
    writes it, with the bound of the core handle
    (``FINALIZING_MARKER_TIMEOUT_S``). A run that timed out writes none: the
    worker writes its outcome after the read, as at a kill, and its beats
    cover the row until then.
    """
    match end, returned, run.deadline_at:
        case SeatTimedOut() | SeatCancelled(), _, _:
            return NoMarker()
        case (
            ResultEnvelope() | StoppedBeforeRunning() | CoreStoppedBeforeStart(),
            StoppedBeforeRunning() | DeadlineBeforeStart() | CoreStoppedBeforeStart(),
            _,
        ):
            return NoMarker()
        case (
            ResultEnvelope() | StoppedBeforeRunning() | CoreStoppedBeforeStart(),
            RunCancelled(),
            _,
        ):
            raise AssertionError(
                f'run {run.frame.dispatch} skipped its body and did not end cancelled',
            )
        case (
            ResultEnvelope() | StoppedBeforeRunning() | CoreStoppedBeforeStart(),
            SetRunning(),
            _NoDeadline(),
        ):
            return MarkerDue()
        case (
            ResultEnvelope() | StoppedBeforeRunning() | CoreStoppedBeforeStart(),
            SetRunning(),
            _DeadlineAt(seconds=at),
        ) if at > now:
            return MarkerDue()
        case (
            ResultEnvelope() | StoppedBeforeRunning() | CoreStoppedBeforeStart(),
            SetRunning(),
            _DeadlineAt(),
        ):
            return NoMarker()
        case _ as unreachable:
            assert_never(unreachable)


class ThreadRunTable:
    """The runs in flight of a shared thread child, with their deadlines.

    One lock guards the table. The main thread adds each run, the seat
    thread of a run ends it, and the deadline thread fires the deadlines.
    Each frame of a run is queued on ``writer`` while the lock is held, so
    the frames of a run leave in the order of its events. ``clock`` gives
    seconds that never go back. Holds at most ``seats`` runs. Each run
    counts in ``runs`` for the run lease from ``add`` until ``finish``.
    """

    def __init__(
        self,
        seats: int,
        writer: FrameSink,
        clock: Callable[[], float] = time.monotonic,
        *,
        runs: RunCount,
    ) -> None:
        assert seats >= 1, f'a shared thread child has at least one seat, got {seats}'
        self._seats = seats
        self._held = runs
        self._writer = writer
        self._clock = clock
        self._lock = threading.Lock()
        self._changed = threading.Condition(self._lock)
        self._runs: dict[int, _ThreadRun] = {}
        self._state = _TableState.SERVING

    def add(self, frame: core.SharedRunFrame, work: ThreadSeatWork, cancel: RunCancel) -> None:
        """Hold a new run and start its deadline. ``work`` is ``frame.work``;
        ``cancel`` is the cancel of the run, which its seat passes to the
        run.

        A run when every seat is taken, or a dispatch number in use, is a
        parent defect: the process ends with ``BAD_PARENT_FRAME_EXIT_CODE``.
        """
        with self._lock:
            if len(self._runs) >= self._seats:
                _exit_for_defect(
                    f'parent sent run {frame.dispatch} while all {self._seats} '
                    'seats are taken',
                    BAD_PARENT_FRAME_EXIT_CODE,
                )
            if frame.dispatch in self._runs:
                _exit_for_defect(
                    f'parent sent run {frame.dispatch} twice',
                    BAD_PARENT_FRAME_EXIT_CODE,
                )
            self._held.begin_run()
            self._runs[frame.dispatch] = _ThreadRun(
                frame=frame,
                deadline_at=_deadline_at(work, self._clock()),
                state=_Deadline.PENDING,
                cancel=cancel,
            )
            self._changed.notify_all()

    def cancel(self, dispatch: int, task_id: uuid.UUID, cause: ParentStopCause) -> None:
        """The parent stopped run ``dispatch`` for ``cause`` (an operator
        cancel, or a lost claim). A run before its deadline and before its
        body returned takes it (``RunCancel.request_stop``): its deadline no longer applies, and
        ``CancelFiredFrame`` goes out at once when the body may run, or with
        the end when the body did not start. A run in its end path takes it
        too: its progress entry is dropped, the encode stops at its next
        slice, and ``CancelFiredFrame`` goes out after the walk stopped
        (``walk_stopped``). Any other run ignores it: a deadline came first,
        the steps of the body returned, or the child does not run it. Called
        by the main thread."""
        with self._lock:
            run = self._runs.get(dispatch)
            if run is None or run.frame.task_id != task_id:
                logger.debug('The cancel of run %s (task %s) found no such run', dispatch, task_id)
                return
            match run.state:
                case _Deadline.PENDING:
                    pass
                case _EndPath():
                    self._stop_in_end_path(run, cause)
                    self._changed.notify_all()
                    return
                case (
                    _Deadline.FIRED
                    | _BodyEnded()
                    | _EndPathStopped()
                    | _EndPathStopReported()
                    | _StoppedByParent()
                    | _Returned()
                ):
                    logger.debug(
                        'The cancel of run %s (task %s) came at step %s; it is ignored',
                        dispatch,
                        task_id,
                        run.state,
                    )
                    return
                case _ as unreachable:
                    assert_never(unreachable)
            match run.cancel.request_stop(cause):
                case CancelToBody() | CancelAfterBody():
                    run.state = _StoppedByParent(cause=cause)
                    self._writer.send(CancelFiredFrame(dispatch=dispatch, task_id=task_id))
                    logger.info(
                        'Task %s (run %s) was cancelled %s; its thread runs on '
                        'until it returns',
                        task_id,
                        dispatch,
                        parent_stop_by(cause),
                    )
                case CancelKept():
                    run.state = _StoppedByParent(cause=cause)
                    logger.info(
                        'Task %s (run %s) was cancelled before its body started',
                        task_id,
                        dispatch,
                    )
                case CancelEarlierCause() | CancelAfterEnd():
                    logger.debug('The cancel of run %s found an earlier cancel', dispatch)
                case CancelInEndPath():
                    raise AssertionError(
                        f'run {dispatch} is in its end path with a pending state',
                    )
                case _ as unreachable:
                    assert_never(unreachable)
            self._changed.notify_all()

    def _stop_in_end_path(self, run: _ThreadRun, cause: ParentStopCause) -> None:
        """The parent stopped a run in its end path: record the stop and drop
        the progress entry of the run (``FrameWriter.clear_progress``). The walk
        stops at its next slice. ``CancelFiredFrame`` does not go out now: the
        walk may still run, and the report waits for its stop
        (``walk_stopped``). Lock held."""
        match run.cancel.request_stop(cause):
            case CancelInEndPath():
                run.state = _EndPathStopped(cause=cause)
                self._writer.clear_progress(run.frame.dispatch)
                logger.info(
                    'Task %s (run %s) was cancelled %s in its end path; its '
                    'result encode stops at its next slice',
                    run.frame.task_id,
                    run.frame.dispatch,
                    parent_stop_by(cause),
                )
            case (
                CancelToBody()
                | CancelAfterBody()
                | CancelKept()
                | CancelEarlierCause()
                | CancelAfterEnd()
            ):
                raise AssertionError(
                    f'run {run.frame.dispatch} is in its end path, and its cancel is not',
                )
            case _ as unreachable:
                assert_never(unreachable)

    def start_check(self, dispatch: int) -> StartCheck:
        """Whether run ``dispatch`` may still set its row RUNNING, and until
        when. Its seat thread asks right before the update. Fires every
        deadline that is due first, so a deadline that the deadline thread
        has not reached yet counts too.

        ``StartWithin`` gives the time left before the deadline, rounded up
        to a whole millisecond, so the check of the core never passes before
        the deadline of this table; a run with no deadline is
        ``StartAllowed``.
        """
        with self._lock:
            _ = self._fire_due()
            run = self._runs[dispatch]
            match run.state, run.deadline_at:
                case _Deadline.PENDING | _StoppedByParent(), _DeadlineAt(
                    seconds=deadline_at
                ):
                    return StartWithin(
                        milliseconds=_milliseconds_left(deadline_at - self._clock()),
                    )
                case _Deadline.PENDING | _StoppedByParent(), _NoDeadline():
                    return StartAllowed()
                case _Deadline.FIRED, _:
                    return DeadlineBeforeStart()
                case (
                    _BodyEnded()
                    | _EndPath()
                    | _EndPathStopped()
                    | _EndPathStopReported()
                    | _Returned(),
                    _,
                ):
                    raise AssertionError(
                        f'run {dispatch} asked to start after its body ended',
                    )
                case _ as unreachable:
                    assert_never(unreachable)

    def enter_end_path(self, dispatch: int) -> EndPathLatch:
        """The latch of run ``dispatch``, whose body returned: its seat thread
        calls it in the step that the body returned in, under the lock of the
        table, so the deadline thread cannot fire between the return and the
        latch.

        ``Latched``: no deadline and no stop came first. The state turns
        ``_EndPath``; the deadline no longer fires, and a stop of the parent
        still ends the encode. ``AlreadyStopped``: the deadline fired, or a
        stop of the parent came, and its report is queued already. The state
        stays, and the seat does not encode the result. Called at most once
        per run, by its seat thread."""
        with self._lock:
            run = self._runs[dispatch]
            match run.state:
                case _Deadline.PENDING:
                    answer = run.cancel.enter_end_path()
                    match answer:
                        case Latched():
                            run.state = _EndPath()
                        case AlreadyStopped():
                            raise AssertionError(
                                f'run {dispatch} has a pending deadline and a stop '
                                'that its table did not record',
                            )
                        case _ as unreachable:
                            assert_never(unreachable)
                    return answer
                case _Deadline.FIRED:
                    return AlreadyStopped(cause=CancelCause.DEADLINE)
                case _StoppedByParent(cause=cause):
                    return AlreadyStopped(cause=cause)
                case (
                    _BodyEnded()
                    | _EndPath()
                    | _EndPathStopped()
                    | _EndPathStopReported()
                    | _Returned()
                ):
                    raise AssertionError(f'run {dispatch} latched twice')
                case _ as unreachable:
                    assert_never(unreachable)

    def end_path_work(self, dispatch: int, work: int) -> None:
        """Set the progress entry of run ``dispatch``: the work of its encode
        so far. Dropped unless the run is in its end path with no stop: the
        check and the set are one step under the lock of the table, and a stop
        drops the entry under the same lock (``_stop_in_end_path``), so no
        entry follows a stop. Never blocks. Called by its seat thread."""
        with self._lock:
            run = self._runs[dispatch]
            match run.state:
                case _EndPath():
                    self._writer.set_progress(
                        EndProgressFrame(
                            dispatch=dispatch, task_id=run.frame.task_id, work=work,
                        ),
                    )
                case (
                    _Deadline.PENDING
                    | _Deadline.FIRED
                    | _BodyEnded()
                    | _EndPathStopped()
                    | _EndPathStopReported()
                    | _StoppedByParent()
                    | _Returned()
                ):
                    return
                case _ as unreachable:
                    assert_never(unreachable)

    def walk_stopped(self, dispatch: int) -> None:
        """The walk of run ``dispatch`` stopped for the stop that its cancel
        records: queue ``CancelFiredFrame`` now, after the walk stopped, and
        before the end. Called once per run, by its seat thread."""
        with self._lock:
            run = self._runs[dispatch]
            match run.state:
                case _EndPathStopped(cause=cause):
                    self._send_cancel_fired(run)
                    run.state = _EndPathStopReported(cause=cause)
                case (
                    _Deadline.PENDING
                    | _Deadline.FIRED
                    | _BodyEnded()
                    | _EndPath()
                    | _EndPathStopReported()
                    | _StoppedByParent()
                    | _Returned()
                ):
                    raise AssertionError(
                        f'run {dispatch} reported a stopped walk with no stop in its end path',
                    )
                case _ as unreachable:
                    assert_never(unreachable)

    def _send_cancel_fired(self, run: _ThreadRun) -> None:
        """Queue ``CancelFiredFrame`` of ``run``. Lock held."""
        self._writer.send(
            CancelFiredFrame(dispatch=run.frame.dispatch, task_id=run.frame.task_id),
        )

    def body_ended(self, dispatch: int) -> BodyEndOrder:
        """Fix which came first for run ``dispatch``, whose steps returned in
        its attempt span: ``DeadlineFirst`` after a deadline that fired, else
        ``BodyFirst``, and the deadline of the run no longer fires. The end
        of the run at its return follows the same order
        (``_end_at_return``). Fires no deadline that is due: a body that
        ends at or past its deadline before the deadline thread fired it
        keeps what it returned. Called at most once per run, by its seat
        thread, before ``returned``."""
        with self._lock:
            run = self._runs[dispatch]
            match run.state:
                case _Deadline.FIRED:
                    return DeadlineFirst()
                case _Deadline.PENDING:
                    run.state = _BodyEnded()
                    return BodyFirst()
                case _EndPath():
                    run.state = _BodyEnded()
                    return BodyFirst()
                case _EndPathStopped(cause=cause):
                    # The walk ended before it saw the stop: the report comes
                    # before the end that it makes.
                    self._send_cancel_fired(run)
                    run.state = _StoppedByParent(cause=cause)
                    return ParentStopFirst(cause=cause)
                case _EndPathStopReported(cause=cause):
                    run.state = _StoppedByParent(cause=cause)
                    return ParentStopFirst(cause=cause)
                case _StoppedByParent(cause=cause):
                    return ParentStopFirst(cause=cause)
                case _BodyEnded() | _Returned():
                    raise AssertionError(f'run {dispatch} ended its body twice')
                case _ as unreachable:
                    assert_never(unreachable)

    def returned(
        self,
        dispatch: int,
        returned: ThreadSeatReturn,
    ) -> MarkerDue | NoMarker:
        """Fix the end of run ``dispatch``, whose task returned ``returned``
        (``_end_at_return``): the run has no deadline left. Returns whether
        its seat writes the finalizing marker (``_marker_at_return``).
        Called once per run, by its seat thread.

        A task that returned (``SetRunning``, ``StoppedBeforeRunning``)
        fires no deadline: a return at or past a deadline that the deadline
        thread has not fired keeps what the task returned, with no marker.
        A start that the core refused at the deadline (``DeadlineBeforeStart``)
        fires every deadline that is due first: the core can refuse it before
        the deadline thread reached that deadline."""
        with self._lock:
            match returned:
                case DeadlineBeforeStart():
                    _ = self._fire_due()
                case (
                    SetRunning() | StoppedBeforeRunning() | CoreStoppedBeforeStart() | RunCancelled()
                ):
                    pass
                case _ as unreachable:
                    assert_never(unreachable)
            run = self._runs[dispatch]
            end = _end_at_return(run, returned)
            run.state = _Returned(end, _start_at_return(returned))
            self._changed.notify_all()
            return _marker_at_return(run, returned, end, self._clock())

    def marked(self, dispatch: int, marker: MarkerEnd) -> None:
        """Fold the end of the finalizing marker of run ``dispatch`` into the
        end of the run (``end_after_marker``). A marker that met the stopped
        core of the child gives ``CoreStoppedAfterBody``: the writer ends
        the child once the frame of the run is written. Called once per run
        whose marker was due, by its seat thread, between ``returned`` and
        ``finish``."""
        with self._lock:
            run = self._runs[dispatch]
            match run.state:
                case _Returned(end=ResultEnvelope() as result, started=started):
                    run.state = _Returned(end_after_marker(result, marker), started)
                case (
                    _Returned()
                    | _BodyEnded()
                    | _EndPath()
                    | _EndPathStopped()
                    | _EndPathStopReported()
                    | _StoppedByParent()
                    | _Deadline.PENDING
                    | _Deadline.FIRED
                ):
                    raise AssertionError(
                        f'run {dispatch} wrote a marker with no finished body',
                    )
                case _ as unreachable:
                    assert_never(unreachable)

    def finish(self, dispatch: int, rss: RssReading) -> None:
        """End run ``dispatch``, whose task returned, and queue its result
        frame with the end fixed at the return and the marker. Called once
        per run, by its seat thread, after ``returned``."""
        with self._lock:
            run = self._runs.pop(dispatch)
            self._held.end_run()
            match run.state:
                case _Returned(end=end, started=started):
                    pass
                case (
                    _Deadline.PENDING
                    | _Deadline.FIRED
                    | _BodyEnded()
                    | _EndPath()
                    | _EndPathStopped()
                    | _EndPathStopReported()
                    | _StoppedByParent()
                ):
                    raise AssertionError(
                        f'run {dispatch} ended before its task returned',
                    )
                case _ as unreachable:
                    assert_never(unreachable)
            match end:
                case SeatCancelled(body=CancelledBody.NOT_STARTED):
                    # The cancel report comes before every cancelled end.
                    self._writer.send(
                        CancelFiredFrame(dispatch=dispatch, task_id=run.frame.task_id),
                    )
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
                run.frame.task_name,
                SharedResultFrame(
                    dispatch=dispatch,
                    task_id=run.frame.task_id,
                    end=end,
                    started=started,
                    rss=rss,
                ),
            )
            self._changed.notify_all()

    def count(self) -> int:
        """The runs in flight."""
        with self._lock:
            return len(self._runs)

    def serve_deadlines(self) -> None:
        """The body of the deadline thread: fire each deadline at its time,
        until ``stop``. Waits at most ``DEADLINE_WAIT_MAX_S`` between reads."""
        with self._lock:
            while True:
                match self._state:
                    case _TableState.STOPPED:
                        return
                    case _TableState.SERVING:
                        pass
                    case _ as unreachable:
                        assert_never(unreachable)
                self._changed.wait(self._fire_due())

    def _fire_due(self) -> float:
        """Fire every pending deadline at or before now, and return the wait
        until the next one, at most ``DEADLINE_WAIT_MAX_S``. Lock held."""
        now = self._clock()
        wait_s = DEADLINE_WAIT_MAX_S
        for dispatch, run in self._runs.items():
            match run.deadline_at:
                case _NoDeadline():
                    continue
                case _DeadlineAt(seconds=deadline_at):
                    pass
                case _ as unreachable:
                    assert_never(unreachable)
            match run.state:
                case (
                    _Deadline.FIRED
                    | _BodyEnded()
                    | _EndPath()
                    | _EndPathStopped()
                    | _EndPathStopReported()
                    | _StoppedByParent()
                    | _Returned()
                ):
                    continue
                case _Deadline.PENDING if deadline_at <= now:
                    run.state = _Deadline.FIRED
                    _ = run.cancel.request_deadline()
                    self._writer.send(
                        DeadlineFiredFrame(
                            dispatch=dispatch, task_id=run.frame.task_id
                        ),
                    )
                case _Deadline.PENDING:
                    wait_s = min(wait_s, deadline_at - now)
                case _ as unreachable:
                    assert_never(unreachable)
        return wait_s

    def stop(self) -> None:
        """End ``serve_deadlines``."""
        with self._lock:
            self._state = _TableState.STOPPED
            self._changed.notify_all()


@dataclass(frozen=True, slots=True)
class _SeatJob:
    """A run for a seat, with its work narrowed to the thread kind, and its
    cancel."""

    frame: core.SharedRunFrame
    work: ThreadSeatWork
    cancel: RunCancel


@dataclass(frozen=True, slots=True)
class _SeatStop:
    """The seat thread that takes this ends."""


def _start_thread(thread: threading.Thread) -> Result[None, BootFailedFrame]:
    """Start ``thread``. ``Err``: the OS refused it (``ThreadStartRefused``)."""
    try:
        thread.start()
    except RuntimeError as exc:
        return Err(
            boot_failed_frame(ThreadStartRefused(), type(exc).__name__, str(exc)),
        )
    return Ok(None)


class _ThreadEndPath:
    """The end path of one run of a ``ThreadRunTable`` (``EndPath``). Every
    call runs on the seat thread of the run."""

    def __init__(self, table: ThreadRunTable, dispatch: int, cancel: RunCancel) -> None:
        self._table = table
        self._dispatch = dispatch
        self._cancel = cancel

    def latch(self) -> EndPathLatch:
        return self._table.enter_end_path(self._dispatch)

    def stop(self) -> EndPathStop:
        return stop_of(self._cancel.parent_stop())

    def report_work(self, work: int) -> None:
        self._table.end_path_work(self._dispatch, work)

    def walk_stopped(self, cause: ParentStopCause) -> None:
        self._table.walk_stopped(self._dispatch)


class ThreadSeats:
    """``seats`` threads. Each takes the next run, runs it with ``program``,
    and ends it in ``table``. A free thread takes the next run at once.

    An exception that escapes ``program.run`` is a defect: the process ends
    with ``CHILD_DEFECT_EXIT_CODE``.
    """

    def __init__(
        self,
        seats: int,
        table: ThreadRunTable,
        program: ThreadSeatProgram,
        read_rss: Callable[[], RssReading],
    ) -> None:
        self._table = table
        self._program = program
        self._read_rss = read_rss
        self._jobs: queue.SimpleQueue[_SeatJob | _SeatStop] = queue.SimpleQueue()
        self._threads = tuple(
            threading.Thread(
                target=self._serve,
                name=f'horsies-seat-{index}',
                daemon=True,
            )
            for index in range(seats)
        )

    def start(self) -> Result[None, BootFailedFrame]:
        """Start every seat thread. ``Err``: the OS refused one
        (``ThreadStartRefused``); the threads already started stay idle."""
        for thread in self._threads:
            match _start_thread(thread):
                case Ok():
                    pass
                case Err() as refused:
                    return refused
        return Ok(None)

    def give(self, frame: core.SharedRunFrame, work: ThreadSeatWork, cancel: RunCancel) -> None:
        """Hand a run to the next free seat thread. Never blocks."""
        self._jobs.put(_SeatJob(frame, work, cancel))

    def stop(self, timeout_s: float) -> None:
        """End every seat thread. Waits at most ``timeout_s`` for each."""
        for _ in self._threads:
            self._jobs.put(_SeatStop())
        for thread in self._threads:
            thread.join(timeout_s)

    def _serve(self) -> None:
        while True:
            match self._jobs.get():
                case _SeatStop():
                    return
                case _SeatJob(frame=frame, work=work, cancel=cancel):
                    self._run(frame, work, cancel)
                    # The seat waits for the next job without the last one.
                    del frame, work, cancel
                case _ as unreachable:
                    assert_never(unreachable)

    def _run(self, frame: core.SharedRunFrame, work: ThreadSeatWork, cancel: RunCancel) -> None:
        """Run one task, fix its end at its return, write its finalizing
        marker when one is due and fold its end into the end of the run,
        then end the run."""
        returned = self._run_or_exit(frame, work, cancel)
        match self._table.returned(frame.dispatch, returned):
            case NoMarker():
                pass
            case MarkerDue():
                self._table.marked(frame.dispatch, self._mark_or_exit(frame))
            case _ as unreachable:
                assert_never(unreachable)
        self._table.finish(frame.dispatch, self._read_rss())

    def _run_or_exit(
        self,
        frame: core.SharedRunFrame,
        work: ThreadSeatWork,
        cancel: RunCancel,
    ) -> ThreadSeatReturn:
        try:
            return self._program.run(
                frame,
                work,
                functools.partial(self._table.start_check, frame.dispatch),
                functools.partial(self._table.body_ended, frame.dispatch),
                cancel,
                _ThreadEndPath(self._table, frame.dispatch, cancel),
            )
        except BaseException as exc:
            _exit_for_defect(
                f'task {frame.task_id} escaped the seat runner: '
                f'{type(exc).__name__}: {exc}',
                CHILD_DEFECT_EXIT_CODE,
            )

    def _mark_or_exit(self, frame: core.SharedRunFrame) -> MarkerEnd:
        try:
            return self._program.mark_finalizing(frame)
        except BaseException as exc:
            _exit_for_defect(
                f'the finalizing marker of task {frame.task_id} escaped the '
                f'seat runner: {type(exc).__name__}: {exc}',
                CHILD_DEFECT_EXIT_CODE,
            )


def _seat_work_of(frame: core.SharedRunFrame) -> ThreadSeatWork:
    """The work of a run for a thread seat. The task work of a shared async
    child is a parent defect: the process ends with
    ``BAD_PARENT_FRAME_EXIT_CODE``."""
    match frame.work:
        case core.ThreadTaskWork() | core.StoredOptionsRefused() as work:
            return work
        case core.AsyncTaskWork():
            _exit_for_defect(
                f'parent sent run {frame.dispatch} of a shared async child to '
                'a shared thread child',
                BAD_PARENT_FRAME_EXIT_CODE,
            )
        case _ as unreachable:
            assert_never(unreachable)


class RunTaker(Protocol):
    """Where ``serve_runs`` hands each run: ``ThreadSeats``. Never blocks."""

    def give(
        self, frame: core.SharedRunFrame, work: ThreadSeatWork, cancel: RunCancel
    ) -> None: ...


def serve_runs(
    inbox: ParentFrameInbox,
    table: ThreadRunTable,
    seats: RunTaker,
) -> None:
    """Take frames from ``inbox`` until the stop frame. Returns then.

    A run frame starts its deadline in ``table`` and goes to a seat, with a
    new cancel. A cancel frame goes to its run in ``table``
    (``ThreadRunTable.cancel``). A stop frame while runs are in flight, a
    frame of an isolated child, or a run with the work of a shared async
    child is a parent defect: the process ends with
    ``BAD_PARENT_FRAME_EXIT_CODE``.
    """
    while True:
        match inbox.get():
            case core.SharedRunFrame() as frame:
                work = _seat_work_of(frame)
                cancel = RunCancel()
                table.add(frame, work, cancel)
                seats.give(frame, work, cancel)
                # The loop waits for the next frame without the last run.
                del frame, work, cancel
            case core.CancelRunFrame(target=target, cause=cause):
                match target:
                    case core.SharedCancelTarget(dispatch=dispatch, task_id=task_id):
                        table.cancel(dispatch, task_id, parent_stop_cause(cause))
                    case core.IsolatedCancelTarget():
                        _exit_for_defect(
                            'parent sent the cancel of an isolated run to a shared thread child',
                            BAD_PARENT_FRAME_EXIT_CODE,
                        )
                    case _ as unreachable:
                        assert_never(unreachable)
            case core.StopFrame():
                in_flight = table.count()
                if in_flight:
                    _exit_for_defect(
                        f'parent sent a stop frame while {in_flight} runs are '
                        'in flight',
                        BAD_PARENT_FRAME_EXIT_CODE,
                    )
                return
            case core.RunFrame():
                _exit_for_defect(
                    'parent sent an isolated run frame to a shared thread child',
                    BAD_PARENT_FRAME_EXIT_CODE,
                )
            case _ as unreachable:
                assert_never(unreachable)


def _start_or_fail_boot(
    sock: socket.socket,
    start: Callable[[], Result[None, BootFailedFrame]],
) -> None:
    match start():
        case Ok():
            pass
        case Err(failed):
            fail_boot(sock, failed)


def serve_thread(
    sock: socket.socket,
    init: core.InitFrame,
    work: ParentFrameInbox,
    task_loop: TaskLoop,
    seats: int,
    program: ThreadSeatProgram,
    runs: RunCount,
) -> NoReturn:
    """Run a shared thread child from its threads to its exit.

    The sync boot ran (``child_main.boot_app``): the app is imported, the
    start hooks ran, and the core handle of the child is built. ``task_loop``
    is not created: a thread child runs no ``async def`` task. The writer
    thread, the deadline thread and the ``seats`` seat threads start first;
    a refused thread fails the boot (``ThreadStartRefused``). After the stop
    frame the threads end, each bounded by ``THREAD_STOP_WAIT_S``, the writer
    drains, bounded by ``WRITER_CLOSE_TIMEOUT_S``, and ``exit_after_stop``
    ends the process. ``init`` is not read again. The runs in flight of the
    run table count in ``runs`` for the run lease.
    """
    _ = init
    writer = FrameWriter(
        functools.partial(write_child_frame, sock),
        capacity=FRAMES_PER_SEAT * seats + 1,
    )
    table = ThreadRunTable(seats, writer, runs=runs)
    deadlines = threading.Thread(
        target=table.serve_deadlines,
        name='horsies-child-deadlines',
        daemon=True,
    )
    seat_threads = ThreadSeats(seats, table, program, _read_rss)
    _start_or_fail_boot(sock, writer.start)
    _start_or_fail_boot(sock, functools.partial(_start_thread, deadlines))
    _start_or_fail_boot(sock, seat_threads.start)
    gc.collect()
    writer.send(ReadyFrame(pid=os.getpid(), rss=_read_rss()))
    serve_runs(work, table, seat_threads)
    table.stop()
    deadlines.join(THREAD_STOP_WAIT_S)
    seat_threads.stop(THREAD_STOP_WAIT_S)
    writer.close(WRITER_CLOSE_TIMEOUT_S)
    exit_after_stop(task_loop.close())
