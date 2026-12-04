"""The frames of a worker child and of the preload process, on the core frame
codec at version 6 (``horsies._core``).

The parent frames come from the core as its classes: ``core.InitFrame``,
``core.RunFrame``, ``core.SharedRunFrame``, ``core.CancelRunFrame``,
``core.RunLeaseFrame``, ``core.EventsFrame`` and ``core.StopFrame``
(``core.FrameReader``,
``core.decode_parent_frame``). The init frame keeps the database URL and the
connection settings in the core; the child builds its core handle from it
(``CoreChildHandle.from_init``). A task child takes no ``core.EventsFrame``:
only a handler child does. A ``core.CancelRunFrame`` names a run that an
operator cancelled (``run_cancel``); a handler child ignores it. A
``core.RunLeaseFrame`` renews the run lease of the runs of a task child
(``run_lease``); a handler child refuses it. The trace
carrier of a run frame reads with ``run_trace_of``.

The frames that a child sends are the frozen values of this module. Child
code builds and matches them; ``encode_child_frame`` and
``encode_preload_frame`` turn each into its core class and its bytes. Every
text is cut to its bound by the core class.

This module holds no state. ``encode_child_frame`` and
``encode_preload_frame`` call the core codec, which starts nothing.
"""

from __future__ import annotations

import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from types import MappingProxyType
from typing import Final, Literal, assert_never

from horsies import _core as core
from horsies.core.models.boot_failure import (
    AppLoadFailed,
    ChildPoolSetupFailed,
    ReportedBootCause,
    ResourceShortage,
    TaskLoopCreateFailed,
    ThreadStartRefused,
    cut_text,
    describe_boot_cause,
)
from horsies.core.worker.run_return import (
    CancelledBody,
    CoreStoppedAfterBody,
    CoreStoppedBeforeStart,
    ResultEnvelope,
    StopReason,
    StoppedBeforeRunning,
)
from horsies.core.worker.stored_timeout import (
    CancelGraceInvalid,
    OptionsUnreadable,
    TimeoutRefusal,
    TimeoutValueInvalid,
)

PROTOCOL_NUMBERS: Final = core.protocol_numbers()
"""The protocol version, the exit codes and the bounds of the core codec."""

MAX_LEFTOVER_TASK_NAMES: Final = PROTOCOL_NUMBERS.max_leftover_task_names
"""A report of left work names ``min(count, MAX_LEFTOVER_TASK_NAMES)``
tasks."""

MAX_BODY_BYTES: Final = PROTOCOL_NUMBERS.max_body_bytes
"""The largest body of a frame, in bytes: the largest result envelope.
PostgreSQL cannot store a field of 1 GiB or more, so a larger result could
never be saved."""

END_PROGRESS_INTERVAL_S: Final = PROTOCOL_NUMBERS.end_progress_interval_ms / 1000.0
"""The least time between two ``EndProgressFrame`` frames of one run, in
seconds."""

MAX_LEFTOVER_NAME_CHARS: Final = 200
"""The longest task name of a report of left work (the core cuts the
same); the child cuts it for its own log lines too."""

MAX_BLOCKED_WHERE_CHARS: Final = 500
"""The longest source line of a report of a blocked loop (the core cuts the
same); the child cuts it for its own log lines too."""

MAX_BOOT_ERROR_NAME_CHARS: Final = 200
"""The longest exception name of a boot failure frame (the core cuts the
same)."""

MAX_BOOT_DETAIL_CHARS: Final = 2000
"""The longest exception text of a boot failure frame (the core cuts the
same)."""

MAX_EVENT_HANDLERS: Final = PROTOCOL_NUMBERS.max_event_handlers
"""The most event handlers of one handler child, and so the most counts of
one ``HandlerStatsFrame``."""

MAX_HANDLER_NAME_CHARS: Final = PROTOCOL_NUMBERS.max_handler_name_chars
"""The most characters of the name of an event handler. A name has one
character or more; the core refuses another name, never cuts it."""

type ParentFrame = (
    core.InitFrame
    | core.RunFrame
    | core.SharedRunFrame
    | core.CancelRunFrame
    | core.RunLeaseFrame
    | core.EventsFrame
    | core.StopFrame
)
"""A frame from the worker parent."""

type WorkFrame = core.RunFrame | core.SharedRunFrame | core.CancelRunFrame | core.StopFrame
"""The parent frames of a task child after the init frame."""

type ThreadSeatWork = core.ThreadTaskWork | core.StoredOptionsRefused
"""The work of a run on a seat of a shared thread child."""


@dataclass(frozen=True, slots=True)
class StoredTraceCarrier:
    """The trace carrier that the send stored on the task row: the keys and
    the values that the propagator of the sender wrote. The child extracts
    it with the propagator of the app."""

    carrier: Mapping[str, str]


@dataclass(frozen=True, slots=True)
class NoTraceCarrier:
    """The task row has no trace carrier: the send carried none."""


type TaskTrace = StoredTraceCarrier | NoTraceCarrier
"""The trace carrier of a run."""


def run_trace_of(trace: core.StoredTraceCarrier | Literal['NO_CARRIER']) -> TaskTrace:
    """The trace carrier of a run frame (``core.RunFrame.trace``,
    ``core.SharedRunFrame.trace``), frozen. Pure."""
    match trace:
        case 'NO_CARRIER':
            return NoTraceCarrier()
        case core.StoredTraceCarrier(carrier=carrier):
            return StoredTraceCarrier(carrier=MappingProxyType(dict(carrier)))
        case _ as unreachable:
            assert_never(unreachable)


def stored_refusal_of(refused: core.StoredOptionsRefused) -> TimeoutRefusal:
    """The refusal of the stored options that a run frame carries. Pure."""
    match refused.kind:
        case 'OPTIONS_UNREADABLE':
            return OptionsUnreadable(reason=refused.reason)
        case 'TIMEOUT_VALUE_INVALID':
            return TimeoutValueInvalid(reason=refused.reason)
        case 'CANCEL_GRACE_INVALID':
            return CancelGraceInvalid(reason=refused.reason)
        case _ as unreachable:
            assert_never(unreachable)


@dataclass(frozen=True, slots=True)
class RssMb:
    """The child's resident set size."""

    value: float


@dataclass(frozen=True, slots=True)
class RssUnreadable:
    """The child could not read its resident set size."""


type RssReading = RssMb | RssUnreadable


@dataclass(frozen=True, slots=True)
class StartReported:
    """The run set its row RUNNING: ``started_at`` is the time that its start
    write returned (an aware ``datetime``)."""

    started_at: datetime


@dataclass(frozen=True, slots=True)
class StartNotReported:
    """The run has no start to report: it stopped before running, or its
    deadline cancelled it during the start write."""


type AttemptStart = StartReported | StartNotReported
"""The start of the attempt that a frame ends. A result envelope comes after
the start write; a stop before running has no start."""


@dataclass(frozen=True, slots=True)
class ReadyFrame:
    """Boot finished, the child can take a task. The core adds the protocol
    version."""

    pid: int
    rss: RssReading


@dataclass(frozen=True, slots=True)
class BootFailedFrame:
    """In place of the ready frame: the boot failed.

    The child exits after this frame. ``cause`` decides how the parent
    retries. ``error_name`` and ``detail`` are the type and the text of the
    exception, at most ``MAX_BOOT_ERROR_NAME_CHARS`` and
    ``MAX_BOOT_DETAIL_CHARS`` characters. Build it with ``boot_failed_frame``,
    which cuts them to those bounds.
    """

    cause: ReportedBootCause
    error_name: str
    detail: str

    def describe(self) -> str:
        """Subject and cause, for the log line of the child."""
        return f'{describe_boot_cause(self.cause)}: {self.error_name}: {self.detail}'


def boot_failed_frame(
    cause: ReportedBootCause,
    error_name: str,
    detail: str,
) -> BootFailedFrame:
    """Build a boot failure frame. Each text becomes valid UTF-8, cut to its
    bound. Pure."""
    return BootFailedFrame(
        cause=cause,
        error_name=cut_text(error_name, MAX_BOOT_ERROR_NAME_CHARS),
        detail=cut_text(detail, MAX_BOOT_DETAIL_CHARS),
    )


@dataclass(frozen=True, slots=True)
class NoTaskLoop:
    """After the task, the child has no task loop: its app has no
    ``async def`` task."""


@dataclass(frozen=True, slots=True)
class LoopHoldsNoTask:
    """After the task, the child's task loop holds no task that is not done."""


@dataclass(frozen=True, slots=True)
class LoopHoldsTasks:
    """At the report, ``count`` asyncio tasks that are not done are on the
    child's task loop: work that a task started and did not await.

    ``names`` holds the coroutine ``__qualname__`` of
    ``min(count, MAX_LEFTOVER_TASK_NAMES)`` of those tasks, sorted.
    """

    count: int
    names: tuple[str, ...]

    def names_text(self) -> str:
        """The names, and how many tasks they leave out, for a log line."""
        named = ', '.join(self.names)
        left_out = self.count - len(self.names)
        match left_out:
            case 0:
                return named
            case _:
                return f'{named}, and {left_out} more'


type TaskLoopReport = NoTaskLoop | LoopHoldsNoTask | LoopHoldsTasks

type NoLeftWork = NoTaskLoop | LoopHoldsNoTask
"""After the task, no asyncio task that it started is on a task loop of the
child: the child has no loop, or its loop holds no task."""

type RunEnd = (
    ResultEnvelope | StoppedBeforeRunning | CoreStoppedBeforeStart | CoreStoppedAfterBody
)
"""How a run ended: its result envelope, or a stop before its start. A
start that the stopped core of the child refused (``CoreStoppedBeforeStart``)
goes out as ``OWNERSHIP_UNCONFIRMED``; a body that finished before the
finalizing marker met the stopped core (``CoreStoppedAfterBody``) goes out
with its result. In both cases the child ends itself once its frame is
written, and the frame says so (``isolated_child_after_frame``), so the worker
sends it no other run. An isolated child ends itself after a start that was
refused for good (``START_REFUSED``) too."""


@dataclass(frozen=True, slots=True)
class ResultFrame:
    """An isolated task ended and left no work on a task loop. ``started``
    is the start of its attempt."""

    task_id: uuid.UUID
    end: RunEnd
    started: AttemptStart
    rss: RssReading
    task_loop: NoLeftWork


@dataclass(frozen=True, slots=True)
class SeatTimedOut:
    """The deadline of the task fired. Anything the task returned is
    dropped: the outcome is the timeout."""


@dataclass(frozen=True, slots=True)
class SeatCancelled:
    """An operator cancel reached the run before it ended, and the run has
    ended. What the body returned is dropped: the cancel statement recorded
    the attempt as ``CANCELLED``. The frame reports the start."""

    body: CancelledBody


type SeatEnd = RunEnd | SeatTimedOut | SeatCancelled
"""How a run of a shared child ended."""


@dataclass(frozen=True, slots=True)
class SharedResultFrame:
    """The task of run ``dispatch`` has ended, and its seat is free. ``rss``
    is the RSS of the child after it; ``started`` is the start of its
    attempt."""

    dispatch: int
    task_id: uuid.UUID
    end: SeatEnd
    started: AttemptStart
    rss: RssReading


@dataclass(frozen=True, slots=True)
class DeadlineFiredFrame:
    """The deadline of run ``dispatch`` fired. A shared async child cancelled
    its task; a shared thread child reports it, since a thread cannot be
    cancelled."""

    dispatch: int
    task_id: uuid.UUID


@dataclass(frozen=True, slots=True)
class SecondCancelFrame:
    """The cancel grace of run ``dispatch`` ran out while it was alive: the
    child cancels its task and its marked work again."""

    dispatch: int
    task_id: uuid.UUID


@dataclass(frozen=True, slots=True)
class CancelFiredFrame:
    """A shared child applied the operator cancel of run ``dispatch``: it
    gave the cancel to the task, or it does not start the body. Sent once
    per run, before the ``SharedResultFrame`` with ``SeatCancelled``."""

    dispatch: int
    task_id: uuid.UUID


@dataclass(frozen=True, slots=True)
class EndProgressFrame:
    """The body of run ``dispatch`` returned before its deadline, and the encode
    of its result still works. ``work`` is the work of that encode so far
    (``EncodeRun.work``), from 0 to ``END_WORK_BOUND``: the values that it
    begun, the bytes that it wrote and the bytes that its codecs read back.
    The child sends it after its latch answered ``Latched``, at most once per
    ``END_PROGRESS_INTERVAL_S``, and only with a larger ``work`` than the
    frame before it; it sends none once a stop reached the encode."""

    dispatch: int
    task_id: uuid.UUID
    work: int


@dataclass(frozen=True, slots=True)
class IsolatedEndPathFrame:
    """The body of the isolated run ``task_id`` returned before any stop, and
    the encode of its result works. ``work`` is the work of that encode so far,
    as in ``EndProgressFrame``. The child sends the first frame at its latch
    (``Latched``), before the encode starts, with ``work`` 0: the deadline of
    the run no longer applies. It sends each later frame at most once per
    ``END_PROGRESS_INTERVAL_S``, and only with a larger ``work`` than the
    frame before it; it sends none once a stop reached the encode."""

    task_id: uuid.UUID
    work: int


@dataclass(frozen=True, slots=True)
class RunCancelledFrame:
    """An isolated run that an operator cancelled has ended, in place of
    ``ResultFrame``. ``task_loop`` holds the work that the body left on the
    task loop, if any: the child does not wait for it, and the parent
    replaces the child. The start write returned, so the run started at
    ``started_at``."""

    task_id: uuid.UUID
    body: CancelledBody
    started_at: datetime
    rss: RssReading
    task_loop: TaskLoopReport


@dataclass(frozen=True, slots=True)
class RunStuckFrame:
    """Run ``dispatch`` did not stop after its second cancel and its cancel
    rounds: ``tasks`` asyncio tasks and ``executor_items`` executor items of
    the run are alive; ``names`` holds ``min(tasks,
    MAX_LEFTOVER_TASK_NAMES)`` task names."""

    dispatch: int
    task_id: uuid.UUID
    tasks: int
    executor_items: int
    names: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class LeftoverCancelFrame:
    """The body of run ``dispatch`` returned before its deadline, and its
    marked work was alive one cancel grace later: the child cancels that
    work. ``returned`` is what the body returned, the end of the run; the
    body ran, so the run started at ``started_at``."""

    dispatch: int
    task_id: uuid.UUID
    returned: ResultEnvelope
    started_at: datetime


@dataclass(frozen=True, slots=True)
class LeftoverStuckFrame:
    """The work that run ``dispatch`` left after its return did not stop
    after its cancel rounds. ``returned`` is the end of the run; the body
    ran, so the run started at ``started_at``."""

    dispatch: int
    task_id: uuid.UUID
    tasks: int
    executor_items: int
    names: tuple[str, ...]
    returned: ResultEnvelope
    started_at: datetime


@dataclass(frozen=True, slots=True)
class BodyReturnedFrame:
    """The body of an isolated task returned, and work it started is still on
    the task loop. ``returned`` is the end of the run; the child reports the
    end of that work next. The body ran, so the run started at
    ``started_at``."""

    task_id: uuid.UUID
    returned: ResultEnvelope
    started_at: datetime
    left: LoopHoldsTasks


class LeftWorkEnd(Enum):
    """How the work that an isolated task left on the task loop ended."""

    IN_GRACE = 'IN_GRACE'
    """It ended on its own within the grace after the return."""

    CANCELLED = 'CANCELLED'
    """It ended after the child cancelled it."""


@dataclass(frozen=True, slots=True)
class LeftWorkEndedFrame:
    """The work that an isolated task left has ended."""

    task_id: uuid.UUID
    end: LeftWorkEnd
    rss: RssReading


@dataclass(frozen=True, slots=True)
class LeftWorkStuckFrame:
    """The work that an isolated task left did not stop after the cancel
    rounds; the parent kills the child."""

    task_id: uuid.UUID
    still: LoopHoldsTasks


@dataclass(frozen=True, slots=True)
class BlockingRun:
    """The run whose task held the blocked loop."""

    dispatch: int
    task_id: uuid.UUID


@dataclass(frozen=True, slots=True)
class CulpritUnknown:
    """No single run holds the blocked loop: none, or more than one, ran at
    the last turn."""


type LoopCulprit = BlockingRun | CulpritUnknown


@dataclass(frozen=True, slots=True)
class LoopBlockedFrame:
    """The event loop of a shared async child has not turned for
    ``blocked_ms``. ``where`` is the source line of the blocking frame; the
    core cuts it to its bound. The parent kills the child at once: no task
    of a blocked loop can move."""

    culprit: LoopCulprit
    blocked_ms: int
    where: str


@dataclass(frozen=True, slots=True)
class HandlerCounts:
    """The counts of one event handler since its child started: ``errors``
    events for which it failed, ``dropped`` events that its full queue
    dropped. ``handler`` is its name, 1 to ``MAX_HANDLER_NAME_CHARS``
    characters."""

    handler: str
    errors: int
    dropped: int


@dataclass(frozen=True, slots=True)
class SpanReadCounts:
    """The spans of attempts of workflow tasks that the worker ended, which
    the handler child made with no workflow node since it started:
    ``read_failed`` when the node read ran and failed, ``not_read`` when it
    did not run (the queue of the reader was full, or the child stopped
    first)."""

    read_failed: int
    not_read: int


NO_SPAN_READS: Final = SpanReadCounts(read_failed=0, not_read=0)
"""The span read counts of a child that makes no span of an attempt that
the worker ended."""


@dataclass(frozen=True, slots=True)
class HandlerStatsFrame:
    """The counts of each event handler of a handler child, each name once,
    at most ``MAX_EVENT_HANDLERS``, the counts of its span reads, and the RSS
    of the child. Each frame holds the totals since the child started."""

    handlers: tuple[HandlerCounts, ...]
    span_reads: SpanReadCounts
    rss: RssReading


type ChildFrame = (
    ReadyFrame
    | BootFailedFrame
    | ResultFrame
    | BodyReturnedFrame
    | LeftWorkEndedFrame
    | LeftWorkStuckFrame
    | SharedResultFrame
    | DeadlineFiredFrame
    | SecondCancelFrame
    | CancelFiredFrame
    | RunCancelledFrame
    | RunStuckFrame
    | LeftoverCancelFrame
    | LeftoverStuckFrame
    | EndProgressFrame
    | IsolatedEndPathFrame
    | LoopBlockedFrame
    | HandlerStatsFrame
)
"""A frame from a child to the worker parent."""


@dataclass(frozen=True, slots=True)
class PreloadReadyFrame:
    """Imports are done, so forks can start."""

    pid: int


@dataclass(frozen=True, slots=True)
class ChildForkedFrame:
    """The child exists, and it has left the preload process."""

    pid: int


@dataclass(frozen=True, slots=True)
class ForkFailedFrame:
    """This fork failed. The preload process stays up."""

    reason: str


@dataclass(frozen=True, slots=True)
class PreloadRefusedFrame:
    """The preload process cannot fork safely, and it exits."""

    reason: str


type PreloadFrame = PreloadReadyFrame | ChildForkedFrame | ForkFailedFrame | PreloadRefusedFrame
"""A frame from the preload process to the worker parent."""


def _rss(rss: RssReading) -> float | Literal['UNREADABLE']:
    match rss:
        case RssMb(value=value):
            return value
        case RssUnreadable():
            return 'UNREADABLE'
        case _ as unreachable:
            assert_never(unreachable)


def _cause(
    cause: ReportedBootCause,
) -> (
    core.ResourceShortage
    | Literal[
        'APP_LOAD_FAILED',
        'CHILD_POOL_SETUP_FAILED',
        'TASK_LOOP_CREATE_FAILED',
        'THREAD_START_REFUSED',
    ]
):
    match cause:
        case AppLoadFailed():
            return 'APP_LOAD_FAILED'
        case ChildPoolSetupFailed():
            return 'CHILD_POOL_SETUP_FAILED'
        case TaskLoopCreateFailed():
            return 'TASK_LOOP_CREATE_FAILED'
        case ThreadStartRefused():
            return 'THREAD_START_REFUSED'
        case ResourceShortage(errno=shortage_errno):
            return core.ResourceShortage(errno=shortage_errno.value)
        case _ as unreachable:
            assert_never(unreachable)


def _started_at(started: AttemptStart) -> datetime | Literal['NOT_REPORTED']:
    match started:
        case StartReported(started_at=started_at):
            return started_at
        case StartNotReported():
            return 'NOT_REPORTED'
        case _ as unreachable:
            assert_never(unreachable)


def _left(held: LoopHoldsTasks) -> core.LoopHoldsTasks:
    return core.LoopHoldsTasks(count=held.count, names=list(held.names))


def _task_loop(task_loop: NoLeftWork) -> Literal['NO_TASK_LOOP', 'LOOP_HOLDS_NO_TASK']:
    match task_loop:
        case NoTaskLoop():
            return 'NO_TASK_LOOP'
        case LoopHoldsNoTask():
            return 'LOOP_HOLDS_NO_TASK'
        case _ as unreachable:
            assert_never(unreachable)


def _cancelled_loop(
    task_loop: TaskLoopReport,
) -> core.LoopHoldsTasks | Literal['NO_TASK_LOOP', 'LOOP_HOLDS_NO_TASK']:
    match task_loop:
        case NoTaskLoop() | LoopHoldsNoTask():
            return _task_loop(task_loop)
        case LoopHoldsTasks():
            return _left(task_loop)
        case _ as unreachable:
            assert_never(unreachable)


def _cancelled_body(body: CancelledBody) -> Literal['RAN', 'NOT_STARTED']:
    match body:
        case CancelledBody.RAN:
            return 'RAN'
        case CancelledBody.NOT_STARTED:
            return 'NOT_STARTED'
        case _ as unreachable:
            assert_never(unreachable)


def _returned(returned: ResultEnvelope) -> core.TaskResult:
    return core.TaskResult(envelope=returned.text)


def _run_end(end: RunEnd) -> core.TaskResult | core.StoppedBeforeRunning:
    match end:
        case ResultEnvelope():
            return _returned(end)
        case StoppedBeforeRunning(reason=reason):
            return core.StoppedBeforeRunning(reason=reason)
        case CoreStoppedBeforeStart():
            return core.StoppedBeforeRunning(reason='OWNERSHIP_UNCONFIRMED')
        case CoreStoppedAfterBody(result=result):
            return _returned(result)
        case _ as unreachable:
            assert_never(unreachable)


def isolated_child_after_frame(end: RunEnd) -> Literal['SERVES_ON', 'ENDS_ITSELF']:
    """What an isolated child does once the result frame that reports
    ``end`` is written. It ends itself
    (``child_main.end_isolated_child_after_frame``) after:

    - a run that met the stopped core of the child
      (``CoreStoppedBeforeStart``, ``CoreStoppedAfterBody``);
    - a start that was refused for good (``StoppedBeforeRunning`` with
      ``START_REFUSED``).

    The worker then sends it no other run and waits for its exit. Every
    other end serves on. Pure."""
    match end:
        case CoreStoppedBeforeStart() | CoreStoppedAfterBody():
            return 'ENDS_ITSELF'
        case StoppedBeforeRunning(reason=reason):
            return _isolated_after_stop(reason)
        case ResultEnvelope():
            return 'SERVES_ON'
        case _ as unreachable:
            assert_never(unreachable)


def _isolated_after_stop(reason: StopReason) -> Literal['SERVES_ON', 'ENDS_ITSELF']:
    match reason:
        case 'START_REFUSED':
            return 'ENDS_ITSELF'
        case (
            'CLAIM_LOST'
            | 'OWNERSHIP_UNCONFIRMED'
            | 'WORKFLOW_STOPPED'
            | 'TASK_EXPIRED'
            | 'NODE_NOT_LINKED'
            | 'ORPHAN_CANCELLED'
        ):
            return 'SERVES_ON'
        case _ as unreachable:
            assert_never(unreachable)


def shared_child_after_frame(end: SeatEnd) -> Literal['SERVES_ON', 'ENDS_ITSELF']:
    """What a shared child does once the result frame that reports ``end``
    is written. A run that met the stopped core of the child
    (``CoreStoppedBeforeStart``, ``CoreStoppedAfterBody``) ends the child
    (``child_main.end_shared_child_after_frame``); the worker then sends it
    no other run and waits for its exit. Every other end serves on,
    ``START_REFUSED`` included: the seat is free and the other seats keep
    running. Pure."""
    match end:
        case CoreStoppedBeforeStart() | CoreStoppedAfterBody():
            return 'ENDS_ITSELF'
        case ResultEnvelope() | StoppedBeforeRunning() | SeatTimedOut() | SeatCancelled():
            return 'SERVES_ON'
        case _ as unreachable:
            assert_never(unreachable)


def _seat_end(
    end: SeatEnd,
) -> core.TaskResult | core.StoppedBeforeRunning | core.SeatCancelled | Literal['TIMED_OUT']:
    match end:
        case (
            ResultEnvelope()
            | StoppedBeforeRunning()
            | CoreStoppedBeforeStart()
            | CoreStoppedAfterBody()
        ):
            return _run_end(end)
        case SeatTimedOut():
            return 'TIMED_OUT'
        case SeatCancelled(body=body):
            return core.SeatCancelled(body=_cancelled_body(body))
        case _ as unreachable:
            assert_never(unreachable)


def _stuck(tasks: int, executor_items: int, names: tuple[str, ...]) -> core.StuckWork:
    return core.StuckWork(tasks=tasks, executor_items=executor_items, names=list(names))


def _culprit(culprit: LoopCulprit) -> core.BlockingRun | Literal['UNKNOWN']:
    match culprit:
        case BlockingRun(dispatch=dispatch, task_id=task_id):
            return core.BlockingRun(dispatch=dispatch, task_id=task_id)
        case CulpritUnknown():
            return 'UNKNOWN'
        case _ as unreachable:
            assert_never(unreachable)


type CoreChildFrame = (
    core.ReadyFrame
    | core.BootFailedFrame
    | core.ResultFrame
    | core.BodyReturnedFrame
    | core.LeftWorkEndedFrame
    | core.LeftWorkStuckFrame
    | core.SharedResultFrame
    | core.DeadlineFiredFrame
    | core.SecondCancelFrame
    | core.CancelFiredFrame
    | core.RunCancelledFrame
    | core.RunStuckFrame
    | core.LeftoverCancelFrame
    | core.LeftoverStuckFrame
    | core.EndProgressFrame
    | core.IsolatedEndPathFrame
    | core.LoopBlockedFrame
    | core.HandlerStatsFrame
)


def core_child_frame(frame: ChildFrame) -> CoreChildFrame:
    """The core class of a child frame. A value outside its bound (a pid of
    0, a report whose names do not match its count, a start that does not
    fit the end of its run, a handler name that is empty, over its bound or
    counted twice) is a defect of the child: the core class raises
    ``ValueError``."""
    match frame:
        case ReadyFrame(pid=pid, rss=rss):
            return core.ReadyFrame(pid=pid, rss_mb=_rss(rss))
        case BootFailedFrame(cause=cause, error_name=error_name, detail=detail):
            return core.BootFailedFrame(
                cause=_cause(cause), error_name=error_name, detail=detail,
            )
        case ResultFrame(
            task_id=task_id, end=end, started=started, rss=rss, task_loop=task_loop,
        ):
            return core.ResultFrame(
                task_id=task_id,
                end=_run_end(end),
                started_at=_started_at(started),
                rss_mb=_rss(rss),
                task_loop=_task_loop(task_loop),
                child=isolated_child_after_frame(end),
            )
        case BodyReturnedFrame(
            task_id=task_id, returned=returned, started_at=started_at, left=left,
        ):
            return core.BodyReturnedFrame(
                task_id=task_id,
                returned=_returned(returned),
                started_at=started_at,
                left=_left(left),
            )
        case LeftWorkEndedFrame(task_id=task_id, end=end, rss=rss):
            return core.LeftWorkEndedFrame(task_id=task_id, end=end.value, rss_mb=_rss(rss))
        case LeftWorkStuckFrame(task_id=task_id, still=still):
            return core.LeftWorkStuckFrame(task_id=task_id, still=_left(still))
        case SharedResultFrame(
            dispatch=dispatch, task_id=task_id, end=end, started=started, rss=rss,
        ):
            return core.SharedResultFrame(
                dispatch=dispatch,
                task_id=task_id,
                end=_seat_end(end),
                started_at=_started_at(started),
                rss_mb=_rss(rss),
                child=shared_child_after_frame(end),
            )
        case DeadlineFiredFrame(dispatch=dispatch, task_id=task_id):
            return core.DeadlineFiredFrame(dispatch=dispatch, task_id=task_id)
        case EndProgressFrame(dispatch=dispatch, task_id=task_id, work=work):
            return core.EndProgressFrame(dispatch=dispatch, task_id=task_id, work=work)
        case IsolatedEndPathFrame(task_id=task_id, work=work):
            return core.IsolatedEndPathFrame(task_id=task_id, work=work)
        case SecondCancelFrame(dispatch=dispatch, task_id=task_id):
            return core.SecondCancelFrame(dispatch=dispatch, task_id=task_id)
        case CancelFiredFrame(dispatch=dispatch, task_id=task_id):
            return core.CancelFiredFrame(dispatch=dispatch, task_id=task_id)
        case RunCancelledFrame(
            task_id=task_id, body=body, started_at=started_at, rss=rss, task_loop=task_loop,
        ):
            return core.RunCancelledFrame(
                task_id=task_id,
                body=_cancelled_body(body),
                started_at=started_at,
                rss_mb=_rss(rss),
                task_loop=_cancelled_loop(task_loop),
                child='SERVES_ON',
            )
        case RunStuckFrame(
            dispatch=dispatch,
            task_id=task_id,
            tasks=tasks,
            executor_items=executor_items,
            names=names,
        ):
            return core.RunStuckFrame(
                dispatch=dispatch,
                task_id=task_id,
                work=_stuck(tasks, executor_items, names),
            )
        case LeftoverCancelFrame(
            dispatch=dispatch, task_id=task_id, returned=returned, started_at=started_at,
        ):
            return core.LeftoverCancelFrame(
                dispatch=dispatch,
                task_id=task_id,
                returned=_returned(returned),
                started_at=started_at,
            )
        case LeftoverStuckFrame(
            dispatch=dispatch,
            task_id=task_id,
            tasks=tasks,
            executor_items=executor_items,
            names=names,
            returned=returned,
            started_at=started_at,
        ):
            return core.LeftoverStuckFrame(
                dispatch=dispatch,
                task_id=task_id,
                work=_stuck(tasks, executor_items, names),
                returned=_returned(returned),
                started_at=started_at,
            )
        case LoopBlockedFrame(culprit=culprit, blocked_ms=blocked_ms, where=where):
            return core.LoopBlockedFrame(
                culprit=_culprit(culprit), blocked_ms=blocked_ms, location=where,
            )
        case HandlerStatsFrame(handlers=handlers, span_reads=span_reads, rss=rss):
            return core.HandlerStatsFrame(
                handlers=[
                    core.HandlerCounts(
                        handler=counts.handler,
                        errors=counts.errors,
                        dropped=counts.dropped,
                    )
                    for counts in handlers
                ],
                span_read_failed=span_reads.read_failed,
                span_not_read=span_reads.not_read,
                rss_mb=_rss(rss),
            )
        case _ as unreachable:
            assert_never(unreachable)


def encode_child_frame(frame: ChildFrame) -> bytes | core.FrameTooLarge:
    """The bytes of a child frame, or ``FrameTooLarge`` when its metadata or
    its body is over a bound of the header (nothing is encoded then). A
    value outside its bound raises ``ValueError`` (``core_child_frame``)."""
    return core.encode_child_frame(core_child_frame(frame))


def encode_preload_frame(frame: PreloadFrame) -> bytes:
    """The bytes of a preload frame. A pid of 0 raises ``ValueError``."""
    match frame:
        case PreloadReadyFrame(pid=pid):
            return core.encode_preload_frame(core.PreloadReadyFrame(pid=pid))
        case ChildForkedFrame(pid=pid):
            return core.encode_preload_frame(core.ChildForkedFrame(pid=pid))
        case ForkFailedFrame(reason=reason):
            return core.encode_preload_frame(core.ForkFailedFrame(reason=reason))
        case PreloadRefusedFrame(reason=reason):
            return core.encode_preload_frame(core.PreloadRefusedFrame(reason=reason))
        case _ as unreachable:
            assert_never(unreachable)
