"""The end path of a run in a shared child: the encode of its result, after
its body returned, in slices.

A shared async child encodes on its event loop, and a shared thread child on
its seat thread. Either way the encode runs in slices (``END_SLICE_VALUES``
credits, ``END_SLICE_BYTES`` bytes), and the thread is given back between two
slices: the event loop turns, or another thread takes the GIL. So the encode
of a large result delays the deadline of another run, and its report, by one
slice at most, one codec call, or the read of the entries of one container.

The rules of the end path, for the shared child kinds and for an isolated
child (``IsolatedEndPath``; it encodes on its main thread, as a shared thread
child does):

- The latch. When the body returns, the run asks its seat for the latch
  (``EndPath.latch``), in the step that the body returned in. ``Latched``: the
  deadline of the run no longer applies, and the result is encoded. An
  operator cancel or a lost claim still ends the encode, at its next slice.
  ``AlreadyStopped``: the deadline, an operator cancel or a lost claim came
  first, and its report is queued already; nothing is encoded, and the run
  takes the path of that stop.
- The progress. While the encode works, the seat reports its work to the
  parent at most once per ``END_PROGRESS_INTERVAL_S``, and only when the work
  grew (``EndProgressFrame``). The parent keeps a run whose end path moves.
  A seat sends none before the latch answered ``Latched``, none after a stop
  reached the encode, and none after a later frame of the run
  (``FrameWriter``).
- The stop. A stop that the parent sent ends the encode at its next slice.

Encodes with no walk in slices (an error outcome, a declared type with no
encode plan) take the latch too, and then run in one step.
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable, Generator
from dataclasses import dataclass
from typing import Any, Protocol, assert_never

from horsies.core.codec.encode_plan import END_SLICE_VALUES
from horsies.core.codec.excluded_spans import NO_EXCLUDED_SPANS, ExcludedSpans
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Result
from horsies.core.worker.child_frames import END_PROGRESS_INTERVAL_S
from horsies.core.worker.child_runner import (
    NoOnePassWalk,
    OnePassWalk,
    WalkEnded,
    WalkYielded,
    advance_one_pass_walk,
    encoded_body_end,
    open_one_pass_walk,
    stopped_end_path_result,
)
from horsies.core.worker.run_cancel import (
    AlreadyStopped,
    EndPathLatch,
    Latched,
    NoParentStop,
    ParentStopCause,
    RunCancel,
)
from horsies.core.worker.run_return import BodyInterrupted, EncodedResult


@dataclass(frozen=True, slots=True)
class NotStopped:
    """No operator cancel and no lost claim reached the end path."""


@dataclass(frozen=True, slots=True)
class StopRequested:
    """The parent stopped the run for ``cause`` while its result is encoded."""

    cause: ParentStopCause


type EndPathStop = NotStopped | StopRequested


class EndPath(Protocol):
    """What the encode of a result asks of the seat that runs it. One object
    per run."""

    def latch(self) -> EndPathLatch:
        """The latch at the return of the body (``RunCancel.enter_end_path``),
        and the seat's own step for it. Call it once, in the step that the body
        returned in."""
        ...

    def stop(self) -> EndPathStop:
        """Whether the parent stopped the run since the latch."""
        ...

    def report_work(self, work: int) -> None:
        """Set the progress entry of the run: its work so far. Never blocks.
        The seat drops the call after a stop reached the encode."""
        ...

    def walk_stopped(self, cause: ParentStopCause) -> None:
        """The walk ended because of the stop of ``cause``. A shared thread
        child reports the cancel now (``CancelFiredFrame``): its run reports no
        cancel before the walk stopped. A shared async child reported it when
        the stop came, and does nothing."""
        ...


@dataclass(frozen=True, slots=True)
class NoEndPath:
    """The caller gave no end path: the run uses ``CancelOnlyEndPath``."""


class CancelOnlyEndPath:
    """An end path that reads the cancel of the run and reports nothing: for a
    caller that runs no seat loop (a test of the run steps)."""

    def __init__(self, cancel: RunCancel) -> None:
        self._cancel = cancel

    def latch(self) -> EndPathLatch:
        """``RunCancel.enter_end_path``."""
        return self._cancel.enter_end_path()

    def stop(self) -> EndPathStop:
        """The stop that the cancel of the run holds."""
        return stop_of(self._cancel.parent_stop())

    def report_work(self, work: int) -> None:
        """Drops the work: nobody reads it."""

    def walk_stopped(self, cause: ParentStopCause) -> None:
        """Nobody reports the cancel."""


class IsolatedEndPath(CancelOnlyEndPath):
    """The end path of an isolated child: the latch and the work go to the
    parent through ``RunCancel.end_report``. The first report is the latch,
    sent before the encode starts: the parent then holds no deadline for the
    run, and keeps it while the work grows."""

    def __init__(self, cancel: RunCancel) -> None:
        super().__init__(cancel)
        self._report = cancel.end_report

    def latch(self) -> EndPathLatch:
        """``RunCancel.enter_end_path``; on ``Latched``, the first report."""
        answer = super().latch()
        match answer:
            case Latched():
                self._report.latched()
            case AlreadyStopped():
                pass
            case _ as unreachable:
                assert_never(unreachable)
        return answer

    def report_work(self, work: int) -> None:
        """Send the work of the encode so far to the parent."""
        self._report.work(work)


def end_path_of(cancel: RunCancel, given: EndPath | NoEndPath) -> EndPath:
    """``given``, or ``CancelOnlyEndPath`` of ``cancel`` when none was given.
    Pure."""
    match given:
        case NoEndPath():
            return CancelOnlyEndPath(cancel)
        case _:
            return given


@dataclass(slots=True)
class _Progress:
    """The progress rule of one end path: a report once the interval passed
    since the last one (since the latch for the first), and only with more
    work than the last."""

    last_at: float
    last_work: int

    def offer(self, work: int, now: float, end_path: EndPath) -> None:
        """Report ``work`` through ``end_path`` when the rule allows it."""
        if now - self.last_at < END_PROGRESS_INTERVAL_S or work <= self.last_work:
            return
        end_path.report_work(work)
        self.last_at = now
        self.last_work = work


def _walk_slices(
    walk: OnePassWalk,
    end_path: EndPath,
    clock: Callable[[], float],
) -> Generator[None, None, EncodedResult]:
    """Run ``walk`` to its end: one slice, then a ``yield`` for the caller to
    give the thread back, until the walk ends or a stop reaches it. Returns
    the result of the walk, or the result that stands for a stopped one.
    An exception of the walk or of a codec propagates, after what the walk
    still holds is dropped.

    What the walk still holds when it ends, stops or raises is dropped in
    slices too."""
    progress = _Progress(last_at=clock(), last_work=0)
    while True:
        match end_path.stop():
            case StopRequested(cause=cause):
                while not walk.run.release(END_SLICE_VALUES):
                    yield
                end_path.walk_stopped(cause)
                return stopped_end_path_result(walk.task_name, cause)
            case NotStopped():
                pass
            case _ as unreachable:
                assert_never(unreachable)
        try:
            advanced = advance_one_pass_walk(walk)
        except BaseException:
            while not walk.run.release(END_SLICE_VALUES):
                yield
            raise
        match advanced:
            case WalkEnded(result=result):
                while not walk.run.release(END_SLICE_VALUES):
                    yield
                return result
            case WalkYielded(work=work):
                progress.offer(work, clock(), end_path)
            case _ as unreachable:
                assert_never(unreachable)
        yield


def _opened(
    task_name: str,
    task: Any,
    out: Result[Any, TaskError],
    spans: ExcludedSpans,
    end_path: EndPath,
) -> OnePassWalk | EncodedResult | NoOnePassWalk:
    """The walk to run, or the result that stands in for it. The latch is
    asked first, for every outcome: ``EncodedResult`` when it answered
    ``AlreadyStopped`` (nothing is encoded, no walk is opened). After
    ``Latched``, ``NoOnePassWalk`` when the outcome has no walk in slices: the
    caller encodes it whole, with the deadline already off."""
    match end_path.latch():
        case AlreadyStopped(cause=cause):
            return stopped_end_path_result(task_name, cause)
        case Latched():
            pass
        case _ as unreachable:
            assert_never(unreachable)
    return open_one_pass_walk(task_name, task, out, spans)


async def encoded_body_end_in_slices(
    task_name: str,
    task: Any,
    out: Result[Any, TaskError],
    spans: ExcludedSpans,
    end_path: EndPath,
    clock: Callable[[], float],
) -> EncodedResult | BodyInterrupted:
    """``encoded_body_end`` for a run on a shared async seat: the encode of
    an ok value of a type with an encode plan runs in slices, with one turn of
    the event loop between two slices. ``clock`` is the clock of the loop
    (``loop.time``). The latch is asked in the step that called this, before
    the first turn."""
    opened = _opened(task_name, task, out, spans, end_path)
    match opened:
        case NoOnePassWalk():
            return encoded_body_end(task_name, task, out, spans)
        case EncodedResult():
            return opened
        case OnePassWalk():
            pass
        case _ as unreachable:
            assert_never(unreachable)
    slices = _walk_slices(opened, end_path, clock)
    while True:
        try:
            next(slices)
        except StopIteration as ended:
            result: EncodedResult = ended.value
            return result
        await asyncio.sleep(0)


def encoded_body_end_in_thread_slices(
    task_name: str,
    task: Any,
    out: Result[Any, TaskError],
    end_path: EndPath,
    clock: Callable[[], float] = time.monotonic,
) -> EncodedResult | BodyInterrupted:
    """``encoded_body_end`` for a run on a shared thread seat: the encode runs
    in slices on the seat thread, which gives the GIL to the other threads of
    the child between two slices (``time.sleep(0)``). A thread child watches
    no event loop, so no span brackets the walk."""
    opened = _opened(task_name, task, out, NO_EXCLUDED_SPANS, end_path)
    match opened:
        case NoOnePassWalk():
            return encoded_body_end(task_name, task, out)
        case EncodedResult():
            return opened
        case OnePassWalk():
            pass
        case _ as unreachable:
            assert_never(unreachable)
    slices = _walk_slices(opened, end_path, clock)
    while True:
        try:
            next(slices)
        except StopIteration as ended:
            result: EncodedResult = ended.value
            return result
        time.sleep(0)


def stop_of(parent_stop: ParentStopCause | NoParentStop) -> EndPathStop:
    """``StopRequested`` for a stop that the parent sent, else ``NotStopped``.
    Pure."""
    match parent_stop:
        case NoParentStop():
            return NotStopped()
        case cause:
            return StopRequested(cause=cause)
