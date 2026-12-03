"""The seat loop and the frame writer of a shared async child, in process.

The seat loop runs on a real event loop here, fed through the real
``ParentFrameInbox`` (also from another thread). A recording writer stands in
for the socket, and a scripted ``StartedSeats`` for the task runner. The
frames are version-2 frames, as the core decodes them.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import contextvars
import functools
import gc
import json
import logging
import socket
import struct
import threading
import time
import tracemalloc
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Final, Literal, NoReturn, assert_never

import pytest

from horsies import _core as core
from horsies.core.codec.excluded_spans import ExcludedSpans
from horsies.core.models.tasks import MIN_CANCEL_GRACE_MS, MIN_TASK_TIMEOUT_MS
from horsies.core.telemetry.attempt_span import (
    BodyEndOrder,
    BodyFirst,
    DeadlineFirst,
    ParentStopFirst,
)
from horsies.core.types.result import Ok, Result
from horsies.core.worker import child_main, loop_watchdog, run_mark, shared_child
from horsies.core.worker.loop_watchdog import LoopWatchdog
from horsies.core.worker.child_main import end_shared_child_after_frame
from horsies.core.worker.child_inbox import ParentFrameInbox
from horsies.core.worker.child_frames import (
    BootFailedFrame,
    CancelFiredFrame,
    ChildFrame,
    MAX_LEFTOVER_TASK_NAMES,
    DeadlineFiredFrame,
    EndProgressFrame,
    LeftoverCancelFrame,
    LeftoverStuckFrame,
    ReadyFrame,
    RssMb,
    RssReading,
    RunStuckFrame,
    SeatCancelled,
    SeatTimedOut,
    SharedResultFrame,
    StartNotReported,
    StartReported,
    encode_child_frame,
)
from horsies import CancelCause, CancelNotRequested, CancelRequested, RunCancelState
from horsies.core.worker.child_runner import CHILD_HOOK_FAILURE_EXIT_CODE
from horsies.core.worker.end_path import EndPath, NoEndPath
from horsies.core.worker.run_cancel import RunCancel, SkipTheBody, StartTheBody
from horsies.core.worker.run_return import (
    CancelledBody,
    CoreStoppedAfterBody,
    MarkerDone,
    MarkerEnd,
    MarkerMetStoppedCore,
    ResultEnvelope,
    RunCancelled,
)
from horsies.core.worker.shared_child import (
    FRAMES_PER_CHILD,
    FRAMES_PER_SEAT,
    FrameWithResult,
    FrameWriter,
    SeatLoop,
    SeatReturn,
    StoppedBeforeRunning,
    bounded_result_frame,
)
from tests.fixtures.core_frames import (
    async_work,
    init_frame,
    isolated_cancel_frame,
    refusal,
    references_of_a_frame_nobody_else_holds,
    references_to,
    run_frame,
    shared_async_kind,
    shared_cancel_frame,
    shared_run_frame,
    stop_frame,
)
from tests.fixtures.run_count import CountedRuns
from tests.fixtures.run_return import STARTED_AT, set_running, text_of_envelope

EXECUTOR_THREADS = 4
"""The size of the default executor of a test child."""

SIZED_EXECUTOR_THREADS = 3
"""A default executor size below the calls that one test run holds."""


def _kind(seats: int, executor_threads: int) -> core.SharedAsyncChildKind:
    """The shared async child kind of an init frame, as the core decodes it."""
    kind = init_frame(
        child_kind=shared_async_kind(seats=seats, executor_threads=executor_threads),
    ).child_kind
    assert isinstance(kind, core.SharedAsyncChildKind), kind
    return kind

pytestmark = [pytest.mark.unit]

REFUSAL_WORK = refusal('value_invalid', 'y')
"""The work of a run whose stored timeout the worker refused."""

RUN_TIMEOUT_S = 10.0


class _Exited(BaseException):
    """Raised by the patched exit, as the real one ends the process."""

    def __init__(self, message: str, code: int) -> None:
        super().__init__(message)
        self.code = code


@pytest.fixture
def exits(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, int]]:
    seen: list[tuple[str, int]] = []

    def record(message: str, exit_code: int) -> NoReturn:
        seen.append((message, exit_code))
        raise _Exited(message, exit_code)

    monkeypatch.setattr(shared_child, '_exit_for_defect', record)
    return seen


class _RecordingWriter:
    """Records frames in order, as the writer thread would write them."""

    def __init__(self) -> None:
        self.frames: list[ChildFrame] = []

    def send(self, frame: ChildFrame) -> None:
        self.frames.append(frame)

    def send_result(self, task_name: str, frame: FrameWithResult) -> None:
        self.frames.append(frame)

    def set_progress(self, frame: EndProgressFrame) -> None:
        _ = frame

    def clear_progress(self, dispatch: int) -> None:
        _ = dispatch


class _ScriptedSeats:
    """Each run awaits the behavior registered for its task name, and sets
    its row RUNNING, but a task named in ``not_running``, which stops with
    ``CLAIM_LOST``, and a task named in ``refused``, whose start is refused
    for good: it stops with ``START_REFUSED``. A run whose behavior returned records the order that
    ``body_end`` gives then, as the attempt span reads it when the steps
    return. Each marker is recorded with its run, then awaits ``marker``
    when one is set, and ends with ``marker_end``."""

    def __init__(self, behaviors: dict[str, Callable[[], Any]]) -> None:
        self._behaviors = behaviors
        self.started: list[int] = []
        self.not_running: set[str] = set()
        self.refused: set[str] = set()
        self.orders: dict[int, BodyEndOrder] = {}
        self.markers: list[int] = []
        self.marker: Callable[[], Any] | None = None
        self.marker_end: MarkerEnd = MarkerDone()
        self.starts: dict[str, Callable[[], Any]] = {}
        self.cancel_states: dict[int, RunCancelState] = {}

    async def run(
        self,
        frame: core.SharedRunFrame,
        body_end: Callable[[], BodyEndOrder],
        cancel: RunCancel,
        spans: ExcludedSpans,
        end_path: EndPath | NoEndPath,
    ) -> SeatReturn:
        """A task named in ``starts`` awaits that start write first. The
        body begins with ``cancel`` as the real runner does, and a cancel
        that leaves the body after an operator cancel is mapped, as
        ``await_task_call_in_worker`` maps it."""
        self.started.append(frame.dispatch)
        if frame.task_name in self.starts:
            await self.starts[frame.task_name]()
        if frame.task_name in self.refused:
            return StoppedBeforeRunning('START_REFUSED')
        if frame.task_name in self.not_running:
            _ = await self._behaviors[frame.task_name]()
            return StoppedBeforeRunning('CLAIM_LOST')
        match cancel.begin_body():
            case SkipTheBody():
                return RunCancelled(body=CancelledBody.NOT_STARTED, started_at=STARTED_AT)
            case StartTheBody():
                pass
        try:
            value = await self._behaviors[frame.task_name]()
        except asyncio.CancelledError:
            if not cancel.parent_requested():
                raise
            value = 'cancelled'
        cancel.end_body()
        self.cancel_states[frame.dispatch] = cancel.cell.state()
        self.orders[frame.dispatch] = body_end()
        return set_running(ResultEnvelope(str(value)))

    async def mark_finalizing(self, frame: core.SharedRunFrame) -> MarkerEnd:
        self.markers.append(frame.dispatch)
        if self.marker is not None:
            await self.marker()
        return self.marker_end


def _task_id(dispatch: int) -> uuid.UUID:
    return uuid.UUID(int=dispatch)


def _frame(
    dispatch: int,
    task_name: str,
    timeout_ms: int = 60_000,
    grace_ms: int = 1000,
    work: dict[str, object] | None = None,
) -> core.SharedRunFrame:
    return shared_run_frame(
        dispatch=dispatch,
        task_id=_task_id(dispatch),
        task_name=task_name,
        work=work if work is not None else async_work(timeout_ms, grace_ms),
        orphan_self_heal=True,
    )


def _rss() -> RssReading:
    return RssMb(10.0)


class _Harness:
    """A seat loop with a recording writer and scripted seats. ``serve``
    builds the seat loop on the running loop and marks the runs, as
    ``_live`` does."""

    def __init__(self, seats: int, started: _ScriptedSeats) -> None:
        self.seats = seats
        self.writer = _RecordingWriter()
        self.started = started
        self.runs = CountedRuns()
        self.built: list[SeatLoop] = []

    async def serve(self, inbox: ParentFrameInbox) -> None:
        seat_loop = SeatLoop(self.seats, EXECUTOR_THREADS, self.writer, _rss, self.runs)  # type: ignore[arg-type]
        seat_loop.install_marks()
        self.built.append(seat_loop)
        await seat_loop.serve(inbox, self.started)


def _seat_loop(
    seats: int,
    behaviors: dict[str, Callable[[], Any]],
) -> tuple[_Harness, _RecordingWriter, _ScriptedSeats]:
    harness = _Harness(seats, _ScriptedSeats(behaviors))
    return harness, harness.writer, harness.started


async def _until(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + RUN_TIMEOUT_S
    while not condition():
        assert time.monotonic() < deadline, 'condition not met in time'
        await asyncio.sleep(0.001)


def _results(writer: _RecordingWriter) -> list[SharedResultFrame]:
    return [frame for frame in writer.frames if isinstance(frame, SharedResultFrame)]


_HEADER: Final = struct.Struct('>IQ')
"""The frame header: the metadata bytes, then the body bytes."""


def _wire_meta(frame: SharedResultFrame) -> dict[str, object]:
    """The metadata of ``frame`` as the core encodes it for the worker."""
    encoded = encode_child_frame(frame)
    assert isinstance(encoded, bytes), encoded
    meta_bytes, _body_bytes = _HEADER.unpack_from(encoded)
    meta: dict[str, object] = json.loads(
        encoded[_HEADER.size : _HEADER.size + meta_bytes],
    )
    return meta


class TestSeats:
    def test_every_seat_runs_at_once(self) -> None:
        release = asyncio.Event()

        async def hold() -> int:
            await release.wait()
            return 1

        seat_loop, writer, started = _seat_loop(3, {'hold': hold})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            for dispatch in (1, 2, 3):
                inbox.put(_frame(dispatch, 'hold'))
            await _until(lambda: len(started.started) == 3)
            assert _results(writer) == []
            release.set()
            await _until(lambda: len(_results(writer)) == 3)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert sorted(frame.dispatch for frame in _results(writer)) == [1, 2, 3]
        assert all(
            frame.end == ResultEnvelope('1')
            for frame in _results(writer)
        )

    def test_a_run_counts_for_the_run_lease_until_its_end_is_queued(self) -> None:
        """The run counts from the take of its frame until its end is
        queued: an idle child holds no run, so the lease does not apply to
        it."""
        release = asyncio.Event()

        async def hold() -> int:
            await release.wait()
            return 1

        seat_loop, writer, started = _seat_loop(1, {'hold': hold})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            inbox.put(_frame(1, 'hold'))
            await _until(lambda: len(started.started) == 1)
            assert seat_loop.runs.held == 1
            release.set()
            await _until(lambda: len(_results(writer)) == 1)
            assert seat_loop.runs.held == 0
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())

    def test_a_frame_from_another_thread_wakes_the_loop(self) -> None:
        async def quick() -> int:
            return 7

        seat_loop, writer, _started = _seat_loop(1, {'quick': quick})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            await asyncio.sleep(0.01)
            putter = threading.Thread(target=inbox.put, args=(_frame(1, 'quick'),))
            putter.start()
            await _until(lambda: len(_results(writer)) == 1)
            putter.join()
            threading.Thread(target=inbox.put, args=(stop_frame(),)).start()
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())

    def test_a_free_seat_takes_the_next_run_while_others_still_run(self) -> None:
        """A seat is free as soon as its task ends; the others keep running."""
        release_long = asyncio.Event()

        async def long() -> int:
            await release_long.wait()
            return 1

        async def short() -> int:
            return 2

        seat_loop, writer, started = _seat_loop(2, {'long': long, 'short': short})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            inbox.put(_frame(1, 'long'))
            inbox.put(_frame(2, 'short'))
            await _until(lambda: len(_results(writer)) == 1)
            inbox.put(_frame(3, 'short'))
            await _until(lambda: len(_results(writer)) == 2)
            assert [frame.dispatch for frame in _results(writer)] == [2, 3]
            release_long.set()
            await _until(lambda: len(_results(writer)) == 3)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert started.started == [1, 2, 3]

    def test_a_seat_whose_start_is_refused_ends_with_start_refused_and_the_child_serves_on(
        self,
        exits: list[tuple[str, int]],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The refused seat reports ``START_REFUSED`` with no start, and the
        frame says that the child serves on. A run on another seat of the same
        child keeps running and reports its own result. The child does not
        exit."""
        release = asyncio.Event()

        async def hold() -> int:
            await release.wait()
            return 1

        async def never_runs() -> int:
            return 0

        seat_loop, writer, started = _seat_loop(2, {'hold': hold, 'refused': never_runs})
        started.refused = {'refused'}
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            inbox.put(_frame(1, 'hold'))
            inbox.put(_frame(2, 'refused'))
            await _until(lambda: len(_results(writer)) == 1)
            assert _results(writer)[0].dispatch == 2
            assert _results(writer)[0].end == StoppedBeforeRunning('START_REFUSED')
            assert _results(writer)[0].started == StartNotReported()
            release.set()
            await _until(lambda: len(_results(writer)) == 2)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert _results(writer)[1].dispatch == 1
        assert _results(writer)[1].end == ResultEnvelope('1')
        assert exits == []

        refused_frame = _results(writer)[0]
        assert _wire_meta(refused_frame)['child'] == 'serves_on'

        def no_exit(code: int) -> NoReturn:
            raise AssertionError(f'the child exited with {code}')

        monkeypatch.setattr(child_main.os, '_exit', no_exit)
        end_shared_child_after_frame(refused_frame.end, refused_frame.task_id)


class TestDeadline:
    def test_the_deadline_cancels_the_task_and_reports_the_timeout(self) -> None:
        cancelled = asyncio.Event()

        async def hang() -> int:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise
            return 0

        seat_loop, writer, _started = _seat_loop(2, {'hang': hang})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            inbox.put(_frame(1, 'hang', timeout_ms=DEADLINE_MS))
            await _until(lambda: len(_results(writer)) == 1)
            assert cancelled.is_set()
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert writer.frames == [
            DeadlineFiredFrame(dispatch=1, task_id=_task_id(1)),
            SharedResultFrame(
                dispatch=1,
                task_id=_task_id(1),
                end=SeatTimedOut(),
                # The cancel left the coroutine of the run: it returned no
                # start.
                started=StartNotReported(),
                rss=RssMb(10.0),
            ),
        ]

    def test_a_value_after_the_deadline_is_still_the_timeout(self) -> None:
        """The steps return a value after the deadline fired: the run ends
        with the timeout, and the order that the attempt span reads is
        ``DeadlineFirst``, so the span has the timeout too."""

        async def swallow_cancel() -> str:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await asyncio.sleep(0.02)
            return 'late value'

        seat_loop, writer, started = _seat_loop(1, {'swallow': swallow_cancel})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            inbox.put(_frame(1, 'swallow', timeout_ms=DEADLINE_MS))
            await _until(lambda: len(_results(writer)) == 1)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert _results(writer)[0].end == SeatTimedOut()
        assert started.orders == {1: DeadlineFirst()}

    def test_steps_that_return_before_the_deadline_are_body_first(self) -> None:
        """The steps return before the deadline: the run ends with what they
        returned, and the order that the attempt span reads is
        ``BodyFirst``; a deadline that comes later changes neither."""

        async def quick() -> int:
            return 4

        seat_loop, writer, started = _seat_loop(1, {'quick': quick})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            inbox.put(_frame(1, 'quick', timeout_ms=DEADLINE_MS))
            await _until(lambda: len(_results(writer)) == 1)
            await asyncio.sleep(DEADLINE_MS / 1000 + 0.1)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert _results(writer)[0].end == ResultEnvelope('4')
        assert started.orders == {1: BodyFirst()}

    def test_the_deadline_of_one_task_leaves_its_neighbours_running(self) -> None:
        release = asyncio.Event()

        async def hang() -> int:
            await asyncio.Event().wait()
            return 0

        async def hold() -> int:
            await release.wait()
            return 5

        seat_loop, writer, _started = _seat_loop(2, {'hang': hang, 'hold': hold})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            inbox.put(_frame(1, 'hang', timeout_ms=DEADLINE_MS))
            inbox.put(_frame(2, 'hold'))
            await _until(lambda: len(_results(writer)) == 1)
            release.set()
            await _until(lambda: len(_results(writer)) == 2)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        ends = {frame.dispatch: frame.end for frame in _results(writer)}
        assert ends == {
            1: SeatTimedOut(),
            2: ResultEnvelope('5'),
        }

    def test_a_task_that_ended_before_its_deadline_keeps_its_result(self) -> None:
        async def quick() -> int:
            return 3

        seat_loop, writer, _started = _seat_loop(1, {'quick': quick})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            inbox.put(_frame(1, 'quick', timeout_ms=DEADLINE_MS))
            await _until(lambda: len(_results(writer)) == 1)
            # Past the deadline: a timer left armed would report it.
            await asyncio.sleep(DEADLINE_MS / 1000 + 0.2)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert writer.frames == [
            SharedResultFrame(
                dispatch=1,
                task_id=_task_id(1),
                end=ResultEnvelope('3'),
                started=StartReported(STARTED_AT),
                rss=RssMb(10.0),
            ),
        ]

    def test_a_refusal_runs_with_no_deadline(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        """A refusal runs no task code: its seat holds no timer, and it ends
        with its result, never with the timeout. ``exits`` keeps a defect exit
        in the test process when the check fails."""
        release = asyncio.Event()

        async def refuse() -> str:
            await release.wait()
            return 'refused'

        seat_loop, writer, _started = _seat_loop(1, {'refuse': refuse})
        inbox = ParentFrameInbox()
        refusal = _frame(1, 'refuse', work=REFUSAL_WORK)

        async def scenario() -> None:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            inbox.put(refusal)
            await _until(
                lambda: bool(seat_loop.built) and 1 in seat_loop.built[0]._seats,
            )
            seat = seat_loop.built[0]._seats[1]
            assert seat.stop is shared_child._Stop.NO_DEADLINE
            assert seat.timer == shared_child._NoTimer()
            release.set()
            await _until(lambda: len(_results(writer)) == 1)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert exits == []
        assert writer.frames == [
            SharedResultFrame(
                dispatch=1,
                task_id=_task_id(1),
                end=ResultEnvelope('refused'),
                started=StartReported(STARTED_AT),
                rss=RssMb(10.0),
            ),
        ]


def _kinds(writer: _RecordingWriter, dispatch: int) -> list[str]:
    """The kinds of the frames about run ``dispatch``, in order."""
    return [
        type(frame).__name__
        for frame in writer.frames
        if getattr(frame, 'dispatch', None) == dispatch
    ]


def _run_to_end(
    behaviors: dict[str, Callable[[], Any]],
    frames: list[core.SharedRunFrame],
    ended: Callable[[_RecordingWriter], bool],
) -> _RecordingWriter:
    """Serve ``frames`` until ``ended`` holds, then stop."""
    harness, writer, _started = _seat_loop(len(frames), behaviors)
    inbox = ParentFrameInbox()

    async def scenario() -> None:
        serving = asyncio.ensure_future(harness.serve(inbox))
        for frame in frames:
            inbox.put(frame)
        await _until(lambda: ended(writer))
        inbox.put(stop_frame())
        await asyncio.wait_for(serving, RUN_TIMEOUT_S)

    asyncio.run(scenario())
    return writer


def _results_of(count: int) -> Callable[[_RecordingWriter], bool]:
    return lambda writer: len(_results(writer)) == count


DEADLINE_MS = MIN_TASK_TIMEOUT_MS
"""The deadline of a run that a test lets pass: the smallest ``timeout_ms``
of a run frame. The core codec refuses a smaller one, as the stored
``task_options`` reader does, since no stored row holds one."""

GRACE_MS = MIN_CANCEL_GRACE_MS
"""The cancel grace of a run whose grace a test lets pass: the smallest
``cancel_grace_ms`` of a run frame, which the core codec bounds the same way."""


class TestTheWorkOfARun:
    """A run ends when its coroutine and every task and executor item with
    its mark ended."""

    def test_a_run_waits_for_a_task_it_left(self) -> None:
        left_done = asyncio.Event()

        async def leave() -> int:
            async def later() -> None:
                await asyncio.sleep(0.2)
                left_done.set()

            _ = asyncio.get_running_loop().create_task(later())
            return 1

        started = time.monotonic()
        writer = _run_to_end({'leave': leave}, [_frame(1, 'leave')], _results_of(1))

        assert time.monotonic() - started >= 0.2
        assert left_done.is_set()
        assert _results(writer)[0].end == ResultEnvelope('1')

    def test_a_task_built_directly_is_found_by_the_scan(self) -> None:
        """As aiohttp builds its DNS lookup task: ``asyncio.Task(...)``
        bypasses the task factory, and still carries the mark."""
        left_done = asyncio.Event()

        async def leave_direct() -> int:
            async def later() -> None:
                await asyncio.sleep(0.2)
                left_done.set()

            _ = asyncio.Task(later(), loop=asyncio.get_running_loop())
            return 1

        writer = _run_to_end(
            {'direct': leave_direct},
            [_frame(1, 'direct')],
            _results_of(1),
        )

        assert left_done.is_set()
        assert _results(writer)[0].end == ResultEnvelope('1')

    def test_a_run_waits_for_its_executor_work(self) -> None:
        thread_done = threading.Event()

        def sync_call() -> None:
            time.sleep(0.2)
            thread_done.set()

        async def start_thread() -> int:
            _ = asyncio.get_running_loop().run_in_executor(None, sync_call)
            return 1

        writer = _run_to_end(
            {'thread': start_thread},
            [_frame(1, 'thread')],
            _results_of(1),
        )

        assert thread_done.is_set()
        assert _results(writer)[0].end == ResultEnvelope('1')

    def test_work_with_no_mark_is_not_waited_for(self) -> None:
        """A task with an empty context, as a start hook creates."""
        never = asyncio.Event()

        async def leave_unmarked() -> int:
            _ = asyncio.get_running_loop().create_task(
                never.wait(),
                context=contextvars.Context(),
            )
            return 1

        writer = _run_to_end(
            {'unmarked': leave_unmarked},
            [_frame(1, 'unmarked')],
            _results_of(1),
        )

        assert _results(writer)[0].end == ResultEnvelope('1')

    def test_a_neighbour_does_not_wait_for_the_work_of_another_run(self) -> None:
        release = asyncio.Event()

        async def leave_until_released() -> int:
            _ = asyncio.get_running_loop().create_task(release.wait())
            return 1

        async def quick() -> int:
            return 2

        harness, writer, _started = _seat_loop(
            2,
            {'leave': leave_until_released, 'quick': quick},
        )
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(harness.serve(inbox))
            inbox.put(_frame(1, 'leave'))
            inbox.put(_frame(2, 'quick'))
            await _until(lambda: len(_results(writer)) == 1)
            assert _results(writer)[0].dispatch == 2
            release.set()
            await _until(lambda: len(_results(writer)) == 2)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())


class TestTheStopOfARun:
    """The steps at T, at T + G, and after the cancel rounds."""

    def test_a_cooperating_task_ends_at_the_first_cancel(self) -> None:
        async def hang() -> int:
            await asyncio.Event().wait()
            return 0

        writer = _run_to_end(
            {'hang': hang},
            [_frame(1, 'hang', DEADLINE_MS, GRACE_MS)],
            _results_of(1),
        )

        assert _kinds(writer, 1) == ['DeadlineFiredFrame', 'SharedResultFrame']
        assert _results(writer)[0].end == SeatTimedOut()

    def test_marked_work_after_the_cancel_is_waited_for_within_the_grace(
        self,
    ) -> None:
        """The task ends at the cancel; the shielded call it left ends before
        T + G, so no second cancel is needed."""
        inner_done = asyncio.Event()

        async def shielded() -> int:
            async def inner() -> None:
                # Ends 50 ms after T, 150 ms before T + G.
                await asyncio.sleep(DEADLINE_MS / 1000 + 0.05)
                inner_done.set()

            await asyncio.shield(asyncio.get_running_loop().create_task(inner()))
            return 0

        writer = _run_to_end(
            {'shielded': shielded},
            [_frame(1, 'shielded', DEADLINE_MS, 200)],
            _results_of(1),
        )

        assert inner_done.is_set()
        assert _kinds(writer, 1) == ['DeadlineFiredFrame', 'SharedResultFrame']
        assert _results(writer)[0].end == SeatTimedOut()

    @pytest.mark.parametrize(
        'case',
        ['suppress_then_work', 'shield_then_wait', 'hung_cleanup'],
    )
    def test_the_second_cancel_ends_what_the_first_did_not(self, case: str) -> None:
        async def suppress_then_work() -> int:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
            await asyncio.sleep(30)
            return 1

        async def shield_then_wait() -> int:
            inner = asyncio.get_running_loop().create_task(asyncio.sleep(30))
            try:
                await asyncio.shield(inner)
            except asyncio.CancelledError:
                await inner
            return 1

        async def hung_cleanup() -> int:
            try:
                await asyncio.Event().wait()
            finally:
                await asyncio.sleep(30)
            return 1

        behaviors: dict[str, Callable[[], Any]] = {
            'suppress_then_work': suppress_then_work,
            'shield_then_wait': shield_then_wait,
            'hung_cleanup': hung_cleanup,
        }
        writer = _run_to_end(
            behaviors,
            [_frame(1, case, DEADLINE_MS, GRACE_MS)],
            _results_of(1),
        )

        assert _kinds(writer, 1) == [
            'DeadlineFiredFrame',
            'SecondCancelFrame',
            'SharedResultFrame',
        ]
        assert _results(writer)[0].end == SeatTimedOut()

    def test_a_later_round_ends_work_that_the_second_cancel_started(self) -> None:
        """As an asyncpg pool does: the cancel of one marked task starts a
        refill task in the run's context. The next round cancels it."""
        rounds_seen: list[str] = []

        async def refill() -> None:
            rounds_seen.append('refill started')
            await asyncio.Event().wait()

        async def release_on_cancel() -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                _ = asyncio.get_running_loop().create_task(refill())
                raise

        async def with_pool() -> int:
            holder = asyncio.get_running_loop().create_task(release_on_cancel())
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
            await holder
            return 1

        writer = _run_to_end(
            {'with_pool': with_pool},
            [_frame(1, 'with_pool', DEADLINE_MS, GRACE_MS)],
            _results_of(1),
        )

        assert rounds_seen == ['refill started']
        assert _kinds(writer, 1) == [
            'DeadlineFiredFrame',
            'SecondCancelFrame',
            'SharedResultFrame',
        ]

    def test_a_task_that_swallows_every_cancel_is_reported_stuck(self) -> None:
        stop = threading.Event()

        async def swallow_all() -> int:
            give_up_at = time.monotonic() + RUN_TIMEOUT_S
            while not stop.is_set() and time.monotonic() < give_up_at:
                try:
                    await asyncio.sleep(0.01)
                except asyncio.CancelledError:
                    continue
            return 1

        def stuck_then_released(writer: _RecordingWriter) -> bool:
            if any(isinstance(frame, RunStuckFrame) for frame in writer.frames):
                stop.set()
            return len(_results(writer)) == 1

        writer = _run_to_end(
            {'swallow_all': swallow_all},
            [_frame(1, 'swallow_all', DEADLINE_MS, GRACE_MS)],
            stuck_then_released,
        )

        assert _kinds(writer, 1) == [
            'DeadlineFiredFrame',
            'SecondCancelFrame',
            'RunStuckFrame',
            'SharedResultFrame',
        ]
        stuck = next(f for f in writer.frames if isinstance(f, RunStuckFrame))
        assert (stuck.tasks, stuck.executor_items) == (1, 0)
        assert stuck.names == ('_ScriptedSeats.run',)
        assert _results(writer)[0].end == SeatTimedOut()

    def test_an_executor_thread_that_still_runs_is_stuck(self) -> None:
        release = threading.Event()

        async def wait_on_thread() -> int:
            await asyncio.to_thread(release.wait, RUN_TIMEOUT_S)
            return 1

        def stuck_then_released(writer: _RecordingWriter) -> bool:
            if any(isinstance(frame, RunStuckFrame) for frame in writer.frames):
                release.set()
            return len(_results(writer)) == 1

        writer = _run_to_end(
            {'thread': wait_on_thread},
            [_frame(1, 'thread', DEADLINE_MS, GRACE_MS)],
            stuck_then_released,
        )

        stuck = next(f for f in writer.frames if isinstance(f, RunStuckFrame))
        assert (stuck.tasks, stuck.executor_items) == (0, 1)
        assert _kinds(writer, 1)[-1] == 'SharedResultFrame'
        assert _results(writer)[0].end == SeatTimedOut()

    def test_work_left_after_a_return_that_outlives_the_deadline_keeps_the_result(
        self,
    ) -> None:
        """The body returned before T, and its marked work outlived T: the
        deadline no longer applies. The work is cancelled after the grace,
        and the run ends with what the body returned."""
        # The loop holds only weak references to its tasks.
        kept: list[asyncio.Task[bool]] = []

        async def leave_forever() -> int:
            loop = asyncio.get_running_loop()
            kept.append(loop.create_task(asyncio.Event().wait()))
            return 1

        # The grace after the return is longer than the deadline, so the
        # work is alive at T and is cancelled after it.
        writer = _run_to_end(
            {'leave': leave_forever},
            [_frame(1, 'leave', DEADLINE_MS, 2 * DEADLINE_MS)],
            _results_of(1),
        )

        assert _kinds(writer, 1) == ['LeftoverCancelFrame', 'SharedResultFrame']
        assert _results(writer)[0].end == ResultEnvelope('1')

    def test_the_stop_of_one_run_leaves_its_neighbour_running(self) -> None:
        release = asyncio.Event()
        stop = threading.Event()

        async def swallow_all() -> int:
            give_up_at = time.monotonic() + RUN_TIMEOUT_S
            while not stop.is_set() and time.monotonic() < give_up_at:
                with contextlib.suppress(asyncio.CancelledError):
                    await asyncio.sleep(0.01)
            return 0

        async def hold() -> int:
            await release.wait()
            return 5

        harness, writer, _started = _seat_loop(
            2,
            {'swallow_all': swallow_all, 'hold': hold},
        )
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(harness.serve(inbox))
            inbox.put(_frame(1, 'swallow_all', DEADLINE_MS, GRACE_MS))
            inbox.put(_frame(2, 'hold'))
            await _until(
                lambda: any(isinstance(f, RunStuckFrame) for f in writer.frames),
            )
            release.set()
            await _until(lambda: len(_results(writer)) == 1)
            stop.set()
            await _until(lambda: len(_results(writer)) == 2)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        ends = {frame.dispatch: frame.end for frame in _results(writer)}
        assert ends == {1: SeatTimedOut(), 2: ResultEnvelope('5')}
        assert _kinds(writer, 2) == ['SharedResultFrame']


def _left_work_lines(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        record
        for record in caplog.records
        if record.name == 'horsies.worker'
        and 'returned and left work' in record.message
    ]


async def _swallow_every_cancel(stop: threading.Event) -> None:
    """Ignore each cancel until ``stop`` is set, bounded by ``RUN_TIMEOUT_S``."""
    give_up_at = time.monotonic() + RUN_TIMEOUT_S
    while not stop.is_set() and time.monotonic() < give_up_at:
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.sleep(0.01)


def _cancel_after_start(
    behaviors: dict[str, Callable[[], Any]],
    frames: list[core.SharedRunFrame],
    cancel_dispatch: int,
    ended: Callable[[_RecordingWriter], bool],
    starts: dict[str, Callable[[], Any]] | None = None,
    cause: Literal['operator', 'claim_lost'] = 'operator',
) -> tuple[_RecordingWriter, _ScriptedSeats]:
    """Serve ``frames``; once run ``cancel_dispatch`` started, send its
    stop for ``cause`` (an operator cancel by default); serve until
    ``ended`` holds, then stop."""
    harness, writer, started = _seat_loop(len(frames), behaviors)
    started.starts = starts if starts is not None else {}
    inbox = ParentFrameInbox()

    async def scenario() -> None:
        serving = asyncio.ensure_future(harness.serve(inbox))
        for frame in frames:
            inbox.put(frame)
        await _until(lambda: cancel_dispatch in started.started)
        await asyncio.sleep(0.01)
        inbox.put(
            shared_cancel_frame(
                dispatch=cancel_dispatch,
                task_id=_task_id(cancel_dispatch),
                cause=cause,
            ),
        )
        await _until(lambda: ended(writer))
        inbox.put(stop_frame())
        await asyncio.wait_for(serving, RUN_TIMEOUT_S)

    asyncio.run(scenario())
    return writer, started


class TestAnOperatorCancel:
    """The steps at C (the operator cancel), at C + G, and after the cancel
    rounds, as at a deadline; the deadline no longer applies."""

    def test_a_cooperating_task_ends_cancelled_at_the_first_cancel(self) -> None:
        async def hang() -> int:
            await asyncio.Event().wait()
            return 0

        writer, started = _cancel_after_start(
            {'hang': hang},
            [_frame(1, 'hang', 60_000, GRACE_MS)],
            1,
            _results_of(1),
        )

        assert _kinds(writer, 1) == ['CancelFiredFrame', 'SharedResultFrame']
        assert writer.frames[0] == CancelFiredFrame(dispatch=1, task_id=_task_id(1))
        [result] = _results(writer)
        assert result.end == SeatCancelled(body=CancelledBody.RAN)
        assert result.started == StartReported(STARTED_AT)
        assert started.cancel_states == {1: CancelRequested(cause=CancelCause.OPERATOR)}
        assert started.markers == []
        assert started.orders == {1: ParentStopFirst(cause=CancelCause.OPERATOR)}

    def test_a_lost_claim_gives_the_span_its_own_cause(self) -> None:
        async def hang() -> int:
            await asyncio.Event().wait()
            return 0

        writer, started = _cancel_after_start(
            {'hang': hang},
            [_frame(1, 'hang', 60_000, GRACE_MS)],
            1,
            _results_of(1),
            cause='claim_lost',
        )

        [result] = _results(writer)
        assert result.end == SeatCancelled(body=CancelledBody.RAN)
        assert started.cancel_states == {1: CancelRequested(cause=CancelCause.CLAIM_LOST)}
        assert started.orders == {1: ParentStopFirst(cause=CancelCause.CLAIM_LOST)}

    def test_a_value_returned_after_the_cancel_is_dropped(self) -> None:
        async def returns_a_value() -> str:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
            return 'value after the cancel'

        writer, _started = _cancel_after_start(
            {'value': returns_a_value},
            [_frame(1, 'value', 60_000, GRACE_MS)],
            1,
            _results_of(1),
        )

        assert _results(writer)[0].end == SeatCancelled(body=CancelledBody.RAN)

    def test_a_task_alive_after_the_grace_gets_the_second_cancel(self) -> None:
        async def suppress_then_work() -> int:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
            await asyncio.sleep(30)
            return 1

        writer, _started = _cancel_after_start(
            {'suppress_then_work': suppress_then_work},
            [_frame(1, 'suppress_then_work', 60_000, GRACE_MS)],
            1,
            _results_of(1),
        )

        assert _kinds(writer, 1) == [
            'CancelFiredFrame',
            'SecondCancelFrame',
            'SharedResultFrame',
        ]
        assert _results(writer)[0].end == SeatCancelled(body=CancelledBody.RAN)

    def test_a_task_that_swallows_every_cancel_is_reported_stuck(self) -> None:
        stop = threading.Event()

        async def swallow_all() -> int:
            give_up_at = time.monotonic() + RUN_TIMEOUT_S
            while not stop.is_set() and time.monotonic() < give_up_at:
                try:
                    await asyncio.sleep(0.01)
                except asyncio.CancelledError:
                    continue
            return 1

        def stuck_then_released(writer: _RecordingWriter) -> bool:
            if any(isinstance(frame, RunStuckFrame) for frame in writer.frames):
                stop.set()
            return len(_results(writer)) == 1

        writer, _started = _cancel_after_start(
            {'swallow_all': swallow_all},
            [_frame(1, 'swallow_all', 60_000, GRACE_MS)],
            1,
            stuck_then_released,
        )

        assert _kinds(writer, 1) == [
            'CancelFiredFrame',
            'SecondCancelFrame',
            'RunStuckFrame',
            'SharedResultFrame',
        ]
        assert _results(writer)[0].end == SeatCancelled(body=CancelledBody.RAN)

    def test_the_deadline_after_the_cancel_adds_nothing(self) -> None:
        """The body takes the cancel and ends past its deadline, within a
        long grace: no deadline report, and the end is the cancel."""

        async def ends_past_the_deadline() -> int:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
            await asyncio.sleep(DEADLINE_MS / 1000 + 0.2)
            return 1

        writer, _started = _cancel_after_start(
            {'late': ends_past_the_deadline},
            [_frame(1, 'late', DEADLINE_MS, 5_000)],
            1,
            _results_of(1),
        )

        assert _kinds(writer, 1) == ['CancelFiredFrame', 'SharedResultFrame']
        assert _results(writer)[0].end == SeatCancelled(body=CancelledBody.RAN)

    def test_a_cancel_during_the_start_write_skips_the_body(self) -> None:
        release_start = asyncio.Event()
        body_ran: list[int] = []

        async def slow_start() -> None:
            await release_start.wait()

        async def body() -> int:
            body_ran.append(1)
            return 1

        harness, writer, started = _seat_loop(1, {'body': body})
        started.starts = {'body': slow_start}
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(harness.serve(inbox))
            inbox.put(_frame(1, 'body'))
            await _until(lambda: 1 in started.started)
            inbox.put(shared_cancel_frame(dispatch=1, task_id=_task_id(1)))
            await asyncio.sleep(0.05)
            assert writer.frames == []
            release_start.set()
            await _until(lambda: len(_results(writer)) == 1)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert body_ran == []
        assert _kinds(writer, 1) == ['CancelFiredFrame', 'SharedResultFrame']
        [result] = _results(writer)
        assert result.end == SeatCancelled(body=CancelledBody.NOT_STARTED)
        assert result.started == StartReported(STARTED_AT)
        assert started.markers == []

    def test_a_kept_cancel_is_dropped_when_the_start_stops_the_run(self) -> None:
        """The start write ends the run first (a lost claim): that end goes
        out, with no cancel report."""
        release_start = asyncio.Event()

        async def slow_start() -> None:
            await release_start.wait()

        async def claim_lost() -> int:
            return 0

        harness, writer, started = _seat_loop(1, {'lost': claim_lost})
        started.starts = {'lost': slow_start}
        started.not_running = {'lost'}
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(harness.serve(inbox))
            inbox.put(_frame(1, 'lost'))
            await _until(lambda: 1 in started.started)
            inbox.put(shared_cancel_frame(dispatch=1, task_id=_task_id(1)))
            await asyncio.sleep(0.02)
            release_start.set()
            await _until(lambda: len(_results(writer)) == 1)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert _kinds(writer, 1) == ['SharedResultFrame']
        assert _results(writer)[0].end == StoppedBeforeRunning('CLAIM_LOST')

    def test_a_cancel_after_the_deadline_keeps_the_timeout(self) -> None:
        async def hang() -> int:
            await asyncio.Event().wait()
            return 0

        harness, writer, started = _seat_loop(1, {'hang': hang})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(harness.serve(inbox))
            inbox.put(_frame(1, 'hang', DEADLINE_MS, 5_000))
            await _until(lambda: 'DeadlineFiredFrame' in _kinds(writer, 1))
            inbox.put(shared_cancel_frame(dispatch=1, task_id=_task_id(1)))
            await _until(lambda: len(_results(writer)) == 1)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert 'CancelFiredFrame' not in _kinds(writer, 1)
        assert _results(writer)[0].end == SeatTimedOut()
        assert started.cancel_states == {}

    def test_the_deadline_sets_the_cancel_state_of_the_run(self) -> None:
        """A body that swallows the deadline cancel reads ``DEADLINE``."""

        async def swallow_cancel() -> str:
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.Event().wait()
            return 'late'

        _writer, started = _run_and_read_states(
            {'swallow': swallow_cancel},
            [_frame(1, 'swallow', DEADLINE_MS, 5_000)],
        )

        assert started.cancel_states == {1: CancelRequested(cause=CancelCause.DEADLINE)}

    def test_a_run_with_no_cancel_reads_not_requested(self) -> None:
        async def quick() -> int:
            return 1

        _writer, started = _run_and_read_states({'quick': quick}, [_frame(1, 'quick')])

        assert started.cancel_states == {1: CancelNotRequested()}

    def test_a_cancel_of_a_run_that_the_child_does_not_run_is_ignored(self) -> None:
        release = asyncio.Event()

        async def hold() -> int:
            await release.wait()
            return 2

        harness, writer, started = _seat_loop(1, {'hold': hold})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(harness.serve(inbox))
            inbox.put(_frame(1, 'hold'))
            await _until(lambda: 1 in started.started)
            inbox.put(shared_cancel_frame(dispatch=7, task_id=_task_id(7)))
            inbox.put(shared_cancel_frame(dispatch=1, task_id=_task_id(2)))
            await asyncio.sleep(0.05)
            release.set()
            await _until(lambda: len(_results(writer)) == 1)
            inbox.put(shared_cancel_frame(dispatch=1, task_id=_task_id(1)))
            await asyncio.sleep(0.02)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        assert _kinds(writer, 1) == ['SharedResultFrame']
        assert _results(writer)[0].end == ResultEnvelope('2')

    def test_the_neighbour_of_a_stuck_cancelled_run_keeps_its_seat_and_result(
        self,
    ) -> None:
        stop = threading.Event()

        async def swallow_all() -> int:
            give_up_at = time.monotonic() + RUN_TIMEOUT_S
            while not stop.is_set() and time.monotonic() < give_up_at:
                try:
                    await asyncio.sleep(0.01)
                except asyncio.CancelledError:
                    continue
            return 1

        async def neighbour() -> int:
            await asyncio.sleep(0.3)
            return 5

        def both_ended(writer: _RecordingWriter) -> bool:
            if any(isinstance(frame, RunStuckFrame) for frame in writer.frames):
                stop.set()
            return len(_results(writer)) == 2

        writer, _started = _cancel_after_start(
            {'swallow_all': swallow_all, 'neighbour': neighbour},
            [_frame(1, 'swallow_all', 60_000, GRACE_MS), _frame(2, 'neighbour')],
            1,
            both_ended,
        )

        ends = {frame.dispatch: frame.end for frame in _results(writer)}
        assert ends == {1: SeatCancelled(body=CancelledBody.RAN), 2: ResultEnvelope('5')}
        assert _kinds(writer, 2) == ['SharedResultFrame']


def _run_and_read_states(
    behaviors: dict[str, Callable[[], Any]],
    frames: list[core.SharedRunFrame],
) -> tuple[_RecordingWriter, _ScriptedSeats]:
    """Serve ``frames`` until each run ended, then stop."""
    harness, writer, started = _seat_loop(len(frames), behaviors)
    inbox = ParentFrameInbox()

    async def scenario() -> None:
        serving = asyncio.ensure_future(harness.serve(inbox))
        for frame in frames:
            inbox.put(frame)
        await _until(lambda: len(_results(writer)) == len(frames))
        inbox.put(stop_frame())
        await asyncio.wait_for(serving, RUN_TIMEOUT_S)

    asyncio.run(scenario())
    return writer, started


class TestWorkLeftAfterAReturn:
    """A coroutine returned before its deadline while marked work was alive:
    the run ends with what it returned, after that work ended, was
    cancelled, or was reported stuck."""

    def test_work_that_ends_within_the_grace_keeps_the_result(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.INFO, logger='horsies')

        async def flush_later() -> None:
            await asyncio.sleep(0.05)

        async def leave() -> int:
            _ = asyncio.get_running_loop().create_task(flush_later())
            return 1

        writer = _run_to_end(
            {'leave': leave},
            [_frame(1, 'leave', grace_ms=2_000)],
            _results_of(1),
        )

        assert _kinds(writer, 1) == ['SharedResultFrame']
        assert _results(writer)[0].end == ResultEnvelope('1')
        lines = _left_work_lines(caplog)
        assert len(lines) == 1
        assert lines[0].levelno == logging.INFO
        assert 'ended within the cancel grace' in lines[0].message
        assert 'flush_later' in lines[0].message
        assert f'leave ({_task_id(1)}, run 1)' in lines[0].message

    def test_work_alive_after_the_grace_is_cancelled_and_the_result_kept(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        cancelled = asyncio.Event()
        # The loop holds only weak references to its tasks.
        kept: list[asyncio.Task[None]] = []

        async def keepalive() -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                cancelled.set()
                raise

        async def leave() -> int:
            kept.append(asyncio.get_running_loop().create_task(keepalive()))
            # The left task starts to wait, then a cycle collection runs
            # before the return. The task stays alive because the test
            # holds it, as task code must.
            await asyncio.sleep(0)
            _ = gc.collect()
            return 1

        writer = _run_to_end(
            {'leave': leave},
            [_frame(1, 'leave', grace_ms=GRACE_MS)],
            _results_of(1),
        )

        assert cancelled.is_set()
        assert _kinds(writer, 1) == ['LeftoverCancelFrame', 'SharedResultFrame']
        assert _results(writer)[0].end == ResultEnvelope('1')
        lines = _left_work_lines(caplog)
        assert [line.levelno for line in lines] == [logging.WARNING]
        assert 'was cancelled after the cancel grace' in lines[0].message
        assert 'keepalive' in lines[0].message

    def test_work_that_swallows_every_cancel_is_stuck_with_the_returned_outcome(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        stop = threading.Event()

        async def leave() -> int:
            _ = asyncio.get_running_loop().create_task(_swallow_every_cancel(stop))
            return 1

        def stuck_then_released(writer: _RecordingWriter) -> bool:
            if any(isinstance(frame, LeftoverStuckFrame) for frame in writer.frames):
                stop.set()
            return len(_results(writer)) == 1

        writer = _run_to_end(
            {'leave': leave},
            [_frame(1, 'leave', grace_ms=GRACE_MS)],
            stuck_then_released,
        )

        assert _kinds(writer, 1) == [
            'LeftoverCancelFrame',
            'LeftoverStuckFrame',
            'SharedResultFrame',
        ]
        stuck = next(f for f in writer.frames if isinstance(f, LeftoverStuckFrame))
        assert stuck.returned == ResultEnvelope('1')
        assert (stuck.tasks, stuck.executor_items) == (1, 0)
        assert stuck.names == ('_swallow_every_cancel',)
        assert _results(writer)[0].end == ResultEnvelope('1')
        lines = _left_work_lines(caplog)
        assert [line.levelno for line in lines] == [logging.WARNING]
        assert 'did not stop after the cancel rounds' in lines[0].message

    def test_an_executor_thread_left_after_the_return_is_stuck(self) -> None:
        release = threading.Event()

        async def leave_thread() -> int:
            _ = asyncio.get_running_loop().run_in_executor(
                None,
                release.wait,
                RUN_TIMEOUT_S,
            )
            return 1

        def stuck_then_released(writer: _RecordingWriter) -> bool:
            if any(isinstance(frame, LeftoverStuckFrame) for frame in writer.frames):
                release.set()
            return len(_results(writer)) == 1

        writer = _run_to_end(
            {'thread': leave_thread},
            [_frame(1, 'thread', grace_ms=GRACE_MS)],
            stuck_then_released,
        )

        stuck = next(f for f in writer.frames if isinstance(f, LeftoverStuckFrame))
        assert (stuck.tasks, stuck.executor_items, stuck.names) == (0, 1, ())
        assert stuck.returned == ResultEnvelope('1')
        assert _results(writer)[0].end == ResultEnvelope('1')

    def test_the_deadline_does_not_fire_after_the_return(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The work ends past T and within the grace after the return: no
        deadline report, and the run keeps what it returned. A deadline timer
        left armed would fire on a run past that step, which the loop logs
        as an error."""

        async def flush_past_the_deadline() -> None:
            await asyncio.sleep(DEADLINE_MS / 1000 + 0.15)

        async def leave() -> int:
            _ = asyncio.get_running_loop().create_task(flush_past_the_deadline())
            return 1

        writer = _run_to_end(
            {'leave': leave},
            [_frame(1, 'leave', timeout_ms=DEADLINE_MS, grace_ms=2_000)],
            _results_of(1),
        )

        assert _kinds(writer, 1) == ['SharedResultFrame']
        assert _results(writer)[0].end == ResultEnvelope('1')
        assert [r.message for r in caplog.records if r.levelno >= logging.ERROR] == []

    def test_a_deadline_that_finds_the_coroutine_returned_keeps_the_result(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The deadline fires after the coroutine returned and before its
        done callback ran: the coroutine returned in time."""
        original_finish = SeatLoop._finish

        def deadline_first(
            seat_loop: SeatLoop,
            dispatch: int,
            task: asyncio.Task[SeatReturn],
        ) -> None:
            seat = seat_loop._seats.get(dispatch)
            if seat is not None and seat.stop is shared_child._Stop.BEFORE_DEADLINE:
                shared_child._cancel_timer(seat)
                seat_loop._fire(dispatch)
            original_finish(seat_loop, dispatch, task)

        monkeypatch.setattr(SeatLoop, '_finish', deadline_first)

        async def leave() -> int:
            _ = asyncio.get_running_loop().create_task(asyncio.sleep(0.05))
            return 1

        writer = _run_to_end(
            {'leave': leave},
            [_frame(1, 'leave', grace_ms=2_000)],
            _results_of(1),
        )

        assert _kinds(writer, 1) == ['SharedResultFrame']
        assert _results(writer)[0].end == ResultEnvelope('1')

    def test_a_neighbour_runs_on_while_the_work_of_a_return_is_cancelled(
        self,
    ) -> None:
        release = asyncio.Event()
        # The loop holds only weak references to its tasks.
        kept: list[asyncio.Task[bool]] = []

        async def leave() -> int:
            loop = asyncio.get_running_loop()
            kept.append(loop.create_task(asyncio.Event().wait()))
            return 1

        async def hold() -> int:
            await release.wait()
            return 5

        harness, writer, _started = _seat_loop(2, {'leave': leave, 'hold': hold})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(harness.serve(inbox))
            inbox.put(_frame(1, 'leave', grace_ms=GRACE_MS))
            inbox.put(_frame(2, 'hold'))
            await _until(lambda: len(_results(writer)) == 1)
            assert _results(writer)[0].dispatch == 1
            release.set()
            await _until(lambda: len(_results(writer)) == 2)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        ends = {frame.dispatch: frame.end for frame in _results(writer)}
        assert ends == {
            1: ResultEnvelope('1'),
            2: ResultEnvelope('5'),
        }
        assert _kinds(writer, 2) == ['SharedResultFrame']

    def test_a_refusal_that_leaves_work_waits_for_it_with_no_grace(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        """A refusal has no deadline and no cancel grace: its run waits for
        its marked work, and nothing is cancelled."""

        async def flush_later() -> None:
            await asyncio.sleep(0.3)

        async def refuse() -> str:
            _ = asyncio.get_running_loop().create_task(flush_later())
            return 'refused'

        refusal = _frame(1, 'refuse', work=REFUSAL_WORK)
        started = time.monotonic()
        writer = _run_to_end({'refuse': refuse}, [refusal], _results_of(1))

        assert exits == []
        assert time.monotonic() - started >= 0.3
        assert _kinds(writer, 1) == ['SharedResultFrame']
        assert _results(writer)[0].end == ResultEnvelope('refused')

    def test_the_log_line_names_the_work_within_its_bound(
        self,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.INFO, logger='horsies')
        extra = 2

        async def leave_many() -> int:
            loop = asyncio.get_running_loop()
            for _ in range(MAX_LEFTOVER_TASK_NAMES + extra):
                _ = loop.create_task(asyncio.sleep(0.05))
            return 1

        _ = _run_to_end(
            {'many': leave_many},
            [_frame(1, 'many', grace_ms=2_000)],
            _results_of(1),
        )

        lines = _left_work_lines(caplog)
        assert len(lines) == 1
        assert lines[0].message.count('sleep') == MAX_LEFTOVER_TASK_NAMES
        assert f'and {extra} more' in lines[0].message


class TestTheLeftoverCancelReport:
    def test_the_report_carries_what_the_task_returned(self) -> None:
        """The worker writes what a task returned at any kill once it holds
        it: the leftover cancel report gives it at the end of the grace."""
        # The loop holds only weak references to its tasks.
        kept: list[asyncio.Task[None]] = []

        async def leave() -> int:
            async def holds_on() -> None:
                await asyncio.Event().wait()

            kept.append(asyncio.get_running_loop().create_task(holds_on()))
            return 1

        writer = _run_to_end(
            {'leave': leave},
            [_frame(1, 'leave', grace_ms=GRACE_MS)],
            _results_of(1),
        )

        [report] = [
            frame for frame in writer.frames if isinstance(frame, LeftoverCancelFrame)
        ]
        assert report.returned == ResultEnvelope('1')


class TestTheCostOfTheEndChecks:
    def test_runs_that_return_in_one_turn_share_one_scan(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """20 runs return in one turn, beside 200 live tasks of no run: the
        end of each needs the live tasks of its run, and they share one
        scan of the loop, not one each."""
        scans: list[int] = []
        all_tasks = asyncio.all_tasks

        def counted(
            loop: asyncio.AbstractEventLoop | None = None,
        ) -> set[asyncio.Task[Any]]:
            scans.append(1)
            return all_tasks(loop)

        monkeypatch.setattr(run_mark.asyncio, 'all_tasks', counted)
        release = asyncio.Event()
        runs = 20

        async def wait_for_release() -> int:
            await release.wait()
            return 1

        seat_loop, writer, started = _seat_loop(runs, {'wait': wait_for_release})
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            idle = asyncio.Event()
            background = [
                asyncio.get_running_loop().create_task(idle.wait()) for _ in range(200)
            ]
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            for dispatch in range(1, runs + 1):
                inbox.put(_frame(dispatch, 'wait'))
            await _until(lambda: len(started.started) == runs)
            scans.clear()
            release.set()
            await _until(lambda: len(_results(writer)) == runs)
            assert len(scans) <= 2, scans
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)
            idle.set()
            await asyncio.gather(*background)

        asyncio.run(scenario())


class TestTheMarkerAtTheEnd:
    """The finalizing marker of a run comes at its end, after its coroutine
    and its marked work, and before its end report. Only a run that set its
    row RUNNING and ended without a cancel, before its deadline, writes it;
    it has the bound of the core handle of the child."""

    def _serve(
        self,
        seats: _ScriptedSeats,
        frames: list[core.SharedRunFrame],
        between: Callable[[SeatLoop, _RecordingWriter], Any] | None = None,
    ) -> _RecordingWriter:
        harness = _Harness(len(frames), seats)
        inbox = ParentFrameInbox()

        async def scenario() -> None:
            serving = asyncio.ensure_future(harness.serve(inbox))
            for frame in frames:
                inbox.put(frame)
            if between is not None:
                await _until(lambda: bool(harness.built))
                await between(harness.built[0], harness.writer)
            await _until(lambda: len(_results(harness.writer)) == len(frames))
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        asyncio.run(scenario())
        return harness.writer

    def test_a_run_that_ends_before_its_deadline_writes_its_marker(self) -> None:
        async def quick() -> int:
            return 1

        seats = _ScriptedSeats({'quick': quick})

        self._serve(seats, [_frame(1, 'quick', timeout_ms=2_000)])

        assert seats.markers == [1]

    def test_the_end_report_follows_the_marker_and_the_run_keeps_its_seat(
        self,
    ) -> None:
        release = asyncio.Event()

        async def quick() -> int:
            return 1

        async def held_marker() -> None:
            await release.wait()

        seats = _ScriptedSeats({'quick': quick})
        seats.marker = held_marker

        async def between(seat_loop: SeatLoop, writer: _RecordingWriter) -> None:
            await _until(lambda: len(seats.markers) == 1)
            await asyncio.sleep(0.05)
            assert _results(writer) == []
            assert isinstance(seat_loop._seats[1].stop, shared_child._Finalizing)
            release.set()

        writer = self._serve(seats, [_frame(1, 'quick')], between)

        assert _kinds(writer, 1) == ['SharedResultFrame']
        assert _results(writer)[0].end == ResultEnvelope('1')

    def test_a_marker_that_met_the_stopped_core_reports_the_result_of_the_body(
        self,
    ) -> None:
        """The writer ends the child once this frame is written
        (``test_child_core_refusals``)."""

        async def quick() -> int:
            return 1

        stopped = core.CoreStopped('log forwarder', 'planned panic')
        seats = _ScriptedSeats({'quick': quick})
        seats.marker_end = MarkerMetStoppedCore(stopped)

        writer = self._serve(seats, [_frame(1, 'quick')])

        assert seats.markers == [1]
        assert _results(writer)[0].end == CoreStoppedAfterBody(
            result=ResultEnvelope('1'),
            stopped=stopped,
        )

    def test_a_refusal_writes_its_marker(self) -> None:
        async def refuse() -> str:
            return 'refused'

        seats = _ScriptedSeats({'refuse': refuse})
        refusal = _frame(1, 'refuse', work=REFUSAL_WORK)

        self._serve(seats, [refusal])

        assert seats.markers == [1]

    def test_a_run_that_stopped_before_running_writes_no_marker(self) -> None:
        async def lost() -> str:
            return 'claim lost'

        seats = _ScriptedSeats({'lost': lost})
        seats.not_running.add('lost')

        writer = self._serve(seats, [_frame(1, 'lost')])

        assert seats.markers == []
        assert _results(writer)[0].end == StoppedBeforeRunning('CLAIM_LOST')

    def test_a_run_that_timed_out_writes_no_marker(self) -> None:
        async def hang() -> int:
            await asyncio.Event().wait()
            return 0

        seats = _ScriptedSeats({'hang': hang})

        writer = self._serve(
            seats,
            [_frame(1, 'hang', timeout_ms=DEADLINE_MS, grace_ms=GRACE_MS)],
        )

        assert seats.markers == []
        assert _kinds(writer, 1) == ['DeadlineFiredFrame', 'SharedResultFrame']

    def test_a_return_whose_work_needed_a_cancel_writes_no_marker(self) -> None:
        """The run keeps what it returned, but its stop reached the cancel
        rounds: it reports its end at once."""
        # The loop holds only weak references to its tasks.
        kept: list[asyncio.Task[None]] = []

        async def leave() -> int:
            async def holds_on() -> None:
                await asyncio.Event().wait()

            kept.append(asyncio.get_running_loop().create_task(holds_on()))
            return 1

        seats = _ScriptedSeats({'leave': leave})

        writer = self._serve(
            seats,
            [_frame(1, 'leave', grace_ms=GRACE_MS)],
        )

        assert seats.markers == []
        assert _kinds(writer, 1) == ['LeftoverCancelFrame', 'SharedResultFrame']
        assert _results(writer)[0].end == ResultEnvelope('1')

    def test_a_return_whose_work_ended_in_the_grace_writes_the_marker(self) -> None:
        async def leave() -> int:
            _ = asyncio.get_running_loop().create_task(asyncio.sleep(0.05))
            return 1

        seats = _ScriptedSeats({'leave': leave})

        writer = self._serve(seats, [_frame(1, 'leave', grace_ms=2_000)])

        assert seats.markers == [1]
        assert _kinds(writer, 1) == ['SharedResultFrame']


class TestTheStartOfTheLoop:
    """``_live``, the real caller of the start steps, on a real loop: the
    marks survive a start hook that sets its own default executor."""

    def test_work_in_the_executor_of_a_hook_holds_the_run(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A run sends a call to the default executor and returns without
        awaiting it. The start hook replaced that executor; the run still
        ends only when the call ends, on a thread of the hook's executor."""
        ran_on: list[str] = []

        def sync_call() -> None:
            ran_on.append(threading.current_thread().name)
            time.sleep(0.3)

        async def leave_a_call() -> int:
            _ = asyncio.get_running_loop().run_in_executor(None, sync_call)
            return 1

        seats = _ScriptedSeats({'leave_a_call': leave_a_call})

        class _HookSetsItsExecutor:
            async def start(
                self,
            ) -> Result[shared_child.StartedSeats, BootFailedFrame]:
                asyncio.get_running_loop().set_default_executor(
                    concurrent.futures.ThreadPoolExecutor(
                        max_workers=4,
                        thread_name_prefix='hook-pool',
                    ),
                )
                return Ok(seats)

        monkeypatch.setattr(shared_child, '_read_rss', _rss)
        writer = _RecordingWriter()
        inbox = ParentFrameInbox()
        took_s: list[float] = []
        parent_end, child_end = socket.socketpair()

        async def scenario() -> None:
            living = asyncio.ensure_future(
                shared_child._live(
                    child_end,
                    inbox,
                    _kind(seats=1, executor_threads=EXECUTOR_THREADS),
                    _HookSetsItsExecutor(),
                    writer,  # type: ignore[arg-type]
                    CountedRuns(),
                ),
            )
            await _until(lambda: any(isinstance(f, ReadyFrame) for f in writer.frames))
            sent = time.monotonic()
            inbox.put(_frame(1, 'leave_a_call', grace_ms=5_000))
            await _until(lambda: len(_results(writer)) == 1)
            took_s.append(time.monotonic() - sent)
            inbox.put(stop_frame())
            await asyncio.wait_for(living, RUN_TIMEOUT_S)

        try:
            asyncio.run(scenario())
        finally:
            parent_end.close()
            child_end.close()

        assert ran_on and ran_on[0].startswith('hook-pool')
        assert took_s[0] >= 0.25
        assert _results(writer)[0].end == ResultEnvelope('1')

    def test_the_kind_sizes_the_executor_of_the_loop(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """``_live`` sizes the default executor of the loop with
        ``executor_threads`` of the kind. A run that holds more calls in the
        executor than it has threads runs only that many at once."""
        calls = 2 * SIZED_EXECUTOR_THREADS
        ran_on: set[str] = set()
        release = threading.Event()
        lock = threading.Lock()

        def sync_call() -> None:
            with lock:
                ran_on.add(threading.current_thread().name)
            _ = release.wait(RUN_TIMEOUT_S)

        async def hold_calls() -> int:
            loop = asyncio.get_running_loop()
            pending = [loop.run_in_executor(None, sync_call) for _ in range(calls)]
            await asyncio.sleep(0.1)
            release.set()
            await asyncio.gather(*pending)
            return len(pending)

        seats = _ScriptedSeats({'hold_calls': hold_calls})

        class _StartsTheSeats:
            async def start(self) -> Result[shared_child.StartedSeats, BootFailedFrame]:
                return Ok(seats)

        monkeypatch.setattr(shared_child, '_read_rss', _rss)
        writer = _RecordingWriter()
        inbox = ParentFrameInbox()
        parent_end, child_end = socket.socketpair()
        kind = _kind(seats=1, executor_threads=SIZED_EXECUTOR_THREADS)

        async def scenario() -> None:
            living = asyncio.ensure_future(
                shared_child._live(
                    child_end,
                    inbox,
                    kind,
                    _StartsTheSeats(),
                    writer,  # type: ignore[arg-type]
                    CountedRuns(),
                ),
            )
            await _until(lambda: any(isinstance(f, ReadyFrame) for f in writer.frames))
            inbox.put(_frame(1, 'hold_calls', grace_ms=5_000))
            await _until(lambda: len(_results(writer)) == 1)
            inbox.put(stop_frame())
            await asyncio.wait_for(living, RUN_TIMEOUT_S)

        try:
            asyncio.run(scenario())
        finally:
            parent_end.close()
            child_end.close()

        assert _results(writer)[0].end == ResultEnvelope(str(calls))
        assert len(ran_on) == SIZED_EXECUTOR_THREADS

    def test_a_default_executor_that_is_not_a_thread_pool_fails_the_start(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        async def scenario() -> None:
            seat_loop = SeatLoop(1, EXECUTOR_THREADS, _RecordingWriter(), _rss, CountedRuns())  # type: ignore[arg-type]
            seat_loop.install_marks()
            loop = asyncio.get_running_loop()
            loop._default_executor = None  # pyright: ignore[reportAttributeAccessIssue]
            with pytest.raises(_Exited):
                seat_loop.keep_marks_after_hooks()

        asyncio.run(scenario())

        [(message, code)] = exits
        assert code == CHILD_HOOK_FAILURE_EXIT_CODE
        assert 'NoneType, not a ThreadPoolExecutor' in message


class TestParentDefects:
    def _serve_until_exit(self, seats: int, frames: list[Any]) -> None:
        async def hold() -> int:
            await asyncio.Event().wait()
            return 0

        seat_loop, _writer, _started = _seat_loop(seats, {'hold': hold})
        inbox = ParentFrameInbox()
        for frame in frames:
            inbox.put(frame)

        async def scenario() -> None:
            await asyncio.wait_for(seat_loop.serve(inbox), RUN_TIMEOUT_S)

        with pytest.raises(_Exited):
            asyncio.run(scenario())

    def test_a_run_beyond_the_seats_ends_the_child(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        self._serve_until_exit(1, [_frame(1, 'hold'), _frame(2, 'hold')])
        assert exits[0][1] == child_main.BAD_PARENT_FRAME_EXIT_CODE
        assert 'all 1 seats are taken' in exits[0][0]

    def test_a_dispatch_number_sent_twice_ends_the_child(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        self._serve_until_exit(2, [_frame(1, 'hold'), _frame(1, 'hold')])
        assert 'sent run 1 twice' in exits[0][0]

    def test_a_stop_frame_with_runs_in_flight_ends_the_child(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        self._serve_until_exit(2, [_frame(1, 'hold'), stop_frame()])
        assert 'runs are in flight' in exits[0][0]

    def test_an_isolated_run_frame_ends_the_child(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        isolated = run_frame(task_id=_task_id(99), task_name='x')
        self._serve_until_exit(2, [isolated])
        assert exits[0][1] == child_main.BAD_PARENT_FRAME_EXIT_CODE

    def test_the_cancel_of_an_isolated_run_ends_the_child(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        self._serve_until_exit(2, [isolated_cancel_frame(task_id=_task_id(99))])
        assert exits[0][1] == child_main.BAD_PARENT_FRAME_EXIT_CODE
        assert 'cancel of isolated task' in exits[0][0]


class TestFrameWriter:
    def test_send_returns_at_once_while_the_socket_write_blocks(self) -> None:
        """The loop never waits on the parent: a stuck write holds only the
        writer thread."""
        unblock = threading.Event()
        written: list[ChildFrame] = []

        def stuck_write(frame: ChildFrame) -> None:
            unblock.wait(RUN_TIMEOUT_S)
            written.append(frame)

        seats = 4
        writer = FrameWriter(stuck_write, capacity=FRAMES_PER_SEAT * seats + 1)
        assert writer.start().is_ok()
        frames = [ReadyFrame(pid=index, rss=RssMb(1.0)) for index in range(9)]

        started = time.monotonic()
        for frame in frames:
            writer.send(frame)
        elapsed = time.monotonic() - started

        assert elapsed < 0.1
        assert written == []
        unblock.set()
        writer.close(RUN_TIMEOUT_S)
        assert written == frames

    def test_more_frames_than_the_bound_end_the_child(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        writing = threading.Event()
        unblock = threading.Event()

        def stuck_write(_frame: ChildFrame) -> None:
            writing.set()
            unblock.wait(RUN_TIMEOUT_S)

        writer = FrameWriter(stuck_write, capacity=1)
        assert writer.start().is_ok()
        writer.send(ReadyFrame(pid=1, rss=RssMb(1.0)))
        assert writing.wait(RUN_TIMEOUT_S)
        writer.send(ReadyFrame(pid=2, rss=RssMb(1.0)))
        with pytest.raises(_Exited):
            writer.send(ReadyFrame(pid=3, rss=RssMb(1.0)))
        assert exits[0][1] == shared_child.CHILD_DEFECT_EXIT_CODE
        unblock.set()

    def test_results_are_bounded_in_the_writer_thread(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(child_main, 'MAX_BODY_BYTES', 10)
        written: list[ChildFrame] = []
        writer = FrameWriter(written.append, capacity=2)
        assert writer.start().is_ok()
        big = SharedResultFrame(
            dispatch=4,
            task_id=_task_id(4),
            end=ResultEnvelope('x' * 11),
            started=StartReported(STARTED_AT),
            rss=RssMb(1.0),
        )
        writer.send_result('fetch', big)
        writer.close(RUN_TIMEOUT_S)

        match written:
            case [SharedResultFrame(end=ResultEnvelope(text=text))]:
                assert 'result of task fetch is 11 bytes' in text_of_envelope(text)
                assert 'WORKER_SERIALIZATION_ERROR' in text_of_envelope(text)
            case _:
                raise AssertionError(written)


class TestBoundedResultFrame:
    def test_a_leftover_cancel_report_bounds_what_the_task_returned(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setattr(child_main, 'MAX_BODY_BYTES', 10)
        frame = LeftoverCancelFrame(
            dispatch=1,
            task_id=_task_id(1),
            returned=ResultEnvelope('x' * 11),
            started_at=STARTED_AT,
        )

        bounded = bounded_result_frame('fetch', frame)

        assert isinstance(bounded, LeftoverCancelFrame)
        assert 'result of task fetch is 11 bytes' in text_of_envelope(bounded.returned.text)
        assert 'WORKER_SERIALIZATION_ERROR' in text_of_envelope(bounded.returned.text)

    def test_a_timed_out_end_passes_unchanged(self) -> None:
        frame = SharedResultFrame(
            dispatch=1,
            task_id=_task_id(1),
            end=SeatTimedOut(),
            started=StartNotReported(),
            rss=RssMb(1.0),
        )
        assert bounded_result_frame('x', frame) == frame

    def test_a_result_within_the_bound_passes_unchanged(self) -> None:
        frame = SharedResultFrame(
            dispatch=1,
            task_id=_task_id(1),
            end=ResultEnvelope('{}'),
            started=StartReported(STARTED_AT),
            rss=RssMb(1.0),
        )
        assert bounded_result_frame('x', frame) == frame


RUN_FRAMES: Final = 4
"""The run frames of the test of the idle loop."""

RESULT_CHARS: Final = 4 * 1024 * 1024
"""The characters of each large result of the memory test: one copy that
the child keeps is 16 times ``HELD_BOUND_BYTES``."""

RESULTS_AT_FIRST_READING: Final = 8
"""The large results written before the first reading of the traced bytes."""

RESULTS_AT_SECOND_READING: Final = 16
"""The large results written before the second reading of the traced bytes."""

HELD_BOUND_BYTES: Final = 256 * 1024
"""The most traced bytes above the reading before the first large run that
the child may hold once its result frames are written. What stays of each
run is a few hundred bytes: its dispatch number, body end order and cancel
state in the scripted seats, and its cancelled deadline timer in the loop.
One kept result is ``RESULT_CHARS`` bytes."""

FREED_WAIT_S: Final = 10.0
"""The longest wait for the traced bytes to come back within
``HELD_BOUND_BYTES`` after the test parent read a result frame: the writer
thread returns from its write a moment after the last byte is read."""

MEMORY_TEST_POLL_S: Final = 0.001
"""The pause between two checks of the memory test."""

READ_BUFFER_BYTES: Final = 64 * 1024
"""The read buffer of the test parent, allocated once."""

SHARED_RESULT_KIND: Final = 'shared_result'
"""The ``kind`` of the metadata of a ``SharedResultFrame`` on the wire."""


@dataclass(frozen=True, slots=True)
class _StreamEnded:
    """The child end of the socket closed between two frames."""


@dataclass(frozen=True, slots=True)
class _BrokenStream:
    """The bytes from the child are not whole frames: ``reason``."""

    reason: str


class _ParentReader:
    """The parent end of the socket of a test child. A thread of its own
    reads the frames (``_HEADER``, the metadata, the body) and counts the
    whole frames of each metadata ``kind``. Every read goes into one buffer
    that is allocated once, so the reader keeps no frame. After a broken
    stream it records the reason in ``broken`` and reads the rest without
    counting, so the writer of the child never blocks."""

    def __init__(self, sock: socket.socket) -> None:
        self._sock = sock
        self._buffer = memoryview(bytearray(READ_BUFFER_BYTES))
        self._lock = threading.Lock()
        self._counts: dict[str, int] = {}
        self.broken: list[str] = []
        self._thread = threading.Thread(
            target=self._drain,
            name='test-parent-reader',
            daemon=True,
        )

    def start(self) -> None:
        self._thread.start()

    def join(self, timeout_s: float) -> None:
        """Wait for the end of the stream, at most ``timeout_s``."""
        self._thread.join(timeout_s)
        assert not self._thread.is_alive(), (
            f'the test parent still reads {timeout_s} s after the child end closed'
        )

    def count(self, kind: str) -> int:
        """The whole frames of ``kind`` read so far."""
        with self._lock:
            return self._counts.get(kind, 0)

    def _drain(self) -> None:
        try:
            match self._count_frames():
                case _StreamEnded():
                    return
                case _BrokenStream(reason=reason):
                    self.broken.append(reason)
                case _ as unreachable:
                    assert_never(unreachable)
            while self._sock.recv_into(self._buffer) > 0:
                pass
        except OSError as exc:
            self.broken.append(f'the read of the parent end failed: {exc!r}')

    def _count_frames(self) -> _StreamEnded | _BrokenStream:
        """Count whole frames until the stream ends between two frames, or
        until a frame is broken."""
        while True:
            got = self._read_exactly(_HEADER.size)
            if got == 0:
                return _StreamEnded()
            if got < _HEADER.size:
                return _BrokenStream(f'the stream ended after {got} bytes of a header')
            meta_bytes, body_bytes = _HEADER.unpack_from(self._buffer)
            if meta_bytes > READ_BUFFER_BYTES:
                return _BrokenStream(
                    f'a frame has {meta_bytes} metadata bytes, over the read buffer',
                )
            if self._read_exactly(meta_bytes) < meta_bytes:
                return _BrokenStream('the stream ended inside the metadata of a frame')
            kind = json.loads(self._buffer[:meta_bytes].tobytes())['kind']
            if self._skip(body_bytes) < body_bytes:
                return _BrokenStream(
                    f'the stream ended inside the body of a {kind} frame',
                )
            with self._lock:
                self._counts[kind] = self._counts.get(kind, 0) + 1

    def _read_exactly(self, size: int) -> int:
        """Read ``size`` bytes into the start of the buffer, fewer when the
        stream ends first. Returns the bytes read."""
        got = 0
        while got < size:
            read = self._sock.recv_into(self._buffer[got:size])
            if read == 0:
                return got
            got += read
        return got

    def _skip(self, size: int) -> int:
        """Read and drop ``size`` bytes, fewer when the stream ends first.
        Returns the bytes read."""
        skipped = 0
        while skipped < size:
            read = self._sock.recv_into(
                self._buffer,
                min(size - skipped, READ_BUFFER_BYTES),
            )
            if read == 0:
                return skipped
            skipped += read
        return skipped


async def _until_result_frames(reader: _ParentReader, count: int) -> None:
    """Wait until the test parent has read ``count`` result frames, at most
    ``RUN_TIMEOUT_S``."""
    deadline = time.monotonic() + RUN_TIMEOUT_S
    while reader.count(SHARED_RESULT_KIND) < count:
        assert time.monotonic() < deadline, (
            f'the test parent read {reader.count(SHARED_RESULT_KIND)} of {count} '
            f'result frames in {RUN_TIMEOUT_S} s; broken stream: {reader.broken}'
        )
        await asyncio.sleep(MEMORY_TEST_POLL_S)


async def _held_once_written(baseline: int) -> int:
    """The traced bytes above ``baseline``, read with no ``gc.collect()``,
    once they are within ``HELD_BOUND_BYTES``. Fails after ``FREED_WAIT_S``
    with the bytes that the child still holds."""
    deadline = time.monotonic() + FREED_WAIT_S
    while True:
        held = tracemalloc.get_traced_memory()[0] - baseline
        if held <= HELD_BOUND_BYTES:
            return held
        assert time.monotonic() < deadline, (
            f'the child holds {held} traced bytes above the reading before the '
            f'first large run, {FREED_WAIT_S} s after its result frames were '
            f'read; the bound is {HELD_BOUND_BYTES} bytes, one result is '
            f'{RESULT_CHARS} bytes'
        )
        await asyncio.sleep(MEMORY_TEST_POLL_S)


class TestAWrittenResultIsFreed:
    """The child keeps no copy of a result once the frame of that result is
    written to the parent."""

    def test_results_written_one_after_another_leave_no_copy(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        """One seat runs ``RESULTS_AT_SECOND_READING`` tasks in a row, each
        with a result of ``RESULT_CHARS`` characters. Each end takes the
        real way to the parent: ``SeatLoop._send_end`` queues it on a
        ``FrameWriter``, whose thread bounds the result and writes it with
        ``write_child_frame`` (the core encodes it) to a socket pair. A
        thread of the test reads the parent end and counts the frames.

        A small run comes first, so the one-time allocations of the path
        come before the reading that the others are compared with. From that
        reading on the cyclic collector is off, and nothing calls
        ``gc.collect()``: reference counts alone must free each result.
        After ``RESULTS_AT_FIRST_READING`` and after
        ``RESULTS_AT_SECOND_READING`` result frames are read, the traced
        bytes come back within ``HELD_BOUND_BYTES`` of that reading."""

        async def large_result() -> str:
            return 'x' * RESULT_CHARS

        async def small_result() -> str:
            return 'small'

        seats = _ScriptedSeats({'large': large_result, 'small': small_result})
        inbox = ParentFrameInbox()
        parent_end, child_end = socket.socketpair()
        reader = _ParentReader(parent_end)
        writer = FrameWriter(
            functools.partial(child_main.write_child_frame, child_end),
            capacity=FRAMES_PER_SEAT + FRAMES_PER_CHILD,
        )
        readings: list[int] = []

        async def scenario() -> None:
            seat_loop = SeatLoop(1, EXECUTOR_THREADS, writer, _rss, CountedRuns())
            seat_loop.install_marks()
            serving = asyncio.ensure_future(seat_loop.serve(inbox, seats))
            inbox.put(_frame(1, 'small'))
            await _until_result_frames(reader, 1)
            gc.disable()
            baseline = tracemalloc.get_traced_memory()[0]
            for written in range(1, RESULTS_AT_SECOND_READING + 1):
                inbox.put(_frame(1 + written, 'large'))
                await _until_result_frames(reader, 1 + written)
                if written in (RESULTS_AT_FIRST_READING, RESULTS_AT_SECOND_READING):
                    readings.append(await _held_once_written(baseline))
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)

        tracing = tracemalloc.is_tracing()
        collecting = gc.isenabled()
        if not tracing:
            tracemalloc.start()
        try:
            assert writer.start().is_ok()
            reader.start()
            try:
                asyncio.run(scenario())
            finally:
                try:
                    writer.close(RUN_TIMEOUT_S)
                    child_end.shutdown(socket.SHUT_WR)
                    reader.join(RUN_TIMEOUT_S)
                finally:
                    parent_end.close()
                    child_end.close()
        finally:
            if collecting:
                gc.enable()
            if not tracing:
                tracemalloc.stop()

        assert len(readings) == 2, readings
        assert reader.broken == []
        assert exits == []
        assert seats.started == list(range(1, RESULTS_AT_SECOND_READING + 2))


BLOCKING_RESULTS: Final = 3
"""The runs of the test of the watched loop, each with a large result."""

BLOCK_BEYOND_SAMPLE_S: Final = 0.5
"""How long a run of that test holds the loop: past the point at which the
watchdog samples the task that runs (``CULPRIT_SAMPLE_AFTER_MS``), far below
the block limit."""


class TestAResultIsFreedAfterTheLoopWasWatched:
    """The loop watchdog keeps no reference to a task that it sampled."""

    def test_a_run_that_held_the_loop_past_the_sample_point_leaves_no_copy(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        """Each of ``BLOCKING_RESULTS`` runs holds the loop for
        ``BLOCK_BEYOND_SAMPLE_S`` and returns a result of ``RESULT_CHARS``
        characters, with a started watchdog on the loop. The watchdog samples
        the task of each run. Once the frame of a result is read, the traced
        bytes come back within ``HELD_BOUND_BYTES`` of the reading before the
        first large run, with no ``gc.collect()``: a finished task that the
        watchdog kept would hold its result until the next block."""
        assert BLOCK_BEYOND_SAMPLE_S * 1000 > loop_watchdog.CULPRIT_SAMPLE_AFTER_MS
        assert BLOCK_BEYOND_SAMPLE_S * 1000 < loop_watchdog.LOOP_BLOCK_LIMIT_MS

        async def blocking_large_result() -> str:
            time.sleep(BLOCK_BEYOND_SAMPLE_S)
            return 'x' * RESULT_CHARS

        async def small_result() -> str:
            return 'small'

        seats = _ScriptedSeats(
            {'large': blocking_large_result, 'small': small_result},
        )
        inbox = ParentFrameInbox()
        parent_end, child_end = socket.socketpair()
        reader = _ParentReader(parent_end)
        writer = FrameWriter(
            functools.partial(child_main.write_child_frame, child_end),
            capacity=FRAMES_PER_SEAT + FRAMES_PER_CHILD,
        )
        readings: list[int] = []
        reports: list[ChildFrame] = []

        def end_child(message: str) -> NoReturn:
            raise AssertionError(message)

        async def scenario() -> None:
            watchdog = LoopWatchdog(
                asyncio.get_running_loop(),
                reports.append,
                end_child=end_child,
            )
            assert watchdog.start().is_ok()
            seat_loop = SeatLoop(
                1, EXECUTOR_THREADS, writer, _rss, CountedRuns(), watchdog,
            )
            seat_loop.install_marks()
            serving = asyncio.ensure_future(seat_loop.serve(inbox, seats))
            inbox.put(_frame(1, 'small'))
            await _until_result_frames(reader, 1)
            gc.disable()
            baseline = tracemalloc.get_traced_memory()[0]
            for written in range(1, BLOCKING_RESULTS + 1):
                inbox.put(_frame(1 + written, 'large'))
                await _until_result_frames(reader, 1 + written)
                readings.append(await _held_once_written(baseline))
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)
            watchdog.stop()

        tracing = tracemalloc.is_tracing()
        collecting = gc.isenabled()
        if not tracing:
            tracemalloc.start()
        try:
            assert writer.start().is_ok()
            reader.start()
            try:
                asyncio.run(scenario())
            finally:
                try:
                    writer.close(RUN_TIMEOUT_S)
                    child_end.shutdown(socket.SHUT_WR)
                    reader.join(RUN_TIMEOUT_S)
                finally:
                    parent_end.close()
                    child_end.close()
        finally:
            if collecting:
                gc.enable()
            if not tracing:
                tracemalloc.stop()

        assert len(readings) == BLOCKING_RESULTS, readings
        assert reader.broken == []
        assert exits == []
        assert reports == []


class TestARunFrameIsFreedOnceTaken:
    """The loop of a shared async child keeps no run frame while it waits."""

    def test_the_idle_loop_holds_none_of_the_frames_it_ran(self) -> None:
        """``RUN_FRAMES`` frames run to their ends. Once the loop waits for
        the next frame, each frame has only the reference of the list of the
        test (``references_of_a_frame_nobody_else_holds``)."""
        seat_loop, writer, _started = _seat_loop(1, {'small': _small_result})
        inbox = ParentFrameInbox()
        frames = [_frame(dispatch, 'small') for dispatch in range(1, RUN_FRAMES + 1)]
        free = [references_of_a_frame_nobody_else_holds()] * RUN_FRAMES

        async def scenario() -> list[int]:
            serving = asyncio.ensure_future(seat_loop.serve(inbox))
            for index in range(RUN_FRAMES):
                inbox.put(frames[index])
                await _until(lambda: len(_results(writer)) == index + 1)
            await _until(lambda: _frame_references(frames) == free)
            counts = _frame_references(frames)
            inbox.put(stop_frame())
            await asyncio.wait_for(serving, RUN_TIMEOUT_S)
            return counts

        assert asyncio.run(scenario()) == free


def _frame_references(frames: list[core.SharedRunFrame]) -> list[int]:
    return [references_to(frames, index) for index in range(len(frames))]


async def _small_result() -> str:
    return 'small'
