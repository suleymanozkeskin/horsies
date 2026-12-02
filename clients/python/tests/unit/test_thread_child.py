"""The run table, the seat threads and the frame loop of a shared thread child,
in process.

A recording writer stands in for the frame writer, and a scripted program for
the task runner. The frames are version-2 frames, as the core decodes them.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import threading
import time
import uuid
from collections.abc import Callable, Iterator
from typing import NoReturn

import pytest

from horsies import _core as core
from horsies.core.models.tasks import MIN_TASK_TIMEOUT_MS
from horsies.core.telemetry.attempt_span import (
    BodyEndOrder,
    BodyFirst,
    DeadlineFirst,
    ParentStopFirst,
)
from horsies.core.worker import thread_child
from horsies import CancelCause, CancelNotRequested, CancelRequested
from horsies.core.worker.child_frames import (
    AttemptStart,
    CancelFiredFrame,
    ChildFrame,
    DeadlineFiredFrame,
    EndProgressFrame,
    RssMb,
    RssReading,
    SeatCancelled,
    SeatEnd,
    SeatTimedOut,
    SharedResultFrame,
    StartNotReported,
    StartReported,
    ThreadSeatWork,
    WorkFrame,
)
from horsies.core.worker.child_inbox import ParentFrameInbox
from horsies.core.worker.end_path import EndPath, NoEndPath
from horsies.core.worker.run_cancel import RunCancel, SkipTheBody
from horsies.core.worker.child_main import BAD_PARENT_FRAME_EXIT_CODE
from horsies.core.worker.run_return import (
    CancelledBody,
    CoreStoppedAfterBody,
    MarkerDone,
    MarkerMetStoppedCore,
    ResultEnvelope,
    RunCancelled,
)
from horsies.core.worker.shared_child import (
    CHILD_DEFECT_EXIT_CODE,
    MarkerDue,
    NoMarker,
    StoppedBeforeRunning,
)
from horsies.core.worker.child_runner import (
    DeadlineBeforeStart,
    StartAllowed,
    StartCheck,
    StartWithin,
)
from horsies.core.worker.thread_child import (
    DEADLINE_WAIT_MAX_S,
    ThreadRunTable,
    ThreadSeatReturn,
    ThreadSeats,
    _milliseconds_left,
    serve_runs,
)

from tests.fixtures.run_count import CountedRuns
from tests.fixtures.core_frames import (
    async_work,
    isolated_cancel_frame,
    refusal,
    references_of_a_frame_nobody_else_holds,
    references_to,
    run_frame,
    shared_cancel_frame,
    shared_run_frame,
    stop_frame,
    thread_work,
)
from tests.fixtures.run_return import STARTED_AT, set_running

pytestmark = [pytest.mark.unit]

WAIT_S = 10.0

DEADLINE_S = MIN_TASK_TIMEOUT_MS / 1000
"""The deadline of a run that a test lets pass, in seconds: the smallest
``timeout_ms`` of a run frame. The core codec refuses a smaller one, as the
stored ``task_options`` reader does."""


RUN_FRAMES = 4
"""The run frames of the test of the idle seat."""

class _Exited(Exception):
    """Raised by the patched exit, as the real one ends the process."""


@pytest.fixture
def exits(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, int]]:
    """Record each defect exit of ``thread_child`` and stop the caller."""
    seen: list[tuple[str, int]] = []

    def record(message: str, exit_code: int) -> NoReturn:
        seen.append((message, exit_code))
        raise _Exited(message)

    monkeypatch.setattr(thread_child, '_exit_for_defect', record)
    return seen


class _RecordingWriter:
    """Records frames in order, as the writer thread would write them."""

    def __init__(self) -> None:
        self.frames: list[ChildFrame] = []
        self._lock = threading.Lock()

    def send(self, frame: ChildFrame) -> None:
        with self._lock:
            self.frames.append(frame)

    def send_result(self, task_name: str, frame: SharedResultFrame) -> None:
        _ = task_name
        with self._lock:
            self.frames.append(frame)

    def set_progress(self, frame: EndProgressFrame) -> None:
        _ = frame

    def clear_progress(self, dispatch: int) -> None:
        _ = dispatch

    def results(self) -> list[SharedResultFrame]:
        with self._lock:
            return [item for item in self.frames if isinstance(item, SharedResultFrame)]


class _Clock:
    """A clock that moves only when the test moves it."""

    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


def _task_id(dispatch: int) -> uuid.UUID:
    return uuid.UUID(int=dispatch)


REFUSAL_WORK = refusal('value_invalid', 'y')
"""The work of a run whose stored timeout the worker refused."""


def _frame(
    dispatch: int,
    task_name: str = 'task',
    work: dict[str, object] | None = None,
) -> core.SharedRunFrame:
    return shared_run_frame(
        dispatch=dispatch,
        task_id=_task_id(dispatch),
        task_name=task_name,
        work=work if work is not None else thread_work(1000),
        orphan_self_heal=True,
    )


def _thread_work(frame: core.SharedRunFrame) -> ThreadSeatWork:
    match frame.work:
        case core.ThreadTaskWork() | core.StoredOptionsRefused() as work:
            return work
        case core.AsyncTaskWork():
            raise AssertionError('a thread run in these tests')


type _WorkSeen = tuple[str, int] | tuple[str, str, str]
"""What a test compares of the work of a run: a thread task and its
timeout, or a refusal and its kind and reason."""


def _work_seen(work: ThreadSeatWork) -> _WorkSeen:
    match work:
        case core.ThreadTaskWork(timeout_ms=timeout_ms):
            return ('thread_task', timeout_ms)
        case core.StoredOptionsRefused(kind=kind, reason=reason):
            return ('refusal', kind, reason)


def _rss() -> RssReading:
    return RssMb(10.0)


OK_END = ResultEnvelope('"value"')


def _until(condition: Callable[[], bool]) -> None:
    deadline = time.monotonic() + WAIT_S
    while not condition():
        assert time.monotonic() < deadline, 'condition not met in time'
        time.sleep(0.005)


class TestRunTable:
    def _table(self, seats: int = 2) -> tuple[ThreadRunTable, _RecordingWriter, _Clock]:
        writer = _RecordingWriter()
        clock = _Clock()
        return ThreadRunTable(seats, writer, clock, runs=CountedRuns()), writer, clock

    def test_a_deadline_fires_at_its_time_and_once(self) -> None:
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())

        assert table._fire_due() == pytest.approx(1.0)
        assert writer.frames == []
        clock.now += 1.0
        table._fire_due()
        table._fire_due()

        assert writer.frames == [DeadlineFiredFrame(dispatch=1, task_id=_task_id(1))]

    def test_a_run_that_ends_before_its_deadline_reports_its_result(self) -> None:
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 0.999
        table._fire_due()

        _ = table.returned(1, set_running(OK_END))
        table.finish(1, RssMb(5.0))

        assert writer.frames == [
            SharedResultFrame(
                dispatch=1,
                task_id=_task_id(1),
                end=OK_END,
                started=StartReported(STARTED_AT),
                rss=RssMb(5.0),
            ),
        ]
        assert table.count() == 0

    def test_a_run_counts_for_the_run_lease_from_add_until_finish(self) -> None:
        """The run counts from ``add`` until ``finish`` queued its end: an
        idle child holds no run, so the lease does not apply to it."""
        runs = CountedRuns()
        table = ThreadRunTable(2, _RecordingWriter(), _Clock(), runs=runs)
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        assert runs.held == 1

        _ = table.returned(1, set_running(OK_END))
        assert runs.held == 1
        table.finish(1, RssMb(5.0))

        assert runs.held == 0

    def test_a_marker_that_met_the_stopped_core_reports_the_result_of_the_body(
        self,
    ) -> None:
        """The writer ends the child once this frame is written
        (``test_child_core_refusals``)."""
        table, writer, _clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        stopped = core.CoreStopped('log forwarder', 'planned panic')

        assert table.returned(1, set_running(OK_END)) == MarkerDue()
        table.marked(1, MarkerMetStoppedCore(stopped))
        table.finish(1, RssMb(5.0))

        assert writer.frames == [
            SharedResultFrame(
                dispatch=1,
                task_id=_task_id(1),
                end=CoreStoppedAfterBody(result=OK_END, stopped=stopped),
                started=StartReported(STARTED_AT),
                rss=RssMb(5.0),
            ),
        ]

    def test_a_written_marker_keeps_the_end_at_the_return(self) -> None:
        table, writer, _clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())

        _ = table.returned(1, set_running(OK_END))
        table.marked(1, MarkerDone())
        table.finish(1, RssMb(5.0))

        assert [item.end for item in writer.frames if isinstance(item, SharedResultFrame)] == [
            OK_END,
        ]

    def test_a_value_after_the_deadline_is_the_timeout(self) -> None:
        """The deadline report comes first, then the result, which drops the
        value that the task returned."""
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 1.0
        table._fire_due()

        _ = table.returned(1, set_running(OK_END))
        table.finish(1, RssMb(5.0))

        assert writer.frames == [
            DeadlineFiredFrame(dispatch=1, task_id=_task_id(1)),
            SharedResultFrame(
                dispatch=1,
                task_id=_task_id(1),
                end=SeatTimedOut(),
                started=StartReported(STARTED_AT),
                rss=RssMb(5.0),
            ),
        ]

    def test_a_body_that_ends_before_its_deadline_fixes_the_result(self) -> None:
        """The steps return before the deadline: ``body_ended`` gives
        ``BodyFirst`` (the order of the attempt span), and the deadline no
        longer fires, also when the task returns past it."""
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 0.999

        assert table.body_ended(1) == BodyFirst()
        clock.now += 1.0
        table._fire_due()
        _ = table.returned(1, set_running(OK_END))
        table.finish(1, RssMb(5.0))

        assert writer.frames == [
            SharedResultFrame(
                dispatch=1,
                task_id=_task_id(1),
                end=OK_END,
                started=StartReported(STARTED_AT),
                rss=RssMb(5.0),
            ),
        ]

    def test_a_body_that_ends_after_its_deadline_fired_is_the_timeout(self) -> None:
        """The deadline fired first: ``body_ended`` gives ``DeadlineFirst``,
        and the run ends with the timeout, the end of the attempt span."""
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 1.0
        table._fire_due()

        assert table.body_ended(1) == DeadlineFirst()
        _ = table.returned(1, set_running(OK_END))
        table.finish(1, RssMb(5.0))

        assert [item.end for item in writer.frames if isinstance(item, SharedResultFrame)] == [
            SeatTimedOut(),
        ]

    def test_a_body_past_its_deadline_that_the_thread_did_not_fire_keeps_its_result(
        self,
    ) -> None:
        """The steps return at or past the deadline before the deadline
        thread fired it: ``body_ended`` fires nothing, and the run keeps
        what it returned."""
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 5.0

        assert table.body_ended(1) == BodyFirst()
        _ = table.returned(1, set_running(OK_END))
        table.finish(1, RssMb(5.0))

        assert [type(item) for item in writer.frames] == [SharedResultFrame]
        assert [item.end for item in writer.frames if isinstance(item, SharedResultFrame)] == [
            OK_END,
        ]

    def test_a_body_that_ends_twice_is_a_defect(self) -> None:
        table, _writer, _clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        _ = table.body_ended(1)

        with pytest.raises(AssertionError, match='ended its body twice'):
            _ = table.body_ended(1)

    def test_an_ended_run_has_no_deadline_left(self) -> None:
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        _ = table.returned(1, set_running(OK_END))
        table.finish(1, RssMb(5.0))
        clock.now += 60.0

        table._fire_due()

        assert not any(isinstance(item, DeadlineFiredFrame) for item in writer.frames)

    def test_a_refusal_has_no_deadline(self) -> None:
        table, writer, clock = self._table()
        frame = _frame(1, work=REFUSAL_WORK)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 10**6

        assert table._fire_due() == DEADLINE_WAIT_MAX_S
        assert writer.frames == []

    def test_the_wait_follows_the_nearest_deadline_within_the_cap(self) -> None:
        table, _writer, _clock = self._table(3)
        for dispatch, timeout_ms in ((1, 60_000), (2, 2_500), (3, 4_000)):
            frame = _frame(dispatch, work=thread_work(timeout_ms))
            table.add(frame, _thread_work(frame), RunCancel())

        assert table._fire_due() == pytest.approx(2.5)

    def test_an_idle_table_waits_the_cap(self) -> None:
        table, _writer, _clock = self._table()
        assert table._fire_due() == DEADLINE_WAIT_MAX_S

    def test_a_run_when_every_seat_is_taken_is_a_parent_defect(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        table, _writer, _clock = self._table(1)
        first, second = _frame(1), _frame(2)
        table.add(first, _thread_work(first), RunCancel())

        with pytest.raises(_Exited):
            table.add(second, _thread_work(second), RunCancel())

        assert exits == [
            (
                'parent sent run 2 while all 1 seats are taken',
                BAD_PARENT_FRAME_EXIT_CODE,
            ),
        ]

    def test_a_dispatch_number_in_use_is_a_parent_defect(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        table, _writer, _clock = self._table(2)
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())

        with pytest.raises(_Exited):
            table.add(frame, _thread_work(frame), RunCancel())

        assert exits == [('parent sent run 1 twice', BAD_PARENT_FRAME_EXIT_CODE)]

    def test_a_return_before_the_deadline_fixes_the_end_and_ends_the_deadline(
        self,
    ) -> None:
        """The marker of the run runs past its deadline: no deadline report
        goes out, and the end stays what the task returned."""
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 0.9

        marker = table.returned(1, set_running(OK_END))
        clock.now += 0.5
        table._fire_due()
        table.finish(1, RssMb(5.0))

        assert marker == MarkerDue()
        assert writer.frames == [
            SharedResultFrame(
                dispatch=1,
                task_id=_task_id(1),
                end=OK_END,
                started=StartReported(STARTED_AT),
                rss=RssMb(5.0),
            ),
        ]

    def test_a_return_after_the_deadline_writes_no_marker(self) -> None:
        table, _writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 1.0
        table._fire_due()

        assert table.returned(1, set_running(OK_END)) == NoMarker()

    def test_a_return_at_its_deadline_not_yet_fired_writes_no_marker(self) -> None:
        """The deadline thread has not fired yet: the run keeps what it
        returned, but no time is left for a marker."""
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 1.0

        assert table.returned(1, set_running(OK_END)) == NoMarker()
        table.finish(1, RssMb(5.0))
        assert writer.results()[0].end == OK_END

    @pytest.mark.parametrize('past_deadline_s', [0.0, 0.5])
    @pytest.mark.parametrize(
        ('returned', 'end', 'started'),
        [
            (set_running(OK_END), OK_END, StartReported(STARTED_AT)),
            (
                StoppedBeforeRunning('CLAIM_LOST'),
                StoppedBeforeRunning('CLAIM_LOST'),
                StartNotReported(),
            ),
        ],
    )
    def test_a_return_at_or_past_its_deadline_not_yet_fired_keeps_its_end(
        self,
        past_deadline_s: float,
        returned: ThreadSeatReturn,
        end: SeatEnd,
        started: AttemptStart,
    ) -> None:
        """Only a deadline that fired before the return makes the run a
        timeout. A return at or past a deadline that the deadline thread has
        not fired keeps what the task returned: the return fires no deadline,
        so no deadline report goes out, before or after it."""
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 1.0 + past_deadline_s

        assert table.returned(1, returned) == NoMarker()
        assert writer.frames == []
        table._fire_due()
        table.finish(1, RssMb(5.0))

        assert writer.frames == [
            SharedResultFrame(
                dispatch=1, task_id=_task_id(1), end=end, started=started, rss=RssMb(5.0),
            ),
        ]

    def test_a_run_that_stopped_before_running_writes_no_marker(self) -> None:
        table, _writer, _clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())

        assert table.returned(1, StoppedBeforeRunning('CLAIM_LOST')) == NoMarker()

    def test_a_refusal_writes_its_marker(self) -> None:
        table, _writer, clock = self._table()
        frame = _frame(1, work=REFUSAL_WORK)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 10**6

        assert table.returned(1, set_running(OK_END)) == MarkerDue()

    def test_a_start_before_the_deadline_is_allowed_with_the_time_left(self) -> None:
        """The core checks the time left again once the pool gave the
        connection, before the statement."""
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 0.75

        assert table.start_check(1) == StartWithin(milliseconds=250)
        assert writer.frames == []

    def test_a_start_just_before_the_deadline_is_allowed(self) -> None:
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 0.999

        check = table.start_check(1)
        assert isinstance(check, StartWithin)
        assert check.milliseconds >= 1
        assert writer.frames == []

    def test_a_refusal_starts_with_no_deadline(self) -> None:
        table, _writer, clock = self._table()
        frame = _frame(1, work=REFUSAL_WORK)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 100.0

        assert table.start_check(1) == StartAllowed()

    def test_the_time_left_rounds_up_to_a_whole_millisecond(self) -> None:
        """The check of the core never passes before the deadline of the
        table: the time left rounds up, and is 1 ms at least."""
        assert _milliseconds_left(0.25) == 250
        assert _milliseconds_left(0.0001) == 1
        assert _milliseconds_left(0.0015) == 2
        assert _milliseconds_left(0.0) == 1
        assert _milliseconds_left(-0.5) == 1

    def test_a_start_that_the_core_refused_at_the_deadline_fires_it(self) -> None:
        """The core refused the start at the deadline (DeadlineBeforeStart)
        before the deadline thread reached it: the return fires the deadline
        first, so the deadline report comes first, and the run ends with the
        timeout."""
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        assert table.start_check(1) == StartWithin(milliseconds=1000)
        clock.now += 1.0

        assert table.returned(1, DeadlineBeforeStart()) == NoMarker()
        table.finish(1, RssMb(5.0))

        assert writer.frames == [
            DeadlineFiredFrame(dispatch=1, task_id=_task_id(1)),
            SharedResultFrame(
                dispatch=1,
                task_id=_task_id(1),
                end=SeatTimedOut(),
                started=StartNotReported(),
                rss=RssMb(5.0),
            ),
        ]

    def test_a_start_after_the_deadline_fires_it_and_is_refused(self) -> None:
        """The seat waited for a connection past the deadline, and the
        deadline thread has not fired it yet: the check fires it, so the
        deadline report comes first, and the run ends with the timeout."""
        table, writer, clock = self._table()
        frame = _frame(1)
        table.add(frame, _thread_work(frame), RunCancel())
        clock.now += 1.0

        assert table.start_check(1) == DeadlineBeforeStart()
        assert table.returned(1, DeadlineBeforeStart()) == NoMarker()
        table.finish(1, RssMb(5.0))

        assert writer.frames == [
            DeadlineFiredFrame(dispatch=1, task_id=_task_id(1)),
            SharedResultFrame(
                dispatch=1,
                task_id=_task_id(1),
                end=SeatTimedOut(),
                started=StartNotReported(),
                rss=RssMb(5.0),
            ),
        ]

    def test_the_deadline_thread_fires_on_the_real_clock_and_stops(self) -> None:
        writer = _RecordingWriter()
        table = ThreadRunTable(1, writer, runs=CountedRuns())
        thread = threading.Thread(target=table.serve_deadlines, daemon=True)
        thread.start()
        frame = _frame(1)
        started = time.monotonic()
        table.add(frame, _thread_work(frame), RunCancel())

        _until(lambda: bool(writer.frames))
        fired_after_s = time.monotonic() - started
        table.stop()
        thread.join(WAIT_S)

        assert writer.frames == [DeadlineFiredFrame(dispatch=1, task_id=_task_id(1))]
        assert 1.0 <= fired_after_s < 1.5
        assert not thread.is_alive()


class _Program:
    """Each run calls the behavior registered for its task name, and sets
    its row RUNNING, but a task named in ``not_running``, and a task named in
    ``refused``, whose start is refused for good (``START_REFUSED``). A task named in
    ``checks_start`` asks ``start_check`` first, as the RUNNING update does.
    A run that sets its row RUNNING records the order that ``body_end``
    gives when its behavior returned, as the attempt span reads it. Each
    marker is recorded with its run, then calls ``marker``."""

    def __init__(self, behaviors: dict[str, Callable[[], str]]) -> None:
        self._behaviors = behaviors
        self.threads: list[str] = []
        self.not_running: set[str] = set()
        self.refused: set[str] = set()
        self.checks_start: set[str] = set()
        self.orders: dict[int, BodyEndOrder] = {}
        self.markers: list[int] = []
        self.marker: Callable[[], None] = lambda: None
        self._lock = threading.Lock()

    def run(
        self,
        frame: core.SharedRunFrame,
        work: ThreadSeatWork,
        start_check: Callable[[], StartCheck],
        body_end: Callable[[], BodyEndOrder],
        cancel: RunCancel,
        end_path: EndPath | NoEndPath,
    ) -> ThreadSeatReturn:
        _ = work, cancel, end_path
        if frame.task_name in self.checks_start:
            match start_check():
                case DeadlineBeforeStart() as passed:
                    return passed
                case StartAllowed() | StartWithin():
                    pass
        with self._lock:
            self.threads.append(threading.current_thread().name)
        if frame.task_name in self.refused:
            return StoppedBeforeRunning('START_REFUSED')
        end = ResultEnvelope(self._behaviors[frame.task_name]())
        if frame.task_name in self.not_running:
            return StoppedBeforeRunning('CLAIM_LOST')
        order = body_end()
        with self._lock:
            self.orders[frame.dispatch] = order
        return set_running(end)

    def mark_finalizing(self, frame: core.SharedRunFrame) -> MarkerDone:
        with self._lock:
            self.markers.append(frame.dispatch)
        self.marker()
        return MarkerDone()


@pytest.fixture
def seats_of() -> (
    Iterator[
        Callable[..., tuple[ThreadSeats, ThreadRunTable, _RecordingWriter, _Program]]
    ]
):
    started: list[ThreadSeats] = []

    def build(
        seats: int,
        behaviors: dict[str, Callable[[], str]],
    ) -> tuple[ThreadSeats, ThreadRunTable, _RecordingWriter, _Program]:
        writer = _RecordingWriter()
        table = ThreadRunTable(seats, writer, runs=CountedRuns())
        program = _Program(behaviors)
        seat_threads = ThreadSeats(seats, table, program, _rss)
        seat_threads.start()
        started.append(seat_threads)
        return seat_threads, table, writer, program

    yield build
    for seat_threads in started:
        seat_threads.stop(WAIT_S)


def _give(table: ThreadRunTable, seats: ThreadSeats, frame: core.SharedRunFrame) -> RunCancel:
    work = _thread_work(frame)
    cancel = RunCancel()
    table.add(frame, work, cancel)
    seats.give(frame, work, cancel)
    return cancel


class TestSeatThreads:
    def test_every_seat_runs_at_once_each_on_its_own_thread(
        self,
        seats_of: Callable[
            ..., tuple[ThreadSeats, ThreadRunTable, _RecordingWriter, _Program]
        ],
    ) -> None:
        release = threading.Event()
        arrived = threading.Semaphore(0)

        def hold() -> str:
            arrived.release()
            return 'held' if release.wait(WAIT_S) else 'not released'

        seats, table, writer, program = seats_of(3, {'hold': hold})
        try:
            for dispatch in (1, 2, 3):
                _give(table, seats, _frame(dispatch, 'hold'))
            for _ in range(3):
                assert arrived.acquire(timeout=WAIT_S)
            assert writer.results() == []
        finally:
            release.set()
        _until(lambda: len(writer.results()) == 3)
        assert len(set(program.threads)) == 3
        assert all(name.startswith('horsies-seat-') for name in program.threads)

    def test_a_free_seat_takes_the_next_run_while_others_still_run(
        self,
        seats_of: Callable[
            ..., tuple[ThreadSeats, ThreadRunTable, _RecordingWriter, _Program]
        ],
    ) -> None:
        release_long = threading.Event()

        def long() -> str:
            return 'long' if release_long.wait(WAIT_S) else 'not released'

        seats, table, writer, _program = seats_of(
            2, {'long': long, 'short': lambda: 'short'}
        )
        try:
            _give(table, seats, _frame(1, 'long'))
            _give(table, seats, _frame(2, 'short'))
            _until(lambda: len(writer.results()) == 1)
            _give(table, seats, _frame(3, 'short'))
            _until(lambda: len(writer.results()) == 2)
            assert [frame.dispatch for frame in writer.results()] == [2, 3]
        finally:
            release_long.set()
        _until(lambda: len(writer.results()) == 3)

    def test_a_seat_whose_start_is_refused_ends_with_start_refused_and_the_child_serves_on(
        self,
        exits: list[tuple[str, int]],
        seats_of: Callable[
            ..., tuple[ThreadSeats, ThreadRunTable, _RecordingWriter, _Program]
        ],
    ) -> None:
        """The refused seat reports ``START_REFUSED`` with no start. A run on
        another seat of the same child keeps running and reports its own
        result. The child does not exit."""
        release = threading.Event()

        def hold() -> str:
            return 'held' if release.wait(WAIT_S) else 'not released'

        seats, table, writer, program = seats_of(
            2, {'hold': hold, 'refused': lambda: 'never runs'}
        )
        program.refused = {'refused'}
        try:
            _give(table, seats, _frame(1, 'hold'))
            _give(table, seats, _frame(2, 'refused'))
            _until(lambda: len(writer.results()) == 1)
            first = writer.results()[0]
            assert first.dispatch == 2
            assert first.end == StoppedBeforeRunning('START_REFUSED')
            assert first.started == StartNotReported()
        finally:
            release.set()
        _until(lambda: len(writer.results()) == 2)

        second = writer.results()[1]
        assert second.dispatch == 1
        assert second.end == ResultEnvelope('held')
        assert exits == []

    @pytest.mark.filterwarnings('ignore::pytest.PytestUnhandledThreadExceptionWarning')
    def test_a_task_that_escapes_the_seat_runner_ends_the_child(
        self,
        monkeypatch: pytest.MonkeyPatch,
        seats_of: Callable[
            ..., tuple[ThreadSeats, ThreadRunTable, _RecordingWriter, _Program]
        ],
    ) -> None:
        exited = threading.Event()
        seen: list[tuple[str, int]] = []

        def record(message: str, exit_code: int) -> NoReturn:
            seen.append((message, exit_code))
            exited.set()
            raise SystemExit(exit_code)

        monkeypatch.setattr(thread_child, '_exit_for_defect', record)

        def escape() -> str:
            raise RuntimeError('escaped')

        seats, table, writer, _program = seats_of(1, {'escape': escape})
        _give(table, seats, _frame(1, 'escape'))

        assert exited.wait(WAIT_S)
        assert seen == [
            (
                f'task {_task_id(1)} escaped the seat runner: RuntimeError: escaped',
                CHILD_DEFECT_EXIT_CODE,
            ),
        ]
        assert writer.results() == []


class TestTheMarkerOfASeatThread:
    """On real seat threads, the end of a run is fixed at its return, then
    the marker runs, then the end is reported."""

    def test_a_return_before_the_deadline_keeps_its_result_when_the_marker_crosses_it(
        self,
        seats_of: Callable[
            ..., tuple[ThreadSeats, ThreadRunTable, _RecordingWriter, _Program]
        ],
    ) -> None:
        def returns_near_the_deadline() -> str:
            time.sleep(DEADLINE_S - 0.05)
            return 'done'

        seats, table, writer, program = seats_of(1, {'near': returns_near_the_deadline})
        program.marker = lambda: time.sleep(0.3)
        deadlines = threading.Thread(target=table.serve_deadlines, daemon=True)
        deadlines.start()
        try:
            _give(
                table,
                seats,
                _frame(1, 'near', work=thread_work(MIN_TASK_TIMEOUT_MS)),
            )
            _until(lambda: len(writer.results()) == 1)
        finally:
            table.stop()
            deadlines.join(WAIT_S)

        assert not any(isinstance(item, DeadlineFiredFrame) for item in writer.frames)
        assert writer.results()[0].end == ResultEnvelope('done')
        assert program.markers == [1]
        assert program.orders == {1: BodyFirst()}

    def test_a_run_that_timed_out_writes_no_marker(
        self,
        seats_of: Callable[
            ..., tuple[ThreadSeats, ThreadRunTable, _RecordingWriter, _Program]
        ],
    ) -> None:
        def late() -> str:
            time.sleep(DEADLINE_S + 0.15)
            return 'late'

        seats, table, writer, program = seats_of(1, {'late': late})
        deadlines = threading.Thread(target=table.serve_deadlines, daemon=True)
        deadlines.start()
        try:
            _give(
                table,
                seats,
                _frame(1, 'late', work=thread_work(MIN_TASK_TIMEOUT_MS)),
            )
            _until(lambda: len(writer.results()) == 1)
        finally:
            table.stop()
            deadlines.join(WAIT_S)

        assert program.markers == []
        assert [type(item).__name__ for item in writer.frames] == [
            'DeadlineFiredFrame',
            'SharedResultFrame',
        ]
        assert writer.results()[0].end == SeatTimedOut()
        assert program.orders == {1: DeadlineFirst()}

    def test_the_end_report_follows_the_marker(
        self,
        seats_of: Callable[
            ..., tuple[ThreadSeats, ThreadRunTable, _RecordingWriter, _Program]
        ],
    ) -> None:
        release = threading.Event()
        results_at_marker: list[int] = []
        seats, table, writer, program = seats_of(1, {'quick': lambda: 'quick'})

        def held() -> None:
            results_at_marker.append(len(writer.results()))
            assert release.wait(WAIT_S)

        program.marker = held
        try:
            _give(table, seats, _frame(1, 'quick'))
            _until(lambda: len(program.markers) == 1)
            time.sleep(0.05)
            assert writer.results() == []
        finally:
            release.set()
        _until(lambda: len(writer.results()) == 1)

        assert results_at_marker == [0]


class _Taker:
    """Records the runs that ``serve_runs`` hands to the seats."""

    def __init__(self) -> None:
        self.given: list[tuple[int, ThreadSeatWork]] = []
        self.cancels: list[RunCancel] = []

    def give(self, frame: core.SharedRunFrame, work: ThreadSeatWork, cancel: RunCancel) -> None:
        self.given.append((frame.dispatch, work))
        self.cancels.append(cancel)


class TestServeRuns:
    def _serve(self, taker: _Taker, *frames: WorkFrame) -> ThreadRunTable:
        """Serve ``frames``. Each test ends them with a stop frame, so a run
        that a defect should refuse ends the loop instead of a wait."""
        inbox = ParentFrameInbox()
        for frame in frames:
            inbox.put(frame)
        table = ThreadRunTable(2, _RecordingWriter(), _Clock(), runs=CountedRuns())
        serve_runs(inbox, table, taker)
        return table

    def test_runs_go_to_the_seats_until_the_stop(self) -> None:
        taker = _Taker()
        table = ThreadRunTable(2, _RecordingWriter(), _Clock(), runs=CountedRuns())
        inbox = ParentFrameInbox()
        inbox.put(_frame(1))
        inbox.put(_frame(2, work=REFUSAL_WORK))

        def end_runs_then_stop() -> None:
            try:
                _until(lambda: len(taker.given) == 2)
                for dispatch in (1, 2):
                    _ = table.returned(dispatch, set_running(OK_END))
                    table.finish(dispatch, RssMb(1.0))
            finally:
                inbox.put(stop_frame())

        stopper = threading.Thread(target=end_runs_then_stop)
        stopper.start()
        serve_runs(inbox, table, taker)
        stopper.join(WAIT_S)

        assert [(dispatch, _work_seen(work)) for dispatch, work in taker.given] == [
            (1, ('thread_task', 1000)),
            (2, ('refusal', 'TIMEOUT_VALUE_INVALID', 'y')),
        ]
        assert table.count() == 0

    def test_a_stop_while_runs_are_in_flight_is_a_parent_defect(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        taker = _Taker()
        with pytest.raises(_Exited):
            self._serve(taker, _frame(1), _frame(2), stop_frame())
        assert [dispatch for dispatch, _work in taker.given] == [1, 2]
        assert exits == [
            (
                'parent sent a stop frame while 2 runs are in flight',
                BAD_PARENT_FRAME_EXIT_CODE,
            ),
        ]

    def test_a_stop_with_no_run_in_flight_returns(self) -> None:
        taker = _Taker()
        table = self._serve(taker, stop_frame())
        assert table.count() == 0
        assert taker.given == []

    def test_the_task_work_of_a_shared_async_child_is_a_parent_defect(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        taker = _Taker()
        with pytest.raises(_Exited):
            self._serve(
                taker,
                _frame(1, work=async_work(1000, 100)),
                stop_frame(),
            )
        assert taker.given == []
        assert exits == [
            (
                'parent sent run 1 of a shared async child to a shared thread child',
                BAD_PARENT_FRAME_EXIT_CODE,
            ),
        ]

    def test_an_isolated_run_frame_is_a_parent_defect(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        run = run_frame(task_id=_task_id(99))
        with pytest.raises(_Exited):
            self._serve(_Taker(), run, stop_frame())
        assert exits == [
            (
                'parent sent an isolated run frame to a shared thread child',
                BAD_PARENT_FRAME_EXIT_CODE,
            ),
        ]


class TestAnOperatorCancel:
    """``ThreadRunTable.cancel``: an operator cancel of a run before its
    deadline and before its body returned. The thread runs on; the body
    reads the cancel state, and the end is the cancel."""

    def _table(self) -> tuple[ThreadRunTable, _RecordingWriter, _Clock]:
        writer = _RecordingWriter()
        clock = _Clock()
        return ThreadRunTable(2, writer, clock, runs=CountedRuns()), writer, clock

    def test_a_cancel_while_the_body_runs_is_reported_at_once_and_ends_the_run(
        self,
    ) -> None:
        table, writer, _clock = self._table()
        frame = _frame(1)
        cancel = RunCancel()
        table.add(frame, _thread_work(frame), cancel)
        _ = cancel.begin_body()

        table.cancel(1, _task_id(1), CancelCause.OPERATOR)

        assert writer.frames == [CancelFiredFrame(dispatch=1, task_id=_task_id(1))]
        assert cancel.cell.state() == CancelRequested(cause=CancelCause.OPERATOR)
        assert table.body_ended(1) == ParentStopFirst(cause=CancelCause.OPERATOR)
        cancel.end_body()
        assert table.returned(1, set_running(OK_END)) == NoMarker()
        table.finish(1, RssMb(5.0))
        assert writer.frames[1] == SharedResultFrame(
            dispatch=1,
            task_id=_task_id(1),
            end=SeatCancelled(body=CancelledBody.RAN),
            started=StartReported(STARTED_AT),
            rss=RssMb(5.0),
        )

    def test_a_lost_claim_while_the_body_runs_gives_the_span_its_own_cause(
        self,
    ) -> None:
        table, writer, _clock = self._table()
        frame = _frame(1)
        cancel = RunCancel()
        table.add(frame, _thread_work(frame), cancel)
        _ = cancel.begin_body()

        table.cancel(1, _task_id(1), CancelCause.CLAIM_LOST)

        assert writer.frames == [CancelFiredFrame(dispatch=1, task_id=_task_id(1))]
        assert cancel.cell.state() == CancelRequested(cause=CancelCause.CLAIM_LOST)
        assert table.body_ended(1) == ParentStopFirst(cause=CancelCause.CLAIM_LOST)

    def test_a_cancel_before_the_body_is_reported_with_the_end(self) -> None:
        table, writer, _clock = self._table()
        frame = _frame(1)
        cancel = RunCancel()
        table.add(frame, _thread_work(frame), cancel)

        table.cancel(1, _task_id(1), CancelCause.OPERATOR)
        assert writer.frames == []
        assert cancel.begin_body() == SkipTheBody()
        skipped = RunCancelled(body=CancelledBody.NOT_STARTED, started_at=STARTED_AT)
        assert table.returned(1, skipped) == NoMarker()
        table.finish(1, RssMb(5.0))

        assert writer.frames == [
            CancelFiredFrame(dispatch=1, task_id=_task_id(1)),
            SharedResultFrame(
                dispatch=1,
                task_id=_task_id(1),
                end=SeatCancelled(body=CancelledBody.NOT_STARTED),
                started=StartReported(STARTED_AT),
                rss=RssMb(5.0),
            ),
        ]

    def test_the_deadline_after_a_cancel_does_not_fire(self) -> None:
        table, writer, clock = self._table()
        frame = _frame(1)
        cancel = RunCancel()
        table.add(frame, _thread_work(frame), cancel)
        _ = cancel.begin_body()
        table.cancel(1, _task_id(1), CancelCause.OPERATOR)

        clock.now += 5.0
        _ = table._fire_due()

        assert writer.frames == [CancelFiredFrame(dispatch=1, task_id=_task_id(1))]
        assert cancel.cell.state() == CancelRequested(cause=CancelCause.OPERATOR)

    def test_the_deadline_sets_the_cancel_state_and_a_later_cancel_is_ignored(
        self,
    ) -> None:
        table, writer, clock = self._table()
        frame = _frame(1)
        cancel = RunCancel()
        table.add(frame, _thread_work(frame), cancel)
        _ = cancel.begin_body()
        clock.now += 1.0
        _ = table._fire_due()

        table.cancel(1, _task_id(1), CancelCause.OPERATOR)
        _ = table.returned(1, set_running(OK_END))
        table.finish(1, RssMb(5.0))

        assert cancel.cell.state() == CancelRequested(cause=CancelCause.DEADLINE)
        assert [type(frame).__name__ for frame in writer.frames] == [
            'DeadlineFiredFrame',
            'SharedResultFrame',
        ]
        assert writer.results()[0].end == SeatTimedOut()

    def test_a_cancel_after_the_body_returned_is_ignored(self) -> None:
        table, writer, _clock = self._table()
        frame = _frame(1)
        cancel = RunCancel()
        table.add(frame, _thread_work(frame), cancel)
        _ = cancel.begin_body()
        assert table.body_ended(1) == BodyFirst()

        table.cancel(1, _task_id(1), CancelCause.OPERATOR)
        cancel.end_body()
        _ = table.returned(1, set_running(OK_END))
        table.finish(1, RssMb(5.0))

        assert cancel.cell.state() == CancelNotRequested()
        assert writer.results()[0].end == OK_END

    def test_a_cancel_of_a_run_that_the_child_does_not_run_is_ignored(self) -> None:
        table, writer, _clock = self._table()
        frame = _frame(1)
        cancel = RunCancel()
        table.add(frame, _thread_work(frame), cancel)

        table.cancel(2, _task_id(2), CancelCause.OPERATOR)
        table.cancel(1, _task_id(3), CancelCause.OPERATOR)

        assert writer.frames == []
        assert cancel.cell.state() == CancelNotRequested()

    def test_serve_runs_gives_the_cancel_to_its_run(self) -> None:
        taker = _Taker()
        writer = _RecordingWriter()
        table = ThreadRunTable(2, writer, _Clock(), runs=CountedRuns())
        inbox = ParentFrameInbox()
        inbox.put(_frame(1))
        inbox.put(shared_cancel_frame(dispatch=1, task_id=_task_id(1)))

        def end_then_stop() -> None:
            try:
                _until(lambda: _kept(table))
                assert taker.cancels[0].begin_body() == SkipTheBody()
                _ = table.returned(
                    1, RunCancelled(body=CancelledBody.NOT_STARTED, started_at=STARTED_AT),
                )
                table.finish(1, RssMb(1.0))
            finally:
                inbox.put(stop_frame())

        stopper = threading.Thread(target=end_then_stop)
        stopper.start()
        serve_runs(inbox, table, taker)
        stopper.join(WAIT_S)

        assert writer.results()[0].end == SeatCancelled(body=CancelledBody.NOT_STARTED)

    def test_the_cancel_of_an_isolated_run_is_a_parent_defect(
        self,
        exits: list[tuple[str, int]],
    ) -> None:
        inbox = ParentFrameInbox()
        inbox.put(isolated_cancel_frame(task_id=_task_id(1)))
        inbox.put(stop_frame())
        with pytest.raises(_Exited):
            serve_runs(inbox, ThreadRunTable(1, _RecordingWriter(), _Clock(), runs=CountedRuns()), _Taker())
        assert exits == [
            (
                'parent sent the cancel of an isolated run to a shared thread child',
                BAD_PARENT_FRAME_EXIT_CODE,
            ),
        ]


def _kept(table: ThreadRunTable) -> bool:
    """Whether run 1 of ``table`` is held and took an operator cancel."""
    with table._lock:
        run = table._runs.get(1)
        match run:
            case None:
                return False
            case _:
                return isinstance(run.state, thread_child._StoppedByParent)


def _frame_references(frames: list[core.SharedRunFrame]) -> list[int]:
    return [references_to(frames, index) for index in range(len(frames))]


class _ForgetfulTaker:
    """The ``RunTaker`` of the test of ``serve_runs``: it counts the runs and
    keeps none of their arguments."""

    def __init__(self) -> None:
        self.given = 0

    def give(self, frame: core.SharedRunFrame, work: ThreadSeatWork, cancel: RunCancel) -> None:
        self.given += 1


class TestARunFrameIsFreedOnceTaken:
    """A seat thread keeps no run frame while it waits for the next job."""

    def test_an_idle_seat_holds_none_of_the_frames_it_ran(
        self,
        seats_of: Callable[
            ..., tuple[ThreadSeats, ThreadRunTable, _RecordingWriter, _Program]
        ],
    ) -> None:
        """``RUN_FRAMES`` frames run to their ends on one seat. Once the seat
        waits for the next job, each frame has only the reference of the list
        of the test (``references_of_a_frame_nobody_else_holds``)."""
        seats, table, writer, _program = seats_of(1, {'small': lambda: 'small'})
        frames = [_frame(dispatch, 'small') for dispatch in range(1, RUN_FRAMES + 1)]

        for index in range(RUN_FRAMES):
            _ = _give(table, seats, frames[index])
            _until(lambda: len(writer.results()) == index + 1)
        free = [references_of_a_frame_nobody_else_holds()] * RUN_FRAMES
        _until(lambda: _frame_references(frames) == free)

        assert _frame_references(frames) == free

    def test_the_serve_loop_holds_none_of_the_frames_it_took(self) -> None:
        """``serve_runs`` takes ``RUN_FRAMES`` frames, hands each to a taker
        that keeps nothing, and the runs end. While the loop waits for the
        next frame, each frame has only the reference of the list of the
        test (``references_of_a_frame_nobody_else_holds``)."""
        taker = _ForgetfulTaker()
        table = ThreadRunTable(RUN_FRAMES, _RecordingWriter(), _Clock(), runs=CountedRuns())
        inbox = ParentFrameInbox()
        frames = [_frame(dispatch) for dispatch in range(1, RUN_FRAMES + 1)]
        served = threading.Thread(target=serve_runs, args=(inbox, table, taker))
        served.start()
        try:
            for index in range(RUN_FRAMES):
                inbox.put(frames[index])
            _until(lambda: taker.given == RUN_FRAMES)
            for dispatch in range(1, RUN_FRAMES + 1):
                _ = table.returned(dispatch, set_running(OK_END))
                table.finish(dispatch, RssMb(1.0))
            free = [references_of_a_frame_nobody_else_holds()] * RUN_FRAMES
            _until(lambda: _frame_references(frames) == free)
            counts = _frame_references(frames)
        finally:
            inbox.put(stop_frame())
            served.join(WAIT_S)

        assert counts == free
