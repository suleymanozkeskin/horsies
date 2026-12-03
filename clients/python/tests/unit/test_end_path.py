"""The end path of a run in a shared child: the encode of its result in
slices, with the latch, the stop rule, the progress and the writer lanes.

An event loop whose ``time()`` only a test moves runs the shared async cases,
so no test sleeps for a deadline. The thread cases use a table clock that a
test moves.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import contextvars
import json
import threading
import time
import uuid
from collections.abc import Awaitable, Callable, Iterator
from datetime import UTC, datetime, timedelta
from typing import Any, ClassVar, Final, NoReturn
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pydantic import BaseModel, JsonValue, SecretStr, field_serializer, field_validator

import horsies._core as core
from horsies.core.app import Horsies
from horsies.core.codec.encode_plan import (
    END_SLICE_BYTES,
    END_SLICE_UNIT_WEIGHT,
    END_SLICE_VALUES,
    EncodePlanCompiled,
    encode_plan_of,
)
from horsies.core.codec.excluded_spans import NO_EXCLUDED_SPANS, ExcludedSpans
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.tasks import Execution, TaskError
from horsies.core.task_runtime import CancelCause
from horsies.core.telemetry.attempt_span import (
    BodyEndOrder,
    ClaimLost,
    NO_ATTEMPT_SPANS,
    OtelAttemptSpans,
    ParentStopFirst,
    ProviderFlush,
    RunCancelledByOperator,
    SpansFlushed,
    use_attempt_spans,
)
from horsies.core.types.result import Err, Ok, Result
from horsies.core.worker import child_runner, end_path, shared_child, shared_runner
from horsies.core.worker.child_frames import (
    BlockingRun,
    CancelFiredFrame,
    ChildFrame,
    DeadlineFiredFrame,
    EndProgressFrame,
    RssMb,
    SeatCancelled,
    SeatTimedOut,
    SecondCancelFrame,
    SharedResultFrame,
    StartNotReported,
)
from horsies.core.logging import NoSpanIds
from horsies.core.worker.child_inbox import ParentFrameInbox
from horsies.core.worker.end_path import (
    CancelOnlyEndPath,
    EndPath,
    NoEndPath,
    encoded_body_end_in_slices,
    encoded_body_end_in_thread_slices,
)
from horsies.core.worker.loop_watchdog import LoopWatchdog
from horsies.core.worker import loop_watchdog
from horsies.core.worker.run_cancel import (
    AlreadyStopped,
    BodyPhase,
    Latched,
    RunCancel,
)
from horsies.core.worker.run_mark import RUN_MARK, RunMark
from horsies.core.worker.run_return import (
    BodyInterrupted,
    CancelledBody,
    EncodedResult,
    MarkerDone,
    MarkerEnd,
    ResultEnvelope,
    NothingRaised,
    ResultFailed,
)
from horsies.core.worker.shared_child import FrameWriter, SeatLoop, SeatReturn
from horsies.core.worker import thread_child
from horsies.core.worker.thread_child import ThreadRunTable, _ThreadEndPath
from tests.fixtures.core_frames import (
    async_work,
    shared_cancel_frame,
    shared_run_frame,
    stop_frame,
    thread_work,
)
from tests.fixtures.run_count import CountedRuns
from tests.fixtures.run_return import STARTED as STARTED_RUN
from tests.fixtures.run_return import set_running, text_of_envelope

pytestmark = [pytest.mark.unit]

SCENARIO_TURNS: Final = 2_000_000
"""The most loop turns that a test waits for an event of the code under test."""

PLAIN_VALUES: Final = 4 * END_SLICE_VALUES + 10
"""A list of this many integers needs five slices: one credit for each value,
and one for the list."""

DEADLINE_MS: Final = 1_000
GRACE_MS: Final = 1_000


class _TaskType:
    """A task with the declared ok type ``ok_type``, as the encode reads it."""

    def __init__(self, ok_type: Any) -> None:
        self.task_ok_type = ok_type


INT_LIST: Final = _TaskType(list[int])


class _Stamped(BaseModel):
    at: datetime
    count: int


class _MovedClockLoop(asyncio.SelectorEventLoop):
    """A loop whose ``time()`` only the test moves. A timer is due once the
    test moved the clock to it; the loop turns at once while a task yields, so
    a moved clock is seen at the next turn."""

    def __init__(self) -> None:
        super().__init__()
        self.now = 5_000.0

    def time(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _run_on_moved_loop(scenario: Callable[[_MovedClockLoop], Awaitable[None]]) -> None:
    """Run ``scenario`` on a ``_MovedClockLoop``."""

    async def main() -> None:
        loop = asyncio.get_running_loop()
        assert isinstance(loop, _MovedClockLoop)
        await scenario(loop)

    with asyncio.Runner(loop_factory=_MovedClockLoop) as runner:
        runner.run(main())


async def _until(condition: Callable[[], bool]) -> None:
    """Yield to the loop until ``condition`` holds."""
    for _ in range(SCENARIO_TURNS):
        if condition():
            return
        await asyncio.sleep(0)
    raise AssertionError('the condition did not hold in time')


class _Slices:
    """Counts the slices of the walks and runs a hook before a chosen slice:
    an event that comes during the encode of a result, between two slices."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.count = 0
        self.hooks: dict[int, Callable[[], None]] = {}
        self.events: list[str] = []
        real = end_path.advance_one_pass_walk

        def counted(walk: child_runner.OnePassWalk) -> child_runner.WalkSlice:
            self.count += 1
            self.events.append('slice')
            hook = self.hooks.get(self.count)
            if hook is not None:
                hook()
            return real(walk)

        monkeypatch.setattr(end_path, 'advance_one_pass_walk', counted)


class _Exited(BaseException):
    """Raised by the patched defect exit, as the real one ends the process."""


@pytest.fixture(autouse=True)
def defect_exits_raise(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    """A defect exit of the child (of the shared async or the thread child)
    is recorded and raises in the test, so a failing test reports instead of
    ending the test process. A defect that a loop swallowed still fails the
    test at its end."""
    seen: list[str] = []

    def raise_instead(message: str, exit_code: int) -> NoReturn:
        seen.append(f'{exit_code}: {message}')
        raise _Exited(f'{exit_code}: {message}')

    monkeypatch.setattr(shared_child, '_exit_for_defect', raise_instead)
    monkeypatch.setattr(thread_child, '_exit_for_defect', raise_instead)
    yield seen
    assert not seen, f'a defect exit happened in the test: {seen}'


@pytest.fixture
def slices(monkeypatch: pytest.MonkeyPatch) -> _Slices:
    return _Slices(monkeypatch)


def _body_cancel() -> RunCancel:
    """The cancel of a run whose body is running."""
    cancel = RunCancel()
    _ = cancel.begin_body()
    return cancel


def _envelope_text(result: EncodedResult) -> str:
    return text_of_envelope(result.envelope.text)


def _error_text(result: EncodedResult) -> str:
    """The envelope of a failed result, as text."""
    text = _envelope_text(result)
    assert 'WORKER_SERIALIZATION_ERROR' in text, text
    return text


async def _encode(
    value: Any,
    task: Any,
    end: EndPath,
    loop: _MovedClockLoop,
    spans: ExcludedSpans = NO_EXCLUDED_SPANS,
) -> EncodedResult:
    ended = await encoded_body_end_in_slices('task', task, Ok(value), spans, end, loop.time)
    assert isinstance(ended, EncodedResult), ended
    return ended


# ---------------------------------------------------------------- app and seats

APP = Horsies(
    AppConfig(
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=1),
        database=PostgresConfig(
            database_url=SecretStr('postgresql://u:p@localhost/unused'),
        ),
    ),
)
RETURNED: list[Any] = []
"""The values that the tasks of this file returned, newest last."""
GATE = threading.Event()


@APP.task(name='ep_big', execution=Execution.SHARED_ASYNC, timeout_ms=DEADLINE_MS)
async def ep_big(*, count: int) -> Result[list[int], TaskError]:
    await asyncio.sleep(0)
    values = list(range(count))
    RETURNED.append(values)
    return Ok(values)


@APP.task(name='ep_not_finite', execution=Execution.SHARED_ASYNC, timeout_ms=DEADLINE_MS)
async def ep_not_finite(*, count: int) -> Result[list[float], TaskError]:
    await asyncio.sleep(0)
    return Ok([1.0] * count + [float('nan')])


@APP.task(name='ep_small', execution=Execution.SHARED_ASYNC, timeout_ms=DEADLINE_MS)
async def ep_small() -> Result[int, TaskError]:
    await _wait_for_gate()
    return Ok(1)


@APP.task(name='ep_catches_cancel', execution=Execution.SHARED_ASYNC, timeout_ms=DEADLINE_MS)
async def ep_catches_cancel(*, count: int) -> Result[list[int], TaskError]:
    try:
        await _wait_for_gate()
    except asyncio.CancelledError:
        pass
    return Ok(list(range(count)))


async def _wait_for_gate() -> None:
    while not GATE.is_set():
        await asyncio.sleep(0)


class _Writer:
    """Records the frames of a seat loop with the slice count at the time
    they were queued, as the writer thread would write them."""

    def __init__(self, slices: _Slices) -> None:
        self._slices = slices
        self.frames: list[ChildFrame] = []
        self.at_slice: list[int] = []
        self.progress: list[EndProgressFrame] = []
        self.cleared: list[int] = []

    def send(self, frame: ChildFrame) -> None:
        self.frames.append(frame)
        self.at_slice.append(self._slices.count)
        self._slices.events.append(type(frame).__name__)

    def send_result(self, task_name: str, frame: Any) -> None:
        _ = task_name
        self.send(frame)

    def set_progress(self, frame: EndProgressFrame) -> None:
        self.progress.append(frame)

    def clear_progress(self, dispatch: int) -> None:
        self.cleared.append(dispatch)

    def kinds(self, dispatch: int) -> list[str]:
        return [
            type(frame).__name__
            for frame in self.frames
            if getattr(frame, 'dispatch', None) == dispatch
        ]

    def results(self) -> list[SharedResultFrame]:
        return [frame for frame in self.frames if isinstance(frame, SharedResultFrame)]


class _Seats:
    """``StartedSeats`` that runs the real ``run_seat_task`` over the
    replaced database steps."""

    def __init__(self) -> None:
        self.marks: list[int] = []
        self.started: list[int] = []

    async def run(
        self,
        frame: core.SharedRunFrame,
        body_end: Callable[[], BodyEndOrder],
        cancel: RunCancel,
        spans: ExcludedSpans,
        end_path: EndPath | NoEndPath,
    ) -> SeatReturn:
        self.started.append(frame.dispatch)
        return await shared_runner.run_seat_task(frame, body_end, cancel, spans, end_path)

    async def mark_finalizing(self, frame: core.SharedRunFrame) -> MarkerEnd:
        self.marks.append(frame.dispatch)
        return MarkerDone()


def _frame(dispatch: int, task_name: str, **kwargs: Any) -> core.SharedRunFrame:
    return shared_run_frame(
        dispatch=dispatch,
        task_id=uuid.UUID(int=dispatch),
        task_name=task_name,
        work=async_work(DEADLINE_MS, GRACE_MS),
        orphan_self_heal=True,
        input_json=json.dumps(kwargs),
    )


def _seat_scenario(
    seats: int,
    slices: _Slices,
    scenario: Callable[[_MovedClockLoop, ParentFrameInbox, _Writer, _Seats], Awaitable[None]],
) -> tuple[_Writer, _Seats]:
    """Run ``scenario`` beside a real seat loop on a moved clock."""
    writer = _Writer(slices)
    started = _Seats()
    inbox = ParentFrameInbox()
    GATE.clear()
    RETURNED.clear()

    async def with_loop(loop: _MovedClockLoop) -> None:
        seat_loop = SeatLoop(seats, 4, writer, lambda: RssMb(1.0), CountedRuns())  # type: ignore[arg-type]
        seat_loop.install_marks()
        serving = asyncio.ensure_future(seat_loop.serve(inbox, started))
        try:
            await scenario(loop, inbox, writer, started)
        finally:
            GATE.set()
        inbox.put(stop_frame())
        await serving

    with (
        patch.object(shared_runner, 'confirm_until_not_resumed', AsyncMock(return_value=STARTED_RUN)),
        patch.object(child_runner, 'get_current_app', MagicMock(return_value=APP)),
    ):
        _run_on_moved_loop(with_loop)
    return writer, started


# ---------------------------------------------------------------- 1: slices


class TestTheSlices:
    def test_n_plain_values_yield_one_slice_per_budget_and_a_task_runs_between_slices(
        self, slices: _Slices
    ) -> None:
        """Test 1."""

        async def scenario(loop: _MovedClockLoop) -> None:
            async def ticker() -> None:
                while True:
                    slices.events.append('turn')
                    await asyncio.sleep(0)

            ticking = asyncio.ensure_future(ticker())
            result = await _encode(
                list(range(PLAIN_VALUES)), INT_LIST, CancelOnlyEndPath(_body_cancel()), loop,
            )
            ticking.cancel()
            assert json.loads(_envelope_text(result))['ok'] == list(range(PLAIN_VALUES))

        _run_on_moved_loop(scenario)

        assert slices.count == 5
        pairs = list(zip(slices.events, slices.events[1:]))
        assert ('slice', 'slice') not in pairs, slices.events


# ---------------------------------------------------------------- 2, 3, 4: async stops


class TestADeadlineDuringTheEncode:
    def test_the_own_deadline_during_the_encode_keeps_the_result_and_writes_no_marker(
        self, slices: _Slices
    ) -> None:
        """Test 2."""

        async def scenario(
            loop: _MovedClockLoop, inbox: ParentFrameInbox, writer: _Writer, started: _Seats,
        ) -> None:
            slices.hooks[2] = lambda: loop.advance(DEADLINE_MS / 1000.0 + 1.0)
            inbox.put(_frame(1, 'ep_big', count=PLAIN_VALUES))
            await _until(lambda: len(writer.results()) == 1)

        writer, started = _seat_scenario(1, slices, scenario)

        assert slices.count == 5
        assert writer.kinds(1) == ['SharedResultFrame']
        end = writer.results()[0].end
        assert isinstance(end, ResultEnvelope)
        assert json.loads(text_of_envelope(end.text))['ok'] == list(range(PLAIN_VALUES))
        assert started.marks == []

    def test_another_runs_deadline_goes_out_within_one_slice(self, slices: _Slices) -> None:
        """Test 3."""

        async def scenario(
            loop: _MovedClockLoop, inbox: ParentFrameInbox, writer: _Writer, started: _Seats,
        ) -> None:
            inbox.put(_frame(1, 'ep_small'))
            await _until(lambda: 1 in started.started)
            slices.hooks[2] = lambda: loop.advance(DEADLINE_MS / 1000.0 + 0.5)
            inbox.put(_frame(2, 'ep_big', count=PLAIN_VALUES))
            await _until(lambda: len(writer.results()) >= 1)

        writer, _started = _seat_scenario(2, slices, scenario)

        fired_at = [
            at
            for frame, at in zip(writer.frames, writer.at_slice)
            if isinstance(frame, DeadlineFiredFrame) and frame.dispatch == 1
        ]
        assert len(fired_at) == 1
        assert fired_at[0] - 2 <= 1, fired_at
        assert fired_at[0] < slices.count, 'the deadline waited for the end of the encode'


class TestAnOperatorCancelDuringTheEncode:
    def test_the_report_goes_out_at_once_and_the_walk_stops_at_the_next_slice(
        self, slices: _Slices
    ) -> None:
        """Test 4."""
        cancel_frame = shared_cancel_frame(dispatch=1, task_id=uuid.UUID(int=1))

        async def scenario(
            loop: _MovedClockLoop, inbox: ParentFrameInbox, writer: _Writer, started: _Seats,
        ) -> None:
            slices.hooks[2] = lambda: inbox.put(cancel_frame)
            inbox.put(_frame(1, 'ep_big', count=PLAIN_VALUES))
            await _until(lambda: len(writer.results()) == 1)

        writer, _started = _seat_scenario(1, slices, scenario)

        assert writer.kinds(1) == ['CancelFiredFrame', 'SharedResultFrame']
        assert writer.at_slice[0] <= 3
        assert slices.count == writer.at_slice[0], 'the walk went on after the report'
        assert writer.results()[0].end == SeatCancelled(body=CancelledBody.RAN)


# ---------------------------------------------------------------- 5: thread stop


def _thread_frame(dispatch: int, timeout_ms: int = DEADLINE_MS) -> core.SharedRunFrame:
    return shared_run_frame(
        dispatch=dispatch,
        task_id=uuid.UUID(int=dispatch),
        task_name='task',
        work=thread_work(timeout_ms),
        orphan_self_heal=True,
    )


def _thread_work(frame: core.SharedRunFrame) -> core.ThreadTaskWork:
    assert isinstance(frame.work, core.ThreadTaskWork), frame.work
    return frame.work


class _Clock:
    """The clock of a run table, moved by a test."""

    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


class _ThreadWriter:
    """Records frames in order, safe between threads."""

    def __init__(self, slices: _Slices) -> None:
        self._slices = slices
        self._lock = threading.Lock()
        self.frames: list[ChildFrame] = []
        self.at_slice: list[int] = []
        self.progress: list[EndProgressFrame] = []
        self.cleared: list[int] = []

    def send(self, frame: ChildFrame) -> None:
        with self._lock:
            self.frames.append(frame)
            self.at_slice.append(self._slices.count)

    def send_result(self, task_name: str, frame: Any) -> None:
        _ = task_name
        self.send(frame)

    def set_progress(self, frame: EndProgressFrame) -> None:
        with self._lock:
            self.progress.append(frame)

    def clear_progress(self, dispatch: int) -> None:
        with self._lock:
            self.cleared.append(dispatch)


def _table_with_run(
    slices: _Slices, seats: int = 1,
) -> tuple[ThreadRunTable, _ThreadWriter, _Clock, RunCancel, _ThreadEndPath]:
    writer = _ThreadWriter(slices)
    clock = _Clock()
    table = ThreadRunTable(seats, writer, clock, runs=CountedRuns())
    frame = _thread_frame(1)
    cancel = RunCancel()
    table.add(frame, _thread_work(frame), cancel)
    _ = cancel.begin_body()
    return table, writer, clock, cancel, _ThreadEndPath(table, 1, cancel)


def _finish_thread_run(
    table: ThreadRunTable,
    writer: _ThreadWriter,
    cancel: RunCancel,
    result: EncodedResult,
) -> SharedResultFrame:
    """End the steps, the run and its result as the seat does, and give the
    result frame that the table queued."""
    _ = table.body_ended(1)
    cancel.end_body()
    _ = table.returned(1, set_running(result.envelope))
    table.finish(1, RssMb(1.0))
    results = [frame for frame in writer.frames if isinstance(frame, SharedResultFrame)]
    assert len(results) == 1, writer.frames
    return results[0]


class TestAStopOfAThreadRunDuringTheEncode:
    def test_a_lost_claim_reports_after_the_walk_stopped_then_the_cancelled_end(
        self, slices: _Slices
    ) -> None:
        """Test 5."""
        table, writer, _clock, cancel, thread_end = _table_with_run(slices)
        queued_at_stop: list[int] = []

        def lose_the_claim() -> None:
            table.cancel(1, uuid.UUID(int=1), CancelCause.CLAIM_LOST)
            queued_at_stop.append(len(writer.frames))

        slices.hooks[2] = lose_the_claim

        ended = encoded_body_end_in_thread_slices(
            'task', INT_LIST, Ok(list(range(PLAIN_VALUES))), thread_end,
        )
        assert isinstance(ended, EncodedResult)
        final = _finish_thread_run(table, writer, cancel, ended)

        assert queued_at_stop == [0], 'no report while the walk may still run'
        assert slices.count == 2
        assert [type(frame).__name__ for frame in writer.frames] == [
            'CancelFiredFrame',
            'SharedResultFrame',
        ]
        assert writer.at_slice[0] == 2
        assert final.end == SeatCancelled(body=CancelledBody.RAN)

    def test_a_stop_in_the_end_path_is_not_lost(self, slices: _Slices) -> None:
        """Test 15: the end path is a state of its own, and a cancel in it is
        recorded."""
        table, writer, _clock, cancel, thread_end = _table_with_run(slices)

        assert thread_end.latch() == Latched()
        table.cancel(1, uuid.UUID(int=1), CancelCause.OPERATOR)

        assert cancel.cell.state().cause == CancelCause.OPERATOR  # type: ignore[union-attr]
        assert writer.cleared == [1]
        assert table.body_ended(1) == ParentStopFirst(cause=CancelCause.OPERATOR)
        assert [type(frame).__name__ for frame in writer.frames] == ['CancelFiredFrame']


# ---------------------------------------------------------------- 6: progress


class _ProgressSink:
    """An end path that records the work that the encode reports."""

    def __init__(self, cancel: RunCancel) -> None:
        self._inner = CancelOnlyEndPath(cancel)
        self.reports: list[tuple[float, int]] = []
        self.now = 0.0

    def latch(self) -> Any:
        return self._inner.latch()

    def stop(self) -> Any:
        return self._inner.stop()

    def report_work(self, work: int) -> None:
        self.reports.append((self.now, work))

    def walk_stopped(self, cause: Any) -> None:
        self._inner.walk_stopped(cause)


class TestTheProgress:
    def test_none_under_one_interval_then_one_per_interval_while_the_work_grows(
        self, slices: _Slices
    ) -> None:
        """Test 6, the interval part: each slice takes 0.4 s of the clock."""
        sink = _ProgressSink(_body_cancel())
        now = [0.0]

        def move_the_clock() -> None:
            now[0] += 0.4
            sink.now = now[0]

        values = 9 * END_SLICE_VALUES
        for slice_number in range(1, 11):
            slices.hooks[slice_number] = move_the_clock

        async def scenario(loop: _MovedClockLoop) -> None:
            ended = await encoded_body_end_in_slices(
                'task',
                INT_LIST,
                Ok(list(range(values))),
                NO_EXCLUDED_SPANS,
                sink,
                lambda: now[0],
            )
            assert isinstance(ended, EncodedResult)

        _run_on_moved_loop(scenario)

        times = [at for at, _work in sink.reports]
        works = [work for _at, work in sink.reports]
        assert times == [pytest.approx(1.2), pytest.approx(2.4), pytest.approx(3.6)], sink.reports
        assert works == sorted(set(works))

    def test_the_slot_holds_one_entry_per_run_and_a_later_frame_clears_it(self) -> None:
        """Test 6, the slot and the order rule."""
        written: list[ChildFrame] = []
        writer = FrameWriter(written.append, capacity=8)
        task_id = uuid.UUID(int=1)

        writer.set_progress(EndProgressFrame(dispatch=1, task_id=task_id, work=5))
        writer.set_progress(EndProgressFrame(dispatch=1, task_id=task_id, work=9))
        writer.set_progress(EndProgressFrame(dispatch=1, task_id=task_id, work=9))
        writer.set_progress(EndProgressFrame(dispatch=2, task_id=uuid.UUID(int=2), work=3))
        assert sorted((d, f.work) for d, f in writer._progress.items()) == [(1, 9), (2, 3)]

        writer.send(DeadlineFiredFrame(dispatch=1, task_id=task_id))
        assert list(writer._progress) == [2]
        assert 2 not in writer._body_runs

        assert writer.start().is_ok()
        writer.close(5.0)
        names = [(type(frame).__name__, getattr(frame, 'dispatch', None)) for frame in written]
        assert names == [('EndProgressFrame', 2), ('DeadlineFiredFrame', 1)]


# ---------------------------------------------------------------- 7, 8, 9: leftover tasks


class TestALeftoverTaskThatChangesTheResult:
    def test_an_appended_element_between_slices_is_a_serialization_error(
        self, slices: _Slices
    ) -> None:
        """Test 7."""
        values = list(range(PLAIN_VALUES))
        slices.hooks[2] = lambda: values.append(-1)
        ended: list[EncodedResult] = []

        async def scenario(loop: _MovedClockLoop) -> None:
            ended.append(
                await _encode(values, INT_LIST, CancelOnlyEndPath(_body_cancel()), loop),
            )

        _run_on_moved_loop(scenario)

        text = _error_text(ended[0])
        assert 'a list changed its length while the result was encoded' in text
        assert ended[0].outcome == ResultFailed('WORKER_SERIALIZATION_ERROR', NothingRaised())

    @pytest.mark.parametrize('replacement', [7, 'text'])
    def test_a_replaced_element_does_not_crash_and_the_stored_value_has_the_declared_type(
        self, slices: _Slices, replacement: Any
    ) -> None:
        """Test 8."""
        values: list[Any] = list(range(PLAIN_VALUES))
        slices.hooks[2] = lambda: values.__setitem__(PLAIN_VALUES - 1, replacement)
        ended: list[EncodedResult] = []

        async def scenario(loop: _MovedClockLoop) -> None:
            ended.append(
                await _encode(values, INT_LIST, CancelOnlyEndPath(_body_cancel()), loop),
            )

        _run_on_moved_loop(scenario)

        text = _envelope_text(ended[0])
        match replacement:
            case int():
                stored = json.loads(text)['ok']
                assert all(isinstance(item, int) for item in stored)
                assert stored[-1] == 7
            case _:
                assert 'WORKER_SERIALIZATION_ERROR' in text

    def test_a_key_deleted_and_inserted_again_after_it_was_read_is_written_once(
        self, slices: _Slices
    ) -> None:
        """Test 9."""
        count = 3 * END_SLICE_VALUES
        entries = {f'k{index}': index for index in range(count)}

        def churn() -> None:
            del entries['k0']
            entries['k0'] = -5
            entries['k1'] = -6

        slices.hooks[2] = churn
        ended: list[EncodedResult] = []

        async def scenario(loop: _MovedClockLoop) -> None:
            ended.append(
                await _encode(entries, _TaskType(dict[str, int]), CancelOnlyEndPath(_body_cancel()), loop),
            )

        _run_on_moved_loop(scenario)

        pairs: list[tuple[str, int]] = []

        def collect(items: list[tuple[str, Any]]) -> dict[str, Any]:
            pairs.extend((key, value) for key, value in items)
            return dict(items)

        _ = json.loads(_envelope_text(ended[0]), object_pairs_hook=collect)
        keys = [key for key, _value in pairs if key.startswith('k')]
        assert len(keys) == len(set(keys)), 'a key was written twice'


# ---------------------------------------------------------------- 10, 11: units


class _SlowRow(BaseModel):
    count: int

    @field_validator('count')
    @classmethod
    def take_time(cls, value: int) -> int:
        _BLOCK_CLOCK[0]()
        return value


_BLOCK_CLOCK: list[Callable[[], None]] = [lambda: None]


class TestUnits:
    def test_a_unit_with_a_blocking_validator_is_charged_to_the_task_and_names_the_run(
        self, slices: _Slices
    ) -> None:
        """Test 10."""
        loop_for_watchdog = asyncio.new_event_loop()
        clock = [1_000_000_000_000]
        reports: list[Any] = []

        def end_child(message: str) -> Any:
            raise AssertionError(message)

        watchdog = LoopWatchdog(
            loop_for_watchdog, reports.append, end_child=end_child, clock=lambda: clock[0],
        )
        mark = RunMark(dispatch=9, task_id=uuid.UUID(int=9))
        watchdog._samples = loop_watchdog._OneRun(mark)
        _BLOCK_CLOCK[0] = lambda: clock.__setitem__(0, clock[0] + 6_000_000_000)
        ended: list[EncodedResult] = []

        async def scenario(loop: _MovedClockLoop) -> None:
            row = _SlowRow.model_construct(count=1)
            ended.append(
                await _encode(
                    [row], _TaskType(list[_SlowRow]), CancelOnlyEndPath(_body_cancel()), loop, watchdog,
                ),
            )

        try:
            _run_on_moved_loop(scenario)
            verdict = watchdog._poll()
            watchdog._samples = loop_watchdog._OneRun(mark)
        finally:
            _BLOCK_CLOCK[0] = lambda: None
            loop_for_watchdog.close()

        assert isinstance(ended[0], EncodedResult)
        assert verdict == loop_watchdog._Block(blocked_ms=6_000)
        watchdog._report_block(6_000)
        assert [(r.culprit, r.blocked_ms) for r in reports] == [
            (BlockingRun(dispatch=9, task_id=uuid.UUID(int=9)), 6_000),
        ]

    def test_units_cost_their_weight_so_a_list_of_records_yields_every_budget_over_the_weight(
        self, slices: _Slices
    ) -> None:
        """Test 11."""
        units_per_slice = END_SLICE_VALUES // END_SLICE_UNIT_WEIGHT
        count = 5 * units_per_slice
        moment = datetime(2026, 1, 1, tzinfo=UTC)
        rows = [_Stamped.model_construct(at=moment, count=index) for index in range(count)]
        ended: list[EncodedResult] = []

        async def scenario(loop: _MovedClockLoop) -> None:
            ended.append(
                await _encode(rows, _TaskType(list[_Stamped]), CancelOnlyEndPath(_body_cancel()), loop),
            )

        _run_on_moved_loop(scenario)

        assert len(json.loads(_envelope_text(ended[0]))['ok']) == count
        assert slices.count >= 5, slices.count
        assert slices.count <= 7, slices.count


# ---------------------------------------------------------------- 12: thread neighbours


class TestSharedThread:
    def test_a_neighbours_deadline_is_reported_during_the_encode_and_a_deadline_after_the_return_keeps_the_result(
        self, slices: _Slices
    ) -> None:
        """Test 12."""
        table, writer, clock, _cancel, thread_end = _table_with_run(slices, seats=2)
        neighbour = _thread_frame(2, timeout_ms=1_000)
        table.add(neighbour, _thread_work(neighbour), RunCancel())
        serving = threading.Thread(target=table.serve_deadlines, daemon=True)
        serving.start()

        def pass_the_neighbours_deadline() -> None:
            clock.now += 1.5
            with table._lock:
                table._changed.notify_all()

        def wait_for_the_report() -> None:
            for _ in range(5_000):
                if any(isinstance(f, DeadlineFiredFrame) for f in writer.frames):
                    return
                time.sleep(0.001)

        slices.hooks[2] = pass_the_neighbours_deadline
        slices.hooks[3] = wait_for_the_report
        try:
            ended = encoded_body_end_in_thread_slices(
                'task', INT_LIST, Ok(list(range(30 * END_SLICE_VALUES))), thread_end,
            )
        finally:
            table.stop()
            serving.join(5.0)

        assert isinstance(ended, EncodedResult)
        fired = [
            at
            for frame, at in zip(writer.frames, writer.at_slice)
            if isinstance(frame, DeadlineFiredFrame)
        ]
        assert [f.dispatch for f in writer.frames if isinstance(f, DeadlineFiredFrame)] == [2]
        assert fired[0] < slices.count, 'the deadline waited for the end of the encode'

    def test_a_deadline_after_the_return_keeps_the_result(self, slices: _Slices) -> None:
        table, writer, clock, cancel, thread_end = _table_with_run(slices)

        slices.hooks[2] = lambda: setattr(clock, 'now', clock.now + 5.0)
        ended = encoded_body_end_in_thread_slices(
            'task', INT_LIST, Ok(list(range(PLAIN_VALUES))), thread_end,
        )
        assert isinstance(ended, EncodedResult)
        final = _finish_thread_run(table, writer, cancel, ended)

        assert [type(frame).__name__ for frame in writer.frames] == ['SharedResultFrame']
        assert isinstance(final.end, ResultEnvelope)


# ---------------------------------------------------------------- 13: the span


class _RecordedSpan:
    """A span that keeps the end that it gets."""

    def __init__(self, ends: list[Any]) -> None:
        self._ends = ends

    @property
    def ids(self) -> NoSpanIds:
        return NoSpanIds()

    def make_current(self) -> Callable[[], None]:
        return lambda: None

    def end(self, end: Any) -> None:
        self._ends.append(end)


class _EndRecorder:
    """A recorder whose spans keep their ends."""

    def __init__(self) -> None:
        self.ends: list[Any] = []

    def open(self, subject: Any) -> _RecordedSpan:
        _ = subject
        return _RecordedSpan(self.ends)

    def flush(self, timeout_millis: int) -> ProviderFlush:
        _ = timeout_millis
        return SpansFlushed()


@pytest.fixture
def recorded_ends() -> Iterator[list[Any]]:
    recorder = _EndRecorder()
    use_attempt_spans(OtelAttemptSpans(recorder=recorder))
    try:
        yield recorder.ends
    finally:
        use_attempt_spans(NO_ATTEMPT_SPANS)


class TestTheSpanOfTheEndPath:
    def test_an_encode_that_a_non_finite_float_refuses_ends_the_span_with_the_serialization_error(
        self, slices: _Slices, recorded_ends: list[Any]
    ) -> None:
        """Test 13, the error of the encode, on a shared async seat."""

        async def scenario(
            loop: _MovedClockLoop, inbox: ParentFrameInbox, writer: _Writer, started: _Seats,
        ) -> None:
            inbox.put(_frame(1, 'ep_not_finite', count=PLAIN_VALUES))
            await _until(lambda: len(writer.results()) == 1)

        _ = _seat_scenario(1, slices, scenario)

        assert slices.count == 5
        assert recorded_ends == [
            ResultFailed('WORKER_SERIALIZATION_ERROR', NothingRaised()),
        ]

    def test_an_operator_cancel_during_the_encode_ends_the_span_with_the_cancel(
        self, slices: _Slices, recorded_ends: list[Any]
    ) -> None:
        """Test 13, an operator cancel."""
        cancel_frame = shared_cancel_frame(dispatch=1, task_id=uuid.UUID(int=1))

        async def scenario(
            loop: _MovedClockLoop, inbox: ParentFrameInbox, writer: _Writer, started: _Seats,
        ) -> None:
            slices.hooks[2] = lambda: inbox.put(cancel_frame)
            inbox.put(_frame(1, 'ep_big', count=PLAIN_VALUES))
            await _until(lambda: len(writer.results()) == 1)

        _ = _seat_scenario(1, slices, scenario)

        assert recorded_ends == [RunCancelledByOperator()]

    def test_a_lost_claim_during_the_encode_ends_the_span_with_the_lost_claim(
        self, slices: _Slices, recorded_ends: list[Any]
    ) -> None:
        """Test 13, a lost claim."""
        cancel_frame = shared_cancel_frame(
            dispatch=1, task_id=uuid.UUID(int=1), cause='claim_lost',
        )

        async def scenario(
            loop: _MovedClockLoop, inbox: ParentFrameInbox, writer: _Writer, started: _Seats,
        ) -> None:
            slices.hooks[2] = lambda: inbox.put(cancel_frame)
            inbox.put(_frame(1, 'ep_big', count=PLAIN_VALUES))
            await _until(lambda: len(writer.results()) == 1)

        _ = _seat_scenario(1, slices, scenario)

        assert recorded_ends == [ClaimLost()]

    def test_a_thread_run_stopped_during_the_encode_ends_the_span_with_the_cancel(
        self, slices: _Slices, recorded_ends: list[Any]
    ) -> None:
        """Test 13, the thread seat: the order is read at the end of the steps."""
        table, _writer, _clock, _cancel, thread_end = _table_with_run(slices)
        slices.hooks[2] = lambda: table.cancel(1, uuid.UUID(int=1), CancelCause.OPERATOR)

        from horsies.core.telemetry.attempt_span import run_in_attempt_span

        def steps() -> EncodedResult:
            ended = encoded_body_end_in_thread_slices(
                'task', INT_LIST, Ok(list(range(PLAIN_VALUES))), thread_end,
            )
            assert isinstance(ended, EncodedResult)
            return ended

        subject = MagicMock()
        with patch.object(child_runner, 'get_current_app', MagicMock(return_value=APP)):
            _ = run_in_attempt_span(subject, steps, lambda: table.body_ended(1))

        assert recorded_ends == [RunCancelledByOperator()]


# ---------------------------------------------------------------- 14: the latch lost


class TestTheLatchLost:
    def test_a_body_that_catches_the_cancel_of_its_deadline_and_returns_is_not_encoded(
        self, slices: _Slices
    ) -> None:
        """Test 14, async: the deadline fires, the body catches the cancel and
        returns a value; the seat ends as a timeout and the value is not
        encoded."""

        async def scenario(
            loop: _MovedClockLoop, inbox: ParentFrameInbox, writer: _Writer, started: _Seats,
        ) -> None:
            inbox.put(_frame(1, 'ep_catches_cancel', count=PLAIN_VALUES))
            await _until(lambda: 1 in started.started)
            loop.advance(DEADLINE_MS / 1000.0 + 0.1)
            await _until(lambda: any(isinstance(f, DeadlineFiredFrame) for f in writer.frames))
            GATE.set()
            await _until(lambda: len(writer.results()) == 1)

        writer, _started = _seat_scenario(1, slices, scenario)

        assert slices.count == 0
        assert writer.progress == []
        assert writer.results()[0].end == SeatTimedOut()

    def test_a_deadline_between_the_return_and_the_latch_is_not_encoded_on_a_thread_seat(
        self, slices: _Slices
    ) -> None:
        """Test 14, thread: the deadline thread fires between the return of
        the body and the latch."""
        table, writer, clock, _cancel, thread_end = _table_with_run(slices)
        clock.now += 5.0
        table._fire_due()

        ended = encoded_body_end_in_thread_slices(
            'task', INT_LIST, Ok(list(range(PLAIN_VALUES))), thread_end,
        )

        assert isinstance(ended, EncodedResult)
        assert slices.count == 0
        assert writer.progress == []
        assert table.body_ended(1).__class__.__name__ == 'DeadlineFirst'

    def test_the_latch_answers_by_what_came_first(self) -> None:
        stopped = _body_cancel()
        _ = stopped.request_deadline()
        assert stopped.enter_end_path() == AlreadyStopped(cause=CancelCause.DEADLINE)
        assert stopped.phase() is BodyPhase.IN_BODY

        free = _body_cancel()
        assert free.enter_end_path() == Latched()
        assert free.phase() is BodyPhase.END_PATH


# ---------------------------------------------------------------- 16: writer lanes


class _HeldWriteTarget:
    """A ``write`` that holds in its first body frame until a test lets it go."""

    def __init__(self) -> None:
        self.written: list[ChildFrame] = []
        self.in_first = threading.Event()
        self.release_first = threading.Event()
        self._lock = threading.Lock()

    def __call__(self, frame: ChildFrame) -> None:
        with self._lock:
            first = not self.written
            self.written.append(frame)
        if first:
            self.in_first.set()
            assert self.release_first.wait(10.0), 'the held frame was never released'


class TestTheWriterLanes:
    def test_a_writer_held_in_one_frame_takes_every_progress_entry_and_control_frame_without_waiting(
        self,
    ) -> None:
        """Test 16."""
        seats = 16
        target = _HeldWriteTarget()
        capacity = 4 * seats + 2
        writer = FrameWriter(target, capacity=capacity)
        assert writer.start().is_ok()
        held = SharedResultFrame(
            dispatch=1,
            task_id=uuid.UUID(int=1),
            end=ResultEnvelope('{"ok": 1}'),
            started=StartNotReported(),
            rss=RssMb(1.0),
        )
        writer.send_result('task', held)
        assert target.in_first.wait(10.0)

        for work in range(1, 3 * capacity):
            for dispatch in range(2, seats + 1):
                writer.set_progress(
                    EndProgressFrame(dispatch=dispatch, task_id=uuid.UUID(int=dispatch), work=work),
                )
        waiting = (10, 11)
        for dispatch in waiting:
            writer.send_result(
                'task',
                SharedResultFrame(
                    dispatch=dispatch,
                    task_id=uuid.UUID(int=dispatch),
                    end=ResultEnvelope('{"ok": 1}'),
                    started=StartNotReported(),
                    rss=RssMb(1.0),
                ),
            )
        stopped = range(2, 9)
        for dispatch in stopped:
            writer.send(CancelFiredFrame(dispatch=dispatch, task_id=uuid.UUID(int=dispatch)))
        queued_result = SharedResultFrame(
            dispatch=2,
            task_id=uuid.UUID(int=2),
            end=SeatCancelled(body=CancelledBody.RAN),
            started=StartNotReported(),
            rss=RssMb(1.0),
        )
        writer.send_result('task', queued_result)
        writer.send(SecondCancelFrame(dispatch=2, task_id=uuid.UUID(int=2)))

        assert len(writer._body) + len(writer._control) <= capacity
        left_in_the_slot = [9, *range(12, seats + 1)]
        assert sorted(writer._progress) == left_in_the_slot

        target.release_first.set()
        writer.close(10.0)

        names = [(type(frame).__name__, getattr(frame, 'dispatch', None)) for frame in target.written]
        first_body = names.index(('SharedResultFrame', 10))
        before = names[1:first_body]
        assert names[0] == ('SharedResultFrame', 1)
        assert all(name in {'EndProgressFrame', 'CancelFiredFrame'} for name, _ in before)
        assert sorted(int(d) for name, d in before if name == 'EndProgressFrame' and d is not None) == left_in_the_slot
        assert sorted(int(d) for name, d in before if name == 'CancelFiredFrame' and d is not None) == list(stopped)
        assert names.index(('CancelFiredFrame', 2)) < first_body
        waiting_at = [names.index(('SharedResultFrame', dispatch)) for dispatch in waiting]
        last_report = max(names.index(('CancelFiredFrame', dispatch)) for dispatch in stopped)
        assert last_report < min(waiting_at), 'a control frame waited behind a body frame'
        assert names.index(('SecondCancelFrame', 2)) > names.index(('SharedResultFrame', 2))


# ---------------------------------------------------------------- the latch for every outcome


class _ReadByASerializer(BaseModel):
    """A root unit: no plan in slices, so its encode is one call. The class
    hook runs inside the serializer, which is inside the encode."""

    count: int

    during: ClassVar[Callable[[], None]] = staticmethod(lambda: None)
    serialized: ClassVar[list[int]] = []

    @field_serializer('count')
    def _serialize_count(self, count: int) -> int:
        type(self).serialized.append(count)
        type(self).during()
        return count


@pytest.fixture
def serializer_hooks() -> Iterator[None]:
    _ReadByASerializer.serialized = []
    _ReadByASerializer.during = staticmethod(lambda: None)
    yield
    _ReadByASerializer.serialized = []
    _ReadByASerializer.during = staticmethod(lambda: None)


class TestEveryOutcomeTakesTheLatch:
    def test_a_root_unit_has_no_walk_in_slices(self) -> None:
        assert not isinstance(encode_plan_of(_ReadByASerializer), EncodePlanCompiled)

    @pytest.mark.usefixtures('serializer_hooks')
    def test_a_deadline_during_the_encode_of_a_root_unit_keeps_the_result_on_a_thread_seat(
        self, slices: _Slices
    ) -> None:
        table, writer, clock, cancel, thread_end = _table_with_run(slices)

        def deadline_passes_inside_the_encode() -> None:
            clock.now += 5.0
            table._fire_due()

        _ReadByASerializer.during = staticmethod(deadline_passes_inside_the_encode)

        ended = encoded_body_end_in_thread_slices(
            'task', _TaskType(_ReadByASerializer), Ok(_ReadByASerializer(count=3)), thread_end,
        )
        assert isinstance(ended, EncodedResult)
        final = _finish_thread_run(table, writer, cancel, ended)

        assert _ReadByASerializer.serialized == [3]
        assert [type(frame).__name__ for frame in writer.frames] == ['SharedResultFrame']
        assert isinstance(final.end, ResultEnvelope)

    @pytest.mark.usefixtures('serializer_hooks')
    def test_a_deadline_before_the_latch_encodes_a_root_unit_not_at_all_on_a_thread_seat(
        self, slices: _Slices
    ) -> None:
        table, _writer, clock, _cancel, thread_end = _table_with_run(slices)
        clock.now += 5.0
        table._fire_due()

        ended = encoded_body_end_in_thread_slices(
            'task', _TaskType(_ReadByASerializer), Ok(_ReadByASerializer(count=3)), thread_end,
        )

        assert isinstance(ended, EncodedResult)
        assert _ReadByASerializer.serialized == []
        assert table.body_ended(1).__class__.__name__ == 'DeadlineFirst'

    def test_a_deadline_before_the_latch_encodes_an_error_result_not_at_all(self) -> None:
        stopped = _body_cancel()
        _ = stopped.request_deadline()
        failed: Result[Any, TaskError] = Err(TaskError(code='X', message='failed'))
        ended: list[EncodedResult | child_runner.BodyInterrupted] = []

        async def scenario(loop: _MovedClockLoop) -> None:
            ended.append(
                await encoded_body_end_in_slices(
                    'task', INT_LIST, failed, NO_EXCLUDED_SPANS,
                    CancelOnlyEndPath(stopped), loop.time,
                ),
            )

        _run_on_moved_loop(scenario)

        assert ended == [child_runner.stopped_end_path_result(CancelCause.DEADLINE)]

    def test_an_error_result_latches_the_end_path(self) -> None:
        free = _body_cancel()
        failed: Result[Any, TaskError] = Err(TaskError(code='X', message='failed'))

        async def scenario(loop: _MovedClockLoop) -> None:
            _ = await encoded_body_end_in_slices(
                'task', INT_LIST, failed, NO_EXCLUDED_SPANS, CancelOnlyEndPath(free), loop.time,
            )

        _run_on_moved_loop(scenario)

        assert free.phase() is BodyPhase.END_PATH

    @pytest.mark.usefixtures('serializer_hooks')
    def test_a_root_unit_latches_the_end_path_on_an_async_seat(self) -> None:
        free = _body_cancel()
        seen: list[BodyPhase] = []
        _ReadByASerializer.during = staticmethod(lambda: seen.append(free.phase()))

        async def scenario(loop: _MovedClockLoop) -> None:
            _ = await _encode(
                _ReadByASerializer(count=1), _TaskType(_ReadByASerializer),
                CancelOnlyEndPath(free), loop,
            )

        _run_on_moved_loop(scenario)

        assert seen == [BodyPhase.END_PATH]


# ---------------------------------------------------------------- the credits of a JSON tree


class _DumpsALongList(BaseModel):
    items: list[int]

    @field_serializer('items')
    def _serialize_items(self, items: list[int]) -> list[int]:
        return items


def _steps_of(ok_type: Any, value: Any) -> int:
    """The steps that a walk of ``value`` takes with the budget of the end
    path, up to its end."""
    compiled = encode_plan_of(ok_type)
    assert isinstance(compiled, EncodePlanCompiled), compiled
    run = core.EncodeRun(compiled.plan, value, NO_EXCLUDED_SPANS)
    steps = 0
    while True:
        steps += 1
        stepped = run.step(END_SLICE_VALUES, END_SLICE_BYTES, END_SLICE_UNIT_WEIGHT)
        if not isinstance(stepped, core.EncodeYielded):
            return steps
        assert steps < 10_000


class TestEveryValueCostsACredit:
    def test_the_items_of_a_json_value_cost_a_credit_each(self) -> None:
        count = 5 * END_SLICE_VALUES

        assert _steps_of(list[JsonValue], [[0] * count]) >= 5

    def test_the_items_that_a_unit_dumped_cost_a_credit_each(self) -> None:
        count = 5 * END_SLICE_VALUES

        assert _steps_of(list[_DumpsALongList], [_DumpsALongList(items=[0] * count)]) >= 5

    def test_an_optional_value_costs_one_credit(self) -> None:
        count = 2 * END_SLICE_VALUES

        assert _steps_of(list[int | None], [1] * count) == 3


# ---------------------------------------------------------------- the length of an outer list


class TestAnOuterListThatChangesWhileAnItemYields:
    @pytest.mark.parametrize('change', ['append', 'pop'])
    def test_the_walk_is_refused_when_the_outer_list_changes_during_a_nested_yield(
        self, change: str,
    ) -> None:
        compiled = encode_plan_of(list[list[int]])
        assert isinstance(compiled, EncodePlanCompiled)
        outer: list[list[int]] = [[0] * (2 * END_SLICE_VALUES)]
        run = core.EncodeRun(compiled.plan, outer, NO_EXCLUDED_SPANS)

        first = run.step(END_SLICE_VALUES, END_SLICE_BYTES, END_SLICE_UNIT_WEIGHT)
        assert isinstance(first, core.EncodeYielded)
        match change:
            case 'append':
                outer.append([999])
            case _:
                outer.pop()
        stepped: Any = first
        while isinstance(stepped, core.EncodeYielded):
            stepped = run.step(END_SLICE_VALUES, END_SLICE_BYTES, END_SLICE_UNIT_WEIGHT)

        assert isinstance(stepped, core.WalkRefused), stepped


# ---------------------------------------------------------------- a walk that raises


class _CountingRun:
    """The held entries of a walk: ``release`` drops a few at each call."""

    def __init__(self, calls_until_empty: int) -> None:
        self.release_calls = 0
        self._until_empty = calls_until_empty

    def release(self, values: int) -> bool:
        _ = values
        self.release_calls += 1
        return self.release_calls >= self._until_empty


class _FakeWalk:
    def __init__(self, run: _CountingRun) -> None:
        self.run = run


class TestAWalkThatRaises:
    def test_what_the_walk_holds_is_dropped_in_slices_before_the_error_goes_on(
        self, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def raises(walk: object) -> NoReturn:
            _ = walk
            raise RuntimeError('a serializer raised')

        monkeypatch.setattr(end_path, 'advance_one_pass_walk', raises)
        run = _CountingRun(calls_until_empty=3)
        walk: Any = _FakeWalk(run)
        stepping = end_path._walk_slices(walk, CancelOnlyEndPath(_body_cancel()), lambda: 0.0)

        next(stepping)
        next(stepping)
        with pytest.raises(RuntimeError, match='a serializer raised'):
            next(stepping)

        assert run.release_calls == 3


# ---------------------------------------------------------------- the live attribution of a block

ATTRIBUTION_WAIT_BOUND_S: Final = 4.0
"""How long the validator holds the loop while it waits for a sample that
names a run. It is under ``LOOP_BLOCK_LIMIT_MS``, so the watchdog reports no
block."""


class TestTheWatchdogNamesTheRunOfABlockingUnit:
    def test_a_validator_that_blocks_the_loop_across_slices_is_named_by_the_run_mark(
        self,
    ) -> None:
        """A real watchdog thread on a real loop. The last unit of an encode of
        several slices blocks the loop thread. The sample that the watchdog took
        names the run of the task that runs the encode."""
        mark = RunMark(dispatch=9, task_id=uuid.UUID(int=9))
        named: list[Any] = []
        reports: list[Any] = []

        def end_child(message: str) -> NoReturn:
            raise AssertionError(message)

        rows = 2 * (END_SLICE_VALUES // END_SLICE_UNIT_WEIGHT) + 1
        """Rows for more than two slices: the last row blocks, after two yields."""

        async def encode_in_the_marked_task() -> EncodedResult:
            loop = asyncio.get_running_loop()
            watchdog = LoopWatchdog(loop, reports.append, end_child=end_child)
            started = watchdog.start()
            assert isinstance(started, Ok), started
            seen = [0]

            def block_the_loop() -> None:
                """Hold the loop thread on the last row until a sample names
                a run, or the bound passes."""
                seen[0] += 1
                if seen[0] < rows:
                    return
                give_up_at = time.monotonic() + ATTRIBUTION_WAIT_BOUND_S
                while time.monotonic() < give_up_at:
                    culprit = loop_watchdog.culprit_of(watchdog._samples)
                    if isinstance(culprit, BlockingRun):
                        named.append(culprit)
                        return
                    time.sleep(loop_watchdog.WATCHDOG_POLL_S)
                raise AssertionError(
                    f'no sample named a run in {ATTRIBUTION_WAIT_BOUND_S} s of a blocked loop',
                )

            _BLOCK_CLOCK[0] = block_the_loop
            try:
                ended = await encoded_body_end_in_slices(
                    'task', _TaskType(list[_SlowRow]),
                    Ok([_SlowRow.model_construct(count=1) for _ in range(rows)]),
                    watchdog, CancelOnlyEndPath(_body_cancel()), loop.time,
                )
            finally:
                _BLOCK_CLOCK[0] = lambda: None
                watchdog.stop()
            assert isinstance(ended, EncodedResult)
            return ended

        async def main() -> None:
            context = contextvars.copy_context()
            _ = context.run(RUN_MARK.set, mark)
            _ = await asyncio.get_running_loop().create_task(
                encode_in_the_marked_task(), context=context,
            )

        asyncio.run(main())

        assert named == [BlockingRun(dispatch=9, task_id=uuid.UUID(int=9))]
        assert reports == []
