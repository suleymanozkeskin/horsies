"""The end path of a run in an isolated child: the latch tells the parent
before the encode starts (so the parent holds no deadline for the run), the
progress follows with work that grows, an operator cancel ends the encode at
its next slice, a latch that lost to a stop sends nothing, and the stored
bytes are the bytes of the whole encode.

The child writes frames to the socket of the parent from its main thread
(``child_main._SocketEndPathReport``); the tests record them.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
import struct
import uuid
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any, Final

import pytest

import horsies._core as core
from horsies.core.codec.encode_plan import END_SLICE_VALUES
from horsies.core.models.tasks import TaskError
from horsies.core.task_runtime import CancelCause
from horsies.core.types.result import Err, Ok, Result
from horsies.core.worker import child_main, child_runner, end_path
from horsies.core.worker.end_path import IsolatedEndPath, encoded_body_end_in_thread_slices
from horsies.core.worker.run_cancel import (
    BodyPhase,
    CancelInEndPath,
    EndCancelled,
    IsolatedRuns,
    RunCancel,
)
from horsies.core.worker.run_return import CancelledBody, EncodedResult
from tests.fixtures.core_frames import isolated_cancel_frame
from tests.fixtures.run_return import text_of_envelope

pytestmark = [pytest.mark.unit]

_HEADER: Final = struct.Struct('>IQ')
TASK_ID: Final = uuid.UUID('0190f2d8-7c1e-7a3b-9f00-0000000000b1')
VALUES: Final = 4 * END_SLICE_VALUES + 10


class _TaskType:
    def __init__(self, ok_type: Any) -> None:
        self.task_ok_type = ok_type


INT_LIST: Final = _TaskType(list[int])


class _RecordedReport:
    """An ``EndPathReport`` that records each call with the number of slices
    that had run when it came."""

    def __init__(self, slices: list[str]) -> None:
        self._slices = slices
        self.calls: list[tuple[str, int, int]] = []

    def latched(self) -> None:
        self.calls.append(('latched', 0, self._slices.count('slice')))

    def work(self, work: int) -> None:
        self.calls.append(('work', work, self._slices.count('slice')))


class _Slices:
    """Records each slice of the walks, and runs a hook before a chosen one."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.events: list[str] = []
        self.hooks: dict[int, Callable[[], None]] = {}
        real = end_path.advance_one_pass_walk

        def recorded(walk: child_runner.OnePassWalk) -> child_runner.WalkSlice:
            self.events.append('slice')
            hook = self.hooks.get(self.events.count('slice'))
            if hook is not None:
                hook()
            return real(walk)

        monkeypatch.setattr(end_path, 'advance_one_pass_walk', recorded)


@pytest.fixture
def slices(monkeypatch: pytest.MonkeyPatch) -> _Slices:
    return _Slices(monkeypatch)


def _run_in_its_body(report: _RecordedReport | None = None) -> RunCancel:
    cancel = RunCancel(report)
    cancel.begin_body()
    return cancel


def _ok(count: int = VALUES) -> Result[Any, TaskError]:
    return Ok(list(range(count)))


class TestTheLatchFrame:
    def test_the_latch_is_reported_before_the_first_slice(self, slices: _Slices) -> None:
        report = _RecordedReport(slices.events)
        cancel = _run_in_its_body(report)

        ended = encoded_body_end_in_thread_slices('task', INT_LIST, _ok(), IsolatedEndPath(cancel))

        assert isinstance(ended, EncodedResult)
        assert report.calls[0] == ('latched', 0, 0)
        assert slices.events.count('slice') == 5
        assert cancel.phase() is BodyPhase.END_PATH

    def test_the_socket_report_writes_the_latch_then_the_work_as_isolated_end_path_frames(
        self,
    ) -> None:
        sent: list[dict[str, Any]] = []

        class _Socket:
            def sendall(self, data: bytes) -> None:
                meta_bytes, _body_bytes = _HEADER.unpack_from(data)
                sent.append(json.loads(data[_HEADER.size : _HEADER.size + meta_bytes]))

        report = child_main._SocketEndPathReport(_Socket(), TASK_ID)  # pyright: ignore[reportArgumentType]

        report.latched()
        report.work(12_345)

        assert sent == [
            {'kind': 'isolated_end_path', 'task_id': str(TASK_ID), 'work': 0},
            {'kind': 'isolated_end_path', 'task_id': str(TASK_ID), 'work': 12_345},
        ]

    def test_the_stored_bytes_are_the_bytes_of_the_whole_encode(self, slices: _Slices) -> None:
        cancel = _run_in_its_body(_RecordedReport(slices.events))

        in_slices = encoded_body_end_in_thread_slices(
            'task', INT_LIST, _ok(), IsolatedEndPath(cancel),
        )
        whole = child_runner.encoded_body_end('task', INT_LIST, _ok())

        assert isinstance(in_slices, EncodedResult)
        assert isinstance(whole, EncodedResult)
        assert text_of_envelope(in_slices.envelope.text) == text_of_envelope(whole.envelope.text)


class TestTheProgressFrames:
    def test_the_work_goes_to_the_parent_once_per_interval_and_only_when_it_grows(
        self, slices: _Slices
    ) -> None:
        report = _RecordedReport(slices.events)
        cancel = _run_in_its_body(report)
        now = [0.0]

        def move_the_clock() -> None:
            now[0] += 0.4

        for slice_number in range(1, 10):
            slices.hooks[slice_number] = move_the_clock

        ended = encoded_body_end_in_thread_slices(
            'task',
            INT_LIST,
            _ok(9 * END_SLICE_VALUES),
            IsolatedEndPath(cancel),
            clock=lambda: now[0],
        )

        assert isinstance(ended, EncodedResult)
        works = [work for kind, work, _ in report.calls if kind == 'work']
        assert len(works) == 3
        assert works == sorted(set(works))
        assert all(work > 0 for work in works)


class TestAnOperatorCancelInTheEndPath:
    def test_the_encode_stops_at_the_next_slice_and_the_run_ends_cancelled(
        self, slices: _Slices
    ) -> None:
        report = _RecordedReport(slices.events)
        cancel = _run_in_its_body(report)
        answers: list[object] = []
        slices.hooks[2] = lambda: answers.append(cancel.request_stop(CancelCause.OPERATOR))

        ended = encoded_body_end_in_thread_slices('task', INT_LIST, _ok(), IsolatedEndPath(cancel))
        cancel.end_body()
        end = cancel.fix_end()

        assert isinstance(ended, EncodedResult)
        assert answers == [CancelInEndPath()]
        assert slices.events.count('slice') == 2
        assert end == EndCancelled(body=CancelledBody.RAN)

    def test_the_control_thread_takes_a_cancel_in_the_end_path_without_a_defect(self) -> None:
        runs = IsolatedRuns()
        cancel = runs.begin(TASK_ID)
        cancel.begin_body()
        _ = cancel.enter_end_path()

        child_main._cancel_isolated_run(runs, isolated_cancel_frame(task_id=TASK_ID))

        assert cancel.parent_stop() == CancelCause.OPERATOR


class TestTheLatchLost:
    def test_a_stop_before_the_latch_encodes_nothing_and_reports_nothing(
        self, slices: _Slices
    ) -> None:
        report = _RecordedReport(slices.events)
        cancel = _run_in_its_body(report)
        assert cancel.request_stop(CancelCause.OPERATOR) is not None

        ended = encoded_body_end_in_thread_slices('task', INT_LIST, _ok(), IsolatedEndPath(cancel))

        assert isinstance(ended, EncodedResult)
        assert slices.events == []
        assert report.calls == []
        assert cancel.phase() is BodyPhase.IN_BODY


def test_the_isolated_body_end_runs_the_latch_through_the_report_of_the_run(
    slices: _Slices,
) -> None:
    report = _RecordedReport(slices.events)
    cancel = _run_in_its_body(report)

    ended = child_runner._isolated_body_end('task', INT_LIST, _ok(), cancel)

    assert isinstance(ended, EncodedResult)
    assert report.calls[0] == ('latched', 0, 0)


class TestEveryOutcomeSendsTheLatchFrame:
    """An isolated run reports its latch for an outcome that has no walk in
    slices as well: a root unit ok value (no encode plan), and an error."""

    def test_a_root_unit_ok_value_sends_the_latch_frame_before_its_result(
        self, slices: _Slices
    ) -> None:
        report = _RecordedReport(slices.events)
        cancel = _run_in_its_body(report)
        moment = datetime(2026, 1, 1, tzinfo=UTC)

        ended = child_runner._isolated_body_end('task', _TaskType(datetime), Ok(moment), cancel)

        assert isinstance(ended, EncodedResult)
        assert report.calls == [('latched', 0, 0)]
        assert cancel.phase() is BodyPhase.END_PATH

    def test_an_error_result_sends_the_latch_frame_before_its_result(
        self, slices: _Slices
    ) -> None:
        report = _RecordedReport(slices.events)
        cancel = _run_in_its_body(report)
        failed: Result[Any, TaskError] = Err(TaskError(code='X', message='failed'))

        ended = child_runner._isolated_body_end('task', INT_LIST, failed, cancel)

        assert isinstance(ended, EncodedResult)
        assert report.calls == [('latched', 0, 0)]
        assert cancel.phase() is BodyPhase.END_PATH


def test_the_new_frame_class_is_part_of_the_core_surface() -> None:
    frame = core.IsolatedEndPathFrame(task_id=TASK_ID, work=0)
    assert isinstance(core.encode_child_frame(frame), bytes)
