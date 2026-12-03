"""The time that the watchdog of a shared async child charges to task code,
on an injected clock.

No thread starts and no test sleeps: a test moves the clock and polls the
watchdog by hand. The work of horsies on a result (an excluded span) is not
charged; task code is, also inside the encode of a result.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any, Final, NoReturn

import pytest
from pydantic import BaseModel, FieldSerializationInfo, field_serializer, field_validator

from horsies.core.codec.excluded_spans import NO_EXCLUDED_SPANS
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Err, Ok
from horsies.core.worker import child_runner, loop_watchdog
from horsies.core.worker.child_frames import BlockingRun, CulpritUnknown, LoopBlockedFrame
from horsies.core.worker.loop_watchdog import LoopWatchdog
from horsies.core.worker.run_mark import RunMark
from horsies.core.worker.run_return import EncodedResult

pytestmark = [pytest.mark.unit]


class _ChildEnded(Exception):
    """Raised by the end of the child that the tests give a watchdog, as the
    real one ends the process."""


def _end_child(message: str) -> NoReturn:
    raise _ChildEnded(message)


def _task_id(dispatch: int) -> uuid.UUID:
    return uuid.UUID(int=dispatch)


def test_the_block_limit_is_five_seconds() -> None:
    """The cases below are written against the limit of the product."""
    assert loop_watchdog.LOOP_BLOCK_LIMIT_MS == 5_000


NS_PER_S: Final = 1_000_000_000


class _Clock:
    """Monotonic nanoseconds that only a test moves."""

    def __init__(self) -> None:
        self.now_ns = 1_000 * NS_PER_S

    def __call__(self) -> int:
        return self.now_ns

    def advance(self, seconds: float) -> None:
        self.now_ns += round(seconds * NS_PER_S)


class _Measured:
    """A watchdog on an injected clock, and the frames that it reported."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.clock = _Clock()
        self.reports: list[LoopBlockedFrame] = []
        self.watchdog = LoopWatchdog(
            loop,
            self.reports.append,
            end_child=_end_child,
            clock=self.clock,
        )

    def poll(self) -> loop_watchdog._Block | loop_watchdog._NoBlock:
        return self.watchdog._poll()

    def excluded_for(self, seconds: float) -> None:
        """An excluded span that lasts ``seconds``."""
        with self.watchdog.excluded():
            self.clock.advance(seconds)


@pytest.fixture
def measured() -> Iterator[_Measured]:
    """A ``_Measured`` on a loop that never runs, so its timer never fires."""
    loop = asyncio.new_event_loop()
    try:
        yield _Measured(loop)
    finally:
        loop.close()


NO_BLOCK: Final = loop_watchdog._NoBlock()


class TestTheTimeChargedToTaskCode:
    def test_an_excluded_span_of_six_seconds_is_no_block(
        self, measured: _Measured
    ) -> None:
        measured.excluded_for(6.0)

        assert measured.poll() == NO_BLOCK

    def test_a_poll_during_an_open_span_blocks_nothing_and_takes_no_sample(
        self, measured: _Measured
    ) -> None:
        """1 s of task code passed (past the sample point), then a span opens
        and lasts 6 s: the polls in the span charge the 1 s only and sample
        nothing."""
        measured.clock.advance(1.0)
        with measured.watchdog.excluded():
            measured.clock.advance(6.0)
            verdict = measured.poll()
            samples = measured.watchdog._samples

        assert verdict == NO_BLOCK
        assert samples == loop_watchdog._NoSample()

    def test_three_seconds_of_task_code_and_four_excluded_are_no_block(
        self, measured: _Measured
    ) -> None:
        measured.clock.advance(3.0)
        measured.excluded_for(4.0)

        assert measured.poll() == NO_BLOCK

    def test_five_seconds_of_task_code_and_half_a_second_excluded_name_the_run(
        self, measured: _Measured
    ) -> None:
        """5.1 s of task code and 0.5 s excluded in one turn: a block of
        5,100 ms, and the report names the run that the samples saw."""
        measured.clock.advance(5.1)
        measured.excluded_for(0.5)

        verdict = measured.poll()

        assert verdict == loop_watchdog._Block(blocked_ms=5_100)
        mark = RunMark(dispatch=9, task_id=_task_id(9))
        measured.watchdog._samples = loop_watchdog._OneRun(mark)
        measured.watchdog._report_block(5_100)
        assert [(r.culprit, r.blocked_ms) for r in measured.reports] == [
            (BlockingRun(dispatch=9, task_id=_task_id(9)), 5_100),
        ]

    def test_a_block_in_an_open_span_does_not_name_the_run_of_an_earlier_turn(
        self, measured: _Measured
    ) -> None:
        """Turn 0 sampled a run. In turn 1, 5.1 s of task code that no
        sample saw, then a span opens (a poll takes no sample in a span): the
        block of 5,100 ms names no run, not the run of turn 0."""
        earlier = RunMark(dispatch=1, task_id=_task_id(1))
        measured.watchdog._samples = loop_watchdog._OneRun(earlier)
        measured.watchdog._turn()
        measured.clock.advance(5.1)
        with measured.watchdog.excluded():
            measured.clock.advance(0.5)
            verdict = measured.poll()

        assert verdict == loop_watchdog._Block(blocked_ms=5_100)
        measured.watchdog._report_block(5_100)
        assert [(r.culprit, r.blocked_ms) for r in measured.reports] == [
            (CulpritUnknown(), 5_100),
        ]

    def test_the_watchdog_starts_no_timer_before_it_starts(
        self, measured: _Measured
    ) -> None:
        """A watchdog that is built and not started leaves no timer on the
        loop: a start that fails before ``start`` has nothing to cancel."""
        assert measured.watchdog._tick is None
        measured.watchdog.stop()

    def test_eight_ends_in_one_turn_charge_only_their_task_time(
        self, measured: _Measured
    ) -> None:
        """Each end: 0.1 s of task code and 0.8 s excluded. The turn lasts
        7.2 s; the task code of the eight ends held the loop for 0.8 s."""
        for _ in range(8):
            measured.clock.advance(0.1)
            measured.excluded_for(0.8)

        assert measured.poll() == NO_BLOCK

    def test_a_poll_between_the_steps_of_a_span_close_sees_one_record(
        self, measured: _Measured
    ) -> None:
        """The watchdog thread can read at any point of the close of a span.
        The close stores one record, so a read before the store sees the
        open span, and a read after it sees the closed span: both charge
        the 0.1 s of task code. A close that stored the span and its time
        in two steps would let a read see the span gone before its 6 s were
        counted as excluded."""
        verdicts: list[loop_watchdog._Block | loop_watchdog._NoBlock] = []
        store = measured.watchdog._store

        def poll_then_store(record: loop_watchdog._LoopMeasure) -> None:
            verdicts.append(measured.poll())
            store(record)

        measured.watchdog._store = poll_then_store  # type: ignore[method-assign]
        measured.clock.advance(0.1)
        measured.excluded_for(6.0)

        assert verdicts
        assert set(map(type, verdicts)) == {loop_watchdog._NoBlock}
        assert measured.poll() == NO_BLOCK

    def test_the_loop_turning_during_an_open_span_ends_the_child(
        self, measured: _Measured
    ) -> None:
        with measured.watchdog.excluded():
            with pytest.raises(_ChildEnded, match='turned while an excluded span'):
                measured.watchdog._turn()

    def test_a_span_inside_a_span_ends_the_child(self, measured: _Measured) -> None:
        with measured.watchdog.excluded():
            with pytest.raises(_ChildEnded, match='inside an excluded span'):
                with measured.watchdog.excluded():
                    pass

    def test_a_turn_starts_the_count_again(self, measured: _Measured) -> None:
        measured.clock.advance(4.0)
        measured.watchdog._turn()
        measured.clock.advance(4.0)

        assert measured.poll() == NO_BLOCK

    def test_a_span_ends_with_an_exception_in_its_body(
        self, measured: _Measured
    ) -> None:
        with pytest.raises(ValueError):
            with measured.watchdog.excluded():
                measured.clock.advance(6.0)
                raise ValueError('the body failed')

        assert measured.poll() == NO_BLOCK
        measured.watchdog._turn()


class _TaskType:
    """A task with the declared ok type ``ok_type``, as the encode reads it."""

    def __init__(self, ok_type: Any) -> None:
        self.task_ok_type = ok_type


def _validator_row(clock: _Clock, seconds: float) -> type[BaseModel]:
    """A model whose field validator takes ``seconds`` of the clock."""

    class SlowRow(BaseModel):
        text: str

        @field_validator('text')
        @classmethod
        def take_time(cls, value: str) -> str:
            clock.advance(seconds)
            return value

    return SlowRow


class TestTheEncodeOfAResultOnTheSeat:
    """``encoded_body_end`` with the spans of a watchdog on an injected clock."""

    def test_a_type_with_a_validator_keeps_its_validation_measured(
        self, measured: _Measured
    ) -> None:
        """The value is built with no validation (``model_construct``), so
        only the read-back runs the validator of the type, on the dump: 5.1 s
        there is task code, and the block is 5,100 ms."""
        row_type = _validator_row(measured.clock, 5.1)

        ended = child_runner.encoded_body_end(
            'task',
            _TaskType(row_type),
            Ok(row_type.model_construct(text='a')),
            measured.watchdog,
        )

        assert isinstance(ended, EncodedResult)
        assert measured.poll() == loop_watchdog._Block(blocked_ms=5_100)

    def test_the_second_dump_of_a_replacement_key_is_task_code(
        self, measured: _Measured
    ) -> None:
        """A dict key with U+FFFD makes the encode dump the value a second
        time (mode 'python'). The serializer of the field is task code and
        takes 5.1 s in that dump only: the block is 5,100 ms."""
        clock = measured.clock

        class Keyed(BaseModel):
            pairs: dict[str, int]

            @field_serializer('pairs')
            def slow_in_python_mode(
                self, value: dict[str, int], info: FieldSerializationInfo
            ) -> dict[str, int]:
                if info.mode == 'python':
                    clock.advance(5.1)
                return value

        ended = child_runner.encoded_body_end(
            'task',
            _TaskType(Keyed),
            Ok(Keyed.model_construct(pairs={'a\ufffdb': 1})),
            measured.watchdog,
        )

        assert isinstance(ended, EncodedResult)
        assert measured.poll() == loop_watchdog._Block(blocked_ms=5_100)

    def test_a_type_with_no_user_code_excludes_the_whole_encode(
        self,
        measured: _Measured,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A ``datetime`` runs no task code, and the one-pass encoder has no
        plan for it (its root is a unit), so the encode by pydantic writes
        it: the encode takes 6 s of the clock inside one span, and nothing
        is charged."""
        calls: list[Any] = []

        def slow_encode(
            result: Any, ok_type: Any, *, spans: Any = NO_EXCLUDED_SPANS
        ) -> dict[str, Any]:
            calls.append(ok_type)
            measured.clock.advance(6.0)
            return {'__h_task_result__': True, 'ok': '2026-12-03T00:00:00Z', 'err': None}

        monkeypatch.setattr(child_runner, 'encode_returned_result', slow_encode)

        ended = child_runner.encoded_body_end(
            'task',
            _TaskType(datetime),
            Ok(datetime(2026, 12, 3, tzinfo=UTC)),
            measured.watchdog,
        )

        assert isinstance(ended, EncodedResult)
        assert calls == [datetime]
        assert measured.poll() == NO_BLOCK

    def test_the_json_text_of_a_result_is_excluded(
        self,
        measured: _Measured,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Even for a type with a validator, ``dumps_json`` of the envelope
        takes 6 s of the clock and charges nothing."""
        row_type = _validator_row(measured.clock, 0.0)
        real_dumps = child_runner.dumps_json

        def slow_dumps(value: object) -> Any:
            measured.clock.advance(6.0)
            return real_dumps(value)

        monkeypatch.setattr(child_runner, 'dumps_json', slow_dumps)

        _ = child_runner.encoded_body_end(
            'task',
            _TaskType(row_type),
            Ok(row_type.model_construct(text='a')),
            measured.watchdog,
        )

        assert measured.poll() == NO_BLOCK

    def test_an_error_outcome_encodes_with_the_json_text_excluded(
        self,
        measured: _Measured,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        real_dumps = child_runner.dumps_json

        def slow_dumps(value: object) -> Any:
            measured.clock.advance(6.0)
            return real_dumps(value)

        monkeypatch.setattr(child_runner, 'dumps_json', slow_dumps)
        failure = TaskError(code='BOOM', message='failed')

        _ = child_runner.encoded_body_end(
            'task', _TaskType(str), Err(failure), measured.watchdog,
        )

        assert measured.poll() == NO_BLOCK
