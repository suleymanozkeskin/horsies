"""The rules of calls, unknown answers, keys, signals and orders over a long-run history: each planted break is red, and
each history that keeps the promise passes (`no_accepted_run_lost`, `maybe_resolved_one_way`, `signals_once`,
`legal_end_order`, `no_steps_after_stop`, `bounded_wake_ups`)."""

from __future__ import annotations

import dataclasses
from pathlib import Path
from typing import Final

import pytest

from tests.e2e.history.form import (
    AcceptedAnswer,
    Answer,
    Attempt,
    AttemptFact,
    Call,
    CallAccepted,
    CallerApp,
    CallRefused,
    CallUnknown,
    End,
    FlowResult,
    Record,
    RefusedAnswer,
    RepeatInvoked,
    RunSeenMissing,
    RunStarted,
    SendForm,
    SendInvoked,
    SignalAccepted,
    SignalConsumed,
    SignalInvoked,
    SignalNotConsumedAtEnd,
    Source,
    StateOutcome,
    StepRecorded,
    TaskRunNamed,
    UnknownAnswer,
    WaitOutcome,
    WakeUpEnd,
)
from tests.e2e.history.long_run_fixture import (
    F1,
    S1,
    SCENARIO,
    SHARED,
    T1,
    T2,
    answer,
    call,
    done,
    drop,
    red,
    replace,
    task_run,
    valid,
)

T9: Final = 'task-9'
NOT_COMMITTED: Final = 'REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED'


def _keyed_calls(records: list[Record], second: CallAccepted | CallRefused | CallUnknown, third: Answer | None) -> list[Record]:
    """The records with a keyed send of key c0-9 that made task-9, the same keyed call again with the answer `second`,
    and, when `third` is given, a repeat of the second call with that answer."""
    added: list[Record] = [
        *task_run(T9, 'c0-9', 'op-9', SHARED, 60, [done(T9, 1)]),
        call(30, SendInvoked(30, 0, CallerApp.REPAIRING, SHARED, 'c0-9', SendForm.KEYED, 600)),
        answer(Source.LONG_RUN_CALLS, 31, CallAccepted(30, AcceptedAnswer.SENT, T9, 610)),
        call(32, SendInvoked(31, 0, CallerApp.REPAIRING, SHARED, 'c0-9', SendForm.KEYED, 700)),
        answer(Source.LONG_RUN_CALLS, 33, second),
    ]
    if third is not None:
        added += [call(34, RepeatInvoked(32, 0, CallerApp.REPAIRING, 31, 800)), third]
    return [*records, *added]


def test_no_accepted_run_lost_refuses_an_accepted_run_that_did_not_end(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(
            records, WaitOutcome, lambda d: d.run_id == S1, lambda d: dataclasses.replace(d, ended=False, end=None, outcome_class='StillOpen'),
        )

    red(tmp_path, capsys, plant, 'no_accepted_run_lost', f'run {S1}')


def test_no_accepted_run_lost_refuses_a_sent_run_that_the_database_does_not_hold(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return drop(records, lambda d: isinstance(d, WaitOutcome | StateOutcome | AttemptFact | TaskRunNamed) and getattr(d, 'run_id', getattr(d, 'task_run_id', None)) == T1)

    red(tmp_path, capsys, plant, 'no_accepted_run_lost', f'run {T1}')


def test_no_accepted_run_lost_refuses_an_accepted_run_that_a_read_did_not_find(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, answer(Source.LONG_RUN_SIGHTINGS, 3, RunSeenMissing(9, 1, T1, 'RUN_NOT_FOUND', 300, 310))]

    red(tmp_path, capsys, plant, 'no_accepted_run_lost', f'run {T1}')


def test_maybe_resolved_one_way_refuses_a_repeat_that_says_committed_when_the_database_has_no_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return drop(records, lambda d: isinstance(d, WaitOutcome) and d.run_id == T2)

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'op 2')


def test_maybe_resolved_one_way_refuses_a_repeat_that_names_another_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(records, CallAccepted, lambda d: d.op_id == 3, lambda d: dataclasses.replace(d, run_id='task-8'))

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'op 2')


def test_maybe_resolved_one_way_refuses_a_repeat_that_says_not_committed_when_the_database_has_the_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(records, CallAccepted, lambda d: d.op_id == 3, lambda _d: CallRefused(3, RefusedAnswer.NOT_SENT, NOT_COMMITTED, 310))

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'op 2')


def test_maybe_resolved_one_way_passes_a_keyed_repeat_that_names_the_run_of_an_earlier_equal_call() -> None:
    def plant(records: list[Record]) -> list[Record]:
        unknown = CallUnknown(31, UnknownAnswer.MAYBE_KEYED_SENT, 'LOST_REPLY', 'task-10', 710)
        repeat = answer(Source.LONG_RUN_CALLS, 35, CallAccepted(32, AcceptedAnswer.ALREADY_SENT, T9, 810))
        return _keyed_calls(records, unknown, repeat)

    valid(plant)


def test_maybe_resolved_one_way_passes_the_same_keyed_call_again_that_answers_already_sent() -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _keyed_calls(records, CallAccepted(31, AcceptedAnswer.ALREADY_SENT, T9, 710), None)

    valid(plant)


def test_maybe_resolved_one_way_refuses_a_second_run_accepted_for_one_key(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        second_run: list[Record] = [
            answer(Source.ENGINE_STATE, 0, TaskRunNamed('task-11', SHARED)),
            Attempt(SCENARIO, Source.ENGINE_ATTEMPTS, 1, AttemptFact('task-11', 1, 'wk-2', 'ended', 'ended_by_engine', 'ATTEMPT_LOST_BEFORE_BODY_START', 'RECOVERY')),
            answer(Source.ENGINE_WAIT, 0, WaitOutcome('task', 'task-11', True, 'FAILED', 'NotCompleted', 'ATTEMPT_LOST_BEFORE_BODY_START')),
            answer(Source.ENGINE_STATE, 0, StateOutcome('task', 'task-11', True, 'FAILED', 'ENDED')),
        ]
        return [*_keyed_calls(records, CallAccepted(31, AcceptedAnswer.SENT, 'task-11', 710), None), *second_run]

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'key c0-9')


def test_maybe_resolved_one_way_refuses_a_key_conflict_on_the_repeat_of_an_equal_keyed_call(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        unknown = CallUnknown(31, UnknownAnswer.MAYBE_KEYED_SENT, 'LOST_REPLY', 'task-10', 710)
        conflict = answer(Source.LONG_RUN_CALLS, 35, CallRefused(32, RefusedAnswer.KEY_CONFLICT, 'KEY_CONFLICT', 810))
        return _keyed_calls(records, unknown, conflict)

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'key c0-9')


def test_maybe_resolved_one_way_refuses_a_key_conflict_of_an_equal_keyed_call(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _keyed_calls(records, CallRefused(31, RefusedAnswer.KEY_CONFLICT, 'KEY_CONFLICT', 710), None)

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'key c0-9')


def test_maybe_resolved_one_way_refuses_already_sent_on_the_repeat_of_an_unkeyed_call(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(records, CallAccepted, lambda d: d.op_id == 3, lambda d: dataclasses.replace(d, answer=AcceptedAnswer.ALREADY_SENT))

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'key c1-1')


def test_maybe_resolved_one_way_refuses_a_second_run_of_one_key(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, *task_run('task-7', 'c0-1', 'op-7', SHARED, 70, [done('task-7', 1)])]

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'key c0-1')


def test_maybe_resolved_one_way_refuses_a_refused_send_that_made_a_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(records, CallAccepted, lambda d: d.op_id == 1, lambda _d: CallRefused(1, RefusedAnswer.NOT_SENT, 'DATABASE_UNAVAILABLE', 110))

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'key c0-1')


def test_maybe_resolved_one_way_refuses_an_already_started_with_no_earlier_call(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(records, CallAccepted, lambda d: d.op_id == 4, lambda d: dataclasses.replace(d, answer=AcceptedAnswer.ALREADY_STARTED))

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'key c0-2')


def test_maybe_resolved_one_way_refuses_a_run_that_no_answer_names(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, answer(Source.ENGINE_WAIT, 0, WaitOutcome('workflow', 'flow-9', True, 'COMPLETED', 'Completed', None))]

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'run flow-9')


def _signal_event(order: int, detail: SignalAccepted | SignalConsumed | SignalNotConsumedAtEnd) -> Record:
    if isinstance(detail, SignalNotConsumedAtEnd):
        return End(SCENARIO, Source.ENGINE_HISTORY, order, detail)
    return Call(SCENARIO, Source.ENGINE_HISTORY, order, detail)


def test_signals_once_refuses_a_signal_taken_twice(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(records, FlowResult, lambda _d: True, lambda d: dataclasses.replace(d, signals_consumed=('c1-2', 'c1-2')))

    red(tmp_path, capsys, plant, 'signals_once', 'signal c1-2')


def test_signals_once_refuses_a_committed_signal_neither_taken_nor_left(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(records, FlowResult, lambda _d: True, lambda d: dataclasses.replace(d, signals_consumed=()))

    red(tmp_path, capsys, plant, 'signals_once', f'run {F1}')


def test_signals_once_refuses_a_refused_signal_that_the_run_took(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(records, CallAccepted, lambda d: d.op_id == 5, lambda _d: CallRefused(5, RefusedAnswer.NOT_SIGNALED, 'SIGNAL_BUFFER_FULL', 510))

    red(tmp_path, capsys, plant, 'signals_once', 'signal c1-2')


def test_signals_once_refuses_signals_of_a_flow_that_no_call_sent(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [
            *records,
            _signal_event(10, SignalAccepted('flow-2', 'hc_signal', 'BUFFERED')),
            _signal_event(11, SignalAccepted('flow-2', 'hc_signal', 'BUFFERED')),
            _signal_event(12, SignalConsumed('flow-2', 'hc_signal', 1)),
            _signal_event(13, SignalConsumed('flow-2', 'hc_signal', 2)),
            answer(Source.ENGINE_RESULT, 1, FlowResult('flow-2', 'c0-50', (), ('phantom', 'phantom'))),
        ]

    red(tmp_path, capsys, plant, 'signals_once', 'signal phantom')


def test_signals_once_refuses_a_flow_that_took_fewer_signals_than_its_history_consumed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        unknown = [
            call(40, SignalInvoked(20, 1, CallerApp.SURFACING, F1, 'c1-20', 520)),
            answer(Source.LONG_RUN_CALLS, 41, CallUnknown(20, UnknownAnswer.MAYBE_SIGNALED, 'LOST_REPLY', F1, 530)),
            _signal_event(2, SignalAccepted(F1, 'hc_signal', 'BUFFERED')),
            _signal_event(8, SignalNotConsumedAtEnd(F1, 'hc_signal')),
        ]
        emptied = replace(records, FlowResult, lambda _d: True, lambda d: dataclasses.replace(d, signals_consumed=()))
        return [*emptied, *unknown]

    red(tmp_path, capsys, plant, 'signals_once', f'run {F1}')


def test_signals_once_refuses_a_signal_both_taken_and_left_at_the_end(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        left = drop(records, lambda d: isinstance(d, SignalConsumed))
        return [*left, _signal_event(8, SignalNotConsumedAtEnd(F1, 'hc_signal'))]

    red(tmp_path, capsys, plant, 'signals_once', f'run {F1}')


def test_signals_once_refuses_an_accepted_signal_that_a_repeat_said_was_not_committed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [
            *records,
            call(40, SignalInvoked(20, 1, CallerApp.SURFACING, F1, 'c1-20', 520)),
            answer(Source.LONG_RUN_CALLS, 41, CallUnknown(20, UnknownAnswer.MAYBE_SIGNALED, 'LOST_REPLY', F1, 530)),
            call(42, RepeatInvoked(21, 1, CallerApp.SURFACING, 20, 540)),
            answer(Source.LONG_RUN_CALLS, 43, CallRefused(21, RefusedAnswer.NOT_SIGNALED, NOT_COMMITTED, 550)),
            _signal_event(2, SignalAccepted(F1, 'hc_signal', 'BUFFERED')),
            _signal_event(8, SignalNotConsumedAtEnd(F1, 'hc_signal')),
        ]

    red(tmp_path, capsys, plant, 'signals_once', f'run {F1}')


def test_signals_once_refuses_more_accepted_signals_than_the_calls_may_have_written(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        unknown = replace(records, CallAccepted, lambda d: d.op_id == 5, lambda _d: CallUnknown(5, UnknownAnswer.MAYBE_SIGNALED, 'LOST_REPLY', F1, 510))
        return [*unknown, _signal_event(2, SignalAccepted(F1, 'hc_signal', 'BUFFERED')), _signal_event(8, SignalNotConsumedAtEnd(F1, 'hc_signal'))]

    red(tmp_path, capsys, plant, 'signals_once', f'run {F1}')


def test_legal_end_order_refuses_a_step_recorded_after_the_end(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, Call(SCENARIO, Source.ENGINE_HISTORY, 8, StepRecorded(F1, 3, 'TASK', 'STARTED'))]

    red(tmp_path, capsys, plant, 'legal_end_order', f'workflow run {F1}')


def test_legal_end_order_refuses_a_workflow_history_with_no_start_event(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return drop(records, lambda d: isinstance(d, RunStarted))

    red(tmp_path, capsys, plant, 'legal_end_order', f'workflow run {F1}')


def test_no_steps_after_stop_refuses_a_new_step_after_the_stop(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, Call(SCENARIO, Source.ENGINE_HISTORY, 9, StepRecorded(F1, 2, 'TASK', 'STARTED'))]

    red(tmp_path, capsys, plant, 'no_steps_after_stop', f'workflow run {F1}')


def test_bounded_wake_ups_refuses_a_repeated_generation(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, End(SCENARIO, Source.ENGINE_HISTORY, 9, WakeUpEnd(F1, 2, 'wk-2', 0, 'WORKFLOW_RUN_ENDED'))]

    red(tmp_path, capsys, plant, 'bounded_wake_ups', f'workflow run {F1}')


def test_bounded_wake_ups_refuses_more_wake_ups_than_the_bound_of_its_causes(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        idle = [End(SCENARIO, Source.ENGINE_HISTORY, 20 + generation, WakeUpEnd(F1, generation, 'wk-2', 0, 'IDLE')) for generation in range(3, 40)]
        return [*records, *idle]

    red(tmp_path, capsys, plant, 'bounded_wake_ups', f'workflow run {F1}')


def test_maybe_resolved_one_way_refuses_a_repeat_of_a_maybe_started_that_names_another_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        unknown = replace(
            records, CallAccepted, lambda d: d.op_id == 4,
            lambda _d: CallUnknown(4, UnknownAnswer.MAYBE_STARTED, 'LOST_REPLY', 'flow-5', 410),
        )
        return [*unknown, call(50, RepeatInvoked(50, 0, CallerApp.REPAIRING, 4, 450)), answer(Source.LONG_RUN_CALLS, 51, CallAccepted(50, AcceptedAnswer.STARTED, F1, 460))]

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'op 4')


def test_maybe_resolved_one_way_refuses_a_keyed_repeat_that_names_a_run_of_no_call_of_its_key(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        unknown = replace(
            records, CallAccepted, lambda d: d.op_id == 4,
            lambda _d: CallUnknown(4, UnknownAnswer.MAYBE_KEYED_STARTED, 'LOST_REPLY', F1, 410),
        )
        repeat = answer(Source.LONG_RUN_CALLS, 51, CallAccepted(50, AcceptedAnswer.ALREADY_STARTED, 'flow-6', 460))
        return [*unknown, call(50, RepeatInvoked(50, 0, CallerApp.REPAIRING, 4, 450)), repeat]

    red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'op 4')
