"""The rules of effects, tokens and ends over a long-run history: each planted break is red, and each history that keeps
the promise passes (`effects_once`, `growing_fencing_tokens`, `one_end_per_run`)."""

from __future__ import annotations

import dataclasses
from pathlib import Path

import pytest

from tests.e2e.history.form import (
    AcceptedAnswer,
    Attempt,
    AttemptFact,
    BodyStart,
    CallAccepted,
    CallerApp,
    Effect,
    EffectApplied,
    EffectFence,
    EffectRefusal,
    EffectRepeat,
    End,
    FlowResult,
    HistoryRunEnd,
    Record,
    RunSeenEnded,
    RunSeenOpen,
    SendForm,
    SendInvoked,
    Source,
    StateOutcome,
    TaskRunNamed,
    WaitOutcome,
)
from tests.e2e.history.long_run_fixture import (
    F1,
    ONCE,
    S1,
    SCENARIO,
    SHARED,
    T1,
    T2,
    answer,
    call,
    clean,
    done,
    drop,
    lost,
    red,
    replace,
    task_run,
    valid,
    without_task_run,
)


def _with_t1(attempts: list[AttemptFact], applied_by: tuple[int, ...]) -> list[Record]:
    """The clean history with task run T1 made again from these attempts and these applies."""
    return [*without_task_run(clean(), T1, 'op-1'), *task_run(T1, 'c0-1', 'op-1', SHARED, 30, attempts, applied_by)]


def test_effects_once_refuses_an_attempt_after_one_whose_end_the_policy_does_not_retry(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(
            records, AttemptFact, lambda d: (d.task_run_id, d.number) == (T1, 1),
            lambda d: dataclasses.replace(d, end_code='TASK_TIMEOUT'),
        )

    red(tmp_path, capsys, plant, 'effects_once', f'task run {T1}')


def test_effects_once_refuses_a_retry_of_a_task_that_never_retries_when_the_first_attempt_applied_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(_records: list[Record]) -> list[Record]:
        rebuilt = task_run(T2, 'c1-1', 'op-2', ONCE, 40, [lost(T2, 1, 'wk-1'), done(T2, 2)], applied_by=(2,))
        return [*without_task_run(clean(), T2, 'op-2'), *rebuilt]

    red(tmp_path, capsys, plant, 'effects_once', f'task run {T2}')


def test_effects_once_refuses_more_attempts_than_the_policy_allows(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(_records: list[Record]) -> list[Record]:
        attempts = [lost(T1, number, f'wk-{number + 10}') for number in range(1, 5)] + [done(T1, 5)]
        return _with_t1(attempts, applied_by=(5,))

    red(tmp_path, capsys, plant, 'effects_once', f'task run {T1}')


def test_effects_once_refuses_a_retry_after_a_timeout_that_the_policy_does_not_retry(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(_records: list[Record]) -> list[Record]:
        timed_out = AttemptFact(T1, 1, 'wk-1', 'ended', 'failed', 'TASK_TIMEOUT', None)
        return _with_t1([timed_out, done(T1, 2)], applied_by=(2,))

    red(tmp_path, capsys, plant, 'effects_once', f'task run {T1}')


def test_effects_once_refuses_a_completed_run_that_never_started_its_body(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [
            *records,
            call(20, SendInvoked(40, 0, CallerApp.REPAIRING, ONCE, 'c0-40', SendForm.UNKEYED, 650)),
            answer(Source.LONG_RUN_CALLS, 21, CallAccepted(40, AcceptedAnswer.SENT, 'task-3', 660)),
            answer(Source.ENGINE_STATE, 0, TaskRunNamed('task-3', ONCE)),
            Attempt(SCENARIO, Source.ENGINE_ATTEMPTS, 1, done('task-3', 1)),
            answer(Source.ENGINE_WAIT, 0, WaitOutcome('task', 'task-3', True, 'COMPLETED', 'Completed', None)),
            answer(Source.ENGINE_STATE, 0, StateOutcome('task', 'task-3', True, 'COMPLETED', 'ENDED')),
        ]

    red(tmp_path, capsys, plant, 'effects_once', 'task run task-3')


def test_effects_once_refuses_a_completed_step_of_a_flow_with_no_effect(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(records, FlowResult, lambda _d: True, lambda d: dataclasses.replace(d, steps_completed=('c0-2:s1', 'c0-2:s9')))

    red(tmp_path, capsys, plant, 'effects_once', 'step c0-2:s9')


def test_effects_once_refuses_a_completed_run_without_its_effect(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return drop(records, lambda d: isinstance(d, EffectApplied) and d.key == 'c1-1')

    red(tmp_path, capsys, plant, 'effects_once', f'{ONCE} c1-1')


def test_effects_once_refuses_a_double_effect_by_one_attempt(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, Effect(SCENARIO, Source.LEDGER_REPEATS, 9_002, EffectRepeat(9_002, ONCE, 'c1-1', 'op-2', 1, 1))]

    red(tmp_path, capsys, plant, 'effects_once', f'{ONCE} c1-1')


def test_effects_once_refuses_an_apply_whose_token_no_body_start_had(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        changed = replace(records, EffectApplied, lambda d: d.key == 'c1-1', lambda d: dataclasses.replace(d, fencing_token=99))
        return replace(changed, EffectFence, lambda d: d.operation_key == 'op-2', lambda d: dataclasses.replace(d, fence=99))

    red(tmp_path, capsys, plant, 'effects_once', f'{ONCE} c1-1')


def test_effects_once_refuses_a_refusal_with_no_fence(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        unfenced = drop(records, lambda d: isinstance(d, EffectFence) and d.operation_key == 'op-1')
        return [*unfenced, Effect(SCENARIO, Source.LEDGER_REFUSALS, 9_003, EffectRefusal(9_003, SHARED, 'c0-1', 'op-1', 1, 1))]

    red(tmp_path, capsys, plant, 'effects_once', f'{SHARED} c0-1')


def test_effects_once_refuses_a_refusal_at_the_fence(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, Effect(SCENARIO, Source.LEDGER_REFUSALS, 9_003, EffectRefusal(9_003, SHARED, 'c0-1', 'op-1', 2, 2))]

    red(tmp_path, capsys, plant, 'effects_once', f'{SHARED} c0-1')


def test_effects_once_passes_a_stale_refusal_after_a_later_attempt_repeated_the_effect() -> None:
    def plant(_records: list[Record]) -> list[Record]:
        attempts = [lost(T1, 1, 'wk-1'), lost(T1, 2, 'wk-3'), done(T1, 3)]
        refusal = Effect(SCENARIO, Source.LEDGER_REFUSALS, 9_004, EffectRefusal(9_004, SHARED, 'c0-1', 'op-1', 2, 2))
        return [*_with_t1(attempts, applied_by=(1, 3)), refusal]

    valid(plant)


def test_growing_fencing_tokens_refuses_a_falling_token(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(records, BodyStart, lambda d: (d.key, d.attempt) == ('c0-1', 2), lambda d: dataclasses.replace(d, fencing_token=1))

    red(tmp_path, capsys, plant, 'growing_fencing_tokens', f'body {SHARED} c0-1')


def test_growing_fencing_tokens_refuses_a_fence_below_an_applied_token(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(records, EffectFence, lambda d: d.operation_key == 'op-1', lambda d: dataclasses.replace(d, fence=1))

    red(tmp_path, capsys, plant, 'growing_fencing_tokens', 'operation key op-1')


def test_growing_fencing_tokens_refuses_attempts_out_of_order_in_the_engine_read(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [
            dataclasses.replace(record, source_order=3 - record.source_order)
            if isinstance(record.detail, AttemptFact) and record.detail.task_run_id == T1 else record
            for record in records
        ]

    red(tmp_path, capsys, plant, 'growing_fencing_tokens', f'task run {T1}')


def test_one_end_per_run_refuses_a_last_attempt_that_failed_in_a_completed_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(
            records, AttemptFact, lambda d: d.task_run_id == T2,
            lambda d: dataclasses.replace(d, end_kind='failed', end_code='TASK_TIMEOUT'),
        )

    red(tmp_path, capsys, plant, 'one_end_per_run', f'task run {T2}')


def test_one_end_per_run_refuses_a_second_read_that_disagrees(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, answer(Source.ENGINE_WAIT, 1, WaitOutcome('task', T1, False, None, 'StillOpen', None))]

    red(tmp_path, capsys, plant, 'one_end_per_run', f'task run {T1}')


def test_one_end_per_run_refuses_an_open_attempt_after_a_completed_one_in_an_open_run(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(_records: list[Record]) -> list[Record]:
        attempts = [done(S1, 1), AttemptFact(S1, 2, 'wk-2', 'open', None, None, None)]
        return [*without_task_run(clean(), S1, 'op-3'), *task_run(S1, 'c0-2:s1', 'op-3', SHARED, 50, attempts, (1,), end='OPEN')]

    red(tmp_path, capsys, plant, 'one_end_per_run', f'task run {S1}')


def test_one_end_per_run_refuses_an_attempt_after_a_completed_attempt(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(
            records, AttemptFact, lambda d: (d.task_run_id, d.number) == (T1, 1),
            lambda d: dataclasses.replace(d, end_kind='completed', end_code=None, ended_by=None),
        )

    red(tmp_path, capsys, plant, 'one_end_per_run', f'task run {T1}')


def test_one_end_per_run_refuses_a_second_end_event(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, End(SCENARIO, Source.ENGINE_HISTORY, 8, HistoryRunEnd(F1, 'COMPLETED', None))]

    red(tmp_path, capsys, plant, 'one_end_per_run', f'workflow run {F1}')


def test_one_end_per_run_refuses_an_observer_sighting_that_differs_from_the_end(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return replace(
            records, RunSeenEnded, lambda _d: True,
            lambda d: dataclasses.replace(d, end='FAILED', outcome_class='NotCompleted', reason_code='TASK_TIMEOUT'),
        )

    red(tmp_path, capsys, plant, 'one_end_per_run', f'run {T1}')


def test_one_end_per_run_refuses_two_sightings_that_differ_when_no_final_read_exists(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [
            *records,
            answer(Source.LONG_RUN_SIGHTINGS, 5, RunSeenEnded(11, 0, 'task-5', 'COMPLETED', 'Completed', None, 600, 610)),
            answer(Source.LONG_RUN_SIGHTINGS, 6, RunSeenEnded(12, 1, 'task-5', 'FAILED', 'NotCompleted', 'TASK_TIMEOUT', 620, 630)),
        ]

    red(tmp_path, capsys, plant, 'one_end_per_run', 'run task-5')


def test_one_end_per_run_refuses_a_run_seen_open_by_a_read_that_began_after_an_end_was_seen(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, answer(Source.LONG_RUN_SIGHTINGS, 2, RunSeenOpen(8, 1, T1, 950, 960))]

    red(tmp_path, capsys, plant, 'one_end_per_run', f'run {T1}')


def test_one_end_per_run_passes_two_reads_that_overlap_and_see_the_run_before_and_after_its_end() -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, answer(Source.LONG_RUN_SIGHTINGS, 2, RunSeenOpen(8, 1, T1, 880, 910))]

    valid(plant)
