"""The checker over a long-run history: a clean history passes every predicate, and each planted break is red.

The clean history is small and of the real shape: a send whose attempt was lost with its worker and whose effect the next
attempt applied again, a `MaybeSent` that a repeat resolved, a keyed start of a flow with one step and one signal, the
sightings of an observer, a fired fault, the workers and the retry policies. Each test plants one break in a copy and
runs the checker command on it.
"""

from __future__ import annotations

import dataclasses
import tomllib
from collections.abc import Callable
from pathlib import Path
from typing import Final

import pytest

from tests.e2e.history import check
from tests.e2e.history.findings import PREDICATE_SOURCES, Finding, slice_of
from tests.e2e.history.form import (
    ANSWER_DETAILS,
    ATTEMPT_DETAILS,
    CALL_DETAILS,
    DETAIL_TYPES,
    EFFECT_DETAILS,
    END_DETAILS,
    SETTING_DETAILS,
    AcceptedAnswer,
    Answer,
    Attempt,
    AttemptFact,
    BodyStart,
    Call,
    CallAccepted,
    CallerApp,
    CallRefused,
    CallUnknown,
    Effect,
    EffectApplied,
    EffectFence,
    EffectRefusal,
    EffectRepeat,
    End,
    FaultFired,
    FaultKind,
    FlowResult,
    HistoryClosed,
    HistoryRunEnd,
    Record,
    RefusedAnswer,
    RepeatInvoked,
    RunForm,
    RunsBound,
    RunSeenEnded,
    RunSeenOpen,
    RunStarted,
    SendForm,
    SendInvoked,
    Setting,
    SignalAccepted,
    SignalConsumed,
    SignalInvoked,
    Source,
    StartInvoked,
    StateChanged,
    StateOutcome,
    StepRead,
    StepRecorded,
    TaskPolicy,
    UnknownAnswer,
    WaitOutcome,
    WakeUpEnd,
    WorkerKilled,
    WorkerStarted,
    AnswerDetail,
    Detail,
    parse_history_text,
    record_from_json,
    record_json,
    write_history_file,
)
from tests.e2e.history.predicates import PREDICATE_NAMES, check_history

SCENARIO: Final = 'long-run:seed-1'
LOSSES: Final = ('ATTEMPT_LOST_WITH_WORKER', 'ATTEMPT_CRASHED_ITS_CHILD_PROCESS')
REPOSITORY: Final = Path(__file__).resolve().parents[5]
T1, T2, F1, S1 = 'task-1', 'task-2', 'flow-1', 'step-1'


def _call(order: int, detail: SendInvoked | StartInvoked | SignalInvoked | RepeatInvoked) -> Call:
    return Call(SCENARIO, Source.LONG_RUN_CALLS, order, detail)


def _answer(source: Source, order: int, detail: AnswerDetail) -> Answer:
    return Answer(SCENARIO, source, order, detail)


def _task(run_id: str, key: str, operation_key: str, body: str, first_row: int, attempts: list[AttemptFact]) -> list[Record]:
    """The ledger and engine records of a task run whose attempts each started its body and applied its effect. The
    ledger rows of its starts are `first_row` and on, in attempt order, as the ledger numbers them."""
    records: list[Record] = []
    for row, fact in enumerate(attempts, start=first_row):
        records.append(Attempt(
            SCENARIO, Source.LEDGER_BODY_STARTS, row,
            BodyStart(row, body, key, operation_key, fact.number, fact.number, 100 + fact.number, run_id),
        ))
        records.append(Attempt(SCENARIO, Source.ENGINE_ATTEMPTS, fact.number, fact))
    first, *later = attempts
    records.append(Effect(SCENARIO, Source.LEDGER_EFFECTS, 0, EffectApplied(body, key, operation_key, first.number, first.number)))
    records.extend(
        Effect(SCENARIO, Source.LEDGER_REPEATS, fact.number, EffectRepeat(fact.number, body, key, operation_key, fact.number, fact.number))
        for fact in later
    )
    records.append(Effect(SCENARIO, Source.LEDGER_FENCES, 0, EffectFence(operation_key, attempts[-1].number)))
    records.append(_answer(Source.ENGINE_WAIT, 0, WaitOutcome('task', run_id, True, 'COMPLETED', 'Completed', None)))
    records.append(_answer(Source.ENGINE_STATE, 0, StateOutcome('task', run_id, True, 'COMPLETED', 'ENDED')))
    return records


def _flow() -> list[Record]:
    """A flow with one step and one signal, as the engine reads give it."""
    return [
        Call(SCENARIO, Source.ENGINE_WORKFLOW_RUN, 0, RunForm(F1, 'durable')),
        Call(SCENARIO, Source.ENGINE_HISTORY, 0, RunStarted(F1, 'hc_flow', 1)),
        Call(SCENARIO, Source.ENGINE_HISTORY, 1, StepRecorded(F1, 1, 'TASK', 'STARTED')),
        Call(SCENARIO, Source.ENGINE_HISTORY, 2, SignalAccepted(F1, 'hc_signal', 'BUFFERED')),
        Call(SCENARIO, Source.ENGINE_HISTORY, 3, SignalConsumed(F1, 'hc_signal', 2)),
        Call(SCENARIO, Source.ENGINE_HISTORY, 4, StepRecorded(F1, 1, 'TASK', 'SUCCEEDED')),
        End(SCENARIO, Source.ENGINE_HISTORY, 5, StateChanged(F1, 'ENDING', 'ENDING_BY_RETURN')),
        End(SCENARIO, Source.ENGINE_HISTORY, 6, HistoryRunEnd(F1, 'COMPLETED', None)),
        End(SCENARIO, Source.ENGINE_HISTORY, 7, WakeUpEnd(F1, 2, 'wk-2', 2, 'WORKFLOW_RUN_ENDED')),
        Call(SCENARIO, Source.ENGINE_STEPS, 0, StepRead(F1, 1, None, 'TASK', 'SUCCEEDED', S1)),
        _answer(Source.ENGINE_WAIT, 0, WaitOutcome('workflow', F1, True, 'COMPLETED', 'Completed', None)),
        _answer(Source.ENGINE_STATE, 0, StateOutcome('workflow', F1, True, 'COMPLETED', 'ENDED')),
        _answer(Source.ENGINE_RESULT, 0, FlowResult(F1, 'c0-2', ('c0-2:s1',), ('c1-2',))),
    ]


def _clean() -> list[Record]:
    lost = AttemptFact(T1, 1, 'wk-1', 'ended', 'ended_by_engine', 'ATTEMPT_LOST_WITH_WORKER', 'RECOVERY')
    return [
        Setting(SCENARIO, Source.LONG_RUN_PROGRAM, 0, TaskPolicy('hc_effect_shared', 4, LOSSES)),
        Setting(SCENARIO, Source.LONG_RUN_PROGRAM, 1, TaskPolicy('hc_effect_once', 1, ())),
        Setting(SCENARIO, Source.LONG_RUN_WORKERS, 0, WorkerStarted('w1', 11, 'wk-1', 10)),
        Setting(SCENARIO, Source.LONG_RUN_WORKERS, 1, WorkerStarted('w2', 22, 'wk-2', 20)),
        _call(0, SendInvoked(1, 0, CallerApp.REPAIRING, 'hc_effect_shared', 'c0-1', SendForm.UNKEYED, 100)),
        _answer(Source.LONG_RUN_CALLS, 1, CallAccepted(1, AcceptedAnswer.SENT, T1, 110)),
        _answer(Source.LONG_RUN_SIGHTINGS, 0, RunSeenOpen(6, 0, T1, 150)),
        _call(2, SendInvoked(2, 1, CallerApp.SURFACING, 'hc_effect_once', 'c1-1', SendForm.UNKEYED, 200)),
        _answer(Source.LONG_RUN_CALLS, 3, CallUnknown(2, UnknownAnswer.MAYBE_SENT, 'LOST_REPLY', T2, 210)),
        _call(4, RepeatInvoked(3, 1, CallerApp.SURFACING, 2, 300)),
        _answer(Source.LONG_RUN_CALLS, 5, CallAccepted(3, AcceptedAnswer.SENT, T2, 310)),
        _call(6, StartInvoked(4, 0, CallerApp.REPAIRING, 'hc_flow', 'c0-2', SendForm.KEYED, 400)),
        _answer(Source.LONG_RUN_CALLS, 7, CallAccepted(4, AcceptedAnswer.STARTED, F1, 410)),
        _call(8, SignalInvoked(5, 1, CallerApp.SURFACING, F1, 'c1-2', 500)),
        _answer(Source.LONG_RUN_CALLS, 9, CallAccepted(5, AcceptedAnswer.SIGNALED, F1, 510)),
        Setting(SCENARIO, Source.LONG_RUN_FAULTS, 0, FaultFired(1, FaultKind.KILL_WORKER, 'w1', 120, 121, 'exit code -9')),
        Setting(SCENARIO, Source.LONG_RUN_WORKERS, 2, WorkerKilled('w1', 11, 1, -9, 121)),
        _answer(Source.LONG_RUN_SIGHTINGS, 1, RunSeenEnded(7, 0, T1, 'COMPLETED', 'Completed', None, 900)),
        *_task(T1, 'c0-1', 'op-1', 'hc_effect_shared', 1, [lost, AttemptFact(T1, 2, 'wk-2', 'ended', 'completed', None, None)]),
        *_task(T2, 'c1-1', 'op-2', 'hc_effect_once', 3, [AttemptFact(T2, 1, 'wk-2', 'ended', 'completed', None, None)]),
        *_task(S1, 'c0-2:s1', 'op-3', 'hc_effect_shared', 4, [AttemptFact(S1, 1, 'wk-2', 'ended', 'completed', None, None)]),
        *_flow(),
        Setting(SCENARIO, Source.LONG_RUN_PROGRAM, 2, HistoryClosed(5, 1, RunsBound.NOT_REACHED, 1000)),
    ]


type Plant = Callable[[list[Record]], list[Record]]


def _replace[D](records: list[Record], kind: type[D], chosen: Callable[[D], bool], change: Callable[[D], Detail]) -> list[Record]:
    """The records with the detail of each chosen record of `kind` changed; a plant that chooses nothing is a broken
    test. A change keeps the record kind of its record (an answer stays an answer)."""
    changed: list[Record] = []
    for record in records:
        detail = record.detail
        changed.append(dataclasses.replace(record, detail=change(detail)) if isinstance(detail, kind) and chosen(detail) else record)
    assert changed != records, 'the plant changed no record'
    return changed


def _drop(records: list[Record], chosen: Callable[[Detail], bool]) -> list[Record]:
    kept = [record for record in records if not chosen(record.detail)]
    assert len(kept) < len(records), 'the plant dropped no record'
    return kept


def _findings_of(records: list[Record]) -> tuple[Finding, ...]:
    return check_history(tuple(records)).findings


def _red(tmp_path: Path, capsys: pytest.CaptureFixture[str], plant: Plant, predicate: str, subject: str) -> Finding:
    """Plants a break, runs the checker command on the planted file, and gives the one finding of `predicate` on
    `subject`; its slice, checked alone, shows the same finding."""
    planted = plant(_clean())
    path = tmp_path / 'planted.jsonl'
    write_history_file(path, planted)
    assert check.main([str(path)]) == 1
    out = capsys.readouterr().out
    promises = ', '.join(PREDICATE_SOURCES[predicate].promises)
    assert any(line.startswith(f'{predicate}: {SCENARIO}: {subject}: ') and f'[promises: {promises}]' in line for line in out.splitlines()), out
    found = [finding for finding in _findings_of(planted) if finding.predicate == predicate and finding.subject == subject]
    assert found, out
    alone = _findings_of(list(slice_of(found[0], tuple(planted))))
    assert any((finding.predicate, finding.subject) == (predicate, subject) for finding in alone), alone
    return found[0]


def test_the_clean_long_run_history_passes_and_exercises_every_predicate(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    path = tmp_path / 'clean.jsonl'
    write_history_file(path, _clean())
    assert check.main([str(path)]) == 0, capsys.readouterr().out
    report = check_history(tuple(_clean()))
    assert report.findings == ()
    assert report.not_exercised == (), report.subjects
    assert [count.predicate for count in report.subjects] == list(PREDICATE_NAMES)


def test_a_long_run_history_with_no_closing_record_is_refused_as_incomplete(tmp_path: Path) -> None:
    path = tmp_path / 'open.jsonl'
    write_history_file(path, _drop(_clean(), lambda detail: isinstance(detail, HistoryClosed)))
    assert check.main([str(path)]) == 2


def test_effects_once_refuses_an_apply_by_an_attempt_whose_end_the_policy_does_not_retry(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, AttemptFact, lambda d: (d.task_run_id, d.number) == (T1, 1),
            lambda d: dataclasses.replace(d, end_code='TASK_TIMEOUT'),
        )

    _red(tmp_path, capsys, plant, 'effects_once', 'hc_effect_shared c0-1')


def test_effects_once_refuses_a_second_apply_of_a_task_that_never_retries(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        lost = _replace(
            records, AttemptFact, lambda d: d.task_run_id == T2,
            lambda d: dataclasses.replace(d, end_kind='ended_by_engine', end_code='ATTEMPT_LOST_WITH_WORKER', ended_by='RECOVERY'),
        )
        second = AttemptFact(T2, 2, 'wk-2', 'ended', 'completed', None, None)
        return [
            *lost,
            Attempt(SCENARIO, Source.LEDGER_BODY_STARTS, 9_001, BodyStart(9_001, 'hc_effect_once', 'c1-1', 'op-2', 2, 2, 102, T2)),
            Attempt(SCENARIO, Source.ENGINE_ATTEMPTS, 2, second),
            Effect(SCENARIO, Source.LEDGER_REPEATS, 9_001, EffectRepeat(9_001, 'hc_effect_once', 'c1-1', 'op-2', 2, 2)),
        ]

    _red(tmp_path, capsys, plant, 'effects_once', 'hc_effect_once c1-1')


def test_effects_once_refuses_a_completed_run_without_its_effect(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _drop(records, lambda d: isinstance(d, EffectApplied) and d.key == 'c1-1')

    _red(tmp_path, capsys, plant, 'effects_once', 'hc_effect_once c1-1')


def test_effects_once_refuses_a_double_effect_by_one_attempt(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, Effect(SCENARIO, Source.LEDGER_REPEATS, 9_002, EffectRepeat(9_002, 'hc_effect_once', 'c1-1', 'op-2', 1, 1))]

    _red(tmp_path, capsys, plant, 'effects_once', 'hc_effect_once c1-1')


def test_one_end_per_run_refuses_an_observer_sighting_that_differs_from_the_end(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, RunSeenEnded, lambda d: True,
            lambda d: dataclasses.replace(d, end='FAILED', outcome_class='NotCompleted', reason_code='TASK_TIMEOUT'),
        )

    _red(tmp_path, capsys, plant, 'one_end_per_run', f'run {T1}')


def test_one_end_per_run_refuses_a_run_seen_open_after_it_was_seen_ended(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, _answer(Source.LONG_RUN_SIGHTINGS, 2, RunSeenOpen(8, 1, T1, 950))]

    _red(tmp_path, capsys, plant, 'one_end_per_run', f'run {T1}')


def test_one_end_per_run_refuses_an_attempt_after_a_completed_attempt(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, AttemptFact, lambda d: (d.task_run_id, d.number) == (T1, 1),
            lambda d: dataclasses.replace(d, end_kind='completed', end_code=None, ended_by=None),
        )

    _red(tmp_path, capsys, plant, 'one_end_per_run', f'task run {T1}')


def test_one_end_per_run_refuses_a_second_end_event(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, End(SCENARIO, Source.ENGINE_HISTORY, 8, HistoryRunEnd(F1, 'COMPLETED', None))]

    _red(tmp_path, capsys, plant, 'one_end_per_run', f'workflow run {F1}')


def test_growing_fencing_tokens_refuses_a_falling_token(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, BodyStart, lambda d: (d.key, d.attempt) == ('c0-1', 2),
            lambda d: dataclasses.replace(d, fencing_token=1),
        )

    _red(tmp_path, capsys, plant, 'growing_fencing_tokens', 'body hc_effect_shared c0-1')


def test_growing_fencing_tokens_refuses_a_fence_below_an_applied_token(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, EffectFence, lambda d: d.operation_key == 'op-1',
            lambda d: dataclasses.replace(d, fence=1),
        )

    _red(tmp_path, capsys, plant, 'growing_fencing_tokens', 'operation key op-1')


def test_effects_once_refuses_a_refusal_at_the_fence(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, Effect(SCENARIO, Source.LEDGER_REFUSALS, 9_003, EffectRefusal(9_003, 'hc_effect_shared', 'c0-1', 'op-1', 2, 2))]

    _red(tmp_path, capsys, plant, 'effects_once', 'hc_effect_shared c0-1')


def test_no_accepted_run_lost_refuses_an_accepted_run_that_did_not_end(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, WaitOutcome, lambda d: d.run_id == S1,
            lambda d: dataclasses.replace(d, ended=False, end=None, outcome_class='StillOpen'),
        )

    _red(tmp_path, capsys, plant, 'no_accepted_run_lost', f'run {S1}')


def test_no_accepted_run_lost_refuses_a_sent_run_that_the_database_does_not_hold(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _drop(records, lambda d: isinstance(d, WaitOutcome | StateOutcome | AttemptFact) and getattr(d, 'run_id', getattr(d, 'task_run_id', None)) == T1)

    _red(tmp_path, capsys, plant, 'no_accepted_run_lost', f'run {T1}')


def test_maybe_resolved_one_way_refuses_a_repeat_that_says_committed_when_the_database_has_no_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _drop(records, lambda d: isinstance(d, WaitOutcome) and d.run_id == T2)

    _red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'op 2')


def test_maybe_resolved_one_way_refuses_a_repeat_that_names_another_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, CallAccepted, lambda d: d.op_id == 3,
            lambda d: dataclasses.replace(d, run_id='task-9'),
        )

    _red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'op 2')


def test_maybe_resolved_one_way_refuses_a_repeat_that_says_not_committed_when_the_database_has_the_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, CallAccepted, lambda d: d.op_id == 3,
            lambda _d: CallRefused(3, RefusedAnswer.NOT_SENT, 'REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED', 310),
        )

    _red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'op 2')


def test_maybe_resolved_one_way_refuses_a_second_run_of_one_key(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, Attempt(SCENARIO, Source.LEDGER_BODY_STARTS, 9_004, BodyStart(9_004, 'hc_effect_shared', 'c0-1', 'op-7', 1, 1, 107, 'task-7'))]

    _red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'key c0-1')


def test_maybe_resolved_one_way_refuses_a_refused_send_that_made_a_run(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, CallAccepted, lambda d: d.op_id == 1,
            lambda _d: CallRefused(1, RefusedAnswer.NOT_SENT, 'DATABASE_UNAVAILABLE', 110),
        )

    _red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'key c0-1')


def test_maybe_resolved_one_way_refuses_an_already_started_with_no_earlier_call(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, CallAccepted, lambda d: d.op_id == 4,
            lambda d: dataclasses.replace(d, answer=AcceptedAnswer.ALREADY_STARTED),
        )

    _red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'key c0-2')


def test_maybe_resolved_one_way_refuses_a_run_that_no_answer_names(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, _answer(Source.ENGINE_WAIT, 0, WaitOutcome('workflow', 'flow-9', True, 'COMPLETED', 'Completed', None))]

    _red(tmp_path, capsys, plant, 'maybe_resolved_one_way', 'run flow-9')


def test_signals_once_refuses_a_signal_taken_twice(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, FlowResult, lambda d: True,
            lambda d: dataclasses.replace(d, signals_consumed=('c1-2', 'c1-2')),
        )

    _red(tmp_path, capsys, plant, 'signals_once', 'signal c1-2')


def test_signals_once_refuses_a_committed_signal_neither_taken_nor_left(
    tmp_path: Path, capsys: pytest.CaptureFixture[str],
) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, FlowResult, lambda d: True,
            lambda d: dataclasses.replace(d, signals_consumed=()),
        )

    _red(tmp_path, capsys, plant, 'signals_once', f'run {F1}')


def test_signals_once_refuses_a_refused_signal_that_the_run_took(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, CallAccepted, lambda d: d.op_id == 5,
            lambda _d: CallRefused(5, RefusedAnswer.NOT_SIGNALED, 'SIGNAL_BUFFER_FULL', 510),
        )

    _red(tmp_path, capsys, plant, 'signals_once', 'signal c1-2')


def test_every_predicate_names_promises_and_claims_that_exist() -> None:
    promises = tomllib.loads((REPOSITORY / 'spec/model/promises.toml').read_text(encoding='utf-8'))['promises']
    claims = tomllib.loads((REPOSITORY / 'spec/model/guarantees.toml').read_text(encoding='utf-8'))['claim']
    active = {entry['id'] for entry in promises if entry['status'] != 'retired'}
    claim_ids = {entry['id'] for entry in claims}
    assert tuple(PREDICATE_SOURCES) == PREDICATE_NAMES
    for name, source in PREDICATE_SOURCES.items():
        assert source.promises, name
        assert set(source.promises) <= active, (name, set(source.promises) - active)
        assert set(source.claims) <= claim_ids, (name, set(source.claims) - claim_ids)


def test_every_detail_type_of_the_form_is_in_the_table_of_the_reader() -> None:
    kinds = (*CALL_DETAILS, *ANSWER_DETAILS, *ATTEMPT_DETAILS, *END_DETAILS, *EFFECT_DETAILS, *SETTING_DETAILS)
    assert set(DETAIL_TYPES.values()) == set(kinds)
    assert len(kinds) == len(set(kinds))


def test_every_record_of_a_long_run_reads_back_equal_from_its_json() -> None:
    for record in _clean():
        assert record_from_json(record_json(record)) == record, record


def test_a_line_with_a_value_that_its_enum_does_not_have_is_a_form_violation() -> None:
    line = '{"kind":"answer","scenario":"s","source":"long_run.calls","source_order":1,"detail":{"type":"CallAccepted","op_id":1,"answer":"Sent twice","run_id":"r","at_ns":1}}'
    records, bad = parse_history_text(line)
    assert records == [] and len(bad) == 1 and 'Sent twice' in bad[0].detail


def test_legal_end_order_refuses_a_step_recorded_after_the_end(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, Call(SCENARIO, Source.ENGINE_HISTORY, 8, StepRecorded(F1, 3, 'TASK', 'STARTED'))]

    _red(tmp_path, capsys, plant, 'legal_end_order', f'workflow run {F1}')


def test_no_steps_after_stop_refuses_a_new_step_after_the_stop(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return _replace(
            records, StepRecorded, lambda d: (d.step, d.state) == (1, 'SUCCEEDED'),
            lambda d: dataclasses.replace(d, step=2, state='STARTED'),
        )

    def after_stop(records: list[Record]) -> list[Record]:
        moved = plant(records)
        return [
            dataclasses.replace(record, source_order=9) if isinstance(record.detail, StepRecorded) and record.detail.step == 2 else record
            for record in moved
        ]

    _red(tmp_path, capsys, after_stop, 'no_steps_after_stop', f'workflow run {F1}')


def test_bounded_wake_ups_refuses_a_repeated_generation(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    def plant(records: list[Record]) -> list[Record]:
        return [*records, End(SCENARIO, Source.ENGINE_HISTORY, 9, WakeUpEnd(F1, 2, 'wk-2', 0, 'WORKFLOW_RUN_ENDED'))]

    _red(tmp_path, capsys, plant, 'bounded_wake_ups', f'workflow run {F1}')
