"""The history form, the adapter and the checker, with one planted violation for every predicate."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

import pytest

from tests.e2e.history import check
from tests.e2e.history.adapter import adapt_scenario
from tests.e2e.history.adapter_rs import adapt_rust_scenario
from tests.e2e.history.adapter_ts import adapt_typescript_scenario
from tests.e2e.history.form import (
    Answer,
    Attempt,
    AttemptFact,
    BodyStart,
    Call,
    ClientAnswer,
    ClientCall,
    Effect,
    EffectApplied,
    EffectFence,
    EffectRepeat,
    End,
    HistoryRunEnd,
    RawRecord,
    Record,
    RunForm,
    RunStarted,
    SignalAccepted,
    SignalConsumed,
    Source,
    StateChanged,
    StateOutcome,
    StepRead,
    StepRecorded,
    WaitOutcome,
    WakeUpEnd,
    record_from_json,
    record_json,
    write_history_file,
    is_raw_list,
    is_raw_record,
)
from tests.e2e.history.predicates import PREDICATE_NAMES, check_history

SCENARIO = 'tests/e2e/scenarios/test_example.py::test_the_clean_history'
RUN = 'w-run-1'
TASK = 't-run-1'


def _clean_records() -> list[Record]:
    scenario = SCENARIO
    return [
        Call(scenario, Source.CLIENT_CALL, 1, ClientCall(1, 'start', 'flow', RUN, 'start(arg0=1)')),
        Answer(scenario, Source.CLIENT_ANSWER, 2, ClientAnswer(1, 'Started', None, RUN, 'Started')),
        Attempt(
            scenario, Source.LEDGER_BODY_STARTS, 1,
            BodyStart(1, 'step_a', 'k1', 'op-1', 1, 1, 100, TASK),
        ),
        Attempt(
            scenario, Source.LEDGER_BODY_STARTS, 2,
            BodyStart(2, 'step_a', 'k1', 'op-1', 2, 2, 200, TASK),
        ),
        Effect(scenario, Source.LEDGER_EFFECTS, 0, EffectApplied('import', 'k1', 'op-1', 1, 1)),
        Effect(scenario, Source.LEDGER_REPEATS, 1, EffectRepeat(1, 'import', 'k1', 'op-1', 2, 2)),
        Effect(scenario, Source.LEDGER_FENCES, 0, EffectFence('op-1', 2)),
        Attempt(
            scenario, Source.ENGINE_ATTEMPTS, 1,
            AttemptFact(TASK, 1, 'w1', 'ended', 'ended_by_horsies', 'ATTEMPT_LOST_WITH_WORKER', 'RECOVERY'),
        ),
        Attempt(scenario, Source.ENGINE_ATTEMPTS, 2, AttemptFact(TASK, 2, 'w2', 'ended', 'completed', None, None)),
        Call(scenario, Source.ENGINE_WORKFLOW_RUN, 0, RunForm(RUN, 'graph')),
        Call(scenario, Source.ENGINE_HISTORY, 0, RunStarted(RUN, 'flow', 1)),
        Call(scenario, Source.ENGINE_HISTORY, 1, SignalAccepted(RUN, 'go', 'ACCEPTED')),
        Call(scenario, Source.ENGINE_HISTORY, 2, SignalConsumed(RUN, 'go', 1)),
        Call(scenario, Source.ENGINE_HISTORY, 3, StepRecorded(RUN, 1, 'TASK', 'STARTED')),
        Call(scenario, Source.ENGINE_HISTORY, 4, StepRecorded(RUN, 1, 'TASK', 'SUCCEEDED')),
        End(scenario, Source.ENGINE_HISTORY, 5, StateChanged(RUN, 'ENDING', 'ENDING_BY_OPERATOR_CANCEL')),
        End(scenario, Source.ENGINE_HISTORY, 6, HistoryRunEnd(RUN, 'COMPLETED', None)),
        End(scenario, Source.ENGINE_HISTORY, 7, WakeUpEnd(RUN, 1, 'w1', 1, 'WORKFLOW_RUN_ENDED')),
        Call(scenario, Source.ENGINE_STEPS, 0, StepRead(RUN, 1, 'node_a', 'TASK', 'SUCCEEDED', TASK)),
        Answer(scenario, Source.ENGINE_WAIT, 0, WaitOutcome('workflow', RUN, True, 'COMPLETED', 'Completed', None)),
        Answer(scenario, Source.ENGINE_STATE, 0, StateOutcome('workflow', RUN, True, 'COMPLETED', 'ENDED')),
        Answer(scenario, Source.ENGINE_WAIT, 0, WaitOutcome('task', TASK, True, 'COMPLETED', 'Completed', None)),
        Answer(scenario, Source.ENGINE_STATE, 0, StateOutcome('task', TASK, True, 'COMPLETED', 'ENDED')),
    ]


def _write_json_lines(path: Path, records: list[Record]) -> None:
    write_history_file(path, records)


def _planted(
    tmp_path: Path,
    mutate: Callable[[list[RawRecord]], None],
) -> tuple[Path, Path]:
    clean = tmp_path / 'clean-history.jsonl'
    copied = tmp_path / 'copied-history.jsonl'
    records = _clean_records()
    _write_json_lines(clean, records)
    rows = [json.loads(line) for line in clean.read_text(encoding='utf-8').splitlines() if line.strip()]
    mutate(rows)
    copied.write_text(
        ''.join(json.dumps(row, sort_keys=True, separators=(',', ':'), ensure_ascii=True) + '\n' for row in rows),
        encoding='utf-8',
    )
    return clean, copied


def _detail_of(row: RawRecord) -> RawRecord:
    detail = row['detail']
    assert is_raw_record(detail), detail
    return detail


def _only_detail(rows: list[RawRecord], type_name: str, scenario_order: int) -> RawRecord:
    for row in rows:
        if _detail_of(row)['type'] == type_name and row['source_order'] == scenario_order:
            return _detail_of(row)
    raise AssertionError(f'{type_name} at {scenario_order} not found')


def _history_row(rows: list[RawRecord], event_type: str, scenario_order: int) -> RawRecord:
    for row in rows:
        if _detail_of(row)['type'] == event_type and row['source_order'] == scenario_order:
            return row
    raise AssertionError(f'{event_type} at {scenario_order} not found')


def _all_rows_have_source(rows: list[RawRecord]) -> bool:
    return all(isinstance(row.get('source'), str) and row['source'] in {item.value for item in Source} for row in rows)


def test_the_clean_history_passes_every_predicate(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    clean = tmp_path / 'clean-history.jsonl'
    _write_json_lines(clean, _clean_records())
    assert check.main([str(clean)]) == 0
    out = capsys.readouterr().out
    assert 'check: clean' in out
    assert len(PREDICATE_NAMES) == 6


def test_effects_once_finds_a_repeat_with_another_operation_key(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def plant(rows: list[RawRecord]) -> None:
        _only_detail(rows, 'EffectRepeat', 1)['operation_key'] = 'other-op'

    clean, copied = _planted(tmp_path, plant)
    assert check.main([str(clean)]) == 0
    capsys.readouterr()
    assert check.main([str(copied)]) == 1
    out = capsys.readouterr().out
    assert 'effects_once:' in out
    assert 'evidence:' in out


def test_one_end_per_run_finds_a_wait_that_disagrees_with_the_end_event(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def plant(rows: list[RawRecord]) -> None:
        for row in rows:
            detail = _detail_of(row)
            if detail['type'] == 'WaitOutcome' and detail['run_kind'] == 'workflow':
                detail['end'] = 'FAILED'

    clean, copied = _planted(tmp_path, plant)
    assert check.main([str(clean)]) == 0
    capsys.readouterr()
    assert check.main([str(copied)]) == 1
    out = capsys.readouterr().out
    assert 'one_end_per_run:' in out


def test_growing_fencing_tokens_finds_a_retry_on_the_lost_workers_worker(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def plant(rows: list[RawRecord]) -> None:
        _only_detail(rows, 'AttemptFact', 2)['worker'] = 'w1'

    clean, copied = _planted(tmp_path, plant)
    assert check.main([str(clean)]) == 0
    capsys.readouterr()
    assert check.main([str(copied)]) == 1
    out = capsys.readouterr().out
    assert 'growing_fencing_tokens:' in out


def test_legal_end_order_finds_a_recorded_step_after_the_end(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def plant(rows: list[RawRecord]) -> None:
        late = _history_row(rows, 'StepRecorded', 4).copy()
        late['source_order'] = 8
        late['detail'] = {**_detail_of(late), 'state': 'FAILED'}
        rows.append(late)

    clean, copied = _planted(tmp_path, plant)
    assert check.main([str(clean)]) == 0
    capsys.readouterr()
    assert check.main([str(copied)]) == 1
    out = capsys.readouterr().out
    assert 'legal_end_order:' in out


def test_no_steps_after_stop_finds_a_new_step_after_the_stop(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def plant(rows: list[RawRecord]) -> None:
        _history_row(rows, 'HistoryRunEnd', 6)['source_order'] = 7
        _history_row(rows, 'WakeUpEnd', 7)['source_order'] = 8
        new_step = _history_row(rows, 'StepRecorded', 4).copy()
        new_step['source_order'] = 6
        new_step['detail'] = {'type': 'StepRecorded', 'run_id': RUN, 'step': 2, 'kind': 'TASK', 'state': 'STARTED'}
        rows.append(new_step)

    clean, copied = _planted(tmp_path, plant)
    assert check.main([str(clean)]) == 0
    capsys.readouterr()
    assert check.main([str(copied)]) == 1
    out = capsys.readouterr().out
    assert 'no_steps_after_stop:' in out


def test_bounded_wake_ups_finds_repeated_wake_up_generations(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    def plant(rows: list[RawRecord]) -> None:
        repeated = _history_row(rows, 'WakeUpEnd', 7).copy()
        repeated['source_order'] = 8
        repeated['detail'] = {
            'type': 'WakeUpEnd', 'run_id': RUN, 'generation': 1, 'worker': 'w1',
            'steps_recorded': 0, 'ended_how': 'SUSPENDED',
        }
        rows.append(repeated)

    clean, copied = _planted(tmp_path, plant)
    assert check.main([str(clean)]) == 0
    capsys.readouterr()
    assert check.main([str(copied)]) == 1
    out = capsys.readouterr().out
    assert 'bounded_wake_ups:' in out


def test_the_adapter_maps_ledger_and_engine_reads_to_typed_records() -> None:
    raw: RawRecord = {
        'schema': 1,
        'client': 'python',
        'scenario': SCENARIO,
        'calls': [
            {'record': 'call', 'seq': 1, 'call_id': 1, 'method': 'start', 'target': 'flow', 'run_id': RUN, 'arguments': 'start()'},
            {'record': 'answer', 'seq': 2, 'call_id': 1, 'outcome': 'Started', 'reason_code': None, 'run_id': RUN, 'detail': 'Started'},
        ],
        'ledger': {
            'starts': [
                {'id': 1, 'body': 'step_a', 'key': 'k1', 'operation_key': 'op-1', 'attempt': 1, 'fencing_token': 1, 'pid': 100, 'task_run_id': TASK}
            ],
            'effects': [{'effect': 'import', 'key': 'k1', 'operation_key': 'op-1', 'attempt': 1, 'fencing_token': 1}],
            'repeats': [],
            'refusals': [],
            'fences': [{'operation_key': 'op-1', 'fence': 1}],
        },
        'workflow_runs': {
            RUN: {
                'form': 'durable',
                'history': [
                    {'event': 'WorkflowRunStartedEvent', 'run': RUN, 'workflow_name': 'flow', 'workflow_version': 1},
                    {'event': 'WorkflowRunEndedEvent', 'run': RUN, 'end': 'COMPLETED', 'cause': None},
                ],
                'steps': [],
                'wait': {'ended': True, 'end': 'COMPLETED', 'outcome_class': 'Completed', 'reason_code': None},
                'state': {'ended': True, 'end': 'COMPLETED', 'state': 'ENDED'},
            }
        },
        'task_runs': {
            TASK: {
                'attempts': [{'number': 1, 'worker': 'w1', 'state': 'ended', 'end_kind': 'completed', 'end_code': None, 'ended_by': None}],
                'wait': {'ended': True, 'end': 'COMPLETED', 'outcome_class': 'Completed', 'reason_code': None},
                'state': {'ended': True, 'end': 'COMPLETED', 'state': 'ENDED'},
            }
        },
    }
    records = adapt_scenario(raw)
    assert any(isinstance(record, Attempt) and isinstance(record.detail, BodyStart) for record in records)
    assert any(isinstance(record, Effect) and isinstance(record.detail, EffectApplied) for record in records)
    assert any(isinstance(record, End) and isinstance(record.detail, HistoryRunEnd) for record in records)
    rows = [record_json(record) for record in records]
    assert _all_rows_have_source(rows)
    assert [record_from_json(row) for row in rows] == records
    report = check_history(tuple(records))
    assert report.records == len(records)
    assert report.scenarios == 1

def _typescript_capture() -> RawRecord:
    return {
        'schema': 1,
        'client': 'typescript',
        'scenario': SCENARIO,
        'ledger': {
            'starts': [
                {'id': 1, 'body': 'step_a', 'key': 'k1', 'operationKey': 'op-1', 'attempt': 1, 'fencingToken': 1, 'pid': 100, 'taskRunId': TASK},
                {'id': 2, 'body': 'step_a', 'key': 'k1', 'operationKey': 'op-1', 'attempt': 2, 'fencingToken': 2, 'pid': 200, 'taskRunId': TASK},
            ],
            'effects': [{'effect': 'import', 'key': 'k1', 'operationKey': 'op-1', 'attempt': 1, 'fencingToken': 1}],
            'repeats': [{'id': 1, 'effect': 'import', 'key': 'k1', 'operationKey': 'op-1', 'attempt': 2, 'fencingToken': 2}],
            'refusals': [],
            'fences': [{'operationKey': 'op-1', 'fence': 2}],
        },
        'workflow_runs': {
            RUN: {
                'form': 'graph',
                'history': [
                    {'kind': 'WORKFLOW_RUN_STARTED_EVENT', 'runId': RUN, 'workflowName': 'flow', 'workflowVersion': 1},
                    {'kind': 'STEP_RECORDED_EVENT', 'runId': RUN, 'step': 1, 'stepKind': 'TASK', 'state': 'STARTED'},
                    {'kind': 'STEP_RECORDED_EVENT', 'runId': RUN, 'step': 1, 'stepKind': 'TASK', 'state': 'SUCCEEDED'},
                    {'kind': 'WORKFLOW_RUN_ENDED_EVENT', 'runId': RUN, 'ended': {'end': 'COMPLETED'}},
                    {'kind': 'WAKE_UP_ENDED_EVENT', 'runId': RUN, 'generation': 1, 'worker': 'w1', 'stepsRecorded': 1, 'endedHow': 'WORKFLOW_RUN_ENDED'},
                ],
                'steps': [
                    {'number': 1, 'node': 'node_a', 'kind': 'TASK', 'state': 'ENDED', 'end': 'COMPLETED', 'run': {'kind': 'RUN', 'runId': TASK}},
                ],
                'wait': {'ended': True, 'end': 'COMPLETED', 'outcome_class': 'Completed', 'reason_code': None},
                'state': {'ended': True, 'end': 'COMPLETED', 'state': 'ENDED'},
            }
        },
        'task_runs': {
            TASK: {
                'attempts': [
                    {'kind': 'ENDED', 'number': 1, 'worker': 'w1', 'end': {'kind': 'ATTEMPT_ENDED_BY_HORSIES', 'code': 'ATTEMPT_LOST_WITH_WORKER', 'endedBy': 'RECOVERY'}},
                    {'kind': 'ENDED', 'number': 2, 'worker': 'w2', 'end': {'kind': 'ATTEMPT_COMPLETED'}},
                ],
                'wait': {'ended': True, 'end': 'COMPLETED', 'outcome_class': 'Completed', 'reason_code': None},
                'state': {'ended': True, 'end': 'COMPLETED', 'state': 'ENDED'},
            }
        },
    }


def test_the_typescript_adapter_finds_a_planted_repeat_with_another_operation_key() -> None:
    clean = adapt_typescript_scenario(_typescript_capture())
    assert check_history(tuple(clean)).clean
    planted = _typescript_capture()
    ledger = planted['ledger']
    assert is_raw_record(ledger)
    repeats = ledger['repeats']
    assert is_raw_list(repeats)
    repeat = repeats[0]
    assert is_raw_record(repeat)
    repeat['operationKey'] = 'other-op'
    records = adapt_typescript_scenario(planted)
    findings = check_history(tuple(records)).findings
    assert [finding.predicate for finding in findings] == ['effects_once']


def _rust_capture() -> RawRecord:
    return {
        'schema': 1,
        'client': 'rust',
        'scenario': SCENARIO,
        'ledger': {
            'starts': [
                {'id': 1, 'body': 'step_a', 'key': 'k1', 'operation_key': 'op-1', 'attempt': 1, 'fencing_token': 1, 'pid': 100, 'task_run_id': None},
                {'id': 2, 'body': 'step_a', 'key': 'k1', 'operation_key': 'op-1', 'attempt': 2, 'fencing_token': 2, 'pid': 200, 'task_run_id': None},
            ],
            'effects': [{'effect': 'import', 'key': 'k1', 'operation_key': 'op-1', 'attempt': 1, 'fencing_token': 1}],
            'repeats': [{'id': 1, 'effect': 'import', 'key': 'k1', 'operation_key': 'op-1', 'attempt': 2, 'fencing_token': 2}],
            'refusals': [],
            'fences': [{'operation_key': 'op-1', 'fence': 2}],
        },
        'workflow_runs': {
            RUN: {
                'form': 'durable',
                'history': [
                    {'event': 'WorkflowRunStarted', 'run': RUN, 'workflow_name': 'flow', 'workflow_version': 1},
                    {'event': 'StepRecorded', 'run': RUN, 'step': 1, 'kind': 'TASK', 'state': 'STARTED'},
                    {'event': 'StepRecorded', 'run': RUN, 'step': 1, 'kind': 'TASK', 'state': 'SUCCEEDED'},
                    {'event': 'WorkflowRunEnded', 'run': RUN, 'end': 'COMPLETED', 'cause': None},
                    {'event': 'WakeUpEnded', 'run': RUN, 'generation': 1, 'worker': 'w1', 'steps_recorded': 1, 'ended_how': 'WORKFLOW_RUN_ENDED'},
                ],
                'steps': [
                    {'variant': 'StepEnded', 'number': 1, 'node': None, 'kind': 'TASK', 'state': None, 'end': 'COMPLETED', 'linked_run': TASK},
                ],
                'wait': {'ended': True, 'end': 'COMPLETED', 'outcome_class': 'Completed', 'reason_code': None},
                'state': {'ended': True, 'end': 'COMPLETED', 'state': 'ENDED'},
            }
        },
        'task_runs': {
            TASK: {
                'attempts': [
                    {'number': 1, 'worker': 'w1', 'state': 'ended', 'end_kind': 'ended_by_horsies', 'end_code': 'ATTEMPT_LOST_WITH_WORKER', 'ended_by': 'RECOVERY'},
                    {'number': 2, 'worker': 'w2', 'state': 'ended', 'end_kind': 'completed', 'end_code': None, 'ended_by': None},
                ],
                'wait': {'ended': True, 'end': 'COMPLETED', 'outcome_class': 'Completed', 'reason_code': None},
                'state': {'ended': True, 'end': 'COMPLETED', 'state': 'ENDED'},
            }
        },
    }


def test_the_rust_adapter_finds_a_planted_token_that_does_not_grow() -> None:
    clean = adapt_rust_scenario(_rust_capture())
    assert check_history(tuple(clean)).clean
    planted = _rust_capture()
    ledger = planted['ledger']
    assert is_raw_record(ledger)
    starts = ledger['starts']
    assert is_raw_list(starts)
    starts.append(
        {'id': 3, 'body': 'step_a', 'key': 'k1', 'operation_key': 'op-1', 'attempt': 3, 'fencing_token': 1, 'pid': 300, 'task_run_id': None}
    )
    records = adapt_rust_scenario(planted)
    findings = check_history(tuple(records)).findings
    assert [finding.predicate for finding in findings] == ['growing_fencing_tokens']
