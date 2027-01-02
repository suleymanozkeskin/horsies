"""The adapter from the Python scenario capture (ledgers and engine reads) to the history form.

Usage: python -m tests.e2e.history.adapter <capture.jsonl> <history.jsonl>

The capture file has one JSON object per scenario. Each object holds the client calls and answers that the test made,
the scenario ledger rows, and the engine reads of every run in the scenario database at the end of the test.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Final

from tests.e2e.history.form import (
    Answer,
    Attempt,
    AttemptFact,
    BodyStart,
    Call,
    ChildStepKeptRunning,
    ClientAnswer,
    ClientCall,
    CommandApplied,
    DuplicateDropped,
    Effect,
    EffectApplied,
    EffectFence,
    EffectRefusal,
    EffectRepeat,
    End,
    EndHookNotStarted,
    EndRequested,
    HistoryRunEnd,
    RawRecord,
    RawValue,
    is_raw_list,
    is_raw_record,
    Record,
    RunForm,
    RunQuarantined,
    RunStarted,
    SignalAccepted,
    SignalConsumed,
    SignalNotConsumedAtEnd,
    Source,
    StateChanged,
    StateOutcome,
    StepRead,
    StepRecorded,
    TaskRunSent,
    VersionMoved,
    VersionMoveRefused,
    WaitOutcome,
    WakeUpEnd,
    write_history_file,
)

STEP_END_STATES: Final[dict[str, str]] = {
    'COMPLETED': 'SUCCEEDED',
    'CANCELLED': 'CANCELLED',
    'FAILED': 'FAILED',
    'DEADLINE_PASSED': 'FAILED',
}


def _text(raw: RawRecord, key: str) -> str:
    value = raw.get(key)
    if not isinstance(value, str):
        raise ValueError(f'{key}: expected text, got {value!r}')
    return value


def _optional_text(raw: RawRecord, key: str) -> str | None:
    value = raw.get(key)
    if value is None or isinstance(value, str):
        return value
    raise ValueError(f'{key}: expected text or null, got {value!r}')


def _int(raw: RawRecord, key: str) -> int:
    value = raw.get(key)
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    raise ValueError(f'{key}: expected int, got {value!r}')


def _bool(raw: RawRecord, key: str) -> bool:
    value = raw.get(key)
    if isinstance(value, bool):
        return value
    raise ValueError(f'{key}: expected bool, got {value!r}')


def _object(value: RawValue) -> RawRecord:
    if not is_raw_record(value):
        raise ValueError(f'expected object, got {type(value).__name__}')
    return value


def _list(value: RawValue) -> list[RawValue]:
    if not is_raw_list(value):
        raise ValueError(f'expected list, got {type(value).__name__}')
    return value


def _history_event(scenario: str, run_id: str, index: int, raw: RawRecord) -> Record:
    event = _text(raw, 'event')
    match event:
        case 'WorkflowRunStartedEvent':
            return Call(
                scenario, Source.ENGINE_HISTORY, index,
                RunStarted(run_id, _text(raw, 'workflow_name'), _int(raw, 'workflow_version')),
            )
        case 'StepRecordedEvent':
            return Call(
                scenario, Source.ENGINE_HISTORY, index,
                StepRecorded(run_id, _int(raw, 'step'), _text(raw, 'kind'), _text(raw, 'state')),
            )
        case 'SignalAcceptedEvent':
            return Call(scenario, Source.ENGINE_HISTORY, index, SignalAccepted(run_id, _text(raw, 'signal'), _text(raw, 'delivery')))
        case 'SignalConsumedEvent':
            return Call(scenario, Source.ENGINE_HISTORY, index, SignalConsumed(run_id, _text(raw, 'signal'), _int(raw, 'step')))
        case 'CommandAppliedEvent':
            return Call(
                scenario, Source.ENGINE_HISTORY, index,
                CommandApplied(run_id, _text(raw, 'command'), _optional_text(raw, 'reason'), _optional_text(raw, 'issued_by')),
            )
        case 'EndRequestedEvent':
            return Call(scenario, Source.ENGINE_HISTORY, index, EndRequested(run_id, _text(raw, 'reason')))
        case 'VersionMovedEvent':
            return Call(scenario, Source.ENGINE_HISTORY, index, VersionMoved(run_id, _int(raw, 'version')))
        case 'TaskRunSentEvent':
            return Call(scenario, Source.ENGINE_HISTORY, index, TaskRunSent(run_id, _text(raw, 'task_name')))
        case 'WorkflowRunEndedEvent':
            return End(scenario, Source.ENGINE_HISTORY, index, HistoryRunEnd(run_id, _text(raw, 'end'), _optional_text(raw, 'cause')))
        case 'WakeUpEndedEvent':
            return End(
                scenario, Source.ENGINE_HISTORY, index,
                WakeUpEnd(run_id, _int(raw, 'generation'), _text(raw, 'worker'), _int(raw, 'steps_recorded'), _text(raw, 'ended_how')),
            )
        case 'SignalNotConsumedAtEndEvent':
            return End(scenario, Source.ENGINE_HISTORY, index, SignalNotConsumedAtEnd(run_id, _text(raw, 'signal')))
        case 'ChildStepKeptRunningEvent':
            return End(scenario, Source.ENGINE_HISTORY, index, ChildStepKeptRunning(run_id, _int(raw, 'step'), _text(raw, 'child')))
        case 'WorkflowRunQuarantinedEvent':
            return End(scenario, Source.ENGINE_HISTORY, index, RunQuarantined(run_id, _text(raw, 'reason')))
        case 'WorkflowRunStateChangedEvent':
            return End(scenario, Source.ENGINE_HISTORY, index, StateChanged(run_id, _text(raw, 'state'), _text(raw, 'cause')))
        case 'EndHookNotStartedEvent':
            step = raw.get('step')
            if step is not None and not isinstance(step, int):
                raise ValueError(f'step: expected int or null, got {step!r}')
            return End(scenario, Source.ENGINE_HISTORY, index, EndHookNotStarted(run_id, step, _int(raw, 'hook'), _text(raw, 'code')))
        case 'DuplicateInboxItemDroppedEvent':
            return Answer(scenario, Source.ENGINE_HISTORY, index, DuplicateDropped(run_id, _text(raw, 'item_kind')))
        case 'VersionMoveRefusedEvent':
            return Answer(scenario, Source.ENGINE_HISTORY, index, VersionMoveRefused(run_id, _int(raw, 'version'), _text(raw, 'detail')))
        case _:
            raise ValueError(f'unknown history event: {event}')


def _wait_record(scenario: str, run_kind: str, run_id: str, raw: RawRecord) -> Answer:
    return Answer(
        scenario, Source.ENGINE_WAIT, 0,
        WaitOutcome(
            run_kind, run_id, _bool(raw, 'ended'), _optional_text(raw, 'end'),
            _text(raw, 'outcome_class'), _optional_text(raw, 'reason_code'),
        ),
    )


def _state_record(scenario: str, run_kind: str, run_id: str, raw: RawRecord) -> Answer:
    return Answer(
        scenario, Source.ENGINE_STATE, 0,
        StateOutcome(run_kind, run_id, _bool(raw, 'ended'), _optional_text(raw, 'end'), _text(raw, 'state')),
    )


def _attempts_records(scenario: str, run_id: str, raw_attempts: RawValue) -> list[Record]:
    records: list[Record] = []
    for position, item in enumerate(_list(raw_attempts), start=1):
        raw = _object(item)
        number = _int(raw, 'number')
        records.append(
            Attempt(
                scenario, Source.ENGINE_ATTEMPTS, position,
                AttemptFact(
                    run_id, number, _text(raw, 'worker'), _text(raw, 'state'), _optional_text(raw, 'end_kind'),
                    _optional_text(raw, 'end_code'), _optional_text(raw, 'ended_by'),
                ),
            )
        )
    return records


def _steps_records(scenario: str, run_id: str, raw_steps: RawValue) -> list[Record]:
    records: list[Record] = []
    for index, item in enumerate(_list(raw_steps)):
        raw = _object(item)
        variant = _text(raw, 'variant')
        number = _int(raw, 'number')
        if variant == 'StepEnded':
            state = STEP_END_STATES[_text(raw, 'end')]
        else:
            state = _text(raw, 'state')
        records.append(
            Call(
                scenario, Source.ENGINE_STEPS, index,
                StepRead(run_id, number, _optional_text(raw, 'node'), _text(raw, 'kind'), state, _optional_text(raw, 'linked_run')),
            )
        )
    return records


def _workflow_records(scenario: str, run_id: str, raw: RawRecord) -> list[Record]:
    records: list[Record] = [
        Call(scenario, Source.ENGINE_WORKFLOW_RUN, 0, RunForm(run_id, _text(raw, 'form'))),
    ]
    for index, item in enumerate(_list(raw.get('history', []))):
        records.append(_history_event(scenario, run_id, index, _object(item)))
    records.extend(_steps_records(scenario, run_id, raw.get('steps', [])))
    if raw.get('wait') is not None:
        records.append(_wait_record(scenario, 'workflow', run_id, _object(raw['wait'])))
    if raw.get('state') is not None:
        records.append(_state_record(scenario, 'workflow', run_id, _object(raw['state'])))
    return records


def _task_records(scenario: str, run_id: str, raw: RawRecord) -> list[Record]:
    records = _attempts_records(scenario, run_id, raw.get('attempts', []))
    if raw.get('wait') is not None:
        records.append(_wait_record(scenario, 'task', run_id, _object(raw['wait'])))
    if raw.get('state') is not None:
        records.append(_state_record(scenario, 'task', run_id, _object(raw['state'])))
    return records


def _ledger_records(scenario: str, raw: RawRecord) -> list[Record]:
    records: list[Record] = []
    for item in _list(raw.get('starts', [])):
        row = _object(item)
        ledger_id = _int(row, 'id')
        records.append(
            Attempt(
                scenario, Source.LEDGER_BODY_STARTS, ledger_id,
                BodyStart(
                    ledger_id, _text(row, 'body'), _text(row, 'key'), _text(row, 'operation_key'), _int(row, 'attempt'),
                    _int(row, 'fencing_token'), _int(row, 'pid'), _optional_text(row, 'task_run_id'),
                ),
            )
        )
    for index, item in enumerate(_list(raw.get('effects', []))):
        row = _object(item)
        records.append(
            Effect(
                scenario, Source.LEDGER_EFFECTS, index,
                EffectApplied(
                    _text(row, 'effect'), _text(row, 'key'), _text(row, 'operation_key'), _int(row, 'attempt'),
                    _int(row, 'fencing_token'),
                ),
            )
        )
    for kind, source in (('repeats', Source.LEDGER_REPEATS), ('refusals', Source.LEDGER_REFUSALS)):
        for item in _list(raw.get(kind, [])):
            row = _object(item)
            row_id = _int(row, 'id')
            detail = (
                EffectRepeat(
                    row_id, _text(row, 'effect'), _text(row, 'key'), _text(row, 'operation_key'), _int(row, 'attempt'),
                    _int(row, 'fencing_token'),
                )
                if kind == 'repeats'
                else EffectRefusal(
                    row_id, _text(row, 'effect'), _text(row, 'key'), _text(row, 'operation_key'), _int(row, 'attempt'),
                    _int(row, 'fencing_token'),
                )
            )
            records.append(Effect(scenario, source, row_id, detail))
    for index, item in enumerate(_list(raw.get('fences', []))):
        row = _object(item)
        records.append(
            Effect(
                scenario, Source.LEDGER_FENCES, index,
                EffectFence(_text(row, 'operation_key'), _int(row, 'fence')),
            )
        )
    return records


def _client_records(scenario: str, raw: RawRecord) -> list[Record]:
    records: list[Record] = []
    for item in _list(raw.get('calls', [])):
        entry = _object(item)
        order = _int(entry, 'seq')
        match _text(entry, 'record'):
            case 'call':
                records.append(
                    Call(
                        scenario, Source.CLIENT_CALL, order,
                        ClientCall(
                            _int(entry, 'call_id'), _text(entry, 'method'), _text(entry, 'target'),
                            _optional_text(entry, 'run_id'), _text(entry, 'arguments'),
                        ),
                    )
                )
            case 'answer':
                records.append(
                    Answer(
                        scenario, Source.CLIENT_ANSWER, order,
                        ClientAnswer(
                            _int(entry, 'call_id'), _text(entry, 'outcome'), _optional_text(entry, 'reason_code'),
                            _optional_text(entry, 'run_id'), _text(entry, 'detail'),
                        ),
                    )
                )
            case other:
                raise ValueError(f'unknown client record: {other}')
    return records


def adapt_scenario(raw: RawRecord) -> list[Record]:
    """The history records of one scenario capture."""
    scenario = _text(raw, 'scenario')
    records = _client_records(scenario, raw)
    records.extend(_ledger_records(scenario, _object(raw.get('ledger', {}))))
    for run_id, item in sorted(_object(raw.get('workflow_runs', {})).items()):
        records.extend(_workflow_records(scenario, run_id, _object(item)))
    for run_id, item in sorted(_object(raw.get('task_runs', {})).items()):
        records.extend(_task_records(scenario, run_id, _object(item)))
    return records


def adapt_capture(path: Path) -> list[Record]:
    """Adapt every scenario line of a capture file."""
    records: list[Record] = []
    for index, line in enumerate(path.read_text(encoding='utf-8').splitlines(), start=1):
        if not line.strip():
            continue
        try:
            raw = _object(json.loads(line))
        except (json.JSONDecodeError, ValueError) as error:
            raise ValueError(f'{path}:{index}: {error}') from error
        records.extend(adapt_scenario(raw))
    return records


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Adapt a scenario capture to the history form.')
    parser.add_argument('capture', type=Path)
    parser.add_argument('history', type=Path)
    args = parser.parse_args(argv)
    records: list[Record] = []
    failure: str | None = None
    try:
        records = adapt_capture(args.capture)
    except (OSError, ValueError) as error:
        failure = str(error)
    if failure is not None:
        print(f'adapter: {failure}', file=sys.stderr)
        return 1
    write_history_file(args.history, records)
    print(f'adapter: {len(records)} records -> {args.history}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
