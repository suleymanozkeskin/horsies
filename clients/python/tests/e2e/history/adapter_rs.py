"""The adapter from the Rust scenario capture (snake_case ledger and Rust event names) to the history form.

Usage: python -m tests.e2e.history.adapter_rs <capture.jsonl> <history.jsonl>

The Rust harness writes one JSON object per scenario when PERENNIAL_HISTORY_CAPTURE is set. This adapter maps its Rust
event names, the optional task run id of the ledger's body starts and the native step and attempt fields to the shared
capture form and then uses the common scenario adapter.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Final

from tests.e2e.history.adapter import adapt_scenario
from tests.e2e.history.form import RawRecord, RawValue, Record, is_raw_list, is_raw_record, write_history_file

EVENT_NAMES: Final[dict[str, str]] = {
    'WorkflowRunStarted': 'WorkflowRunStartedEvent',
    'WorkflowRunEnded': 'WorkflowRunEndedEvent',
    'SignalAccepted': 'SignalAcceptedEvent',
    'SignalConsumed': 'SignalConsumedEvent',
    'SignalNotConsumedAtEnd': 'SignalNotConsumedAtEndEvent',
    'WakeUpEnded': 'WakeUpEndedEvent',
    'StateChanged': 'WorkflowRunStateChangedEvent',
    'Quarantined': 'WorkflowRunQuarantinedEvent',
    'CommandApplied': 'CommandAppliedEvent',
    'EndRequested': 'EndRequestedEvent',
    'EndHookNotStarted': 'EndHookNotStartedEvent',
    'StepRecorded': 'StepRecordedEvent',
    'ChildStepKeptRunning': 'ChildStepKeptRunningEvent',
    'DuplicateInboxItemDropped': 'DuplicateInboxItemDroppedEvent',
    'VersionMoved': 'VersionMovedEvent',
    'VersionMoveRefused': 'VersionMoveRefusedEvent',
}


def _object(value: RawValue, subject: str) -> RawRecord:
    if not is_raw_record(value):
        raise ValueError(f'{subject}: expected object, got {type(value).__name__}')
    return value


def _list(value: RawValue, subject: str) -> list[RawValue]:
    if not is_raw_list(value):
        raise ValueError(f'{subject}: expected list, got {type(value).__name__}')
    return value


def _text(value: RawValue, subject: str) -> str:
    if not isinstance(value, str):
        raise ValueError(f'{subject}: expected text, got {value!r}')
    return value


def _history_event(raw: RawRecord) -> RawRecord:
    native = _text(raw.get('event'), 'event')
    activity = EVENT_NAMES.get(native)
    if activity is None:
        raise ValueError(f'unknown Rust history event: {native}')
    run_id = _text(raw.get('run'), f'{native}.run')
    match native:
        case 'WorkflowRunStarted':
            return {
                'event': activity, 'run': run_id,
                'workflow_name': _text(raw.get('workflow_name'), 'workflow_name'),
                'workflow_version': raw.get('workflow_version'),
            }
        case 'WorkflowRunEnded':
            return {
                'event': activity, 'run': run_id,
                'end': _text(raw.get('end'), 'end'),
                'cause': raw.get('cause'),
            }
        case 'SignalAccepted':
            return {
                'event': activity, 'run': run_id,
                'signal': _text(raw.get('signal'), 'signal'),
                'delivery': _text(raw.get('delivery'), 'delivery'),
            }
        case 'SignalConsumed':
            return {
                'event': activity, 'run': run_id,
                'signal': _text(raw.get('signal'), 'signal'), 'step': raw.get('step'),
            }
        case 'SignalNotConsumedAtEnd':
            return {'event': activity, 'run': run_id, 'signal': _text(raw.get('signal'), 'signal')}
        case 'WakeUpEnded':
            return {
                'event': activity, 'run': run_id, 'generation': raw.get('generation'),
                'worker': _text(raw.get('worker'), 'worker'),
                'steps_recorded': raw.get('steps_recorded'),
                'ended_how': _text(raw.get('ended_how'), 'ended_how'),
            }
        case 'StateChanged':
            return {
                'event': activity, 'run': run_id,
                'state': _text(raw.get('state'), 'state'),
                'cause': _text(raw.get('cause'), 'cause'),
            }
        case 'Quarantined':
            return {'event': activity, 'run': run_id, 'reason': _text(raw.get('reason'), 'reason')}
        case 'CommandApplied':
            return {
                'event': activity, 'run': run_id,
                'command': _text(raw.get('command'), 'command'),
                'reason': raw.get('reason'),
                'issued_by': raw.get('issued_by'),
            }
        case 'EndRequested':
            return {'event': activity, 'run': run_id, 'reason': _text(raw.get('reason'), 'reason')}
        case 'EndHookNotStarted':
            return {
                'event': activity, 'run': run_id, 'step': raw.get('step'),
                'hook': raw.get('hook'), 'code': _text(raw.get('code'), 'code'),
            }
        case 'StepRecorded':
            return {
                'event': activity, 'run': run_id, 'step': raw.get('step'),
                'kind': _text(raw.get('kind'), 'kind'),
                'state': _text(raw.get('state'), 'state'),
            }
        case 'ChildStepKeptRunning':
            return {
                'event': activity, 'run': run_id, 'step': raw.get('step'),
                'child': _text(raw.get('child'), 'child'),
            }
        case 'DuplicateInboxItemDropped':
            return {
                'event': activity, 'run': run_id,
                'item_kind': _text(raw.get('item_kind'), 'item_kind'),
            }
        case 'VersionMoved':
            return {'event': activity, 'run': run_id, 'version': raw.get('version')}
        case 'VersionMoveRefused':
            return {
                'event': activity, 'run': run_id, 'version': raw.get('version'),
                'detail': _text(raw.get('detail'), 'detail'),
            }
        case _:
            raise AssertionError(native)


def _step(raw: RawRecord) -> RawRecord:
    variant = _text(raw.get('variant'), 'step.variant')
    entry: RawRecord = {
        'variant': variant,
        'number': raw.get('number'),
        'node': raw.get('node'),
        'kind': raw.get('kind'),
        'state': raw.get('state'),
        'linked_run': raw.get('linked_run'),
    }
    if variant == 'StepEnded':
        entry['end'] = _text(raw.get('end'), 'step.end')
        entry['state'] = None
    return entry


def _attempt(raw: RawRecord) -> RawRecord:
    return {
        'number': raw.get('number'),
        'worker': _text(raw.get('worker'), 'attempt.worker'),
        'state': _text(raw.get('state'), 'attempt.state'),
        'end_kind': raw.get('end_kind'),
        'end_code': raw.get('end_code'),
        'ended_by': raw.get('ended_by'),
    }


def _wait(raw: RawValue) -> RawRecord:
    entry = _object(raw, 'wait')
    return {
        'ended': entry.get('ended'), 'end': entry.get('end'),
        'outcome_class': entry.get('outcome_class'), 'reason_code': entry.get('reason_code'),
    }


def _state(raw: RawValue) -> RawRecord | None:
    if raw is None:
        return None
    entry = _object(raw, 'state')
    if 'not_read' in entry:
        return None
    return {'ended': entry.get('ended'), 'end': entry.get('end'), 'state': entry.get('state')}


def _ledger(raw: RawValue) -> RawRecord:
    ledger = _object(raw, 'ledger')
    starts: list[RawRecord] = []
    for item in _list(ledger.get('starts', []), 'ledger.starts'):
        row = _object(item, 'ledger.starts item')
        starts.append({
            'id': row.get('id'), 'body': row.get('body'), 'key': row.get('key'),
            'operation_key': row.get('operation_key'), 'attempt': row.get('attempt'),
            'fencing_token': row.get('fencing_token'), 'pid': row.get('pid'),
            'task_run_id': row.get('task_run_id'),
        })
    effects = [
        {
            'effect': _object(item, 'effect').get('effect'), 'key': _object(item, 'effect').get('key'),
            'operation_key': _object(item, 'effect').get('operation_key'),
            'attempt': _object(item, 'effect').get('attempt'),
            'fencing_token': _object(item, 'effect').get('fencing_token'),
        }
        for item in _list(ledger.get('effects', []), 'ledger.effects')
    ]
    repeated: list[tuple[str, RawRecord]] = []
    for kind in ('repeats', 'refusals'):
        for item in _list(ledger.get(kind, []), f'ledger.{kind}'):
            row = _object(item, kind)
            repeated.append((kind, {
                'id': row.get('id'), 'effect': row.get('effect'), 'key': row.get('key'),
                'operation_key': row.get('operation_key'), 'attempt': row.get('attempt'),
                'fencing_token': row.get('fencing_token'),
            }))
    fences = [
        {
            'operation_key': _object(item, 'fence').get('operation_key'),
            'fence': _object(item, 'fence').get('fence'),
        }
        for item in _list(ledger.get('fences', []), 'ledger.fences')
    ]
    return {
        'starts': starts,
        'effects': effects,
        'repeats': [row for kind, row in repeated if kind == 'repeats'],
        'refusals': [row for kind, row in repeated if kind == 'refusals'],
        'fences': fences,
    }


def adapt_rust_scenario(raw: RawRecord) -> list[Record]:
    """The history records of one Rust scenario capture."""
    scenario = _text(raw.get('scenario'), 'scenario')
    workflow_runs: RawRecord = {}
    for run_id, item in _object(raw.get('workflow_runs', {}), 'workflow_runs').items():
        run = _object(item, f'workflow_runs.{run_id}')
        workflow_runs[run_id] = {
            'form': _text(run.get('form'), f'workflow_runs.{run_id}.form'),
            'history': [_history_event(_object(event, 'history event')) for event in _list(run.get('history', []), 'history')],
            'steps': [_step(_object(step, 'step')) for step in _list(run.get('steps', []), 'steps')],
            'wait': _wait(run.get('wait')),
            'state': _state(run.get('state')),
        }
    task_runs: RawRecord = {}
    for task_id, item in _object(raw.get('task_runs', {}), 'task_runs').items():
        run = _object(item, f'task_runs.{task_id}')
        task_runs[task_id] = {
            'attempts': [_attempt(_object(attempt, 'attempt')) for attempt in _list(run.get('attempts', []), 'attempts')],
            'wait': _wait(run.get('wait')),
            'state': _state(run.get('state')),
        }
    return adapt_scenario({
        'scenario': scenario,
        'calls': [],
        'ledger': _ledger(raw.get('ledger', {})),
        'workflow_runs': workflow_runs,
        'task_runs': task_runs,
    })


def adapt_capture(path: Path) -> list[Record]:
    """Adapt every Rust scenario line of a capture file."""
    records: list[Record] = []
    for index, line in enumerate(path.read_text(encoding='utf-8').splitlines(), start=1):
        if not line.strip():
            continue
        try:
            raw = _object(json.loads(line), 'scenario line')
            records.extend(adapt_rust_scenario(raw))
        except (json.JSONDecodeError, ValueError) as error:
            raise ValueError(f'{path}:{index}: {error}') from error
    return records


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Adapt a Rust scenario capture to the history form.')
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
        print(f'adapter_rs: {failure}', file=sys.stderr)
        return 1
    write_history_file(args.history, records)
    print(f'adapter_rs: {len(records)} records -> {args.history}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
