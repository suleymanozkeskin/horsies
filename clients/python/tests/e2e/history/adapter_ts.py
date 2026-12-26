"""The adapter from the TypeScript scenario capture (camelCase ledger and engine reads) to the history form.

Usage: python -m tests.e2e.history.adapter_ts <capture.jsonl> <history.jsonl>

The TypeScript harness writes one JSON object per scenario when HORSIES_HISTORY_CAPTURE is set. This adapter maps its
camelCase ledger rows, SCREAMING_SNAKE event kinds and native step and attempt fields to the shared capture form and
then uses the common scenario adapter.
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
    'WORKFLOW_RUN_STARTED_EVENT': 'WorkflowRunStartedEvent',
    'WORKFLOW_RUN_ENDED_EVENT': 'WorkflowRunEndedEvent',
    'SIGNAL_ACCEPTED_EVENT': 'SignalAcceptedEvent',
    'SIGNAL_CONSUMED_EVENT': 'SignalConsumedEvent',
    'SIGNAL_NOT_CONSUMED_AT_END_EVENT': 'SignalNotConsumedAtEndEvent',
    'WAKE_UP_ENDED_EVENT': 'WakeUpEndedEvent',
    'WORKFLOW_RUN_STATE_CHANGED_EVENT': 'WorkflowRunStateChangedEvent',
    'WORKFLOW_RUN_QUARANTINED_EVENT': 'WorkflowRunQuarantinedEvent',
    'COMMAND_APPLIED_EVENT': 'CommandAppliedEvent',
    'END_REQUESTED_EVENT': 'EndRequestedEvent',
    'END_HOOK_NOT_STARTED_EVENT': 'EndHookNotStartedEvent',
    'STEP_RECORDED_EVENT': 'StepRecordedEvent',
    'CHILD_STEP_KEPT_RUNNING_EVENT': 'ChildStepKeptRunningEvent',
    'DUPLICATE_INBOX_ITEM_DROPPED_EVENT': 'DuplicateInboxItemDroppedEvent',
    'VERSION_MOVED_EVENT': 'VersionMovedEvent',
    'VERSION_MOVE_REFUSED_EVENT': 'VersionMoveRefusedEvent',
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


def _cause_text(value: RawValue) -> str | None:
    if value is None or isinstance(value, str):
        return value
    if is_raw_record(value):
        code = value.get('code')
        if isinstance(code, str):
            return code
        kind = value.get('kind')
        if isinstance(kind, str):
            return kind
    return None


def _history_event(raw: RawRecord) -> RawRecord:
    kind = _text(raw.get('kind'), 'event kind')
    activity = EVENT_NAMES.get(kind)
    if activity is None:
        raise ValueError(f'unknown TypeScript history event: {kind}')
    run_id = _text(raw.get('runId'), f'{kind}.runId')
    match kind:
        case 'WORKFLOW_RUN_STARTED_EVENT':
            return {
                'event': activity, 'run': run_id,
                'workflow_name': _text(raw.get('workflowName'), 'workflowName'),
                'workflow_version': raw.get('workflowVersion'),
            }
        case 'WORKFLOW_RUN_ENDED_EVENT':
            ended = _object(raw.get('ended'), 'WorkflowRunEndedEvent.ended')
            return {
                'event': activity, 'run': run_id,
                'end': _text(ended.get('end'), 'ended.end'),
                'cause': _cause_text(ended.get('cause')),
            }
        case 'SIGNAL_ACCEPTED_EVENT':
            return {
                'event': activity, 'run': run_id,
                'signal': _text(raw.get('signal'), 'signal'),
                'delivery': _text(raw.get('delivery'), 'delivery'),
            }
        case 'SIGNAL_CONSUMED_EVENT':
            return {
                'event': activity, 'run': run_id,
                'signal': _text(raw.get('signal'), 'signal'), 'step': raw.get('step'),
            }
        case 'SIGNAL_NOT_CONSUMED_AT_END_EVENT':
            return {'event': activity, 'run': run_id, 'signal': _text(raw.get('signal'), 'signal')}
        case 'WAKE_UP_ENDED_EVENT':
            return {
                'event': activity, 'run': run_id, 'generation': raw.get('generation'),
                'worker': _text(raw.get('worker'), 'worker'),
                'steps_recorded': raw.get('stepsRecorded'),
                'ended_how': _text(raw.get('endedHow'), 'endedHow'),
            }
        case 'WORKFLOW_RUN_STATE_CHANGED_EVENT':
            return {
                'event': activity, 'run': run_id,
                'state': _text(raw.get('state'), 'state'),
                'cause': _text(raw.get('cause'), 'cause'),
            }
        case 'WORKFLOW_RUN_QUARANTINED_EVENT':
            return {'event': activity, 'run': run_id, 'reason': _text(raw.get('reason'), 'reason')}
        case 'COMMAND_APPLIED_EVENT':
            return {
                'event': activity, 'run': run_id,
                'command': _text(raw.get('command'), 'command'),
                'reason': raw.get('reason'),
                'issued_by': _cause_text(raw.get('issuedBy')),
            }
        case 'END_REQUESTED_EVENT':
            return {'event': activity, 'run': run_id, 'reason': _text(raw.get('reason'), 'reason')}
        case 'END_HOOK_NOT_STARTED_EVENT':
            return {
                'event': activity, 'run': run_id, 'step': raw.get('step'),
                'hook': raw.get('hook'), 'code': _text(raw.get('code'), 'code'),
            }
        case 'STEP_RECORDED_EVENT':
            return {
                'event': activity, 'run': run_id, 'step': raw.get('step'),
                'kind': _text(raw.get('stepKind'), 'stepKind'),
                'state': _text(raw.get('state'), 'state'),
            }
        case 'CHILD_STEP_KEPT_RUNNING_EVENT':
            return {
                'event': activity, 'run': run_id, 'step': raw.get('step'),
                'child': _text(raw.get('child'), 'child'),
            }
        case 'DUPLICATE_INBOX_ITEM_DROPPED_EVENT':
            return {
                'event': activity, 'run': run_id,
                'item_kind': _text(raw.get('itemKind'), 'itemKind'),
            }
        case 'VERSION_MOVED_EVENT':
            return {'event': activity, 'run': run_id, 'version': raw.get('version')}
        case 'VERSION_MOVE_REFUSED_EVENT':
            return {
                'event': activity, 'run': run_id, 'version': raw.get('version'),
                'detail': _text(raw.get('detail'), 'detail'),
            }
        case _:
            raise AssertionError(kind)


def _step(raw: RawRecord) -> RawRecord:
    state = _text(raw.get('state'), 'step.state')
    run = raw.get('run')
    linked_run: str | None = None
    if is_raw_record(run) and run.get('kind') == 'RUN':
        named = run.get('runId')
        linked_run = named if isinstance(named, str) else None
    match state:
        case 'ENDED':
            return {
                'variant': 'StepEnded', 'number': raw.get('number'), 'node': raw.get('node'),
                'kind': raw.get('kind'), 'state': None, 'end': _text(raw.get('end'), 'step.end'),
                'linked_run': linked_run,
            }
        case 'SKIPPED':
            variant = 'StepSkipped'
        case 'KEPT_RUNNING':
            variant = 'StepKeptRunning'
        case _:
            variant = 'StepOpen'
    return {
        'variant': variant, 'number': raw.get('number'), 'node': raw.get('node'),
        'kind': raw.get('kind'), 'state': state, 'linked_run': linked_run,
    }


def _attempt(raw: RawRecord) -> RawRecord:
    kind = _text(raw.get('kind'), 'attempt.kind')
    number = raw.get('number')
    worker = _text(raw.get('worker'), 'attempt.worker')
    if kind == 'OPEN':
        return {'number': number, 'worker': worker, 'state': 'open', 'end_kind': None, 'end_code': None, 'ended_by': None}
    if kind == 'RELEASED_AT_DRAIN':
        return {
            'number': number, 'worker': worker, 'state': 'released_at_drain',
            'end_kind': None, 'end_code': None, 'ended_by': None,
        }
    if kind != 'ENDED':
        raise ValueError(f'unknown TypeScript attempt kind: {kind}')
    end = _object(raw.get('end'), 'attempt.end')
    end_kind = _text(end.get('kind'), 'attempt.end.kind')
    match end_kind:
        case 'ATTEMPT_COMPLETED':
            return {'number': number, 'worker': worker, 'state': 'ended', 'end_kind': 'completed', 'end_code': None, 'ended_by': None}
        case 'ATTEMPT_FAILED':
            return {
                'number': number, 'worker': worker, 'state': 'ended', 'end_kind': 'failed',
                'end_code': _cause_text(end.get('error')), 'ended_by': None,
            }
        case 'ATTEMPT_ENDED_BY_HORSIES':
            return {
                'number': number, 'worker': worker, 'state': 'ended', 'end_kind': 'ended_by_horsies',
                'end_code': _cause_text(end.get('code')),
                'ended_by': _text(end.get('endedBy'), 'attempt.end.endedBy'),
            }
        case 'ATTEMPT_CANCELLED':
            return {
                'number': number, 'worker': worker, 'state': 'ended', 'end_kind': 'cancelled',
                'end_code': _cause_text(end.get('cause')), 'ended_by': None,
            }
        case other:
            raise ValueError(f'unknown TypeScript attempt end kind: {other}')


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
    return {'ended': entry.get('ended'), 'end': entry.get('end'), 'state': entry.get('state')}


def _ledger(raw: RawValue) -> RawRecord:
    ledger = _object(raw, 'ledger')
    starts: list[RawRecord] = []
    for item in _list(ledger.get('starts', []), 'ledger.starts'):
        row = _object(item, 'ledger.starts item')
        starts.append({
            'id': row.get('id'), 'body': row.get('body'), 'key': row.get('key'),
            'operation_key': row.get('operationKey'), 'attempt': row.get('attempt'),
            'fencing_token': row.get('fencingToken'), 'pid': row.get('pid'),
            'task_run_id': row.get('taskRunId'),
        })
    effects = [
        {
            'effect': _object(item, 'effect').get('effect'), 'key': _object(item, 'effect').get('key'),
            'operation_key': _object(item, 'effect').get('operationKey'),
            'attempt': _object(item, 'effect').get('attempt'),
            'fencing_token': _object(item, 'effect').get('fencingToken'),
        }
        for item in _list(ledger.get('effects', []), 'ledger.effects')
    ]
    repeated: list[tuple[str, RawRecord]] = []
    for kind in ('repeats', 'refusals'):
        for item in _list(ledger.get(kind, []), f'ledger.{kind}'):
            row = _object(item, kind)
            repeated.append((kind, {
                'id': row.get('id'), 'effect': row.get('effect'), 'key': row.get('key'),
                'operation_key': row.get('operationKey'), 'attempt': row.get('attempt'),
                'fencing_token': row.get('fencingToken'),
            }))
    return {
        'starts': starts,
        'effects': effects,
        'repeats': [row for kind, row in repeated if kind == 'repeats'],
        'refusals': [row for kind, row in repeated if kind == 'refusals'],
        'fences': [
            {
                'operation_key': _object(item, 'fence').get('operationKey'),
                'fence': _object(item, 'fence').get('fence'),
            }
            for item in _list(ledger.get('fences', []), 'ledger.fences')
        ],
    }


def adapt_typescript_scenario(raw: RawRecord) -> list[Record]:
    """The history records of one TypeScript scenario capture."""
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
    """Adapt every TypeScript scenario line of a capture file."""
    records: list[Record] = []
    for index, line in enumerate(path.read_text(encoding='utf-8').splitlines(), start=1):
        if not line.strip():
            continue
        try:
            raw = _object(json.loads(line), 'scenario line')
            records.extend(adapt_typescript_scenario(raw))
        except (json.JSONDecodeError, ValueError) as error:
            raise ValueError(f'{path}:{index}: {error}') from error
    return records


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Adapt a TypeScript scenario capture to the history form.')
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
        print(f'adapter_ts: {failure}', file=sys.stderr)
        return 1
    write_history_file(args.history, records)
    print(f'adapter_ts: {len(records)} records -> {args.history}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
