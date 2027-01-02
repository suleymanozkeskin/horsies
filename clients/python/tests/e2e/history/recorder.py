"""The pytest recorder for one real scenario run of the Python e2e suite.

Load the plugin with `-p tests.e2e.history.recorder` and set `PERENNIAL_HISTORY_CAPTURE` to the capture file. The plugin
records every client call and answer of a scenario test, then reads the scenario ledger and the engine's own reads
(history, steps, attempts, wait, state) of every run in the scenario database before the scenario fixture drops it.
One output line holds one scenario. The adapter turns the capture into the history form.
"""

from __future__ import annotations

import asyncio
import dataclasses
import inspect
import json
import sys
import uuid
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager
from datetime import timedelta
from enum import Enum
from pathlib import Path
from typing import Final, cast

import pluggy
import psycopg
import pytest

import perennial
from perennial import _app_calls
from tests import environment
from tests.e2e.history.form import RawRecord, RawValue, is_raw_record

PAGE_SIZE: Final = 1_000
PAGE_BOUND: Final = 100
NO_WAIT: Final = timedelta(0)

WRAPPED_CLASSES: Final = (
    _app_calls.AsyncNoWaitApp,
    _app_calls.AsyncPerennial,
    _app_calls.AsyncCallerTransaction,
    _app_calls.AsyncOutboxTransaction,
    _app_calls.AsyncSchedules,
    _app_calls.AsyncQueues,
    _app_calls.AsyncLimits,
    _app_calls.AsyncFeed,
    _app_calls.AsyncOps,
)


def _to_text(value: RawValue) -> str:
    convert = getattr(value, 'to_text', None)
    if callable(convert):
        result = convert()
        return str(result)
    return str(value)


def _cause_text(value: RawValue) -> str | None:
    if value is None:
        return None
    if isinstance(value, Enum):
        return str(value.value)
    code = getattr(value, 'code', None)
    if code is not None and not isinstance(code, Enum):
        return str(code)
    if isinstance(code, Enum):
        return str(code.value)
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        return type(value).__name__
    return str(value)


def _short(value: RawValue) -> str:
    text = str(value)
    return text if len(text) <= 80 else text[:77] + '...'


def _run_id_of(value: RawValue, depth: int = 0) -> str | None:
    if depth > 3 or value is None:
        return None
    identifier = getattr(value, 'id', None)
    if identifier is not None and callable(getattr(identifier, 'to_text', None)):
        return str(identifier.to_text())
    if isinstance(value, (perennial.TaskRunRef, perennial.DurableRunRef, perennial.GraphRunRef)):
        return str(value.id.to_text())
    members: tuple[RawValue, RawValue, RawValue] = (
        getattr(value, 'run', None),
        getattr(value, 'run_id', None),
        getattr(value, 'value', None),
    )
    for inner in members:
        if inner is not None and inner is not value:
            found = _run_id_of(inner, depth + 1)
            if found is not None:
                return found
    return None


def _target_of(args: tuple[RawValue, ...], kwargs: RawRecord) -> str:
    for value in (*args, *kwargs.values()):
        if isinstance(value, str):
            return value
        identifier = getattr(value, 'id', None)
        if identifier is not None and callable(getattr(identifier, 'to_text', None)):
            return f'{type(value).__name__}:{identifier.to_text()}'
        name = getattr(value, 'name', None)
        if isinstance(name, str):
            return f'{type(value).__name__}:{name}'
    if args:
        return type(args[0]).__name__
    return ''


def _arguments_of(
    method: str, args: tuple[RawValue, ...], kwargs: RawRecord
) -> str:
    parts = [f'arg{i}={_short(value)}' for i, value in enumerate(args[1:], start=1)]
    parts.extend(f'{key}={_short(value)}' for key, value in sorted(kwargs.items()))
    return f'{method}(' + ', '.join(parts[:6]) + ')'


def _reason_code(result: RawValue) -> str | None:
    reason = getattr(result, 'reason', None)
    if reason is not None:
        code = getattr(reason, 'code', None)
        if code is None and isinstance(reason, Enum):
            return str(reason.value)
        if code is not None:
            if isinstance(code, Enum):
                return str(code.value)
            return str(code)
        return type(reason).__name__
    code = getattr(result, 'code', None)
    if isinstance(code, Enum):
        return str(code.value)
    if code is not None:
        return str(code)
    return None


class Recorder:
    """The calls and answers of one scenario test."""

    def __init__(self) -> None:
        self.calls: list[RawRecord] = []
        self.sequence: int = 0
        self.next_call_id: int = 1
        self.definitions: perennial.Definitions | None = None
        self.value_codec: perennial.ValueCodec | None = None

    @contextmanager
    def wrap(self) -> Generator[None]:
        originals: list[tuple[type[RawValue], str, object]] = []
        recorder = self

        def make_wrapper(method_name: str, original: Callable[..., Awaitable[RawValue]]) -> Callable[..., Awaitable[RawValue]]:
            async def wrapped(self_app: RawValue, *args: RawValue, **kwargs: RawValue) -> RawValue:
                if isinstance(self_app, _app_calls.AsyncPerennial):
                    recorder.definitions = getattr(self_app, '_definitions', None)
                    recorder.value_codec = getattr(self_app, '_value_codec', None)
                call_id = recorder.next_call_id
                recorder.next_call_id += 1
                recorder.sequence += 1
                call_seq = recorder.sequence
                run_id = _run_id_of(args[0]) if args else None
                target = _target_of(args[1:], kwargs) if args else ''
                recorder.calls.append({
                    'record': 'call', 'seq': call_seq, 'call_id': call_id, 'method': method_name,
                    'target': target, 'run_id': run_id,
                    'arguments': _arguments_of(method_name, args, kwargs),
                })
                try:
                    result = await original(self_app, *args, **kwargs)
                except BaseException as error:
                    recorder.sequence += 1
                    recorder.calls.append({
                        'record': 'answer', 'seq': recorder.sequence, 'call_id': call_id,
                        'outcome': f'raised:{type(error).__name__}', 'reason_code': None,
                        'run_id': None, 'detail': _short(error),
                    })
                    raise
                recorder.sequence += 1
                recorder.calls.append({
                    'record': 'answer', 'seq': recorder.sequence, 'call_id': call_id,
                    'outcome': type(result).__name__, 'reason_code': _reason_code(result),
                    'run_id': _run_id_of(result), 'detail': _short(result),
                })
                return result

            wrapped.__name__ = method_name
            return wrapped

        for cls in WRAPPED_CLASSES:
            for name, value in list(vars(cls).items()):
                if name.startswith('_') or not inspect.iscoroutinefunction(value):
                    continue
                originals.append((cls, name, value))
                # SAFETY: the method listed by `vars(cls)` is an awaitable callable with the wrapper's signature.
                wrapped = cast('Callable[..., Awaitable[RawValue]]', value)
                type.__setattr__(cls, name, make_wrapper(name, wrapped))
        try:
            yield
        finally:
            for cls, name, original in reversed(originals):
                type.__setattr__(cls, name, original)


def _event_raw(event: RawValue) -> RawRecord:
    match event:
        case perennial.WorkflowRunStartedEvent(run_id=run, workflow_name=name, workflow_version=version):
            return {'event': 'WorkflowRunStartedEvent', 'run': _to_text(run), 'workflow_name': name, 'workflow_version': version}
        case perennial.WorkflowRunEndedEvent(run_id=run, end=end, cause=cause):
            return {'event': 'WorkflowRunEndedEvent', 'run': _to_text(run), 'end': end.value, 'cause': _cause_text(cause)}
        case perennial.SignalAcceptedEvent(run_id=run, signal=signal, delivery=delivery):
            return {'event': 'SignalAcceptedEvent', 'run': _to_text(run), 'signal': signal, 'delivery': delivery.value}
        case perennial.SignalConsumedEvent(run_id=run, signal=signal, step=step):
            return {'event': 'SignalConsumedEvent', 'run': _to_text(run), 'signal': signal, 'step': step}
        case perennial.SignalNotConsumedAtEndEvent(run_id=run, signal=signal):
            return {'event': 'SignalNotConsumedAtEndEvent', 'run': _to_text(run), 'signal': signal}
        case perennial.WakeUpEndedEvent(
            run_id=run, worker=worker, generation=generation, steps_recorded=steps_recorded, ended_how=ended_how
        ):
            return {
                'event': 'WakeUpEndedEvent', 'run': _to_text(run), 'generation': generation,
                'worker': _to_text(worker), 'steps_recorded': steps_recorded, 'ended_how': ended_how.value,
            }
        case perennial.WorkflowRunStateChangedEvent(run_id=run, state=state, cause=cause):
            return {'event': 'WorkflowRunStateChangedEvent', 'run': _to_text(run), 'state': state.value, 'cause': cause.value}
        case perennial.WorkflowRunQuarantinedEvent(run_id=run, reason=reason):
            return {'event': 'WorkflowRunQuarantinedEvent', 'run': _to_text(run), 'reason': _cause_text(reason)}
        case perennial.CommandAppliedEvent(run_id=run, command=command, reason=reason, issued_by=issued_by):
            return {
                'event': 'CommandAppliedEvent', 'run': _to_text(run), 'command': command.value,
                'reason': reason, 'issued_by': None if issued_by is None else _to_text(issued_by),
            }
        case perennial.EndRequestedEvent(run_id=run, reason=perennial.EndRequestReasonErased()):
            return {'event': 'EndRequestedEvent', 'run': _to_text(run), 'reason': {'kind': 'END_REQUEST_REASON_ERASED'}}
        case perennial.EndRequestedEvent(run_id=run, reason=reason):
            return {'event': 'EndRequestedEvent', 'run': _to_text(run), 'reason': reason}
        case perennial.EndHookNotStartedEvent(run_id=run, step=step, hook=hook, code=code):
            return {'event': 'EndHookNotStartedEvent', 'run': _to_text(run), 'step': step, 'hook': hook, 'code': code}
        case perennial.StepRecordedEvent(run_id=run, step=step, kind=kind, state=state):
            return {'event': 'StepRecordedEvent', 'run': _to_text(run), 'step': step, 'kind': kind.value, 'state': state.value}
        case perennial.ChildStepKeptRunningEvent(run_id=run, step=step, child=child):
            return {'event': 'ChildStepKeptRunningEvent', 'run': _to_text(run), 'step': step, 'child': _to_text(child)}
        case perennial.DuplicateInboxItemDroppedEvent(run_id=run, item_kind=item_kind):
            return {'event': 'DuplicateInboxItemDroppedEvent', 'run': _to_text(run), 'item_kind': item_kind}
        case perennial.VersionMovedEvent(run_id=run, version=version):
            return {'event': 'VersionMovedEvent', 'run': _to_text(run), 'version': version}
        case perennial.VersionMoveRefusedEvent(run_id=run, version=version, detail=detail):
            return {'event': 'VersionMoveRefusedEvent', 'run': _to_text(run), 'version': version, 'detail': detail}
        case _:
            raise TypeError(f'not a workflow history event: {type(event).__name__}')


def _linked_run(step: RawValue) -> str | None:
    run_facts = getattr(step, 'run', None)
    if isinstance(run_facts, perennial.StepHasRun):
        return _to_text(run_facts.run_id)
    return None


def _step_raw(step: perennial.StepFacts) -> RawRecord:
    variant = type(step).__name__
    raw: RawRecord = {
        'variant': variant,
        'number': step.number,
        'node': getattr(step, 'node', None),
        'kind': step.kind.value,
        'state': getattr(getattr(step, 'state', None), 'value', None),
        'linked_run': _linked_run(step),
    }
    end = getattr(step, 'end', None)
    if end is not None:
        raw['end'] = end.value
    return raw


def _attempt_raw(attempt: perennial.AttemptFacts) -> RawRecord:
    worker = _to_text(attempt.worker)
    if isinstance(attempt, perennial.AttemptOpen):
        return {
            'number': attempt.number, 'worker': worker, 'state': 'open',
            'end_kind': None, 'end_code': None, 'ended_by': None,
        }
    if isinstance(attempt, perennial.AttemptReleasedAtDrain):
        return {
            'number': attempt.number, 'worker': worker, 'state': 'released_at_drain',
            'end_kind': None, 'end_code': None, 'ended_by': None,
        }
    end_kind: str
    end_code: str | None
    ended_by: str | None
    match attempt.end:
        case perennial.AttemptCompleted():
            end_kind, end_code, ended_by = 'completed', None, None
        case perennial.AttemptFailed(error=error):
            end_kind, end_code, ended_by = 'failed', _cause_text(error), None
        case perennial.AttemptEndedByEngine(code=code, ended_by=writer):
            end_kind, end_code, ended_by = 'ended_by_engine', _cause_text(code), writer.value
        case perennial.AttemptCancelled(cause=cause):
            end_kind, end_code, ended_by = 'cancelled', _cause_text(cause), None
    return {
        'number': attempt.number, 'worker': worker, 'state': 'ended',
        'end_kind': end_kind, 'end_code': end_code, 'ended_by': ended_by,
    }


def _end_word(outcome: RawValue) -> str:
    reason: RawValue = getattr(outcome, 'reason', None)
    if isinstance(outcome, perennial.Completed):
        return 'COMPLETED'
    if isinstance(outcome, perennial.NotCompleted):
        if isinstance(reason, perennial.Cancelled):
            return 'CANCELLED'
        if isinstance(reason, perennial.DeadlinePassed):
            return 'DEADLINE_PASSED'
    return 'FAILED'


def wait_raw(outcome: RawValue) -> RawRecord:
    outcome_class, reason_code = type(outcome).__name__, _reason_code(outcome)
    if isinstance(outcome, (perennial.StillOpen, perennial.NotRead)):
        return {'ended': False, 'end': None, 'outcome_class': outcome_class, 'reason_code': reason_code}
    return {'ended': True, 'end': _end_word(outcome), 'outcome_class': outcome_class, 'reason_code': reason_code}


def _state_raw(outcome: RawValue) -> RawRecord | None:
    state: RawValue = getattr(getattr(outcome, 'value', None), 'state', None)
    if not isinstance(outcome, perennial.Found):
        return None
    if isinstance(state, perennial.RunEnded):
        return {'ended': True, 'end': state.end.value, 'state': 'ENDED'}
    code = getattr(state, 'code', None)
    return {
        'ended': False,
        'end': None,
        'state': code.value if isinstance(code, Enum) else type(state).__name__,
    }


async def _history_of(app: perennial.AsyncPerennial, ref: perennial.AnyWorkflowRunRef) -> list[RawRecord]:
    events: list[RawRecord] = []
    after: perennial.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        found = await app.history(ref, page_size=PAGE_SIZE, after=after)
        if not isinstance(found, perennial.Found):
            raise RuntimeError(f'history read of {ref.id}: {found}')
        events.extend(_event_raw(event) for _, event in found.value.items)
        after = found.value.next_page
        if after is None:
            return events
    raise RuntimeError(f'history read of {ref.id}: more than {PAGE_BOUND} pages')


async def _steps_of(app: perennial.AsyncPerennial, ref: perennial.AnyWorkflowRunRef) -> list[RawRecord]:
    steps: list[RawRecord] = []
    after: perennial.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        found = await app.steps(ref, page_size=PAGE_SIZE, after=after)
        if isinstance(found, perennial.NotRead) and isinstance(found.reason, perennial.GraphNotBuiltYet):
            return steps
        if not isinstance(found, perennial.Found):
            raise RuntimeError(f'steps read of {ref.id}: {found}')
        steps.extend(_step_raw(step) for step in found.value.items)
        after = found.value.next_page
        if after is None:
            return steps
    raise RuntimeError(f'steps read of {ref.id}: more than {PAGE_BOUND} pages')


def _read_ledger(url: str) -> RawRecord:
    with psycopg.connect(url, autocommit=True) as connection:
        starts = connection.execute(
            'SELECT id, body, key, operation_key, attempt, fencing_token, pid, task_run_id'
            ' FROM e2e_body_starts ORDER BY id'
        ).fetchall()
        effects = connection.execute(
            'SELECT effect, key, operation_key, attempt, fencing_token FROM e2e_effects ORDER BY effect, key'
        ).fetchall()
        repeats = connection.execute(
            'SELECT id, effect, key, operation_key, attempt, fencing_token FROM e2e_effect_repeats ORDER BY id'
        ).fetchall()
        refusals = connection.execute(
            'SELECT id, effect, key, operation_key, attempt, fencing_token FROM e2e_effect_refusals ORDER BY id'
        ).fetchall()
        fences = connection.execute('SELECT operation_key, fence FROM e2e_effect_fences ORDER BY operation_key').fetchall()
    return {
        'starts': [
            {
                'id': row[0], 'body': row[1], 'key': row[2], 'operation_key': row[3], 'attempt': row[4],
                'fencing_token': row[5], 'pid': row[6], 'task_run_id': row[7],
            }
            for row in starts
        ],
        'effects': [
            {'effect': row[0], 'key': row[1], 'operation_key': row[2], 'attempt': row[3], 'fencing_token': row[4]}
            for row in effects
        ],
        'repeats': [
            {'id': row[0], 'effect': row[1], 'key': row[2], 'operation_key': row[3], 'attempt': row[4], 'fencing_token': row[5]}
            for row in repeats
        ],
        'refusals': [
            {'id': row[0], 'effect': row[1], 'key': row[2], 'operation_key': row[3], 'attempt': row[4], 'fencing_token': row[5]}
            for row in refusals
        ],
        'fences': [{'operation_key': row[0], 'fence': row[1]} for row in fences],
    }


async def capture_database(
    scenario_url: str, definitions: perennial.Definitions | None, value_codec: perennial.ValueCodec | None, calls: list[RawRecord],
) -> RawRecord:
    created = perennial.AsyncPerennial.create(
        perennial.Definitions() if definitions is None else definitions,
        database=perennial.Database(url=scenario_url),
        value_codec=value_codec,
    )
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'capture app: {created}')
    app = created.value
    try:
        with psycopg.connect(scenario_url, autocommit=True) as connection:
            deployed = connection.execute("SELECT to_regclass('perennial.perennial_workflow_runs') IS NOT NULL").fetchone()
            # A test that deploys nothing leaves a database with no Perennial tables, so there are no runs to read.
            if deployed is not None and deployed[0]:
                workflow_rows = connection.execute(
                    'SELECT id, form FROM perennial.perennial_workflow_runs ORDER BY id',
                ).fetchall()
                task_rows = connection.execute('SELECT id FROM perennial.perennial_task_runs ORDER BY id').fetchall()
            else:
                workflow_rows, task_rows = [], []
        workflow_runs: RawRecord = {}
        for row in workflow_rows:
            run_id = perennial.WorkflowRunId(uuid.UUID(str(row[0])))
            found_ref = await app.workflow_run(run_id)
            if not isinstance(found_ref, perennial.Found):
                raise RuntimeError(f'workflow_run read of {run_id.to_text()}: {found_ref}')
            ref = found_ref.value
            form = 'graph' if isinstance(ref, perennial.GraphRunRef) else 'durable'
            history = await _history_of(app, ref)
            steps = await _steps_of(app, ref)
            waited = await app.wait(ref, max_wait=NO_WAIT)
            state = await app.state(ref)
            workflow_runs[run_id.to_text()] = {
                'form': form,
                'history': history,
                'steps': steps,
                'wait': wait_raw(waited),
                'state': _state_raw(state),
            }
        task_runs: RawRecord = {}
        for row in task_rows:
            task_id = perennial.TaskRunId(uuid.UUID(str(row[0])))
            ref_task = perennial.TaskRunRef.of_id(task_id)
            attempts_read = await app.attempts(ref_task)
            if not isinstance(attempts_read, perennial.Found):
                raise RuntimeError(f'attempts read of {task_id.to_text()}: {attempts_read}')
            waited = await app.wait(ref_task, max_wait=NO_WAIT)
            state = await app.state(ref_task)
            task_runs[task_id.to_text()] = {
                'attempts': [_attempt_raw(attempt) for attempt in attempts_read.value],
                'wait': wait_raw(waited),
                'state': _state_raw(state),
            }
        return {
            'schema': 1,
            'client': 'python',
            'calls': calls,
            'ledger': _read_ledger(scenario_url),
            'workflow_runs': workflow_runs,
            'task_runs': task_runs,
        }
    finally:
        await app.close()


def _capture(nodeid: str, scenario_url: str, recorder: Recorder) -> None:
    target = environment.history_capture_file()
    if not target:
        return
    raw = asyncio.run(capture_database(scenario_url, recorder.definitions, recorder.value_codec, recorder.calls))
    raw['scenario'] = nodeid
    path = Path(target)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('a', encoding='utf-8') as handle:
        handle.write(json.dumps(raw, sort_keys=True, separators=(',', ':'), ensure_ascii=True) + '\n')
    workflow_runs = raw['workflow_runs']
    assert is_raw_record(workflow_runs), workflow_runs
    print(f'history-capture: {nodeid}: {len(recorder.calls)} calls, {len(workflow_runs)} workflow runs', file=sys.stderr)


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_call(item: pytest.Item) -> Generator[None, pluggy.Result[None]]:
    if (
        not environment.history_capture_file()
        or not isinstance(item, pytest.Function)
        or 'scenario' not in item.funcargs
    ):
        yield
        return
    recorder = Recorder()
    with recorder.wrap():
        outcome = yield
    if outcome.excinfo is None:
        # pytest loads the module of the fixture by itself, so its class is not the class that an import gives.
        url = getattr(item.funcargs['scenario'], 'url', None)
        assert isinstance(url, str), f'{item.nodeid}: the fixture `scenario` has no text `url`'
        _capture(item.nodeid, url, recorder)
