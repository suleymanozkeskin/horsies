# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The observation of a driven case (design 4, package 4): every run by path, every read surface, the ledger, the history
kinds and the attempts, written in the JSON forms of the model (`model.view_json`, `model.end_json`).

Observation schema (all keys are text, all values JSON; no id, no time and no process number is in it):

- `schema`, `seed`, `gen_version`, `mode`, `runtime`
- `drive`: `started_how`, `steps`, `ended_all`, `windows` (per window: `working_steps`, `advances`; the real seconds are in `Driven`, not here: they differ between two runs)
- `faults`: per fault of the case: `step_index`, `point`, `armed_at_step`, `fired_at_step`, `superseded`
- `events`: per outside event of the case: `index`, `window`, `outcome` (the model's delivery word), `answer`
- `runs`: by path, a durable or graph run: `form`, `name`, `version`, `maker`, `end` (the form of `model.end_json`, or
  `{'end': 'OPEN'}`), `state`, `history` (event kinds with their facts), `steps` (what `app.steps` lists)
- `works`: by path, a task run: `name`, `maker`, `view` (the form of `model.view_json`), `state`, `attempts`
- `ledger`: `starts` (in start order), `effects`, `repeats`, `db_rows`
- `reads`: by (path, statement position, kind): `executions`, `distinct` answers, and the text of a `record`
- `runs[path].published`: durable runs only: what `app.published` gave (`state` `published` with `text`, `none`, or `UNREADABLE`)
- `begin_ranks`: by task run path, the position of the first attempt's begin among all first begins (the start order of siblings)
- `open_runs`: the paths of the runs that have not ended
- `read_defects`: every read that raised a `PerennialDefect`: `call`, `subject`, `text` (the read gives `null`)
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta
from enum import Enum
from typing import Final

import perennial
import psycopg
from tests.e2e.generated.bounds import GEN_VERSION
from tests.e2e.generated.case import Case, Durable, Run, StartStep, StopSteps
from tests.e2e.generated.validate import durable_bodies
from tests.e2e.generated.driver import Driven
from tests.e2e.generated.palette import Palette
from tests.e2e.generated.interpreter_support import ReadRecord
from tests.e2e.generated.palette_types import GEN_PUBLISHED, GenError
from tests.e2e.generated.runs import EngineFailure, RunHandle, index_runs
from tests.e2e.generated.tasks import DB_ROWS_TABLE
from tests.e2e.generated.validate import iter_runs
from tests.e2e.generated.views import JsonObject, unmodelled, value_json, view_of_outcome
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.invariants import PAGE_BOUND, PAGE_SIZE

SCHEMA_VERSION: Final = 1
NO_WAIT: Final = timedelta(0)

_DROPPED_FIELD_NAMES: Final = frozenset({'run', 'worker', 'origin', 'root_origin', 'began_at', 'ended_at'})
"""Fields of an event that hold an id, a time or a maker: the observation keeps none of them."""

AttemptEnd = perennial.AttemptCompleted | perennial.AttemptFailed | perennial.AttemptEndedByEngine | perennial.AttemptCancelled


def observation_text(observation: JsonObject) -> str:
    """The canonical text of an observation: sorted keys, no spaces, ASCII."""
    return json.dumps(observation, sort_keys=True, separators=(',', ':'), ensure_ascii=True)


def end_of_outcome(outcome: object) -> JsonObject:  # SAFETY: the value is an outcome or an event of the app, of any class; the function checks its class before it reads it
    """The form of `model.end_json` for the answer of `app.wait`, or `{'end': 'OPEN'}` while the run is open."""
    match outcome:
        case perennial.Completed(value=value):
            return {'end': 'COMPLETED', 'value': value_json(value)}
        case perennial.StillOpen():
            return {'end': 'OPEN'}
        case perennial.NotCompleted(reason=perennial.Cancelled()):
            view = view_of_outcome(outcome)
            if view.get('class') == 'cancelled' and view.get('cause') in ('parent_ended', 'operator'):
                return {'end': 'CANCELLED', 'cause': view['cause']}
            return {'end': 'CANCELLED', 'cause': unmodelled(outcome)}
        case _:
            return {'end': 'FAILED', 'view': view_of_outcome(outcome)}


def _scalar(value: object) -> tuple[bool, object]:  # SAFETY: the value is an outcome or an event of the app, of any class; the function checks its class before it reads it
    """Whether an event field is kept, and its JSON form. Ids and times are dropped; an enum is its value."""
    match value:
        case None | bool() | int() | str():
            return True, value
        case Enum():
            return True, value.value
        case datetime():
            return False, None
        case _ if dataclasses.is_dataclass(value) and not isinstance(value, type):
            return True, type(value).__name__
        case _:
            text = type(value).__name__
            return text not in {'WorkflowRunId', 'TaskRunId', 'WorkerId'}, repr(value)


type _EventFields = tuple[tuple[str, object], ...]


def _event_fields(event: object) -> _EventFields:  # SAFETY: the value is an outcome or an event of the app, of any class; the match reads the class's fields
    """The named fields of one history event or step fact."""
    match event:
        case perennial.StepOpen(number=number, node=node, kind=kind, state=state, run=run, recorded_at=recorded_at):
            return (('number', number), ('node', node), ('kind', kind), ('state', state), ('run', run), ('recorded_at', recorded_at))
        case perennial.StepEnded(number=number, node=node, kind=kind, run=run, recorded_at=recorded_at, ended_at=ended_at, end=end):
            return (('number', number), ('node', node), ('kind', kind), ('run', run), ('recorded_at', recorded_at), ('ended_at', ended_at), ('end', end))
        case perennial.StepSkipped(number=number, node=node, kind=kind, state=state, recorded_at=recorded_at):
            return (('number', number), ('node', node), ('kind', kind), ('state', state), ('recorded_at', recorded_at))
        case perennial.StepKeptRunning(number=number, node=node, kind=kind, state=state, child=child, recorded_at=recorded_at, parent_ended_at=parent_ended_at):
            return (('number', number), ('node', node), ('kind', kind), ('state', state), ('child', child), ('recorded_at', recorded_at), ('parent_ended_at', parent_ended_at))
        case perennial.TaskRunSentEvent(run_id=run, task_name=task_name, origin=origin):
            return (('run', run), ('task_name', task_name), ('origin', origin))
        case perennial.TaskRunEndedEvent(run_id=run, end=end, cause=cause):
            return (('run', run), ('end', end), ('cause', cause))
        case perennial.AttemptSupersededEvent(run_id=run, attempt=attempt, code=code):
            return (('run', run), ('attempt', attempt), ('code', code))
        case perennial.WorkflowRunStartedEvent(run_id=run, workflow_name=workflow_name, workflow_version=workflow_version, origin=origin):
            return (('run', run), ('workflow_name', workflow_name), ('workflow_version', workflow_version), ('origin', origin))
        case perennial.WorkflowRunEndedEvent(run_id=run, end=end, cause=cause):
            return (('run', run), ('end', end), ('cause', cause))
        case perennial.SignalAcceptedEvent(run_id=run, signal=signal, delivery=delivery):
            return (('run', run), ('signal', signal), ('delivery', delivery))
        case perennial.SignalConsumedEvent(run_id=run, signal=signal, step=step):
            return (('run', run), ('signal', signal), ('step', step))
        case perennial.SignalNotConsumedAtEndEvent(run_id=run, signal=signal):
            return (('run', run), ('signal', signal))
        case perennial.WakeUpEndedEvent(
            run_id=run, worker=worker, generation=generation, began_at=began_at, ended_at=ended_at,
            steps_recorded=steps_recorded, ended_how=ended_how, exit_kind=exit_kind, exit_value=exit_value,
        ):
            return (
                ('run', run), ('worker', worker), ('generation', generation), ('began_at', began_at), ('ended_at', ended_at),
                ('steps_recorded', steps_recorded), ('ended_how', ended_how), ('exit_kind', exit_kind), ('exit_value', exit_value),
            )
        case perennial.WorkflowRunStateChangedEvent(run_id=run, state=state, cause=cause):
            return (('run', run), ('state', state), ('cause', cause))
        case perennial.WorkflowRunQuarantinedEvent(run_id=run, quarantine_id=quarantine_id, reason=reason, since=since):
            return (('run', run), ('quarantine_id', quarantine_id), ('reason', reason), ('since', since))
        case perennial.CommandAppliedEvent(run_id=run, command=command, reason=reason, issued_by=issued_by):
            return (('run', run), ('command', command), ('reason', reason), ('issued_by', issued_by))
        case perennial.EndRequestedEvent(run_id=run, window_ends_at=window_ends_at, reason=reason):
            return (('run', run), ('window_ends_at', window_ends_at), ('reason', reason))
        case perennial.EndHookNotStartedEvent(run_id=run, step=step, hook=hook, code=code):
            return (('run', run), ('step', step), ('hook', hook), ('code', code))
        case perennial.StepRecordedEvent(run_id=run, step=step, kind=kind, state=state):
            return (('run', run), ('step', step), ('kind', kind), ('state', state))
        case perennial.ChildStepKeptRunningEvent(run_id=run, step=step, child=child):
            return (('run', run), ('step', step), ('child', child))
        case perennial.DuplicateInboxItemDroppedEvent(run_id=run, item_kind=item_kind):
            return (('run', run), ('item_kind', item_kind))
        case perennial.ChildProcessIncidentEvent(
            incident_id=incident_id, worker=worker, execution=execution, exit_kind=exit_kind,
            exit_value=exit_value, suspect_count=suspect_count, suspects=suspects,
        ):
            return (
                ('incident_id', incident_id), ('worker', worker), ('execution', execution), ('exit_kind', exit_kind),
                ('exit_value', exit_value), ('suspect_count', suspect_count), ('suspects', suspects),
            )
        case perennial.ScheduleFireRefusedEvent(schedule=schedule, fire=fire):
            return (('schedule', schedule), ('fire', fire))
        case perennial.HeldCallRefusedEvent(
            call_id=call_id, verb=verb, run=run, definition=definition, item=item, code=code, refused_at=refused_at,
        ):
            return (
                ('call_id', str(call_id)), ('verb', verb), ('run', run), ('definition', definition), ('item', item),
                ('code', code), ('refused_at', refused_at),
            )
        case perennial.TaskPlacementChangedEvent(task=task, placement=placement, cause=cause):
            return (('task', task), ('placement', placement), ('cause', cause))
        case perennial.VersionMovedEvent(run_id=run, version=version):
            return (('run', run), ('version', version))
        case perennial.VersionMoveRefusedEvent(run_id=run, version=version, detail=detail):
            return (('run', run), ('version', version), ('detail', detail))
        case _:
            raise AssertionError(f'not a history event or a step fact: {event!r}')


def event_json(event: object) -> JsonObject:  # SAFETY: the value is an outcome or an event of the app, of any class; the function checks its class before it reads it
    """One history event without its ids, times and makers."""
    assert dataclasses.is_dataclass(event) and not isinstance(event, type), event
    found: JsonObject = {'event': type(event).__name__.removesuffix('Event')}
    for name, item in _event_fields(event):
        if name in _DROPPED_FIELD_NAMES or name.endswith('_id'):
            continue
        kept, value = _scalar(item)
        if kept:
            found[name] = value
    return found


def _state_json(read: object) -> JsonObject:  # SAFETY: the value is an outcome or an event of the app, of any class; the function checks its class before it reads it
    if not isinstance(read, perennial.Found):
        return {'state': 'UNREADABLE', 'text': repr(read)}
    state = read.value.state
    found: JsonObject = {'state': type(state).__name__}
    end = getattr(state, 'end', None)
    if isinstance(end, Enum):
        found['end'] = end.value
    return found


ReadDefects = list[JsonObject]


async def _read[T](defects: ReadDefects, call: str, subject: str, make: Callable[[], Awaitable[T]]) -> T | None:
    """One read. A `PerennialDefect` of the engine is data, not a crash: it goes in `defects` and the read gives `None`
    (check `engine_clean`: no read may raise a defect)."""
    try:
        return await make()
    except perennial.PerennialDefect as defect:
        defects.append({'call': call, 'subject': subject, 'text': str(defect)})
        return None


async def _history(
    app: perennial.AsyncPerennial, ref: perennial.AnyWorkflowRunRef, defects: ReadDefects, subject: str
) -> list[JsonObject] | EngineFailure | None:
    events: list[JsonObject] = []
    after: perennial.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        found = await _read(defects, 'app.history', subject, lambda: app.history(ref, page_size=PAGE_SIZE, after=after))
        if found is None:
            return None
        if not isinstance(found, perennial.Found):
            return EngineFailure('app.history', repr(found))
        events.extend(event_json(event) for _, event in found.value.items)
        after = found.value.next_page
        if after is None:
            return events
    return EngineFailure('app.history', f'more than {PAGE_BOUND} pages')


async def _steps(
    app: perennial.AsyncPerennial, ref: perennial.AnyWorkflowRunRef, defects: ReadDefects, subject: str
) -> list[JsonObject] | EngineFailure | None:
    items: list[JsonObject] = []
    after: perennial.PageCursor | None = None
    for _ in range(PAGE_BOUND):
        found = await _read(defects, 'app.steps', subject, lambda: app.steps(ref, page_size=PAGE_SIZE, after=after))
        if found is None:
            return None
        if isinstance(found, perennial.NotRead) and isinstance(found.reason, perennial.GraphNotBuiltYet):
            return items
        if isinstance(found, perennial.NotRead) and isinstance(found.reason, perennial.DeployError):
            # the engine cannot decode what it stored: a defect of the product, not of the case (`engine_clean`)
            defects.append({'call': 'app.steps', 'subject': subject, 'text': f'DeployError {found.reason.code.value}: {found.reason.detail}'})
            return None
        if not isinstance(found, perennial.Found):
            return EngineFailure('app.steps', repr(found))
        items.extend(event_json(step) for step in found.value.items)
        after = found.value.next_page
        if after is None:
            return items
    return EngineFailure('app.steps', f'more than {PAGE_BOUND} pages')


def _attempt_json(attempt: perennial.AttemptEnded | object) -> JsonObject:  # SAFETY: the value is an outcome or an event of the app, of any class; the function checks its class before it reads it
    """One attempt: its number and how it ended. Workers, times and exit facts are dropped."""
    number = getattr(attempt, 'number', None)
    end = getattr(attempt, 'end', None)
    found: JsonObject = {'n': number}
    match end:
        case perennial.AttemptCompleted():
            found['end'] = 'completed'
        case perennial.AttemptFailed(error=error):
            found['end'] = 'failed'
            found['error_code'] = view_of_outcome(error)['code'] if error.code == 'GEN_ERROR' else error.code
        case perennial.AttemptEndedByEngine(code=code):
            found['end'] = 'ended_by_engine'
            found['code'] = str(code)
        case perennial.AttemptCancelled(cause=cause):
            found['end'] = 'cancelled'
            found['cause'] = str(cause)
        case _:
            found['end'] = 'open'
    return found


UNREADABLE: Final[JsonObject] = {'end': 'UNREADABLE'}
"""The end of a run whose read raised a defect (the defect is in `read_defects`)."""


async def _observe_workflow(app: perennial.AsyncPerennial, handle: RunHandle, defects: ReadDefects) -> JsonObject | EngineFailure:
    ref = handle.workflow_ref
    assert ref is not None
    ended = await _read(defects, 'app.wait', handle.path, lambda: app.wait(ref, max_wait=NO_WAIT))
    history = await _history(app, ref, defects, handle.path)
    if isinstance(history, EngineFailure):
        return history
    steps = await _steps(app, ref, defects, handle.path)
    if isinstance(steps, EngineFailure):
        return steps
    state = await _read(defects, 'app.state', handle.path, lambda: app.state(ref))
    published = None if handle.kind == 'graph' else await _published(app, ref, defects, handle.path)
    return {
        'form': handle.kind,
        'name': handle.name,
        'version': ref.workflow_version,
        'maker': handle.maker,
        'end': UNREADABLE if ended is None else end_of_outcome(ended),
        'trail': [json.loads(entry) for entry in ended.trail] if isinstance(ended, GenError) else None,
        'state': None if state is None else _state_json(state),
        'history': history,
        'steps': steps,
        'published': published,
    }


async def _published(
    app: perennial.AsyncPerennial, ref: perennial.AnyWorkflowRunRef, defects: ReadDefects, subject: str
) -> JsonObject:
    """What `app.published` gives for the palette's published value: `{'state': 'published', 'text': T}`, `{'state': 'none'}`
    (`NotPublishedYet`), or `{'state': 'UNREADABLE', 'text': R}`."""
    found = await _read(defects, 'app.published', subject, lambda: app.published(ref, GEN_PUBLISHED))
    match found:
        case perennial.Published(value=value):
            return {'state': 'published', 'text': value.text}
        case perennial.NotPublishedYet():
            return {'state': 'none'}
        case _:
            return {'state': 'UNREADABLE', 'text': repr(found)}


def reads_json(records: tuple[ReadRecord, ...]) -> list[JsonObject]:
    """The read log by statement: how many times it ran and how many different answers it gave. For a `record` the answer
    text is kept too (the model knows it). Answers of `now` and `new_id` are not kept: they differ between two runs."""
    grouped: dict[tuple[str, int, str], list[str]] = {}
    for record in records:
        grouped.setdefault((record.path, record.position, record.kind), []).append(record.answer)
    found: list[JsonObject] = []
    for (path, position, kind), answers in sorted(grouped.items()):
        found.append(
            {
                'path': path,
                'position': position,
                'kind': kind,
                'executions': len(answers),
                'distinct': len(set(answers)),
                'record': answers[0] if kind == 'record' else None,
            }
        )
    return found


async def _observe_task(
    app: perennial.AsyncPerennial, handle: RunHandle, defects: ReadDefects, first_begins: dict[str, datetime]
) -> JsonObject | EngineFailure:
    ref = handle.task_ref
    assert ref is not None
    ended = await _read(defects, 'app.wait', handle.path, lambda: app.wait(ref, max_wait=NO_WAIT))
    attempts = await _read(defects, 'app.attempts', handle.path, lambda: app.attempts(ref))
    state = await _read(defects, 'app.state', handle.path, lambda: app.state(ref))
    if attempts is not None and not isinstance(attempts, perennial.Found):
        return EngineFailure('app.attempts', repr(attempts))
    if attempts is not None:
        for attempt in attempts.value:
            if attempt.number == 1 and attempt.began_at is not None:
                first_begins[handle.path] = attempt.began_at
    return {
        'name': handle.name,
        'maker': handle.maker,
        'end': UNREADABLE if ended is None else end_of_outcome(ended),
        'view': {'class': 'unreadable'}
        if ended is None
        else ({'class': 'open'} if isinstance(ended, perennial.StillOpen) else view_of_outcome(ended)),
        'state': None if state is None else _state_json(state),
        'attempts': None if attempts is None else [_attempt_json(a) for a in attempts.value],
    }


def begin_ranks_of(first_begins: dict[str, datetime]) -> dict[str, int]:
    """The position of the first attempt's begin of each task run among all first begins, by the time the engine wrote it.
    Two task runs that began at one instant share a rank. A task run that never began has no rank. A begin that lost its
    attempt (no body start) has a rank: the order of begins is the engine's pick that the model follows."""
    instants = sorted(set(first_begins.values()))
    position = {instant: index for index, instant in enumerate(instants)}
    return {path: position[instant] for path, instant in sorted(first_begins.items())}


def _db_rows(url: str) -> dict[str, int]:
    with psycopg.connect(url, autocommit=True) as connection:
        rows = connection.execute(f'SELECT key, count(*) FROM {DB_ROWS_TABLE} GROUP BY key ORDER BY key').fetchall()
    return {key: count for key, count in rows}


def ledger_json(url: str) -> JsonObject:
    """The ledger of the case. Operation keys become small numbers by first appearance, so two runs compare equal."""
    numbers: dict[str, int] = {}

    def number_of(key: str) -> int:
        return numbers.setdefault(key, len(numbers))

    starts: list[object] = [
        {
            'step_kind': d.start.body,
            'path': d.start.key,
            'attempt': d.start.attempt,
            'operation': number_of(d.start.operation_key),
            'has_run_id': d.task_run_id is not None,
            'input_digest': None if d.input_digest is None else json.loads(d.input_digest),
        }
        for d in ledger.detailed_body_starts(url)
    ]
    effects = [
        {'step_kind': e.effect, 'path': e.key, 'attempt': e.attempt, 'operation': number_of(e.operation_key)}
        for e in ledger.effects(url)
    ]
    repeats = [
        {'step_kind': r.effect, 'path': r.key, 'attempt': r.attempt, 'operation': number_of(r.operation_key)}
        for r in ledger.repeats(url)
    ]
    return {'starts': starts, 'effects': effects, 'repeats': repeats, 'db_rows': _db_rows(url)}


def _stop_views(case: Case, runs: dict[str, JsonObject], works: dict[str, JsonObject]) -> None:
    """A `StopSteps` records no view in its body: the call gives none. The views are the final views of the stopped
    steps, as the observer reads them (the model records the same facts). Every completed end value that is the summary
    of a durable run gets them: the end value of the durable run itself, and the end value of a graph that repeats it
    as its output."""
    for run in runs.values():
        end = run['end']
        assert isinstance(end, dict)
        if end.get('end') != 'COMPLETED':
            continue
        value = end['value']
        if isinstance(value, dict) and 'entries' in value:
            _fill_summary_stop_views(case, value, works)


def _fill_summary_stop_views(case: Case, summary: JsonObject, works: dict[str, JsonObject]) -> None:
    """Sets `views` on the `StopSteps` entries of the durable run summary `summary`, named by its `path`."""
    path = summary['path']
    assert isinstance(path, str)
    spec = _durable_spec(case.program, path)
    if spec is None:
        return
    last_body = durable_bodies(spec)[-1]
    label_to_path = {s.label: s.work.path for s in last_body if isinstance(s, StartStep)}
    entries = summary['entries']
    assert isinstance(entries, list)
    for entry in entries:
        assert isinstance(entry, dict)
        index = int(entry['i'])
        stmt = last_body[index] if index < len(last_body) else None
        if isinstance(stmt, StopSteps):
            entry['views'] = [works[label_to_path[label]]['view'] for label in stmt.labels]


def _durable_spec(program: Run, path: str) -> Durable | None:
    for run, _ in iter_runs(program):
        if run.path == path and isinstance(run, Durable):
            return run
    return None


async def observe(
    case: Case, pal: Palette, app: perennial.AsyncPerennial, url: str, driven: Driven
) -> JsonObject | EngineFailure:
    """The observation of a driven case, read through `app` (the app of the test runtime, or of a live caller). Reads only;
    changes nothing."""
    indexed = await index_runs(app, pal)
    if isinstance(indexed, EngineFailure):
        return indexed
    runs: dict[str, JsonObject] = {}
    works: dict[str, JsonObject] = {}
    defects: ReadDefects = []
    first_begins: dict[str, datetime] = {}
    for path, handle in sorted(indexed.items()):
        observed = await (
            _observe_task(app, handle, defects, first_begins)
            if handle.kind == 'task'
            else _observe_workflow(app, handle, defects)
        )
        if isinstance(observed, EngineFailure):
            return observed
        (works if handle.kind == 'task' else runs)[path] = observed
    _stop_views(case, runs, works)
    open_runs = sorted(
        path
        for path, run in {**runs, **works}.items()
        if isinstance(run['end'], dict) and run['end'].get('end') == 'OPEN'
    )
    return {
        'schema': SCHEMA_VERSION,
        'seed': case.seed,
        'gen_version': GEN_VERSION,
        'mode': case.mode,
        'runtime': case.runtime,
        'drive': {
            'started_how': driven.started_how,
            'send_started_how': driven.send_started_how,
            'steps': driven.steps,
            'ended_all': driven.ended_all,
            'windows': [
                {'window': w.window, 'working_steps': w.working_steps, 'advances': w.advances}
                for w in driven.windows
            ],
        },
        'faults': [dataclasses.asdict(f) for f in driven.faults],
        'events': [dataclasses.asdict(e) for e in driven.events],
        'runs': runs,
        'works': works,
        'ledger': ledger_json(url),
        'begin_ranks': begin_ranks_of(first_begins),
        'reads': reads_json(pal.read_log.records()),
        'open_runs': open_runs,
        'read_defects': defects,
    }
