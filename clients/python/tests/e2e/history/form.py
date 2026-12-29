"""The history form: one typed record per client call, answer, attempt, end and effect.

Each record carries its scenario, its source and the order of the record inside that source. The order is the source's
own order (the event index of a history read, the ledger row id, the client call sequence), never a wall-clock gap.
"""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, fields
from enum import Enum
from pathlib import Path
from typing import Any, Final, TypeGuard

# SAFETY: a raw value from a scenario capture, ledger row, or recorded client answer; each reader checks its shape before use.
type RawValue = object

# SAFETY: a raw JSON record of a scenario capture or ledger row; each adapter reads its keys and validates the values.
type RawRecord = dict[str, RawValue]


class Source(Enum):
    """Where a record comes from."""

    CLIENT_CALL = 'client_call'
    CLIENT_ANSWER = 'client_answer'
    LEDGER_BODY_STARTS = 'scenario_ledger.e2e_body_starts'
    LEDGER_EFFECTS = 'scenario_ledger.e2e_effects'
    LEDGER_REPEATS = 'scenario_ledger.e2e_effect_repeats'
    LEDGER_REFUSALS = 'scenario_ledger.e2e_effect_refusals'
    LEDGER_FENCES = 'scenario_ledger.e2e_effect_fences'
    ENGINE_HISTORY = 'engine_read.history'
    ENGINE_ATTEMPTS = 'engine_read.attempts'
    ENGINE_STEPS = 'engine_read.steps'
    ENGINE_WAIT = 'engine_read.wait'
    ENGINE_STATE = 'engine_read.state'
    ENGINE_WORKFLOW_RUN = 'engine_read.workflow_run'


@dataclass(frozen=True, slots=True)
class ClientCall:
    """A client call: its method, its target and the run it names."""

    call_id: int
    method: str
    target: str
    run_id: str | None
    arguments: str


@dataclass(frozen=True, slots=True)
class ClientAnswer:
    """The answer of a client call, by call id."""

    call_id: int
    outcome: str
    reason_code: str | None
    run_id: str | None
    detail: str


@dataclass(frozen=True, slots=True)
class RunStarted:
    """The start event of a workflow run."""

    run_id: str
    workflow_name: str
    workflow_version: int


@dataclass(frozen=True, slots=True)
class StepRecorded:
    """A recorded call of a workflow run: its step number, kind and state."""

    run_id: str
    step: int
    kind: str
    state: str


@dataclass(frozen=True, slots=True)
class SignalAccepted:
    """An accepted signal of a workflow run."""

    run_id: str
    signal: str
    delivery: str


@dataclass(frozen=True, slots=True)
class SignalConsumed:
    """A signal consumed by a wait of a workflow run."""

    run_id: str
    signal: str
    step: int


@dataclass(frozen=True, slots=True)
class CommandApplied:
    """A workflow command that changed no state."""

    run_id: str
    command: str
    reason: str | None
    issued_by: str | None


@dataclass(frozen=True, slots=True)
class EndRequested:
    """An accepted end request of a workflow run."""

    run_id: str
    reason: str


@dataclass(frozen=True, slots=True)
class VersionMoved:
    """A version move of a workflow run."""

    run_id: str
    version: int


@dataclass(frozen=True, slots=True)
class TaskRunSent:
    """A task run sent inside a workflow history."""

    run_id: str
    task_name: str


@dataclass(frozen=True, slots=True)
class RunForm:
    """The form of a workflow run, as the engine read names it."""

    run_id: str
    form: str


@dataclass(frozen=True, slots=True)
class StepRead:
    """One step fact that the engine steps read gives."""

    run_id: str
    step: int
    node: str | None
    kind: str
    state: str
    linked_run: str | None


@dataclass(frozen=True, slots=True)
class DuplicateDropped:
    """A duplicate inbox item dropped by the engine."""

    run_id: str
    item_kind: str


@dataclass(frozen=True, slots=True)
class VersionMoveRefused:
    """A refused version move of a workflow run."""

    run_id: str
    version: int
    detail: str


@dataclass(frozen=True, slots=True)
class WaitOutcome:
    """The answer of a wait read of a run."""

    run_kind: str
    run_id: str
    ended: bool
    end: str | None
    outcome_class: str
    reason_code: str | None


@dataclass(frozen=True, slots=True)
class StateOutcome:
    """The answer of a state read of a run."""

    run_kind: str
    run_id: str
    ended: bool
    end: str | None
    state: str


@dataclass(frozen=True, slots=True)
class BodyStart:
    """One body start from the scenario ledger."""

    ledger_id: int
    body: str
    key: str
    operation_key: str
    attempt: int
    fencing_token: int
    pid: int
    task_run_id: str | None


@dataclass(frozen=True, slots=True)
class AttemptFact:
    """One attempt fact from the engine attempts read."""

    task_run_id: str
    number: int
    worker: str
    state: str
    end_kind: str | None
    end_code: str | None
    ended_by: str | None


@dataclass(frozen=True, slots=True)
class HistoryRunEnd:
    """The end event of a workflow run from its history."""

    run_id: str
    end: str
    cause: str | None


@dataclass(frozen=True, slots=True)
class WakeUpEnd:
    """One ended wake-up of a workflow run."""

    run_id: str
    generation: int
    worker: str
    steps_recorded: int
    ended_how: str


@dataclass(frozen=True, slots=True)
class SignalNotConsumedAtEnd:
    """An accepted signal left in the buffer at the run end."""

    run_id: str
    signal: str


@dataclass(frozen=True, slots=True)
class ChildStepKeptRunning:
    """A child run that kept running when its parent ended."""

    run_id: str
    step: int
    child: str


@dataclass(frozen=True, slots=True)
class RunQuarantined:
    """A workflow run quarantined."""

    run_id: str
    reason: str


@dataclass(frozen=True, slots=True)
class StateChanged:
    """A workflow run state change."""

    run_id: str
    state: str
    cause: str


@dataclass(frozen=True, slots=True)
class EndHookNotStarted:
    """An end hook that started no run."""

    run_id: str
    step: int | None
    hook: int
    code: str


@dataclass(frozen=True, slots=True)
class EffectApplied:
    """The first apply of a business effect key."""

    effect: str
    key: str
    operation_key: str
    attempt: int
    fencing_token: int


@dataclass(frozen=True, slots=True)
class EffectRepeat:
    """A repeat apply of a business effect key."""

    row_id: int
    effect: str
    key: str
    operation_key: str
    attempt: int
    fencing_token: int


@dataclass(frozen=True, slots=True)
class EffectRefusal:
    """A stale effect write that the fence refused."""

    row_id: int
    effect: str
    key: str
    operation_key: str
    attempt: int
    fencing_token: int


@dataclass(frozen=True, slots=True)
class EffectFence:
    """The highest fencing token that took the fence of an operation key."""

    operation_key: str
    fence: int


CALL_DETAILS: Final = (
    ClientCall, RunStarted, StepRecorded, SignalAccepted, SignalConsumed, CommandApplied, EndRequested, VersionMoved,
    TaskRunSent, RunForm, StepRead,
)
ANSWER_DETAILS: Final = (ClientAnswer, DuplicateDropped, VersionMoveRefused, WaitOutcome, StateOutcome)
ATTEMPT_DETAILS: Final = (BodyStart, AttemptFact)
END_DETAILS: Final = (
    HistoryRunEnd, WakeUpEnd, SignalNotConsumedAtEnd, ChildStepKeptRunning, RunQuarantined, StateChanged,
    EndHookNotStarted,
)
EFFECT_DETAILS: Final = (EffectApplied, EffectRepeat, EffectRefusal, EffectFence)

type CallDetail = (
    ClientCall
    | RunStarted
    | StepRecorded
    | SignalAccepted
    | SignalConsumed
    | CommandApplied
    | EndRequested
    | VersionMoved
    | TaskRunSent
    | RunForm
    | StepRead
)
type AnswerDetail = (
    ClientAnswer | DuplicateDropped | VersionMoveRefused | WaitOutcome | StateOutcome
)
type AttemptDetail = BodyStart | AttemptFact
type EndDetail = (
    HistoryRunEnd
    | WakeUpEnd
    | SignalNotConsumedAtEnd
    | ChildStepKeptRunning
    | RunQuarantined
    | StateChanged
    | EndHookNotStarted
)
type EffectDetail = EffectApplied | EffectRepeat | EffectRefusal | EffectFence
type Detail = CallDetail | AnswerDetail | AttemptDetail | EndDetail | EffectDetail


@dataclass(frozen=True, slots=True)
class Call:
    scenario: str
    source: Source
    source_order: int
    detail: CallDetail


@dataclass(frozen=True, slots=True)
class Answer:
    scenario: str
    source: Source
    source_order: int
    detail: AnswerDetail


@dataclass(frozen=True, slots=True)
class Attempt:
    scenario: str
    source: Source
    source_order: int
    detail: AttemptDetail


@dataclass(frozen=True, slots=True)
class End:
    scenario: str
    source: Source
    source_order: int
    detail: EndDetail


@dataclass(frozen=True, slots=True)
class Effect:
    scenario: str
    source: Source
    source_order: int
    detail: EffectDetail


type Record = Call | Answer | Attempt | End | Effect


@dataclass(frozen=True, slots=True)
class FormViolation:
    """A line of the history file that is not a valid record."""

    line: int
    detail: str


# SAFETY: the values are the closed set of detail dataclasses listed below; each record is rebuilt from its exact fields.
DETAIL_TYPES: Final[dict[str, type[Detail]]] = {
    cls.__name__: cls
    for cls in (
        ClientCall, RunStarted, StepRecorded, SignalAccepted, SignalConsumed, CommandApplied, EndRequested,
        VersionMoved, TaskRunSent, RunForm, StepRead, ClientAnswer, DuplicateDropped, VersionMoveRefused,
        WaitOutcome, StateOutcome, BodyStart, AttemptFact, HistoryRunEnd, WakeUpEnd, SignalNotConsumedAtEnd,
        ChildStepKeptRunning, RunQuarantined, StateChanged, EndHookNotStarted, EffectApplied, EffectRepeat,
        EffectRefusal, EffectFence,
    )
}

def _detail_fields(detail: Detail) -> RawRecord:
    return {'type': type(detail).__name__, **asdict(detail)}


def record_json(record: Record) -> RawRecord:
    """The JSON object of one record."""
    match record:
        case Call(detail=detail):
            kind = 'call'
        case Answer(detail=detail):
            kind = 'answer'
        case Attempt(detail=detail):
            kind = 'attempt'
        case End(detail=detail):
            kind = 'end'
        case Effect(detail=detail):
            kind = 'effect'
    return {
        'kind': kind,
        'scenario': record.scenario,
        'source': record.source.value,
        'source_order': record.source_order,
        'detail': _detail_fields(detail),
    }


def is_raw_record(value: RawValue) -> TypeGuard[RawRecord]:
    """Whether the JSON value is an object. The keys of a JSON object are text."""
    return isinstance(value, dict)


def is_raw_list(value: RawValue) -> TypeGuard[list[RawValue]]:
    """Whether the JSON value is an array."""
    return isinstance(value, list)


def _build_detail(raw: RawValue) -> Detail:
    assert is_raw_record(raw), raw
    name = raw.get('type')
    if not isinstance(name, str) or name not in DETAIL_TYPES:
        raise ValueError(f'unknown detail type: {name!r}')
    cls = DETAIL_TYPES[name]
    # SAFETY: the names are checked against the fields of `cls` below; the values of a history file have no static type.
    values: dict[str, Any] = {key: value for key, value in raw.items() if key != 'type'}
    expected = {field.name for field in fields(cls)}
    if set(values) != expected:
        raise ValueError(f'{name}: fields {sorted(values)} do not match {sorted(expected)}')
    return cls(**values)


def record_from_json(raw: RawValue) -> Record:
    """Read one record from its JSON object; raises ValueError on an unknown shape."""
    if not is_raw_record(raw):
        raise ValueError('record is not an object')
    kind = raw.get('kind')
    scenario = raw.get('scenario')
    source = raw.get('source')
    order = raw.get('source_order')
    if not isinstance(scenario, str) or not isinstance(source, str) or not isinstance(order, int):
        raise ValueError('record needs text scenario and source and integer source_order')
    if isinstance(order, bool):
        raise ValueError('source_order is a bool')
    try:
        source_enum = Source(source)
    except ValueError as error:
        raise ValueError(f'unknown source: {source!r}') from error
    detail = _build_detail(raw.get('detail'))
    match kind:
        case 'call':
            if not isinstance(detail, CALL_DETAILS):
                raise ValueError(f'{type(detail).__name__} is not a call detail')
            return Call(scenario, source_enum, order, detail)
        case 'answer':
            if not isinstance(detail, ANSWER_DETAILS):
                raise ValueError(f'{type(detail).__name__} is not an answer detail')
            return Answer(scenario, source_enum, order, detail)
        case 'attempt':
            if not isinstance(detail, ATTEMPT_DETAILS):
                raise ValueError(f'{type(detail).__name__} is not an attempt detail')
            return Attempt(scenario, source_enum, order, detail)
        case 'end':
            if not isinstance(detail, END_DETAILS):
                raise ValueError(f'{type(detail).__name__} is not an end detail')
            return End(scenario, source_enum, order, detail)
        case 'effect':
            if not isinstance(detail, EFFECT_DETAILS):
                raise ValueError(f'{type(detail).__name__} is not an effect detail')
            return Effect(scenario, source_enum, order, detail)
        case _:
            raise ValueError(f'unknown record kind: {kind!r}')


def parse_history_text(text: str) -> tuple[list[Record], list[FormViolation]]:
    """Read every JSON line of a history file; bad lines are violations, not crashes."""
    records: list[Record] = []
    bad: list[FormViolation] = []
    for index, line in enumerate(text.splitlines(), start=1):
        if not line.strip():
            continue
        try:
            raw = json.loads(line)
            records.append(record_from_json(raw))
        except (json.JSONDecodeError, ValueError, TypeError) as error:
            bad.append(FormViolation(index, str(error)))
    return records, bad


def read_history_file(path: Path) -> tuple[list[Record], list[FormViolation]]:
    return parse_history_text(path.read_text(encoding='utf-8'))


def write_history_file(path: Path, records: tuple[Record, ...] | list[Record]) -> None:
    """Write records as JSON lines, one record per line."""
    path.write_text(
        ''.join(json.dumps(record_json(record), sort_keys=True, separators=(',', ':'), ensure_ascii=True) + '\n'
                for record in records),
        encoding='utf-8',
    )
