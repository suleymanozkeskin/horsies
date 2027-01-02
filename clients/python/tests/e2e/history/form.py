"""The history form: one typed record per client call, answer, attempt, end and effect, and per fact of the setting.

Each record carries its scenario, its source and the order of the record inside that source. The order is the source's
own order (the event index of a history read, the ledger row id, the client call sequence), never a wall-clock gap.

The records of a long run (`tests.e2e.history.long_run`) add the setting: the faults, the life of each worker, the
retry policy of each task, and the end of the history. Their `at_ns` is the monotonic clock of the one driver process
that wrote them all; no record compares it with a clock of the database.
"""

from __future__ import annotations

import functools
import json
import types
import typing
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
    ENGINE_RESULT = 'engine_read.result'
    LONG_RUN_CALLS = 'long_run.calls'
    LONG_RUN_SIGHTINGS = 'long_run.sightings'
    LONG_RUN_FAULTS = 'long_run.faults'
    LONG_RUN_WORKERS = 'long_run.workers'
    LONG_RUN_PROGRAM = 'long_run.program'


LONG_RUN_SOURCES: Final[frozenset[Source]] = frozenset({
    Source.LONG_RUN_CALLS, Source.LONG_RUN_SIGHTINGS, Source.LONG_RUN_FAULTS, Source.LONG_RUN_WORKERS,
    Source.LONG_RUN_PROGRAM,
})
"""The sources that only a long run writes: a history with one of them is a long-run history."""


def long_run_scenarios(records: tuple[Record, ...] | list[Record]) -> set[str]:
    """The scenarios that are long runs: those with a record of a `long_run.*` source or of a detail that only a long run
    writes (its calls, sightings, flow values, task names and setting)."""
    return {
        record.scenario for record in records
        if record.source in LONG_RUN_SOURCES or isinstance(record.detail, LONG_RUN_DETAILS)
    }


class CallerApp(Enum):
    """The app of a caller of a long run: how it answers a lost reply."""

    REPAIRING = 'repairing'
    """The default `give_up_after`: a lost reply is repaired inside the call."""
    SURFACING = 'surfacing'
    """`give_up_after` of zero: a lost reply answers a `Maybe*` outcome at once."""


class SendForm(Enum):
    """Whether a send or a start carries a key."""

    UNKEYED = 'unkeyed'
    KEYED = 'keyed'


class AcceptedAnswer(Enum):
    """The answer variants that say the call's write committed."""

    SENT = 'Sent'
    ALREADY_SENT = 'AlreadySent'
    STARTED = 'Started'
    ALREADY_STARTED = 'AlreadyStarted'
    SIGNALED = 'Signaled'


class RefusedAnswer(Enum):
    """The answer variants that say the call wrote nothing and will write nothing."""

    NOT_SENT = 'NotSent'
    NOT_STARTED = 'NotStarted'
    NOT_SIGNALED = 'NotSignaled'
    KEY_CONFLICT = 'KeyConflict'
    """The key names a run of another request; the call wrote nothing."""


class UnknownAnswer(Enum):
    """The answer variants that say the write may have committed."""

    MAYBE_SENT = 'MaybeSent'
    MAYBE_KEYED_SENT = 'MaybeKeyedSent'
    MAYBE_STARTED = 'MaybeStarted'
    MAYBE_KEYED_STARTED = 'MaybeKeyedStarted'
    MAYBE_SIGNALED = 'MaybeSignaled'


class FaultKind(Enum):
    """The faults of the injector of a long run."""

    KILL_WORKER = 'kill_worker'
    KILL_CHILD = 'kill_child'
    CUT_WORKER = 'cut_worker'
    HOLD_WORKER = 'hold_worker'
    LOSE_WORKER_REPLY = 'lose_worker_reply'
    LOSE_CALLER_REPLY = 'lose_caller_reply'


class RunsBound(Enum):
    """Whether the callers of a long run stopped because they made the most runs that the run allows."""

    NOT_REACHED = 'not_reached'
    REACHED = 'reached'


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


@dataclass(frozen=True, slots=True)
class SendInvoked:
    """A send of a long run, before the call. `key` is unique in the run; a keyed send also uses it as its key."""

    op_id: int
    caller: int
    app: CallerApp
    task_name: str
    key: str
    form: SendForm
    at_ns: int


@dataclass(frozen=True, slots=True)
class StartInvoked:
    """A start of a durable run of a long run, before the call. `label` is unique in the run; a keyed start also uses it
    as its key."""

    op_id: int
    caller: int
    app: CallerApp
    workflow_name: str
    label: str
    form: SendForm
    at_ns: int


@dataclass(frozen=True, slots=True)
class SignalInvoked:
    """A signal of a long run to the run `run_id`, before the call. `signal_id` is unique in the run and is the payload."""

    op_id: int
    caller: int
    app: CallerApp
    run_id: str
    signal_id: str
    at_ns: int


@dataclass(frozen=True, slots=True)
class RepeatInvoked:
    """`app.repeat` of the `Maybe*` answer of the call `repeats_op`, before the call."""

    op_id: int
    caller: int
    app: CallerApp
    repeats_op: int
    at_ns: int


@dataclass(frozen=True, slots=True)
class CallAccepted:
    """The call's write committed. `run_id` is the run that the answer names; for a signal, the run that took it."""

    op_id: int
    answer: AcceptedAnswer
    run_id: str
    at_ns: int


@dataclass(frozen=True, slots=True)
class CallRefused:
    """The call wrote nothing and will write nothing. `reason_code` is the engine's code of the reason."""

    op_id: int
    answer: RefusedAnswer
    reason_code: str
    at_ns: int


@dataclass(frozen=True, slots=True)
class CallUnknown:
    """The call's write may have committed. `run_id` is the run that it has if it committed; for a signal, its target."""

    op_id: int
    answer: UnknownAnswer
    reason_code: str
    run_id: str
    at_ns: int


@dataclass(frozen=True, slots=True)
class RunSeenOpen:
    """An observer's `wait` with no wait found the run open. `started_ns` is when the read began, `at_ns` when it
    answered: the read saw the run at some moment between the two."""

    op_id: int
    observer: int
    run_id: str
    started_ns: int
    at_ns: int


@dataclass(frozen=True, slots=True)
class RunSeenEnded:
    """An observer's `wait` with no wait found the run ended: its end word, answer variant and reason code, as the
    engine's `wait` read of the history form gives them (`WaitOutcome`)."""

    op_id: int
    observer: int
    run_id: str
    end: str
    outcome_class: str
    reason_code: str | None
    started_ns: int
    at_ns: int


@dataclass(frozen=True, slots=True)
class RunSeenMissing:
    """An observer's `wait` found no run with this id; `reason_code` says which absence."""

    op_id: int
    observer: int
    run_id: str
    reason_code: str
    started_ns: int
    at_ns: int


@dataclass(frozen=True, slots=True)
class SightingFailed:
    """An observer's `wait` gave no answer about the run (a transient error); `reason_code` says why."""

    op_id: int
    observer: int
    run_id: str
    reason_code: str
    started_ns: int
    at_ns: int


@dataclass(frozen=True, slots=True)
class FlowResult:
    """The value of a completed flow run of a long run: the keys of its completed steps and the signal ids it took, in
    the order it took them."""

    run_id: str
    label: str
    steps_completed: tuple[str, ...]
    signals_consumed: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class TaskRunNamed:
    """The task of a task run, as the engine's `state` read names it: every task run of the database has one."""

    run_id: str
    task_name: str


@dataclass(frozen=True, slots=True)
class FaultFired:
    """A fault of the injector that acted, with the proof that it acted. `target` names the worker or the callers."""

    fault_id: int
    kind: FaultKind
    target: str
    started_ns: int
    ended_ns: int
    proof: str


@dataclass(frozen=True, slots=True)
class FaultNotFired:
    """A fault of the injector that found nothing to act on; `cause` says what was missing."""

    fault_id: int
    kind: FaultKind
    target: str
    at_ns: int
    cause: str


@dataclass(frozen=True, slots=True)
class WorkerStarted:
    """A worker process of a long run, once the engine listed it as live."""

    name: str
    pid: int
    worker_id: str
    at_ns: int


@dataclass(frozen=True, slots=True)
class WorkerKilled:
    """A worker process that a fault killed, and its exit code."""

    name: str
    pid: int
    fault_id: int
    exit_code: int
    at_ns: int


@dataclass(frozen=True, slots=True)
class WorkerExited:
    """A worker process that ended by itself (a self-stop, exit code 5) or at the end of the run, and its exit code."""

    name: str
    pid: int
    exit_code: int
    at_ns: int


@dataclass(frozen=True, slots=True)
class WorkerLeftChildren:
    """A worker process whose child processes still ran after it ended (the check of `scenarios.harness.Workers.close`,
    which then ended them)."""

    name: str
    pids: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class TaskPolicy:
    """The retry policy of a task of the program: its most attempts and the end codes that it retries. A task that never
    retries has one attempt and no code."""

    task_name: str
    max_attempts: int
    retried_codes: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class HistoryClosed:
    """The last record of a complete long-run history. A history without it is incomplete, and the checker refuses it."""

    calls: int
    faults_fired: int
    runs_bound: RunsBound
    at_ns: int


CALL_DETAILS: Final = (
    ClientCall, RunStarted, StepRecorded, SignalAccepted, SignalConsumed, CommandApplied, EndRequested, VersionMoved,
    TaskRunSent, RunForm, StepRead, SendInvoked, StartInvoked, SignalInvoked, RepeatInvoked,
)
ANSWER_DETAILS: Final = (
    ClientAnswer, DuplicateDropped, VersionMoveRefused, WaitOutcome, StateOutcome, CallAccepted, CallRefused, CallUnknown,
    RunSeenOpen, RunSeenEnded, RunSeenMissing, SightingFailed, FlowResult, TaskRunNamed,
)
ATTEMPT_DETAILS: Final = (BodyStart, AttemptFact)
END_DETAILS: Final = (
    HistoryRunEnd, WakeUpEnd, SignalNotConsumedAtEnd, ChildStepKeptRunning, RunQuarantined, StateChanged,
    EndHookNotStarted,
)
EFFECT_DETAILS: Final = (EffectApplied, EffectRepeat, EffectRefusal, EffectFence)
LONG_RUN_DETAILS: Final = (
    SendInvoked, StartInvoked, SignalInvoked, RepeatInvoked, CallAccepted, CallRefused, CallUnknown, RunSeenOpen,
    RunSeenEnded, RunSeenMissing, SightingFailed, FlowResult, TaskRunNamed, FaultFired, FaultNotFired, WorkerStarted,
    WorkerKilled, WorkerExited, WorkerLeftChildren, TaskPolicy, HistoryClosed,
)
"""The details that only a long run writes."""
SETTING_DETAILS: Final = (
    FaultFired, FaultNotFired, WorkerStarted, WorkerKilled, WorkerExited, WorkerLeftChildren, TaskPolicy, HistoryClosed,
)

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
    | SendInvoked
    | StartInvoked
    | SignalInvoked
    | RepeatInvoked
)
type AnswerDetail = (
    ClientAnswer | DuplicateDropped | VersionMoveRefused | WaitOutcome | StateOutcome | CallAccepted | CallRefused
    | CallUnknown | RunSeenOpen | RunSeenEnded | RunSeenMissing | SightingFailed | FlowResult | TaskRunNamed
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
type SettingDetail = (
    FaultFired | FaultNotFired | WorkerStarted | WorkerKilled | WorkerExited | WorkerLeftChildren | TaskPolicy | HistoryClosed
)
type Detail = CallDetail | AnswerDetail | AttemptDetail | EndDetail | EffectDetail | SettingDetail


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


@dataclass(frozen=True, slots=True)
class Setting:
    scenario: str
    source: Source
    source_order: int
    detail: SettingDetail


type Record = Call | Answer | Attempt | End | Effect | Setting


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
        EffectRefusal, EffectFence, SendInvoked, StartInvoked, SignalInvoked, RepeatInvoked, CallAccepted,
        CallRefused, CallUnknown, RunSeenOpen, RunSeenEnded, RunSeenMissing, SightingFailed, FlowResult, TaskRunNamed,
        FaultFired, FaultNotFired, WorkerStarted, WorkerKilled, WorkerExited, WorkerLeftChildren, TaskPolicy,
        HistoryClosed,
    )
}


def _json_value(value: RawValue) -> RawValue:
    """A field value as JSON: an enum member as its value, a tuple as a list."""
    match value:
        case Enum():
            return value.value
        case tuple():
            # SAFETY: a tuple field of a detail holds texts or whole numbers (`_field_kinds`); each item is a JSON scalar.
            return [_json_value(item) for item in typing.cast('tuple[RawValue, ...]', value)]
        case _:
            return value


def _detail_fields(detail: Detail) -> RawRecord:
    return {'type': type(detail).__name__, **{key: _json_value(value) for key, value in asdict(detail).items()}}


@dataclass(frozen=True, slots=True)
class TupleOf:
    """A field that holds a tuple of items of one scalar type."""

    item: type[str] | type[int]


@functools.cache
def _field_kinds(cls: type[Detail]) -> dict[str, type[Enum] | TupleOf | None]:
    """For each field of `cls`: the enum it holds, the item type of a tuple, or None for a JSON scalar."""
    kinds: dict[str, type[Enum] | TupleOf | None] = {}
    for name, hint in typing.get_type_hints(cls).items():
        if isinstance(hint, type) and issubclass(hint, Enum):
            kinds[name] = hint
        elif typing.get_origin(hint) is tuple:
            item = typing.get_args(hint)[0]
            assert item in (str, int), (cls, name, hint)
            kinds[name] = TupleOf(item)
        else:
            assert hint in (str, int, float, bool) or isinstance(hint, types.UnionType), (cls, name, hint)
            kinds[name] = None
    return kinds


def _field_value(cls: type[Detail], name: str, raw: RawValue) -> RawValue:
    """The field value of a detail from its JSON value; raises ValueError on a value its field does not take."""
    kind = _field_kinds(cls)[name]
    match kind:
        case None:
            return raw
        case TupleOf(item=item):
            if not is_raw_list(raw) or not all(isinstance(value, item) and not isinstance(value, bool) for value in raw):
                raise ValueError(f'{cls.__name__}.{name}: expected a list of {item.__name__}, got {raw!r}')
            return tuple(raw)
        case _:
            return kind(raw)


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
        case Setting(detail=detail):
            kind = 'setting'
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
    if not is_raw_record(raw):
        raise ValueError(f'the detail is not an object: {raw!r}')
    name = raw.get('type')
    if not isinstance(name, str) or name not in DETAIL_TYPES:
        raise ValueError(f'unknown detail type: {name!r}')
    cls = DETAIL_TYPES[name]
    # SAFETY: the names are checked against the fields of `cls` below; the values of a history file have no static type.
    values: dict[str, Any] = {key: value for key, value in raw.items() if key != 'type'}
    expected = {field.name for field in fields(cls)}
    if set(values) != expected:
        raise ValueError(f'{name}: fields {sorted(values)} do not match {sorted(expected)}')
    # SAFETY: the names are the fields of `cls`, checked above; each value has the form its field takes (`_field_value`).
    converted: dict[str, Any] = {key: _field_value(cls, key, value) for key, value in values.items()}
    return cls(**converted)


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
        case 'setting':
            if not isinstance(detail, SETTING_DETAILS):
                raise ValueError(f'{type(detail).__name__} is not a setting detail')
            return Setting(scenario, source_enum, order, detail)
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
