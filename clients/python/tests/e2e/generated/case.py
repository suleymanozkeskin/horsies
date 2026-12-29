"""The case text of a generated program: frozen types and canonical JSON (design 1.1).

A case is data. The seed makes the first text; shrinking edits the text. The text is canonical JSON: sorted keys, no
floats, ASCII only. Every variant carries its type name under the key `t`.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import types
import typing
from dataclasses import dataclass
from typing import Final, Literal, TypeAlias, Union, get_args, get_origin, get_type_hints

JsonValue: TypeAlias = Union[str, int, bool, None, list['JsonValue'], dict[str, 'JsonValue']]

Mode = Literal['isolated', 'shared_async', 'shared_thread', 'mixed']
Runtime = Literal['test_runtime', 'live']
PaletteTaskName = Literal[
    'gen_task_none',
    'gen_task_declared',
    'gen_task_loss',
    'gen_task_exponential',
    'gen_task_slow',
    'gen_task_fanout',
    'gen_task_refuse',
    'gen_task_wait',
    'gen_db_step',
    'gen_db_step_retry',
    'gen_hook_task',
]
StepKindName = Literal['queued', 'inline', 'database']
NodeQueue = Literal['of_the_task', 'not_in_definitions']
SignalNameText = Literal['GenNote', 'GenTight', 'GenAsk']
ListLimit = Literal['per_creating_run', 'none']
AtParentEnd = Literal['CANCEL', 'KEEP_RUNNING']
RunningStepsName = Literal['LET_RUNNING_STEPS_FINISH', 'STOP_RUNNING_STEPS']
KeepName = Literal['forever', 'long']
ReadKindName = Literal['now', 'new_id', 'origin', 'root_origin', 'segment_steps_left', 'patch_applies']
"""The context reads that the model cannot give an answer for. Their answer must be the same on every execution of the body
at the same position (D29, DUR-16, DUR-18, DUR-25)."""

# --- Work and its script ---------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ScriptOk:
    """The attempt returns its value."""


@dataclass(frozen=True, slots=True)
class ScriptDeclaredError:
    """The attempt returns the declared error `code`."""

    code: str


@dataclass(frozen=True, slots=True)
class ScriptRaises:
    """The attempt raises an exception."""


Behaviour: TypeAlias = ScriptOk | ScriptDeclaredError | ScriptRaises


@dataclass(frozen=True, slots=True)
class Work:
    """One task run. Attempt n runs `script[min(n, len(script)) - 1]`. `hook=True`: one task end hook starts when a step or
    graph node of this work ends (R18, R56)."""

    path: str
    palette_task: PaletteTaskName
    script: tuple[Behaviour, ...]
    hook: bool = False


# --- Durable statements ----------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class OnFailContinue:
    """The body goes on after a step or child that did not complete."""


@dataclass(frozen=True, slots=True)
class OnFailReturnErr:
    """The body returns the declared error `code` after a step or child that did not complete."""

    code: str


@dataclass(frozen=True, slots=True)
class OnFailReturnOutcome:
    """The body returns the not-completed outcome itself."""


OnFail: TypeAlias = OnFailContinue | OnFailReturnErr | OnFailReturnOutcome


@dataclass(frozen=True, slots=True)
class RunStep:
    """Start a step and wait for its end."""

    kind: StepKindName
    work: Work
    on_fail: OnFail


@dataclass(frozen=True, slots=True)
class StartStep:
    """Start a step; a later statement waits for it or stops it."""

    label: str
    work: Work


@dataclass(frozen=True, slots=True)
class StartStepList:
    """Start a list of steps; `WaitAllList` waits for all of them."""

    label: str
    works: tuple[Work, ...]
    limit: ListLimit


@dataclass(frozen=True, slots=True)
class RunChild:
    """Start a child run and wait for its end."""

    child: Run
    on_fail: OnFail


@dataclass(frozen=True, slots=True)
class StartChild:
    """Start a child run; a later statement may wait for it. `at_parent_end` says what the parent's end does to it."""

    label: str
    child: Run
    at_parent_end: AtParentEnd


@dataclass(frozen=True, slots=True)
class PendingMember:
    """A wait member: the end of the step or child that `label` names."""

    label: str


@dataclass(frozen=True, slots=True)
class ArrivalMember:
    """A wait member: the arrival of a signal. `label` names the arrival in the body's summary."""

    label: str
    signal: SignalNameText
    match_key: str | None


Member: TypeAlias = PendingMember | ArrivalMember


@dataclass(frozen=True, slots=True)
class WaitFirst:
    """Wait for the first member that is ready, or for `until` time units."""

    members: tuple[Member, ...]
    until: int


@dataclass(frozen=True, slots=True)
class WaitAll:
    """Wait for the end of every step or child that the labels name."""

    labels: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class WaitAllList:
    """Wait for the end of every member of the list that `label` names."""

    label: str


@dataclass(frozen=True, slots=True)
class StopSteps:
    """Cancel the open steps that the labels name."""

    labels: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class Sleep:
    """Wait `units` time units."""

    units: int


@dataclass(frozen=True, slots=True)
class Publish:
    """Publish `text` as the value `gen_published` of this run (DUR-15). Readers see the latest published value."""

    text: str


@dataclass(frozen=True, slots=True)
class Read:
    """Read the context value `kind`. The body records no answer in its summary: the answers of all executions are logged."""

    kind: ReadKindName


@dataclass(frozen=True, slots=True)
class Record:
    """Record `text` with `ctx.record` (DUR-16). The summary holds the answer, which is `text`."""

    text: str


@dataclass(frozen=True, slots=True)
class SendKey:
    """The key of a keyed send: `Once(text, keep=...)`. `forever` is `Once.forever`; `long` keeps the key past the last window
    (`KEY_KEEP_LONG_UNITS`). A key is used only in the body of one run."""

    text: str
    keep: KeepName


@dataclass(frozen=True, slots=True)
class Send:
    """Send a task run that this run does not wait for (`ctx.send`, or `ctx.send_keyed` with a key). The summary records the
    answer: `sent`, `replayed` (the key named the run of an equal earlier send; `work` equals that send's work),
    `key_conflict` (the key names a run made from another work) or `run_limit_full` (the task's limit refused it)."""

    work: Work
    key: SendKey | None


@dataclass(frozen=True, slots=True)
class StartRun:
    """Start a workflow run that this run does not wait for and does not own (`ctx.start`, or `ctx.start_keyed` with a key): a
    root of its own tree, so the end of this run does not reach it. The summary records the answer: `started`, `replayed` (the
    key named the run of an earlier, equal start; `child` equals that start's child), `key_conflict` (the key names a run made
    from another child). A key text names one send or one start."""

    child: Run
    key: SendKey | None


Stmt: TypeAlias = (
    RunStep
    | StartStep
    | StartStepList
    | RunChild
    | StartChild
    | WaitFirst
    | WaitAll
    | WaitAllList
    | StopSteps
    | Sleep
    | Publish
    | Read
    | Record
    | Send
    | StartRun
)


@dataclass(frozen=True, slots=True)
class ReturnOk:
    """The body ends by returning its summary."""


@dataclass(frozen=True, slots=True)
class ReturnErr:
    """The body ends by returning the declared error `code`."""

    code: str


@dataclass(frozen=True, slots=True)
class BodyRaises:
    """The body raises after its last statement. The engine blocks the run (D34, R39 `UNHANDLED_EXCEPTION`): it stays open, with
    no end, until an outside cancel closes it (R33). Only the root may end this way; the case holds one cancel of the root in a
    window after the body can have raised, and no signal to the root."""


FinalEnding: TypeAlias = ReturnOk | ReturnErr | BodyRaises


@dataclass(frozen=True, slots=True)
class NewSegment:
    """Return `ctx.new_segment(workflow, input)`: the segment is sealed and the run goes on at line 1 of the new segment with
    `body` and `ending`, at `version`."""

    version: Literal[1, 2]
    body: tuple[Stmt, ...]
    ending: FinalEnding


Ending: TypeAlias = ReturnOk | ReturnErr | BodyRaises | NewSegment


@dataclass(frozen=True, slots=True)
class Durable:
    """A durable run."""

    path: str
    version: Literal[1, 2]
    body: tuple[Stmt, ...]
    ending: Ending


# --- Graph -----------------------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Ref:
    """A join member. `ended=False`: the node must complete. `ended=True`: the node must be in an end state."""

    node: str
    ended: bool


@dataclass(frozen=True, slots=True)
class AllOf:
    refs: tuple[Ref, ...]


@dataclass(frozen=True, slots=True)
class AnyOf:
    refs: tuple[Ref, ...]


@dataclass(frozen=True, slots=True)
class QuorumOf:
    k: int
    refs: tuple[Ref, ...]


Join: TypeAlias = AllOf | AnyOf | QuorumOf


@dataclass(frozen=True, slots=True)
class ValueOf:
    """A bound input: the value of a node that the join requires to complete."""

    node: str


@dataclass(frozen=True, slots=True)
class OutcomeOf:
    """A bound input: the outcome of a node, or that it has not ended."""

    node: str


Bound: TypeAlias = ValueOf | OutcomeOf


OMITTED_WHEN_DEFAULT: Final = 'omitted_when_default'
"""Field metadata: the case text leaves the key out when the field holds its default, and never states the default."""


@dataclass(frozen=True, slots=True)
class TaskNode:
    id: str
    work: Work
    waits_for: Join | None
    bind: tuple[Bound, ...]
    queue: NodeQueue = dataclasses.field(default='of_the_task', metadata={OMITTED_WHEN_DEFAULT: True})
    """The queue that the node names. `of_the_task`: the node call names none. `not_in_definitions`: it names a queue that
    no task and no workflow of the definitions names (an invalid program only)."""


@dataclass(frozen=True, slots=True)
class ChildNode:
    id: str
    child: Run
    waits_for: Join | None


@dataclass(frozen=True, slots=True)
class SignalWaitNode:
    id: str
    signal: SignalNameText
    match_key: str | None
    until: int
    waits_for: Join | None


@dataclass(frozen=True, slots=True)
class SleepNode:
    id: str
    units: int
    waits_for: Join | None


@dataclass(frozen=True, slots=True)
class JoinNode:
    id: str
    join: Join


Node: TypeAlias = TaskNode | ChildNode | SignalWaitNode | SleepNode | JoinNode


@dataclass(frozen=True, slots=True)
class GraphEnd:
    """The graph completes with the value of `output` when `completes_when` holds after every node ended."""

    output: str
    completes_when: Join


@dataclass(frozen=True, slots=True)
class Graph:
    path: str
    nodes: tuple[Node, ...]
    end: GraphEnd


Run: TypeAlias = Durable | Graph

# --- Outside events and faults ---------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class SendSignal:
    """An outside signal to the run at `path`."""

    path: str
    signal: SignalNameText
    payload: str
    match_key: str | None
    dedup_key: str | None


@dataclass(frozen=True, slots=True)
class CancelRun:
    """An outside cancel of the run at `path` with the running-steps policy `running_steps` (R31). The run ends cancelled
    (`CANCELLED_BY_OPERATOR`); its open steps and `CANCEL` children end cancelled (R32). Its window holds no other event."""

    path: str
    running_steps: RunningStepsName


@dataclass(frozen=True, slots=True)
class PauseRun:
    """An outside pause of the durable run at `path` (R34, CMD-3). A run that already ended refuses it with RunAlreadyEnded;
    one already paused answers AlreadyInTargetState."""

    path: str


@dataclass(frozen=True, slots=True)
class ResumeRun:
    """An outside resume of the durable run at `path` (R34, CMD-4). A run that already ended refuses it with RunAlreadyEnded;
    one not paused answers AlreadyInTargetState."""

    path: str


@dataclass(frozen=True, slots=True)
class MoveToVersion:
    """An outside `move_to_version` of the durable run at `path` to `version`."""

    path: str
    version: Literal[1, 2]


@dataclass(frozen=True, slots=True)
class RepeatStart:
    """An outside repeat of the keyed start of the root run (`Case.root_start` is `KeyedStart`): the same key again. With the
    same input the engine answers with the run of the first start (`replayed`); with another input it answers `key_conflict`
    (the key names a run made from another request). A repeat starts no run. `path` is the path of the root."""

    path: str
    same_input: bool


EventKind: TypeAlias = SendSignal | CancelRun | PauseRun | ResumeRun | MoveToVersion | RepeatStart


@dataclass(frozen=True, slots=True)
class Event:
    """An outside event, sent at the start of `window` before the window settles."""

    window: int
    kind: EventKind


@dataclass(frozen=True, slots=True)
class Fault:
    """Arm the crash point `point` before engine step `step_index`."""

    step_index: int
    point: str


@dataclass(frozen=True, slots=True)
class PlainStart:
    """The root run is started with no key."""


@dataclass(frozen=True, slots=True)
class KeyedStart:
    """The root run is started with a key (`start_keyed`). `lose_first_reply`: the engine commits the start and loses the reply
    once; the library repeats the call inside the call (same key, same input), so the caller sees the run of the first copy."""

    lose_first_reply: bool


RootStart: TypeAlias = PlainStart | KeyedStart


@dataclass(frozen=True, slots=True)
class KeyedSendRoot:
    """A task run sent from outside the program tree with a key (a second root). `lose_first_reply`: the reply of the
    committed send is lost once; the library repeats the call inside the call, so the caller sees the run of the first copy."""

    work: Work
    key: SendKey
    lose_first_reply: bool


@dataclass(frozen=True, slots=True)
class Case:
    """One generated case. `seed` is 16 lowercase hex digits."""

    gen_version: int
    seed: str
    runtime: Runtime
    mode: Mode
    program: Run
    events: tuple[Event, ...]
    faults: tuple[Fault, ...]
    root_start: RootStart = PlainStart()
    root_send: KeyedSendRoot | None = None


# --- Canonical JSON --------------------------------------------------------------------------------------------


class CaseTextError(Exception):
    """A case text that does not fit the types. Subject and cause are in the message."""


def fields_of(value: object) -> tuple[tuple[str, object], ...]:  # SAFETY: the value is one of the case dataclasses of this module; each arm reads its declared fields.
    """The field name and value of one case dataclass, in its field order."""
    match value:
        case ScriptOk():
            return ()
        case ScriptDeclaredError(code=code):
            return (('code', code),)
        case ScriptRaises():
            return ()
        case Work(path=path, palette_task=palette_task, script=script, hook=hook):
            return (('path', path), ('palette_task', palette_task), ('script', script), ('hook', hook),)
        case OnFailContinue():
            return ()
        case OnFailReturnErr(code=code):
            return (('code', code),)
        case OnFailReturnOutcome():
            return ()
        case RunStep(kind=kind, work=work, on_fail=on_fail):
            return (('kind', kind), ('work', work), ('on_fail', on_fail),)
        case StartStep(label=label, work=work):
            return (('label', label), ('work', work),)
        case StartStepList(label=label, works=works, limit=limit):
            return (('label', label), ('works', works), ('limit', limit),)
        case RunChild(child=child, on_fail=on_fail):
            return (('child', child), ('on_fail', on_fail),)
        case StartChild(label=label, child=child, at_parent_end=at_parent_end):
            return (('label', label), ('child', child), ('at_parent_end', at_parent_end),)
        case PendingMember(label=label):
            return (('label', label),)
        case ArrivalMember(label=label, signal=signal, match_key=match_key):
            return (('label', label), ('signal', signal), ('match_key', match_key),)
        case WaitFirst(members=members, until=until):
            return (('members', members), ('until', until),)
        case WaitAll(labels=labels):
            return (('labels', labels),)
        case WaitAllList(label=label):
            return (('label', label),)
        case StopSteps(labels=labels):
            return (('labels', labels),)
        case Sleep(units=units):
            return (('units', units),)
        case Publish(text=text):
            return (('text', text),)
        case Read(kind=kind):
            return (('kind', kind),)
        case Record(text=text):
            return (('text', text),)
        case SendKey(text=text, keep=keep):
            return (('text', text), ('keep', keep),)
        case Send(work=work, key=key):
            return (('work', work), ('key', key),)
        case StartRun(child=child, key=key):
            return (('child', child), ('key', key),)
        case ReturnOk():
            return ()
        case ReturnErr(code=code):
            return (('code', code),)
        case BodyRaises():
            return ()
        case NewSegment(version=version, body=body, ending=ending):
            return (('version', version), ('body', body), ('ending', ending),)
        case Durable(path=path, version=version, body=body, ending=ending):
            return (('path', path), ('version', version), ('body', body), ('ending', ending),)
        case Ref(node=node, ended=ended):
            return (('node', node), ('ended', ended),)
        case AllOf(refs=refs):
            return (('refs', refs),)
        case AnyOf(refs=refs):
            return (('refs', refs),)
        case QuorumOf(k=k, refs=refs):
            return (('k', k), ('refs', refs),)
        case ValueOf(node=node):
            return (('node', node),)
        case OutcomeOf(node=node):
            return (('node', node),)
        case TaskNode(id=id, work=work, waits_for=waits_for, bind=bind, queue=queue):
            return (('id', id), ('work', work), ('waits_for', waits_for), ('bind', bind), ('queue', queue),)
        case ChildNode(id=id, child=child, waits_for=waits_for):
            return (('id', id), ('child', child), ('waits_for', waits_for),)
        case SignalWaitNode(id=id, signal=signal, match_key=match_key, until=until, waits_for=waits_for):
            return (('id', id), ('signal', signal), ('match_key', match_key), ('until', until), ('waits_for', waits_for),)
        case SleepNode(id=id, units=units, waits_for=waits_for):
            return (('id', id), ('units', units), ('waits_for', waits_for),)
        case JoinNode(id=id, join=join):
            return (('id', id), ('join', join),)
        case GraphEnd(output=output, completes_when=completes_when):
            return (('output', output), ('completes_when', completes_when),)
        case Graph(path=path, nodes=nodes, end=end):
            return (('path', path), ('nodes', nodes), ('end', end),)
        case SendSignal(path=path, signal=signal, payload=payload, match_key=match_key, dedup_key=dedup_key):
            return (('path', path), ('signal', signal), ('payload', payload), ('match_key', match_key), ('dedup_key', dedup_key),)
        case CancelRun(path=path, running_steps=running_steps):
            return (('path', path), ('running_steps', running_steps),)
        case PauseRun(path=path):
            return (('path', path),)
        case ResumeRun(path=path):
            return (('path', path),)
        case MoveToVersion(path=path, version=version):
            return (('path', path), ('version', version),)
        case RepeatStart(path=path, same_input=same_input):
            return (('path', path), ('same_input', same_input),)
        case Event(window=window, kind=kind):
            return (('window', window), ('kind', kind),)
        case Fault(step_index=step_index, point=point):
            return (('step_index', step_index), ('point', point),)
        case PlainStart():
            return ()
        case KeyedStart(lose_first_reply=lose_first_reply):
            return (('lose_first_reply', lose_first_reply),)
        case KeyedSendRoot(work=work, key=key, lose_first_reply=lose_first_reply):
            return (('work', work), ('key', key), ('lose_first_reply', lose_first_reply),)
        case Case(gen_version=gen_version, seed=seed, runtime=runtime, mode=mode, program=program, events=events, faults=faults, root_start=root_start, root_send=root_send):
            return (('gen_version', gen_version), ('seed', seed), ('runtime', runtime), ('mode', mode), ('program', program), ('events', events), ('faults', faults), ('root_start', root_start), ('root_send', root_send),)
        case _:
            raise AssertionError(f'not a case dataclass: {value!r}')


def encode_value(value: object) -> JsonValue:  # SAFETY: the value is a case value or JSON data of any type; the function checks its type before it reads it
    """Turns a case value into JSON data. Floats and unknown types are refused."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, tuple):
        items = typing.cast('tuple[object, ...]', value)  # SAFETY: the isinstance check above proves a tuple or a list; the members are case values or JSON data of any type
        return [encode_value(item) for item in items]
    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        out: dict[str, JsonValue] = {'t': type(value).__name__}
        omitted = _omitted_defaults(dataclasses.fields(value))
        for name, item in fields_of(value):
            if name in omitted and item == omitted[name]:
                continue
            out[name] = encode_value(item)
        return out
    raise CaseTextError(f'cannot encode a {type(value).__name__}: only int, str, bool, None, tuple and case types')


def _omitted_defaults(fields: tuple[dataclasses.Field[object], ...]) -> dict[str, object]:  # SAFETY: a field of a case dataclass holds a case value of any type; the caller only compares the default
    """The default of each field that the case text leaves out when the field holds it, by field name."""
    return {field.name: field.default for field in fields if field.metadata.get(OMITTED_WHEN_DEFAULT, False)}


def canonical_json(value: object) -> str:  # SAFETY: the value is a case value or JSON data of any type; the function checks its type before it reads it
    """The canonical text of a case value: sorted keys, no spaces, ASCII."""
    return json.dumps(encode_value(value), sort_keys=True, separators=(',', ':'), ensure_ascii=True)


def case_hash(case: Case) -> str:
    """First 16 hex digits of the SHA-256 of the canonical text. Pins a generator output."""
    return hashlib.sha256(canonical_json(case).encode('ascii')).hexdigest()[:16]


def _is_union(origin: object) -> bool:  # SAFETY: the value is a case value or JSON data of any type; the function checks its type before it reads it
    return origin is Union or origin is types.UnionType


def decode_value(hint: object, data: object, where: str) -> object:  # SAFETY: the value is a case value or JSON data of any type; the function checks its type before it reads it
    """Turns JSON data into the value of type `hint`. `where` names the place for the message."""
    origin = get_origin(hint)
    if hint is type(None):
        if data is not None:
            raise CaseTextError(f'{where}: expected null')
        return None
    if _is_union(origin):
        return _decode_union(get_args(hint), data, where)
    if origin is Literal:
        if data not in get_args(hint):
            raise CaseTextError(f'{where}: {data!r} is not one of {get_args(hint)}')
        return data
    if origin is tuple:
        if not isinstance(data, list):
            raise CaseTextError(f'{where}: expected a list')
        item_hint = get_args(hint)[0]
        items = typing.cast('list[object]', data)  # SAFETY: the isinstance check above proves a tuple or a list; the members are case values or JSON data of any type
        return tuple(decode_value(item_hint, item, f'{where}[{index}]') for index, item in enumerate(items))
    if hint is bool:
        if not isinstance(data, bool):
            raise CaseTextError(f'{where}: expected a boolean')
        return data
    if hint is int:
        if isinstance(data, bool) or not isinstance(data, int):
            raise CaseTextError(f'{where}: expected an integer')
        return data
    if hint is str:
        if not isinstance(data, str):
            raise CaseTextError(f'{where}: expected a string')
        return data
    if isinstance(hint, type) and dataclasses.is_dataclass(hint):
        return _decode_dataclass(hint, data, where)
    raise CaseTextError(f'{where}: no decoder for {hint!r}')


def _decode_union(options: tuple[object, ...], data: object, where: str) -> object:  # SAFETY: the value is a case value or JSON data of any type; the function checks its type before it reads it
    if data is None and type(None) in options:
        return None
    for plain in (str, int):
        if plain in options and type(data) is plain:
            return data
    if not isinstance(data, dict) or 't' not in data:
        raise CaseTextError(f'{where}: expected a tagged object')
    record = typing.cast('dict[str, object]', data)  # SAFETY: the isinstance check above proves a dict; the keys of a JSON object are text
    for option in options:
        if isinstance(option, type) and option.__name__ == record['t']:
            return _decode_dataclass(option, record, where)
    raise CaseTextError(f'{where}: type {record["t"]!r} is not one of {[getattr(o, "__name__", o) for o in options]}')


def _decode_dataclass(cls: type, data: object, where: str) -> object:  # SAFETY: the value is a case value or JSON data of any type; the function checks its type before it reads it
    if not isinstance(data, dict):
        raise CaseTextError(f'{where}: expected an object')
    record = typing.cast('dict[str, object]', data)  # SAFETY: the isinstance check above proves a dict; the keys of a JSON object are text
    if record.get('t') != cls.__name__:
        raise CaseTextError(f'{where}: expected type {cls.__name__}, found {record.get("t")!r}')
    hints = get_type_hints(cls, globalns=globals())
    fields = dataclasses.fields(cls)
    omitted = _omitted_defaults(fields)
    expected = {field.name for field in fields} | {'t'}
    if not expected - set(omitted) <= set(record) <= expected:
        raise CaseTextError(f'{where}: keys {sorted(record)} differ from {sorted(expected)}')
    values = {
        field.name: decode_value(hints[field.name], record[field.name], f'{where}.{field.name}')
        for field in fields
        if field.name in record
    }
    for name, default in omitted.items():
        if name in values and values[name] == default:
            raise CaseTextError(f'{where}.{name}: the text states the default {default!r}; the key is left out for it')
    return cls(**values)


def parse_case(text: str) -> Case:
    """Reads a canonical case text. Refuses floats, unknown types and missing keys."""
    try:
        data = json.loads(text, parse_float=_refuse_float)
    except json.JSONDecodeError as error:
        raise CaseTextError(f'case text is not JSON: {error}') from error
    case = decode_value(Case, data, 'case')
    assert isinstance(case, Case)
    return case


def _refuse_float(text: str) -> float:
    raise CaseTextError(f'a float ({text}) is not allowed in a case text')


SEED_DIGITS: Final[int] = 16


def seed_text(seed: int) -> str:
    """The text of a 64-bit seed: 16 lowercase hex digits."""
    if not 0 <= seed < 1 << 64:
        raise CaseTextError(f'seed {seed} is outside 64 bits')
    return f'{seed:0{SEED_DIGITS}x}'


def seed_value(text: str) -> int:
    """The 64-bit number of a seed text."""
    if len(text) != SEED_DIGITS or any(c not in '0123456789abcdef' for c in text):
        raise CaseTextError(f'seed {text!r} is not {SEED_DIGITS} lowercase hex digits')
    return int(text, 16)


def run_path(run: Run) -> str:
    """The path of a run."""
    return run.path
