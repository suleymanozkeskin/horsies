"""The reference model of the generated programs (design 2.3, 2.4).

`expect(case, choices)` computes what must happen for a case. It is a plain interpreter over whole time windows.

Independence: this module imports nothing from `horsies` and nothing from `scenarios/`. It is written from the promises
(`R/promises-planned.md`, `R/promises-released.md`, `R/e2e/catalog.md`), never from `core/src`. Each rule cites its
promise id. A point that no promise decides is an open question: the model then reports a choice (the checker reads the
engine's pick and the model follows it) or, where a single rule had to be assumed, lists the question id in
`Expectation.assumptions`.

Time: window w starts when the clock jumps to the window start. Outside events are sent first, in case order. Then the
window settles: all fast work (attempts, wake-ups, child starts) finishes inside the window. A timer of k units made in
window w fires in window w + k. Fast retries never cross a window; a retry delay of one unit crosses exactly one.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from itertools import combinations
from typing import Final, Literal, TypeAlias

from tests.e2e.generated.bounds import MAX_WINDOWS
from tests.e2e.generated.case import (
    AllOf,
    AnyOf,
    ArrivalMember,
    Case,
    ChildNode,
    Durable,
    Graph,
    Join,
    JoinNode,
    OnFail,
    OnFailContinue,
    OnFailReturnErr,
    OnFailReturnOutcome,
    OutcomeOf,
    PendingMember,
    QuorumOf,
    ReturnErr,
    ReturnOk,
    Run,
    RunChild,
    RunStep,
    ScriptDeclaredError,
    ScriptOk,
    ScriptRaises,
    SendSignal,
    SignalWaitNode,
    Sleep,
    SleepNode,
    StartChild,
    StartStep,
    StartStepList,
    StepKindName,
    StopSteps,
    TaskNode,
    ValueOf,
    WaitAll,
    WaitAllList,
    WaitFirst,
    Work,
)
from tests.e2e.generated.palette_spec import DATABASE_TASKS, RETRY_SPECS, SIGNAL_BUFFER_LIMITS

JsonObject: TypeAlias = 'dict[str, object]'

# --- Views: how a step, a child or a node ended, as the reader sees it ------------------------------------------

LOSS_CODE: Final[str] = 'ATTEMPT_LOST_WITH_WORKER'  # catalog name of the end of a lost attempt (D05: `WORKER_CRASHED`)
RAISE_CODE: Final[str] = 'UNHANDLED_EXCEPTION'  # D35
SIGNAL_TIMEOUT_CODE: Final[str] = 'SIGNAL_WAIT_TIMED_OUT'  # G03
TIME_REACHED: Final[str] = 'TIME_REACHED'  # the winner text of a wait that ended by its `until`


@dataclass(frozen=True, slots=True)
class ViewCompleted:
    """The step, child or node completed."""


@dataclass(frozen=True, slots=True)
class ViewDeclared:
    """It ended with a declared error."""

    code: str


@dataclass(frozen=True, slots=True)
class ViewSystem:
    """It ended with a system failure code (a raise, a lost attempt, a signal-wait timeout)."""

    code: str


@dataclass(frozen=True, slots=True)
class ViewEndJoinNotMet:
    """A graph ended because its end join did not hold (G11 changed, O-R3)."""


@dataclass(frozen=True, slots=True)
class ViewOutcomeReturned:
    """A durable body returned a not-completed outcome (`FAILED_OUTCOME_RETURNED`); `cause` is that outcome."""

    cause: View


@dataclass(frozen=True, slots=True)
class ViewCancelled:
    """It was cancelled: `parent_ended` (the run that made it ended) or `stopped` (a `StopSteps`)."""

    cause: Literal['parent_ended', 'stopped']


@dataclass(frozen=True, slots=True)
class ViewSkipped:
    """A graph node was skipped (G2)."""


@dataclass(frozen=True, slots=True)
class ViewNotEnded:
    """A bound outcome of a node that had not ended when the reader started (`NodeNotEnded`)."""


View: TypeAlias = (
    ViewCompleted
    | ViewDeclared
    | ViewSystem
    | ViewEndJoinNotMet
    | ViewOutcomeReturned
    | ViewCancelled
    | ViewSkipped
    | ViewNotEnded
)


def view_json(view: View) -> JsonObject:
    """The JSON form of a view. The interpreter of the palette writes the same form."""
    match view:
        case ViewCompleted():
            return {'class': 'completed'}
        case ViewDeclared(code=code):
            return {'class': 'declared_error', 'code': code}
        case ViewSystem(code=code):
            return {'class': 'system_failure', 'code': code}
        case ViewEndJoinNotMet():
            return {'class': 'end_join_not_met'}
        case ViewOutcomeReturned(cause=cause):
            return {'class': 'outcome_returned', 'cause': view_json(cause)}
        case ViewCancelled(cause=cause):
            return {'class': 'cancelled', 'cause': cause}
        case ViewSkipped():
            return {'class': 'skipped'}
        case ViewNotEnded():
            return {'class': 'node_not_ended'}


# --- Run ends ---------------------------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class EndCompleted:
    """The run completed with `value` (JSON form)."""

    value: object


@dataclass(frozen=True, slots=True)
class EndFailed:
    """The run failed: a declared error, `EndJoinNotMet` or an outcome returned."""

    view: View


@dataclass(frozen=True, slots=True)
class EndCancelled:
    """The run was cancelled because the run that made it ended."""


RunEnd: TypeAlias = EndCompleted | EndFailed | EndCancelled


def end_view(end: RunEnd) -> View:
    """How the maker of a run reads the run's end (compose_end: the end reaches the parent typed)."""
    match end:
        case EndCompleted():
            return ViewCompleted()
        case EndFailed(view=view):
            return view
        case EndCancelled():
            return ViewCancelled('parent_ended')


def end_json(end: RunEnd) -> JsonObject:
    """The JSON form of a run end."""
    match end:
        case EndCompleted(value=value):
            return {'end': 'COMPLETED', 'value': value}
        case EndFailed(view=view):
            return {'end': 'FAILED', 'view': view_json(view)}
        case EndCancelled():
            return {'end': 'CANCELLED', 'cause': 'parent_ended'}


# --- Choices and what the model reports -------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Choices:
    """Facts that the checker reads from the engine run, where the promises allow more than one result.

    - `lost_attempts[path]`: the attempt numbers of the work at `path` that ended with a lost worker (a fault).
    - `picks[key]`: the option the engine took at a pick point (the keys are in `Expectation.choice_points`).
    - `ended_sets[key]`: the node ids that had ended when a node behind an any-of or quorum join started.
    """

    lost_attempts: Mapping[str, frozenset[int]] = field(default_factory=lambda: {})
    picks: Mapping[str, str] = field(default_factory=lambda: {})
    ended_sets: Mapping[str, frozenset[str]] = field(default_factory=lambda: {})


NO_CHOICES: Final[Choices] = Choices()


@dataclass(frozen=True, slots=True)
class PickChoice:
    """A point where the engine may pick one of `allowed`. `defaulted`: no pick was given; the first sorted option is used."""

    key: str
    allowed: frozenset[str]
    taken: str
    defaulted: bool


@dataclass(frozen=True, slots=True)
class EndedSetChoice:
    """Which members of an any-of or quorum join had ended when the node started (design 2.4).

    Allowed: every set `S` with `mandatory <= S <= mandatory | optional` in which at least `k` members of `counting`
    are present. `counting` holds the members that satisfy the join when they have ended.
    """

    key: str
    mandatory: frozenset[str]
    optional: frozenset[str]
    counting: frozenset[str]
    k: int
    taken: frozenset[str]
    defaulted: bool

    def allows(self, candidate: frozenset[str]) -> bool:
        """True when `candidate` is an allowed set."""
        if not self.mandatory <= candidate <= self.mandatory | self.optional:
            return False
        return len(candidate & self.counting) >= self.k


ChoicePoint: TypeAlias = PickChoice | EndedSetChoice


@dataclass(frozen=True, slots=True)
class ChoiceRefused:
    """The given choices do not fit the rules. `subject` names the key or path; `cause` says why."""

    subject: str
    cause: str


EffectExpectation = Literal['required', 'possible', 'absent']
DeliveryOutcome = Literal['delivered', 'buffered', 'duplicate', 'buffer_full', 'run_ended', 'not_sent']


@dataclass(frozen=True, slots=True)
class RunExpectation:
    """What must hold for one run. `possible`: a cancel in the window the run started may have stopped it first."""

    path: str
    form: Literal['durable', 'graph']
    started_window: int
    end: RunEnd
    end_window: int
    possible: bool
    wake_causes: int


@dataclass(frozen=True, slots=True)
class WorkExpectation:
    """What must hold for one task run. `effect_key` is `(kind, path)` of the ledger effect."""

    path: str
    effect_key: tuple[str, str]
    view: View
    attempts_min: int
    attempts_max: int
    effect: EffectExpectation


@dataclass(frozen=True, slots=True)
class SignalFact:
    """The outcome of one outside signal event. `consumed_by` is the label or node that took it."""

    event_index: int
    outcome: DeliveryOutcome
    consumed_by: str | None


@dataclass(frozen=True, slots=True)
class Expectation:
    """The model's result for one case."""

    runs: Mapping[str, RunExpectation]
    works: Mapping[str, WorkExpectation]
    signals: Mapping[str, tuple[SignalFact, ...]]
    left_buffered: Mapping[str, tuple[int, ...]]
    node_inputs: Mapping[str, tuple[View | object, ...]]
    choice_points: tuple[ChoicePoint, ...]
    assumptions: frozenset[str]
    open_runs: frozenset[str]

    def effects_required(self) -> frozenset[tuple[str, str]]:
        """The ledger effects that must exist."""
        return frozenset(w.effect_key for w in self.works.values() if w.effect == 'required')

    def effects_possible(self) -> frozenset[tuple[str, str]]:
        """The ledger effects that may exist (required ones included)."""
        return frozenset(w.effect_key for w in self.works.values() if w.effect != 'absent')


ModelResult: TypeAlias = Expectation | ChoiceRefused

# Open questions the model met (ids are used in the report).
Q_ALLOF_SKIP_TIMING: Final[str] = 'Q-ALLOF-SKIP-TIMING'
Q_LOSER_HANDLE: Final[str] = 'Q-WAIT-LOSER-CANCELLED-AT-RETURN'
Q_CANCEL_CODE: Final[str] = 'Q-CANCEL-BY-PARENT-END-CODE'
Q_DEDUP_REFUSED: Final[str] = 'Q-DEDUP-AFTER-REFUSED-SEND'
Q_MATCH_KEY: Final[str] = 'Q-MATCH-KEY-EXACT-EQUALITY'
Q_LIST_LIMIT: Final[str] = 'Q-LIST-LIMIT-CHANGES-NO-OUTCOME'
Q_TIE_BUFFER: Final[str] = 'Q-SIGNAL-LOSES-TIE-TO-TIMER-IS-BUFFERED'
Q_SLOW_RETRY_ON: Final[str] = 'Q-SLOW-TASK-RETRY-ON-DECLARED'
Q_GEN_ASK_LIMIT: Final[str] = 'Q-GENASK-BUFFER-LIMIT'


class ModelRefusal(Exception):
    """Internal: a choice does not fit. Caught in `expect` and returned as `ChoiceRefused`."""

    def __init__(self, subject: str, cause: str) -> None:
        super().__init__(f'{subject}: {cause}')
        self.subject = subject
        self.cause = cause


# --- Internal state of one simulation ---------------------------------------------------------------------------


@dataclass(slots=True)
class _Attempt:
    number: int
    window: int
    result: Literal['ok', 'declared', 'raises', 'lost']
    code: str | None


@dataclass(slots=True)
class _Step:
    """One task run, simulated at its start: its attempts and natural end are known then (D05, retry policy)."""

    work: Work
    kind: StepKindName
    start: int
    attempts: list[_Attempt]
    natural_view: View
    end_window: int
    owner: _Run
    view: View = field(default_factory=ViewCompleted)
    uncertain_from: int | None = None
    possible: bool = False


@dataclass(slots=True)
class _Handle:
    kind: Literal['step', 'list', 'child']
    steps: list[_Step]
    child: _Run | None
    keep_running: bool
    consumed: bool = False
    stopped: bool = False
    used_in_wait: bool = False

    def end_window(self) -> int | None:
        match self.kind:
            case 'step' | 'list':
                return max(s.end_window for s in self.steps)
            case 'child':
                assert self.child is not None
                return self.child.end_window


@dataclass(slots=True)
class _Consumer:
    """An open wait for one (signal, match key). `delivered` holds the event index taken at the window start."""

    signal: str
    key: str | None
    label: str
    opened_at: int
    group: int
    delivered_event: int | None = None


@dataclass(slots=True)
class _Buffered:
    event_index: int
    payload: str
    key: str | None


@dataclass(slots=True)
class _WaitBlock:
    """A `WaitFirst` that is open."""

    stmt: WaitFirst
    opened_at: int
    consumers: dict[str, _Consumer]
    entry: dict[str, object]
    group: int


@dataclass(slots=True)
class _SleepBlock:
    until: int


@dataclass(slots=True)
class _HandlesBlock:
    handles: list[_Handle]
    after: Literal['run_step', 'run_child', 'wait_all', 'wait_all_list']
    on_fail: OnFail | None
    entry: dict[str, object]


_Block: TypeAlias = _WaitBlock | _SleepBlock | _HandlesBlock


@dataclass(slots=True)
class _Node:
    spec_index: int
    state: Literal['waiting', 'running', 'done']
    view: View = field(default_factory=ViewSkipped)
    value: object = None
    has_value: bool = False
    ready_window: int | None = None
    end_window: int | None = None
    step: _Step | None = None
    child: _Run | None = None
    consumer: _Consumer | None = None
    snapshot_key: str | None = None


@dataclass(slots=True)
class _Run:
    spec: Run
    parent: _Run | None
    start: int
    keep_running: bool
    end: RunEnd | None = None
    end_window: int | None = None
    possible: bool = False
    wakes: int = 1
    # durable state
    pc: int = 0
    block: _Block | None = None
    handles: dict[str, _Handle] = field(default_factory=lambda: {})
    entries: list[dict[str, object]] = field(default_factory=lambda: [])
    # graph state
    nodes: dict[str, _Node] = field(default_factory=lambda: {})
    # signals
    buffer: dict[str, list[_Buffered]] = field(default_factory=lambda: {})
    dedup_seen: set[tuple[str, str]] = field(default_factory=lambda: set())
    refused_dedup: set[tuple[str, str]] = field(default_factory=lambda: set())
    consumers: list[_Consumer] = field(default_factory=lambda: [])
    delivered_groups: set[int] = field(default_factory=lambda: set())
    children_started: list[_Run] = field(default_factory=lambda: [])
    steps: list[_Step] = field(default_factory=lambda: [])

    @property
    def path(self) -> str:
        return self.spec.path


@dataclass(slots=True)
class _Fact:
    event_index: int
    outcome: DeliveryOutcome
    consumed_by: str | None = None


@dataclass(slots=True)
class _CancelStep:
    step: _Step
    cause: Literal['parent_ended', 'stopped']
    entry: dict[str, object] | None
    slot: int


@dataclass(slots=True)
class _CancelRun:
    run: _Run


@dataclass(slots=True)
class _Snapshot:
    run: _Run
    node_id: str
    window: int


@dataclass(slots=True)
class _NodeInput:
    run_path: str
    node_id: str
    ended: frozenset[str] | None  # None: every dependency had ended


def _simulate_step(work: Work, kind: StepKindName, start: int, lost: frozenset[int], owner: _Run) -> _Step:
    """The attempts of one task run: its retry policy, its script and the attempts that a fault took (D05, D07, O08).

    Attempt n runs `script[min(n, len) - 1]`. A failed attempt is retried when its trigger is in the policy's `retry_on`
    and attempts are left; the next attempt starts `delay_units` windows later. A raise is not a declared error: no
    palette task retries it.
    """
    spec = RETRY_SPECS[work.palette_task]
    if kind == 'database' and work.palette_task not in DATABASE_TASKS:
        raise ModelRefusal(work.path, f'a database step cannot call {work.palette_task}')
    if kind == 'database' and lost:
        raise ModelRefusal(work.path, 'a database step has no lost attempt: its transaction rolls back (O11)')
    attempts: list[_Attempt] = []
    window = start
    for number in range(1, spec.max_attempts + 1):
        attempt = _attempt(work, number, window, lost)
        attempts.append(attempt)
        retry = number < spec.max_attempts and _trigger(attempt) in spec.retry_on
        if not retry:
            break
        window += spec.delay_units
    extra = lost - {a.number for a in attempts}
    if extra:
        raise ModelRefusal(work.path, f'lost attempts {sorted(extra)} were never run: only {len(attempts)} attempts ran')
    last = attempts[-1]
    return _Step(work, kind, start, attempts, _view_of(last), last.window, owner, _view_of(last))


def _attempt(work: Work, number: int, window: int, lost: frozenset[int]) -> _Attempt:
    if number in lost:
        return _Attempt(number, window, 'lost', None)
    behaviour = work.script[min(number, len(work.script)) - 1]
    match behaviour:
        case ScriptOk():
            return _Attempt(number, window, 'ok', None)
        case ScriptDeclaredError(code=code):
            return _Attempt(number, window, 'declared', code)
        case ScriptRaises():
            return _Attempt(number, window, 'raises', None)


def _trigger(attempt: _Attempt) -> Literal['DECLARED', 'LOSS'] | None:
    match attempt.result:
        case 'declared':
            return 'DECLARED'
        case 'lost':
            return 'LOSS'
        case 'ok' | 'raises':
            return None


def _view_of(attempt: _Attempt) -> View:
    match attempt.result:
        case 'ok':
            return ViewCompleted()
        case 'declared':
            assert attempt.code is not None
            return ViewDeclared(attempt.code)
        case 'raises':
            return ViewSystem(RAISE_CODE)
        case 'lost':
            return ViewSystem(LOSS_CODE)


def _is_descendant(run: _Run, ancestor: _Run) -> bool:
    current = run.parent
    while current is not None:
        if current is ancestor:
            return True
        current = current.parent
    return False


class _World:
    """One simulation of a case, window by window."""

    def __init__(self, case: Case, choices: Choices) -> None:
        self.case = case
        self.choices = choices
        self.runs: list[_Run] = []
        self.by_path: dict[str, _Run] = {}
        self.window = 0
        self.choice_points: list[ChoicePoint] = []
        self.assumptions: set[str] = set()
        self.facts: dict[int, _Fact] = {}
        self.cancel_queue: list[_CancelStep | _CancelRun] = []
        self.snapshots: list[_Snapshot] = []
        self.node_inputs: list[_NodeInput] = []
        self.next_group = 0

    # --- picks -----------------------------------------------------------------------------------------------

    def pick(self, key: str, allowed: frozenset[str]) -> str:
        """The option the engine took at `key`, or the first sorted option when none was given."""
        given = self.choices.picks.get(key)
        if given is None:
            taken, defaulted = sorted(allowed)[0], len(allowed) > 1
        elif given in allowed:
            taken, defaulted = given, False
        else:
            raise ModelRefusal(key, f'pick {given!r} is not in the allowed set {sorted(allowed)}')
        if len(allowed) > 1:
            self.choice_points.append(PickChoice(key, allowed, taken, defaulted))
        return taken

    # --- run starts ------------------------------------------------------------------------------------------

    def start_run(self, spec: Run, parent: _Run | None, keep_running: bool) -> _Run:
        run = _Run(spec, parent, self.window, keep_running)
        self.runs.append(run)
        self.by_path[spec.path] = run
        if parent is not None:
            parent.children_started.append(run)
        if isinstance(spec, Graph):
            run.nodes = {n.id: _Node(i, 'waiting') for i, n in enumerate(spec.nodes)}
        return run

    def start_step(self, run: _Run, work: Work, kind: StepKindName) -> _Step:
        if work.palette_task == 'gen_task_slow':
            self.assumptions.add(Q_SLOW_RETRY_ON)
        lost = self.choices.lost_attempts.get(work.path, frozenset())
        step = _simulate_step(work, kind, self.window, lost, run)
        run.steps.append(step)
        return step

    # --- the window loop -------------------------------------------------------------------------------------

    def simulate(self) -> None:
        self.start_run(self.case.program, None, False)
        last_event = max((e.window for e in self.case.events), default=0)
        for window in range(MAX_WINDOWS):
            self.window = window
            self.apply_events(window)
            self.settle()
            self.finish_window(window)
            if window >= last_event and all(r.end is not None for r in self.runs):
                break

    def settle(self) -> None:
        while True:
            progressed = False
            for run in list(self.runs):
                if run.end is None:
                    progressed = self.advance(run) or progressed
            if progressed:
                continue
            if self.resolve_waits():
                continue
            return

    def advance(self, run: _Run) -> bool:
        match run.spec:
            case Durable():
                return self.advance_durable(run, run.spec)
            case Graph():
                return self.advance_graph(run, run.spec)

    # --- events and signals ----------------------------------------------------------------------------------

    def apply_events(self, window: int) -> None:
        for index, event in enumerate(self.case.events):
            if event.window == window:
                self.apply_event(index, event.kind)

    def apply_event(self, index: int, kind: SendSignal) -> None:
        run = self.by_path.get(kind.path)
        fact = _Fact(index, 'not_sent')
        self.facts[index] = fact
        if run is None:
            return
        if run.end is not None:
            fact.outcome = 'run_ended'
            return
        if kind.signal == 'GenAsk':
            self.assumptions.add(Q_GEN_ASK_LIMIT)
        scope = (kind.signal, kind.dedup_key) if kind.dedup_key is not None else None
        if scope is not None and scope in run.dedup_seen:
            fact.outcome = 'duplicate'
            return
        if scope is not None and scope in run.refused_dedup:
            self.assumptions.add(Q_DEDUP_REFUSED)
        consumer = self.open_consumer(run, kind)
        if consumer is not None:
            consumer.delivered_event = index
            run.delivered_groups.add(consumer.group)
            fact.outcome = 'delivered'
            fact.consumed_by = consumer.label
            if scope is not None:
                run.dedup_seen.add(scope)
            return
        self.buffer_event(run, index, kind, fact, scope)

    def open_consumer(self, run: _Run, kind: SendSignal) -> _Consumer | None:
        for consumer in run.consumers:
            if consumer.signal != kind.signal or consumer.group in run.delivered_groups:
                continue
            if consumer.opened_at >= self.window:
                continue
            if consumer.key == kind.match_key:
                return consumer
            self.assumptions.add(Q_MATCH_KEY)
        return None

    def buffer_event(
        self, run: _Run, index: int, kind: SendSignal, fact: _Fact, scope: tuple[str, str] | None
    ) -> None:
        queue = run.buffer.setdefault(kind.signal, [])
        if len(queue) >= SIGNAL_BUFFER_LIMITS[kind.signal]:
            fact.outcome = 'buffer_full'
            if scope is not None:
                run.refused_dedup.add(scope)
            return
        queue.append(_Buffered(index, kind.payload, kind.match_key))
        fact.outcome = 'buffered'
        if scope is not None:
            run.dedup_seen.add(scope)

    def take_buffered(self, run: _Run, signal: str, key: str | None) -> _Buffered | None:
        queue = run.buffer.get(signal, [])
        for position, item in enumerate(queue):
            if item.key == key:
                return queue.pop(position)
        return None

    def peek_buffered(self, run: _Run, signal: str, key: str | None) -> _Buffered | None:
        for item in run.buffer.get(signal, []):
            if item.key == key:
                return item
        return None

    def event_payload(self, index: int) -> str:
        return self.case.events[index].kind.payload

    # --- durable runs ----------------------------------------------------------------------------------------

    def advance_durable(self, run: _Run, spec: Durable) -> bool:
        progressed = False
        while run.end is None:
            block = run.block
            match block:
                case _WaitBlock():
                    return progressed
                case _SleepBlock(until=until):
                    if self.window < until:
                        return progressed
                    run.block = None
                    run.pc += 1
                    run.wakes += 1
                case _HandlesBlock():
                    if not self.handles_ready(block.handles):
                        return progressed
                    self.resume_handles(run, block)
                case None:
                    if run.pc >= len(spec.body):
                        self.finish_durable(run, spec)
                    else:
                        self.execute(run, spec.body[run.pc], spec)
            progressed = True
        return progressed

    def handles_ready(self, handles: list[_Handle]) -> bool:
        return all((end := h.end_window()) is not None and end <= self.window for h in handles)

    def finish_durable(self, run: _Run, spec: Durable) -> None:
        match spec.ending:
            case ReturnOk():
                self.finish(run, EndCompleted(None))
            case ReturnErr(code=code):
                self.finish(run, EndFailed(ViewDeclared(code)))

    def finish(self, run: _Run, end: RunEnd) -> None:
        """Ends `run` in this window. Its open handles are cancelled at the window's end (D16, D18, R32)."""
        run.end = end
        run.end_window = self.window
        run.block = None
        run.consumers = []
        for handle in run.handles.values():
            if handle.consumed or handle.stopped:
                continue
            if handle.used_in_wait:
                self.assumptions.add(Q_LOSER_HANDLE)
            self.queue_handle_cancel(handle, 'parent_ended', respect_keep=True)

    def queue_handle_cancel(self, handle: _Handle, cause: Literal['parent_ended', 'stopped'], respect_keep: bool) -> None:
        match handle.kind:
            case 'step' | 'list':
                for step in handle.steps:
                    self.cancel_queue.append(_CancelStep(step, cause, None, 0))
            case 'child':
                assert handle.child is not None
                if not (respect_keep and handle.keep_running):
                    self.cancel_queue.append(_CancelRun(handle.child))

    def handle_view(self, handle: _Handle) -> View:
        match handle.kind:
            case 'step':
                return handle.steps[0].view
            case 'child':
                assert handle.child is not None and handle.child.end is not None
                return end_view(handle.child.end)
            case 'list':
                raise AssertionError('a list handle has one view per member')

    def execute(self, run: _Run, stmt: object, spec: Durable) -> None:
        index = run.pc
        entry: dict[str, object] = {'i': index}
        match stmt:
            case RunStep(kind=kind, work=work, on_fail=on_fail):
                step = self.start_step(run, work, kind)
                entry['s'] = 'run_step'
                run.block = _HandlesBlock([_Handle('step', [step], None, False)], 'run_step', on_fail, entry)
            case StartStep(label=label, work=work):
                run.handles[label] = _Handle('step', [self.start_step(run, work, 'queued')], None, False)
                run.pc += 1
            case StartStepList(label=label, works=works, limit=limit):
                if limit == 'per_creating_run':
                    self.assumptions.add(Q_LIST_LIMIT)
                steps = [self.start_step(run, w, 'queued') for w in works]
                run.handles[label] = _Handle('list', steps, None, False)
                run.pc += 1
            case RunChild(child=child, on_fail=on_fail):
                made = self.start_run(child, run, False)
                entry['s'] = 'run_child'
                run.block = _HandlesBlock([_Handle('child', [], made, False)], 'run_child', on_fail, entry)
            case StartChild(label=label, child=child, at_parent_end=at_parent_end):
                made = self.start_run(child, run, at_parent_end == 'KEEP_RUNNING')
                run.handles[label] = _Handle('child', [], made, at_parent_end == 'KEEP_RUNNING')
                run.pc += 1
            case WaitFirst():
                self.open_wait(run, stmt, entry)
            case WaitAll(labels=labels):
                entry['s'] = 'wait_all'
                run.block = _HandlesBlock([run.handles[label] for label in labels], 'wait_all', None, entry)
            case WaitAllList(label=label):
                entry['s'] = 'wait_all_list'
                run.block = _HandlesBlock([run.handles[label]], 'wait_all_list', None, entry)
            case StopSteps(labels=labels):
                self.stop_steps(run, labels, entry)
                run.pc += 1
            case Sleep(units=units):
                entry['s'] = 'sleep'
                run.entries.append(entry)
                run.block = _SleepBlock(self.window + units)
            case _:
                raise AssertionError(f'unknown statement {stmt!r} in {spec.path}')

    def resume_handles(self, run: _Run, block: _HandlesBlock) -> None:
        run.block = None
        run.pc += 1
        run.wakes += 1
        for handle in block.handles:
            handle.consumed = True
        entry = block.entry
        match block.after:
            case 'run_step' | 'run_child':
                view = self.handle_view(block.handles[0])
                entry['view'] = view_json(view)
                run.entries.append(entry)
                if block.on_fail is not None and not isinstance(view, ViewCompleted):
                    self.apply_on_fail(run, block.on_fail, view)
            case 'wait_all':
                entry['views'] = [view_json(self.handle_view(h)) for h in block.handles]
                run.entries.append(entry)
            case 'wait_all_list':
                entry['views'] = [view_json(s.view) for s in block.handles[0].steps]
                run.entries.append(entry)

    def apply_on_fail(self, run: _Run, on_fail: OnFail, view: View) -> None:
        match on_fail:
            case OnFailContinue():
                return
            case OnFailReturnErr(code=code):
                self.finish(run, EndFailed(ViewDeclared(code)))
            case OnFailReturnOutcome():
                self.finish(run, EndFailed(ViewOutcomeReturned(view)))

    def stop_steps(self, run: _Run, labels: tuple[str, ...], entry: dict[str, object]) -> None:
        """Cancel open steps. A step that ended in an earlier window is read as it ended; a step that ends in this window
        may or may not be stopped first (a pick point); a later one is stopped."""
        entry['s'] = 'stop'
        views: list[object] = []
        for slot, label in enumerate(labels):
            handle = run.handles[label]
            handle.stopped = True
            step = handle.steps[0]
            views.append(view_json(step.view))
            if step.end_window >= self.window:
                self.cancel_queue.append(_CancelStep(step, 'stopped', entry, slot))
        entry['views'] = views
        run.entries.append(entry)

    # --- WaitFirst -------------------------------------------------------------------------------------------

    def open_wait(self, run: _Run, stmt: WaitFirst, entry: dict[str, object]) -> None:
        self.next_group += 1
        consumers: dict[str, _Consumer] = {}
        for member in stmt.members:
            match member:
                case PendingMember(label=label):
                    run.handles[label].used_in_wait = True
                case ArrivalMember(label=label, signal=signal, match_key=key):
                    consumer = _Consumer(signal, key, label, self.window, self.next_group)
                    consumers[label] = consumer
                    run.consumers.append(consumer)
        entry['s'] = 'wait_first'
        run.block = _WaitBlock(stmt, self.window, consumers, entry, self.next_group)

    def wait_allowed(self, run: _Run, block: _WaitBlock) -> frozenset[str]:
        """Members that can answer the wait now: every member ready by the end of this window (design 2.4)."""
        w = self.window
        due = w >= block.opened_at + block.stmt.until
        delivered = [c.label for c in block.consumers.values() if c.delivered_event is not None]
        if delivered:
            first: frozenset[str] = frozenset(delivered[:1])
            return first | frozenset({TIME_REACHED}) if due else first
        ready: set[str] = set()
        for member in block.stmt.members:
            match member:
                case PendingMember(label=label):
                    end = run.handles[label].end_window()
                    if end is not None and end <= w:
                        ready.add(label)
                case ArrivalMember(label=label, signal=signal, match_key=key):
                    if self.peek_buffered(run, signal, key) is not None:
                        ready.add(label)
        if due:
            ready.add(TIME_REACHED)
        return frozenset(ready)

    def resolve_waits(self) -> bool:
        """Resolves the waits that are ready, deepest run first, so that every member has reached its end of window."""
        candidates: list[tuple[_Run, frozenset[str]]] = []
        for run in self.runs:
            if run.end is None and isinstance(run.block, _WaitBlock):
                allowed = self.wait_allowed(run, run.block)
                if allowed:
                    candidates.append((run, allowed))
        graph_nodes = self.signal_node_candidates()
        runs_waiting = [c[0] for c in candidates] + [r for r, _, _ in graph_nodes]
        resolved = False
        for run, allowed in candidates:
            if any(_is_descendant(other, run) for other in runs_waiting):
                continue
            self.resolve_wait(run, allowed)
            resolved = True
        for run, node_id, allowed in graph_nodes:
            if any(_is_descendant(other, run) for other in runs_waiting):
                continue
            self.resolve_signal_node(run, node_id, allowed)
            resolved = True
        return resolved

    def resolve_wait(self, run: _Run, allowed: frozenset[str]) -> None:
        block = run.block
        assert isinstance(block, _WaitBlock)
        key = f'wait_first:{run.path}:{run.pc}'
        winner = self.pick(key, allowed) if len(allowed) > 1 else next(iter(allowed))
        entry = block.entry
        entry['winner'] = winner
        delivered = [c for c in block.consumers.values() if c.delivered_event is not None]
        match winner:
            case 'TIME_REACHED':
                for consumer in delivered:
                    self.demote_delivery(run, consumer)
            case label if label in block.consumers:
                consumer = block.consumers[label]
                entry['signal'] = consumer.signal
                if consumer.delivered_event is not None:
                    entry['payload'] = self.event_payload(consumer.delivered_event)
                else:
                    taken = self.take_buffered(run, consumer.signal, consumer.key)
                    assert taken is not None
                    entry['payload'] = taken.payload
                    self.facts[taken.event_index].consumed_by = label
            case label:
                handle = run.handles[label]
                handle.consumed = True
                entry['view'] = view_json(self.handle_view(handle))
        run.consumers = [c for c in run.consumers if c.group != block.group]
        run.entries.append(entry)
        run.block = None
        run.pc += 1
        run.wakes += 1

    def demote_delivery(self, run: _Run, consumer: _Consumer) -> None:
        """A timer that fires first turns a delivered signal into a buffered one (open question)."""
        assert consumer.delivered_event is not None
        self.assumptions.add(Q_TIE_BUFFER)
        index = consumer.delivered_event
        fact = self.facts[index]
        kind = self.case.events[index].kind
        fact.consumed_by = None
        queue = run.buffer.setdefault(kind.signal, [])
        if len(queue) >= SIGNAL_BUFFER_LIMITS[kind.signal]:
            fact.outcome = 'buffer_full'
        else:
            fact.outcome = 'buffered'
            queue.append(_Buffered(index, kind.payload, kind.match_key))

    # --- graph runs ------------------------------------------------------------------------------------------

    def join_status(self, run: _Run, join: Join) -> Literal['satisfied', 'impossible', 'pending']:
        """Whether `join` holds over the nodes that have ended (G1, G2: a plain member must complete, an `.ended` member
        only has to end; a join that can no longer hold skips its node)."""
        satisfied = failed = pending = 0
        for ref in join.refs:
            node = run.nodes[ref.node]
            if node.state != 'done':
                pending += 1
            elif ref.ended or isinstance(node.view, ViewCompleted):
                satisfied += 1
            else:
                failed += 1
        total = len(join.refs)
        match join:
            case AllOf():
                need = total
            case AnyOf():
                need = 1
            case QuorumOf(k=k):
                need = k
        if satisfied >= need:
            return 'satisfied'
        if failed > total - need:
            if pending > 0:
                self.assumptions.add(Q_ALLOF_SKIP_TIMING)
            return 'impossible'
        return 'pending'

    def advance_graph(self, run: _Run, spec: Graph) -> bool:
        progressed = False
        for node in spec.nodes:
            state = run.nodes[node.id]
            match state.state:
                case 'waiting':
                    progressed = self.try_start_node(run, node, state) or progressed
                case 'running':
                    progressed = self.try_finish_node(run, node, state) or progressed
                case 'done':
                    pass
        if run.end is None and all(n.state == 'done' for n in run.nodes.values()):
            match self.join_status(run, spec.end.completes_when):
                case 'satisfied':
                    self.finish(run, EndCompleted(None))
                case 'impossible' | 'pending':
                    self.finish(run, EndFailed(ViewEndJoinNotMet()))
            progressed = True
        return progressed

    def try_start_node(self, run: _Run, node: object, state: _Node) -> bool:
        w = self.window
        join = node.join if isinstance(node, JoinNode) else getattr(node, 'waits_for')
        if join is not None:
            match self.join_status(run, join):
                case 'pending':
                    return False
                case 'impossible':
                    state.state = 'done'
                    state.view = ViewSkipped()
                    state.end_window = w
                    return True
                case 'satisfied':
                    pass
        state.ready_window = w
        match node:
            case TaskNode():
                self.start_task_node(run, node, state)
            case ChildNode(child=child):
                state.child = self.start_run(child, run, False)
                state.state = 'running'
            case SignalWaitNode():
                self.start_signal_node(run, node, state)
            case SleepNode(units=units):
                state.end_window = w + units
                state.state = 'running'
            case JoinNode():
                state.state = 'done'
                state.view = ViewCompleted()
                state.end_window = w
            case _:
                raise AssertionError(f'unknown node {node!r}')
        return True

    def start_task_node(self, run: _Run, node: TaskNode, state: _Node) -> None:
        step = self.start_step(run, node.work, 'queued')
        state.step = step
        state.view = step.view
        state.end_window = step.end_window
        state.state = 'done' if step.end_window <= self.window else 'running'
        has_outcome = any(isinstance(b, OutcomeOf) for b in node.bind)
        if has_outcome and isinstance(node.waits_for, (AnyOf, QuorumOf)):
            self.snapshots.append(_Snapshot(run, node.id, self.window))
        elif node.bind:
            self.node_inputs.append(_NodeInput(run.path, node.id, None))

    def start_signal_node(self, run: _Run, node: SignalWaitNode, state: _Node) -> None:
        taken = self.take_buffered(run, node.signal, node.match_key)
        if taken is not None:
            self.facts[taken.event_index].consumed_by = node.id
            state.state = 'done'
            state.view = ViewCompleted()
            state.value = taken.payload
            state.has_value = True
            state.end_window = self.window
            return
        self.next_group += 1
        consumer = _Consumer(node.signal, node.match_key, node.id, self.window, self.next_group)
        run.consumers.append(consumer)
        state.consumer = consumer
        state.state = 'running'

    def try_finish_node(self, run: _Run, node: object, state: _Node) -> bool:
        w = self.window
        match node:
            case TaskNode() | SleepNode():
                assert state.end_window is not None
                if state.end_window > w:
                    return False
                state.state = 'done'
                state.view = state.view if isinstance(node, TaskNode) else ViewCompleted()
                return True
            case ChildNode():
                child = state.child
                assert child is not None
                if child.end is None:
                    return False
                state.state = 'done'
                state.end_window = child.end_window
                state.view = end_view(child.end)
                return True
            case _:
                return False

    def signal_node_candidates(self) -> list[tuple[_Run, str, frozenset[str]]]:
        found: list[tuple[_Run, str, frozenset[str]]] = []
        for run in self.runs:
            if run.end is not None or not isinstance(run.spec, Graph):
                continue
            for node in run.spec.nodes:
                state = run.nodes[node.id]
                if not isinstance(node, SignalWaitNode) or state.state != 'running' or state.consumer is None:
                    continue
                consumer = state.consumer
                due = self.window >= consumer.opened_at + node.until
                delivered = consumer.delivered_event is not None
                options: set[str] = {'signal'} if delivered else set()
                if due:
                    options.add('timeout')
                if options:
                    found.append((run, node.id, frozenset(options)))
        return found

    def resolve_signal_node(self, run: _Run, node_id: str, allowed: frozenset[str]) -> None:
        state = run.nodes[node_id]
        consumer = state.consumer
        assert consumer is not None
        taken = self.pick(f'signal_wait:{run.path}.{node_id}', allowed) if len(allowed) > 1 else next(iter(allowed))
        state.state = 'done'
        state.end_window = self.window
        run.consumers = [c for c in run.consumers if c is not consumer]
        match taken:
            case 'signal':
                assert consumer.delivered_event is not None
                state.view = ViewCompleted()
                state.value = self.event_payload(consumer.delivered_event)
                state.has_value = True
            case _:
                state.view = ViewSystem(SIGNAL_TIMEOUT_CODE)
                if consumer.delivered_event is not None:
                    self.demote_delivery(run, consumer)

    # --- the end of a window ---------------------------------------------------------------------------------

    def finish_window(self, window: int) -> None:
        while self.cancel_queue:
            item = self.cancel_queue.pop(0)
            match item:
                case _CancelStep():
                    self.cancel_step(item, window)
                case _CancelRun(run=run):
                    self.cancel_run(run, window)
        for snapshot in self.snapshots:
            self.record_snapshot(snapshot, window)
        self.snapshots = []

    def cancel_step(self, item: _CancelStep, window: int) -> None:
        """A cancel at the end of `window`. A step that ended earlier is untouched; one that ends in this window may have
        run before the cancel (a pick point); a later one is stopped."""
        step = item.step
        if step.end_window < window or isinstance(step.view, ViewCancelled):
            return
        if step.end_window == window:
            taken = self.pick(f'cancel_race:{step.work.path}', frozenset({'natural', 'cancelled'}))
            if taken == 'natural':
                return
        step.uncertain_from = window if step.uncertain_from is None else min(step.uncertain_from, window)
        step.view = ViewCancelled(item.cause)
        if item.entry is not None:
            views = item.entry['views']
            assert isinstance(views, list)
            views[item.slot] = view_json(step.view)

    def cancel_run(self, run: _Run, window: int) -> None:
        if isinstance(run.end, EndCancelled):
            return
        if run.end is not None:
            assert run.end_window is not None
            if run.end_window < window:
                return
            taken = self.pick(f'cancel_race:{run.path}', frozenset({'natural', 'cancelled'}))
            if taken == 'natural':
                return
        self.assumptions.add(Q_CANCEL_CODE)
        run.end = EndCancelled()
        run.end_window = window
        run.block = None
        run.consumers = []
        if run.start == window:
            run.possible = True
        for step in run.steps:
            if step.start == window:
                step.possible = True
            self.cancel_queue.append(_CancelStep(step, 'parent_ended', None, 0))
        for child in run.children_started:
            if child.keep_running:
                self.mark_possible(child, window)
            else:
                self.cancel_queue.append(_CancelRun(child))

    def mark_possible(self, run: _Run, window: int) -> None:
        if run.start == window:
            run.possible = True
        for step in run.steps:
            if step.start == window:
                step.possible = True
        for child in run.children_started:
            self.mark_possible(child, window)

    def record_snapshot(self, snapshot: _Snapshot, window: int) -> None:
        run = snapshot.run
        assert isinstance(run.spec, Graph)
        node = next(n for n in run.spec.nodes if n.id == snapshot.node_id)
        assert isinstance(node, TaskNode) and node.waits_for is not None
        join = node.waits_for
        mandatory: set[str] = set()
        optional: set[str] = set()
        counting: set[str] = set()
        for ref in join.refs:
            state = run.nodes[ref.node]
            if state.state != 'done' or state.end_window is None:
                continue
            (mandatory if state.end_window < snapshot.window else optional).add(ref.node)
            if ref.ended or isinstance(state.view, ViewCompleted):
                counting.add(ref.node)
        match join:
            case QuorumOf(k=k):
                need = k
            case _:
                need = 1
        key = f'ended_set:{run.path}:{node.id}'
        full = frozenset(mandatory | optional)
        given = self.choices.ended_sets.get(key)
        sets = [
            frozenset(mandatory | set(extra))
            for size in range(len(optional) + 1)
            for extra in combinations(sorted(optional), size)
            if len((mandatory | set(extra)) & counting) >= need
        ]
        assert full in sets, f'{key}: the join was not satisfied by the nodes that had ended'
        choice = EndedSetChoice(
            key, frozenset(mandatory), frozenset(optional), frozenset(counting), need, given if given is not None else full,
            given is None and len(sets) > 1,
        )
        if given is not None and not choice.allows(given):
            raise ModelRefusal(key, f'ended set {sorted(given)} is not allowed by {sorted(mandatory)} + {sorted(optional)}')
        if len(sets) > 1:
            self.choice_points.append(choice)
        self.node_inputs.append(_NodeInput(run.path, node.id, choice.taken))

    # --- the result ------------------------------------------------------------------------------------------

    def run_value(self, run: _Run) -> object:
        spec = run.spec
        match spec:
            case Durable():
                return {'path': spec.path, 'entries': sorted(run.entries, key=lambda e: int(str(e['i'])))}
            case Graph(end=end):
                node = next(n for n in spec.nodes if n.id == end.output)
                return self.node_value(run, node)

    def node_value(self, run: _Run, node: object) -> object:
        state = run.nodes[getattr(node, 'id')]
        match node:
            case TaskNode(work=work):
                return {'path': work.path}
            case ChildNode():
                assert state.child is not None
                return self.run_value(state.child)
            case SignalWaitNode():
                return state.value
            case _:
                raise AssertionError('a node without a value was bound or is the output')

    def build(self) -> Expectation:
        runs: dict[str, RunExpectation] = {}
        works: dict[str, WorkExpectation] = {}
        open_runs: set[str] = set()
        for run in self.runs:
            if run.end is None or run.end_window is None:
                open_runs.add(run.path)
                continue
            end = run.end
            if isinstance(end, EndCompleted):
                end = EndCompleted(self.run_value(run))
            wakes = run.wakes if isinstance(run.spec, Durable) else 1 + 2 * len(run.nodes)
            form: Literal['durable', 'graph'] = 'durable' if isinstance(run.spec, Durable) else 'graph'
            runs[run.path] = RunExpectation(run.path, form, run.start, end, run.end_window, run.possible, wakes)
            for step in run.steps:
                works[step.work.path] = self.work_expectation(step)
        self.check_lost_attempts_used(works)
        return Expectation(
            runs=runs,
            works=works,
            signals=self.signal_facts(),
            left_buffered=self.left_buffered(),
            node_inputs=self.node_input_views(),
            choice_points=tuple(self.choice_points),
            assumptions=frozenset(self.assumptions),
            open_runs=frozenset(open_runs),
        )

    def check_lost_attempts_used(self, works: dict[str, WorkExpectation]) -> None:
        for path in self.choices.lost_attempts:
            if path not in works and self.choices.lost_attempts[path]:
                raise ModelRefusal(path, 'lost attempts were given for a task run that the model did not start')

    def work_expectation(self, step: _Step) -> WorkExpectation:
        natural_ok = isinstance(step.natural_view, ViewCompleted)
        total = len(step.attempts)
        cancel = step.uncertain_from
        if cancel is None:
            effect: EffectExpectation = 'required' if natural_ok else 'absent'
            low = high = total
        else:
            before = sum(1 for a in step.attempts if a.window < cancel)
            upto = sum(1 for a in step.attempts if a.window <= cancel)
            low, high = before, upto
            if not natural_ok or step.end_window > cancel:
                effect = 'absent'
            else:
                effect = 'required' if step.end_window < cancel else 'possible'
        if step.possible:
            low = 0
            effect = 'possible' if effect == 'required' else effect
        return WorkExpectation(
            step.work.path, (step.kind, step.work.path), step.view, low, high, effect
        )

    def signal_facts(self) -> dict[str, tuple[SignalFact, ...]]:
        found: dict[str, list[SignalFact]] = {}
        for index in sorted(self.facts):
            fact = self.facts[index]
            path = self.case.events[index].kind.path
            found.setdefault(path, []).append(SignalFact(index, fact.outcome, fact.consumed_by))
        return {path: tuple(facts) for path, facts in found.items()}

    def left_buffered(self) -> dict[str, tuple[int, ...]]:
        found: dict[str, tuple[int, ...]] = {}
        for run in self.runs:
            left = sorted(item.event_index for queue in run.buffer.values() for item in queue)
            if left:
                found[run.path] = tuple(left)
        return found

    def node_input_views(self) -> dict[str, tuple[View | object, ...]]:
        found: dict[str, tuple[View | object, ...]] = {}
        for recorded in self.node_inputs:
            run = self.by_path[recorded.run_path]
            assert isinstance(run.spec, Graph)
            node = next(n for n in run.spec.nodes if n.id == recorded.node_id)
            assert isinstance(node, TaskNode)
            views: list[object] = []
            for bound in node.bind:
                match bound:
                    case ValueOf(node=target):
                        target_node = next(n for n in run.spec.nodes if n.id == target)
                        views.append({'bound': 'value', 'node': target, 'value': self.node_value(run, target_node)})
                    case OutcomeOf(node=target):
                        ended = recorded.ended is None or target in recorded.ended
                        view = run.nodes[target].view if ended else ViewNotEnded()
                        views.append({'bound': 'outcome', 'node': target, 'view': view_json(view)})
            found[f'{recorded.run_path}.{recorded.node_id}'] = tuple(views)
        return found


def expect(case: Case, choices: Choices = NO_CHOICES) -> ModelResult:
    """What must happen for `case`, following the engine's picks in `choices`. Returns `ChoiceRefused` when a given
    choice breaks a rule. The model never raises for a valid case; a defect in the model asserts."""
    world = _World(case, choices)
    try:
        world.simulate()
        return world.build()
    except ModelRefusal as refusal:
        return ChoiceRefused(refusal.subject, refusal.cause)
