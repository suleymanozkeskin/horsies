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

Inside one window the runs keep a finer order, because the graph ending (G4) depends on which node end comes first. A run is
at one moment: the end that woke it last (`_Run.moment`). What it starts begins there, and its own end is there.
A moment is a `Key`: window, pass, due order, rank. A pass is one run to idle at one clock reading: the first attempt of a
node runs in the pass in which the node was dispatched, a fast retry runs one pass later (the clock must move to make it
due), a retry after a delay of whole units runs in the pass of the attempt before it, a timer fires first in its window.
Inside a pass the claim order is the due time (C2). The due order gives it for work that became due in different ways: a
retry is due its delay after the attempt before it (R5), so it comes before everything that its own pass queues, and the
shorter delay comes first. The rank gives it for the rest: the order in which attempts were queued. A retry keeps the rank
of its task run, so retries of one delay run in the order of the attempts before them. Nodes that become ready in one
wake-up are queued in the order that the engine took (`Choices.start_ranks`; design decision "sibling start order is a
pick").
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from itertools import combinations
from typing import Final, Literal, NamedTuple, TypeAlias

from tests.e2e.generated.bounds import MAX_WINDOWS
from tests.e2e.generated.case import (
    AllOf,
    AnyOf,
    ArrivalMember,
    BodyRaises,
    CancelRun,
    Case,
    ChildNode,
    EventKind,
    Durable,
    Graph,
    Join,
    JoinNode,
    Node,
    OnFail,
    OnFailContinue,
    OnFailReturnErr,
    OnFailReturnOutcome,
    OutcomeOf,
    KeyedSendRoot,
    KeyedStart,
    MoveToVersion,
    NewSegment,
    PauseRun,
    PendingMember,
    QuorumOf,
    RepeatStart,
    ReturnErr,
    ReturnOk,
    ResumeRun,
    Run,
    RunChild,
    RunStep,
    ScriptDeclaredError,
    ScriptOk,
    ScriptRaises,
    SendSignal,
    SignalWaitNode,
    Publish,
    Read,
    Record,
    Send,
    SendKey,
    Ending,
    Stmt,
    Sleep,
    SleepNode,
    StartChild,
    StartRun,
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
from tests.e2e.generated.palette_spec import (
    CRASH_POINTS,
    DATABASE_TASKS,
    EXPONENTIAL_RETRY_SECONDS_MAXIMUM,
    LIMIT_OF_TASK,
    RETRY_SPECS,
    SIGNAL_BUFFER_LIMITS,
    fast_retry_seconds,
)

JsonObject: TypeAlias = 'dict[str, object]'  # SAFETY: a JSON object of the model forms: text keys, values of any JSON type

# --- Views: how a step, a child or a node ended, as the reader sees it ------------------------------------------

RAISE_CODE: Final[str] = 'UNHANDLED_EXCEPTION'  # D35
SIGNAL_TIMEOUT_CODE: Final[str] = 'SIGNAL_WAIT_TIMED_OUT'  # G03
TIME_REACHED: Final[str] = 'TIME_REACHED'  # the winner text of a wait that ended by its `until`

# --- Loss codes by the point where the process died -------------------------------------------------------------

LOST_WITH_WORKER: Final[str] = 'ATTEMPT_LOST_WITH_WORKER'
CRASHED_ITS_CHILD_PROCESS: Final[str] = 'ATTEMPT_CRASHED_ITS_CHILD_PROCESS'
LOST_WITH_SHARED_CHILD_PROCESS: Final[str] = 'ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS'
LOST_WHEN_REUSED_CHILD_PROCESS_DIED: Final[str] = 'ATTEMPT_LOST_WHEN_REUSED_CHILD_PROCESS_DIED'
"""The code of an attempt whose child process died in its body when the child had ended an occupant before (a reused child, one
occupant): the death is not blamed on the attempt (executor spec, unexpected death with one occupant). A fresh child gives
`ATTEMPT_CRASHED_ITS_CHILD_PROCESS`. The test runtime runs each attempt in a fresh child; a live worker reuses its children,
so only a live case may meet this code."""

WAKE_UP_LOSS_POINTS: Final[frozenset[str]] = frozenset(
    {'AFTER_WAKE_UP_BEGIN_COMMIT', 'BEFORE_WAKE_UP_SLICE_COMMIT', 'AFTER_FRONTIER_COMMIT'}
)
"""A fired fault at one of these points loses the wake-up, and with it the attempt of an inline step that ran in it; that
step's effect may stay without a completed attempt."""

CASE_MODES: Final[tuple[str, ...]] = ('isolated', 'shared_async', 'shared_thread', 'mixed')
"""The execution modes of a case (design 1.5)."""


def loss_code_of_crash_point(point: str, mode: str) -> str | None:
    """The end code of the attempt that the crash point `point` takes in a case of execution mode `mode`; `None` when the
    point takes no attempt (the allowance table of design 3.5 lists the points that take one).

    Promises R10 (the loss codes are separate codes) and catalog `CMP` crash entries (line 1218: isolated, the attempt of a
    dead child ends `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`; shared seats, the occupants of a dead child end
    `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS`). A process that dies before the end of its attempt is written
    (worker death, engine crash) ends the attempt `ATTEMPT_LOST_WITH_WORKER`.

    A child that dies in its body with ONE occupant (what the test runtime runs: one attempt per child) is blamed alone, in
    every mode: the core code `LostWithSharedChildProcess` needs two or more occupants. The code of a shared child with
    neighbours is therefore not a test-runtime fact; the live driver gives its own entry.
    """
    match point:
        case 'CHILD_PROCESS_DIES_IN_BODY':
            match mode:
                case 'isolated' | 'shared_async' | 'shared_thread' | 'mixed':
                    return CRASHED_ITS_CHILD_PROCESS
                case _:
                    raise AssertionError(f'unknown execution mode {mode!r}')
        case 'AFTER_BEGIN_COMMIT' | 'BEFORE_END_COMMIT':
            return LOST_WITH_WORKER
        case 'AFTER_WAKE_UP_BEGIN_COMMIT' | 'BEFORE_WAKE_UP_SLICE_COMMIT' | 'AFTER_FRONTIER_COMMIT':
            return LOST_WITH_WORKER  # an inline attempt lost with its wake-up
        case (
            'AFTER_SEND_COMMIT'
            | 'AFTER_CLAIM_COMMIT'
            | 'AFTER_END_COMMIT'
            | 'AFTER_WAKE_UP_CLAIM_COMMIT'
            | 'AFTER_WAKE_UP_SLICE_COMMIT'
            | 'AFTER_RUN_END_BEFORE_NOTICE'
            | 'AFTER_QUARANTINE_COMMIT'
            | 'BEFORE_DATABASE_STEP_COMMIT'
        ):
            return None
        case _:
            raise AssertionError(f'unknown crash point {point!r}')


def loss_codes_of_mode(mode: str, points: tuple[str, ...], runtime: str = 'test_runtime') -> frozenset[str]:
    """Every loss code that some crash point of `points` gives in `mode`. A live case also meets the code of a reused child
    when the point is the death of a child in its body, and, in a mode whose children are shared, the code of the occupants
    of a shared child that died (R10: `ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS` needs two or more occupants, which only live
    workers have)."""
    codes = {code for point in points if (code := loss_code_of_crash_point(point, mode)) is not None}
    if runtime == 'live' and 'CHILD_PROCESS_DIES_IN_BODY' in points:
        codes.add(LOST_WHEN_REUSED_CHILD_PROCESS_DIED)
        match mode:
            case 'isolated':
                pass
            case 'shared_async' | 'shared_thread' | 'mixed':
                codes.add(LOST_WITH_SHARED_CHILD_PROCESS)
            case _:
                raise AssertionError(f'unknown execution mode {mode!r}')
    return frozenset(codes)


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
    """It was cancelled: `parent_ended` (the run that made it ended), `stopped` (a `StopSteps`) or `operator` (an outside
    cancel: `CANCELLED_BY_OPERATOR`)."""

    cause: Literal['parent_ended', 'stopped', 'operator']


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
    """The run was cancelled: `parent_ended` (the run that made it ended) or `operator` (an outside cancel)."""

    cause: Literal['parent_ended', 'operator'] = 'parent_ended'


RunEnd: TypeAlias = EndCompleted | EndFailed | EndCancelled


def end_view(end: RunEnd) -> View:
    """How the maker of a run reads the run's end (compose_end: the end reaches the parent typed)."""
    match end:
        case EndCompleted():
            return ViewCompleted()
        case EndFailed(view=view):
            return view
        case EndCancelled(cause=cause):
            return ViewCancelled(cause)


def end_json(end: RunEnd) -> JsonObject:
    """The JSON form of a run end."""
    match end:
        case EndCompleted(value=value):
            return {'end': 'COMPLETED', 'value': value}
        case EndFailed(view=view):
            return {'end': 'FAILED', 'view': view_json(view)}
        case EndCancelled(cause=cause):
            return {'end': 'CANCELLED', 'cause': cause}


# --- Choices and what the model reports -------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class Choices:
    """Facts that the checker reads from the engine run, where the promises allow more than one result.

    - `lost_attempts[path][n]`: the end code of attempt `n` of the work at `path`, for each attempt that a fault took. The
      code must be one that a crash point gives in the case's mode (`loss_code_of_crash_point`).
    - `extra_database_starts[path][n]`: the number of extra body starts of attempt `n` of the database step at `path`.
      A fired `BEFORE_DATABASE_STEP_COMMIT` rolls the attempt back and runs its body again; the extra start advances the
      counted body start of every later attempt (the body selects its script entry by its counted start).
    - `picks[key]`: the option the engine took at a pick point (the keys are in `Expectation.choice_points`). The key
      `run_exists:<path>` says `exists` or `never_existed` for a run that the model lists as `possible`.
    - `ended_sets[key]`: the node ids that had ended when a node behind an any-of or quorum join started.
    - `start_ranks[path]`: the position of the first begin of the task run at `path` among all first begins of the case, in
      the order that the engine took (a begin whose body never ran, because a fault took the attempt, has a rank). Sibling
      task nodes are queued in this order; sibling child runs (graph child nodes, started children) begin in the order of
      the lowest rank inside each child. A task run or child run with no rank (nothing in it began) goes after the ranked
      ones, in creation order. No sort rule fills a missing rank: the order of siblings is the engine's pick.
    """

    lost_attempts: Mapping[str, Mapping[int, str]] = field(default_factory=lambda: {})
    extra_database_starts: Mapping[str, Mapping[int, int]] = field(default_factory=lambda: {})
    picks: Mapping[str, str] = field(default_factory=lambda: {})
    ended_sets: Mapping[str, frozenset[str]] = field(default_factory=lambda: {})
    start_ranks: Mapping[str, int] = field(default_factory=lambda: {})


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


@dataclass(frozen=True, slots=True)
class OrderChoice:
    """The order in which the nodes that became ready in one wake-up of a graph were queued (design decision: the start
    order of siblings is a pick). Any order of `members` is allowed. `taken` is the order that the model used;
    `defaulted`: no member had a rank, so node order was used."""

    key: str
    members: tuple[str, ...]
    taken: tuple[str, ...]
    defaulted: bool


ChoicePoint: TypeAlias = PickChoice | EndedSetChoice | OrderChoice


@dataclass(frozen=True, slots=True)
class ChoiceRefused:
    """The given choices do not fit the rules. `subject` names the key or path; `cause` says why."""

    subject: str
    cause: str


EffectExpectation = Literal['required', 'possible', 'absent']
StartAnswer = Literal['started', 'replayed', 'maybe_started']
SendAnswer = Literal['sent', 'replayed', 'maybe_started']
DeliveryOutcome = Literal[
    'delivered',
    'buffered',
    'duplicate',
    'conflict',
    'buffer_full',
    'run_ended',
    'run_ending',
    'not_sent',
    'applied',
    'already_in_target_state',
    'run_already_ended',
    'not_allowed_in_state',
    'replayed',
    'key_conflict',
    'maybe_started',
    'move_recorded',
    'version_not_registered',
    'version_move_changes_run_limit',
    'version_move_drops_buffered_signal',
]
"""What an outside event got. The first eight words are for a signal, the next four for a command (`CancelRun`), the last two for a
repeat of the keyed start of the root (`RepeatStart`: `replayed` is `Started` with `already_started` true and the run of the first
start, `key_conflict` is `KeyConflict`, `maybe_started` is `MaybeStarted`: the process crashed after the commit of the call, D8). `run_ending` is
`SignalRefusedWorkflowRunEnding` and `run_ended` is `RunAlreadyEnded`: two refusals of R14 that are two words. The model gives
`run_ended` only: it ends a graph in the instant of its ending (no event is sent between the two), so a `run_ending` answer
breaks `signals_once`. The model never
gives `not_allowed_in_state` (a cancel is allowed in every state of a run that is open); it is the word for an engine answer
that the model does not expect."""


@dataclass(frozen=True, slots=True)
class PublishedLatest:
    """The run executed `Publish` statements and nothing can have undone them: readers see exactly the latest text
    (DUR-15, `PublishedValue`: "readers see the latest published value")."""

    text: str


@dataclass(frozen=True, slots=True)
class PublishedNone:
    """No `Publish` statement ran: a read gives `NotPublishedYet` (R17)."""


@dataclass(frozen=True, slots=True)
class PublishedAnyPrefix:
    """The run ended cancelled: the cancel may have come before the `Publish` statements that the model ran in the window of
    the cancel or in a later window (D28: a publish that committed in an earlier window stands). `texts`: every text that the
    model ran, in order. `certain`: how many of them ran in a window before the cancel (a prefix of `texts`). A read gives the
    latest text of a prefix of `texts` that holds at least `certain` of them: `NotPublishedYet` only when `certain` is 0."""

    texts: tuple[str, ...]
    certain: int


PublishedExpectation: TypeAlias = PublishedLatest | PublishedNone | PublishedAnyPrefix


@dataclass(frozen=True, slots=True)
class NeverQuarantined:
    """No `WorkflowRunQuarantined` event stands in the history of the run."""


@dataclass(frozen=True, slots=True)
class QuarantinedByRaisedBody:
    """The body raised after its last statement: the run is quarantined with `WORKFLOW_CODE_RAISED` (D34, R39) and ends only by
    the outside cancel (R33); the history holds exactly one `WorkflowRunQuarantined` event, with that reason."""

    reason: str = 'WORKFLOW_CODE_RAISED'


QuarantineExpectation: TypeAlias = NeverQuarantined | QuarantinedByRaisedBody


@dataclass(frozen=True, slots=True)
class RunExpectation:
    """What must hold for one run. `possible`: the run may be absent, because a cancel in the window of its start may have come
    first, or because its maker never existed."""

    path: str
    form: Literal['durable', 'graph']
    started_window: int
    end: RunEnd
    end_window: int
    possible: bool
    wake_causes: int
    maker: str | None
    published: PublishedExpectation
    reads: tuple[tuple[int, str], ...]
    quarantine: QuarantineExpectation
    version: int = 1
    segments: int = 1


@dataclass(frozen=True, slots=True)
class WorkExpectation:
    """What must hold for one task run. `effect_key` is `(kind, path)` of the ledger effect."""

    path: str
    effect_key: tuple[str, str]
    view: View
    attempts_min: int
    attempts_max: int
    effect: EffectExpectation
    maker: str
    start_window: int
    stopped_attempts: int = 0
    """How many attempts of the task run a stop request reached while they ran (0 or 1): such an attempt may not have started
    its body."""
    may_not_exist: bool = False
    """Whether the task run may be absent: only a step that a cancel race may have kept from being made. A task run that the
    model gives at least one attempt (`attempts_min`) exists, whatever its effect."""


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
    node_inputs: Mapping[str, tuple[View | object, ...]]  # SAFETY: the inputs of a node are views or plain values, by node name
    choice_points: tuple[ChoicePoint, ...]
    assumptions: frozenset[str]
    open_runs: frozenset[str]
    start_answer: StartAnswer
    """What the first call of the root start gave: `started` (`already_started` false) or `replayed` (`already_started` true)."""
    timer_decided: frozenset[str]
    """The paths of runs where a deadline (`until`) answered a wait: a live run has no clock jump, so such a run cannot be judged live."""
    send_answer: SendAnswer | None = None
    """The answer of the outside keyed send root (`Case.root_send`): `sent`, or `None` when the case has none."""

    def effects_required(self) -> frozenset[tuple[str, str]]:
        """The ledger effects that must exist."""
        return frozenset(w.effect_key for w in self.works.values() if w.effect == 'required')

    def effects_possible(self) -> frozenset[tuple[str, str]]:
        """The ledger effects that may exist (required ones included)."""
        return frozenset(w.effect_key for w in self.works.values() if w.effect != 'absent')


ModelResult: TypeAlias = Expectation | ChoiceRefused

class ModelRefusal(Exception):
    """Internal: a choice does not fit. Caught in `expect` and returned as `ChoiceRefused`."""

    def __init__(self, subject: str, cause: str) -> None:
        super().__init__(f'{subject}: {cause}')
        self.subject = subject
        self.cause = cause


# --- Internal state of one simulation ---------------------------------------------------------------------------


class Key(NamedTuple):
    """A moment of a run, compared field by field (module docstring)."""

    window: int
    pass_number: int
    due_order: int
    """How the work became due, as its order inside the pass: `DUE_AT_WINDOW_START`, the delay of a fast retry in seconds,
    `DUE_AFTER_UNITS` or `QUEUED_IN_PASS`."""
    rank: int


DUE_AT_WINDOW_START: Final[int] = 0
"""A timer or a delivered signal: before any attempt of its window."""

DUE_AFTER_UNITS: Final[int] = EXPONENTIAL_RETRY_SECONDS_MAXIMUM + 1
"""A retry after whole units: after the fast retries of its pass, which the pass before made due."""

QUEUED_IN_PASS: Final[int] = DUE_AFTER_UNITS + 1
"""A first attempt that a wake-up of the pass itself queued: after everything that was due when the pass began."""


def window_start(window: int) -> Key:
    """The moment at which the timers and the delivered signals of `window` take effect. Equal for all of them."""
    return Key(window, 0, DUE_AT_WINDOW_START, 0)


@dataclass(slots=True)
class _Attempt:
    number: int
    key: Key
    result: Literal['ok', 'declared', 'raises', 'lost']
    code: str | None

    @property
    def window(self) -> int:
        return self.key[0]


@dataclass(slots=True)
class _Step:
    """One task run, simulated at its start: its attempts and natural end are known then (D05, retry policy)."""

    work: Work
    kind: StepKindName
    start: int
    attempts: list[_Attempt]
    natural_view: View
    end_window: int
    owner: _Run | None
    maker_override: str | None = None
    view: View = field(default_factory=ViewCompleted)
    uncertain_from: int | None = None
    possible: bool = False
    stopped_attempt: bool = False
    stop_may_apply: bool = False
    held_open: bool = False
    start_wakes: int = 0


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
    entry: dict[str, object]  # SAFETY: a JSON object of the model forms: text keys, values of any JSON type
    group: int


@dataclass(slots=True)
class _SleepBlock:
    until: int


@dataclass(slots=True)
class _HandlesBlock:
    handles: list[_Handle]
    after: Literal['run_step', 'run_child', 'wait_all', 'wait_all_list']
    on_fail: OnFail | None
    entry: dict[str, object]  # SAFETY: a JSON object of the model forms: text keys, values of any JSON type


@dataclass(slots=True)
class _QuarantineBlock:
    """The body raised after its last statement: the run is blocked and has no end until an outside cancel."""

    window: int


_Block: TypeAlias = _WaitBlock | _SleepBlock | _HandlesBlock | _QuarantineBlock


@dataclass(slots=True)
class _Node:
    spec_index: int
    state: Literal['waiting', 'ready', 'running', 'done']
    view: View = field(default_factory=ViewSkipped)
    value: object = None
    has_value: bool = False
    ready_window: int | None = None
    end_window: int | None = None
    step: _Step | None = None
    child: _Run | None = None
    consumer: _Consumer | None = None
    snapshot_key: str | None = None
    end_scheduled: bool = False


@dataclass(slots=True)
class _Sent:
    """A task run that a body sent and does not wait for. It is not a step: the sender's end and a stop do not reach it.
    `created`: the window of the send call; `execution`: the sender's wake count at the call (a send in the same execution as
    an earlier send sees that earlier run still open)."""

    step: _Step
    sender: _Run
    created: int
    execution: int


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
    moment: Key = window_start(0)
    """The wake-up that the run is in, or was in last: the moment of the end that woke it. What the run starts begins in the
    pass of this moment, and the end of the run has this moment."""
    # durable state
    pc: int = 0
    block: _Block | None = None
    handles: dict[str, _Handle] = field(default_factory=lambda: {})
    entries: list[dict[str, object]] = field(default_factory=lambda: [])  # SAFETY: a JSON object of the model forms: text keys, values of any JSON type
    # graph state
    nodes: dict[str, _Node] = field(default_factory=lambda: {})
    events: list[tuple[Key, str]] = field(default_factory=lambda: [])
    begun: bool = False
    ending: bool = False
    # signals
    buffer: dict[str, list[_Buffered]] = field(default_factory=lambda: {})
    dedup_seen: dict[str, tuple[str, str | None, str]] = field(default_factory=lambda: {})
    refused_dedup: set[str] = field(default_factory=lambda: set())
    consumers: list[_Consumer] = field(default_factory=lambda: [])
    delivered_groups: set[int] = field(default_factory=lambda: set())
    published: list[str] = field(default_factory=lambda: [])
    published_windows: list[int] = field(default_factory=lambda: [])
    quarantined: bool = False
    paused: bool = False
    body: tuple[Stmt, ...] = ()
    current_ending: Ending | None = None
    segment: int = 1
    segments: int = 1
    moves: int = 0
    current_version: int = 1
    pending_version: int | None = None
    reads: list[tuple[int, str]] = field(default_factory=lambda: [])
    children_started: list[_Run] = field(default_factory=lambda: [])
    steps: list[_Step] = field(default_factory=lambda: [])
    sent: list[_Sent] = field(default_factory=lambda: [])
    started: list[_Run] = field(default_factory=lambda: [])
    starter: _Run | None = None
    published: list[str] = field(default_factory=lambda: [])
    reads: list[tuple[int, str]] = field(default_factory=lambda: [])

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
    entry: dict[str, object] | None  # SAFETY: a JSON object of the model forms: text keys, values of any JSON type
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


def _content_of(kind: SendSignal) -> tuple[str, str | None, str]:
    """What a dedup key stands for in one run: the signal, its match key and its payload (R14: the same content is a
    duplicate, another payload is a conflict; the review of the v9 contract adds the signal name and the match key)."""
    return (kind.signal, kind.match_key, kind.payload)


def _simulate_step(
    work: Work,
    kind: StepKindName,
    start_window: int,
    start_pass: int,
    lost: Mapping[int, str],
    extra_starts: Mapping[int, int],
    owner: _Run | None,
    next_rank: Callable[[], int],
    first_rank: int | None = None,
) -> _Step:
    """The attempts of one task run: its retry policy, its script and the attempts that a fault took (D05, D07, O08).

    Attempt n runs `script[min(n, len) - 1]` for a queued or inline step. A database step has no attempt number: it counts
    its body starts (O11). Its body selects `script[min(start, len) - 1]`, where `start` counts every body start of the
    step: one for each attempt before it, one for the attempt itself and one for each extra start of a fired
    `BEFORE_DATABASE_STEP_COMMIT` fault. A failed attempt is retried when its trigger is in the policy's `retry_on`
    and attempts are left; the next attempt starts `delay_units` windows later. A raise is not a declared error: no
    palette task retries it. Each attempt has a `Key`: the first runs in `start_pass`; a retry without delay runs one
    pass later; a retry after whole units runs in the pass of the attempt before it. A retry keeps the rank of its task run
    (module docstring).
    """
    spec = RETRY_SPECS[work.palette_task]
    if kind == 'database' and work.palette_task not in DATABASE_TASKS:
        raise ModelRefusal(work.path, f'a database step cannot call {work.palette_task}')
    if kind != 'database' and extra_starts:
        raise ModelRefusal(work.path, 'only a database step has extra body starts')
    if kind == 'database' and lost:
        raise ModelRefusal(work.path, 'a database step has no lost attempt: its transaction rolls back (O11)')
    attempts: list[_Attempt] = []
    key = Key(start_window, start_pass, QUEUED_IN_PASS, next_rank() if first_rank is None else first_rank)
    body_start = 1
    for number in range(1, spec.max_attempts + 1):
        extra = extra_starts.get(number, 0) if kind == 'database' else 0
        if extra < 0:
            raise ModelRefusal(work.path, f'attempt {number} has a negative extra body start count {extra}')
        script_number = body_start + extra if kind == 'database' else number
        attempt = _attempt(work, number, key, lost, script_number)
        attempts.append(attempt)
        body_start += 1 + extra
        retry = number < spec.max_attempts and _trigger(attempt) in spec.retry_on
        if not retry:
            break
        if spec.delay_units == 0:
            key = Key(key.window, key.pass_number + 1, fast_retry_seconds(work.palette_task, number), key.rank)
        else:
            key = Key(key.window + spec.delay_units, key.pass_number, DUE_AFTER_UNITS, key.rank)
    extra_lost = set(lost) - {a.number for a in attempts}
    if extra_lost:
        raise ModelRefusal(work.path, f'lost attempts {sorted(extra_lost)} were never run: only {len(attempts)} attempts ran')
    never_ran = set(extra_starts) - {a.number for a in attempts}
    if never_ran:
        raise ModelRefusal(
            work.path,
            f'extra body starts {sorted(never_ran)} were given for attempts that never ran: only {len(attempts)} attempts ran',
        )
    last = attempts[-1]
    return _Step(work, kind, start_window, attempts, _view_of(last), last.window, owner, view=_view_of(last))


def _attempt(work: Work, number: int, key: Key, lost: Mapping[int, str], script_number: int) -> _Attempt:
    if number in lost:
        return _Attempt(number, key, 'lost', lost[number])
    behaviour = work.script[min(script_number, len(work.script)) - 1]
    match behaviour:
        case ScriptOk():
            return _Attempt(number, key, 'ok', None)
        case ScriptDeclaredError(code=code):
            return _Attempt(number, key, 'declared', code)
        case ScriptRaises():
            return _Attempt(number, key, 'raises', None)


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
            assert attempt.code is not None
            return ViewSystem(attempt.code)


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
        self.timer_decided: set[str] = set()
        self.start_answer: StartAnswer = 'started'
        self.snapshots: list[_Snapshot] = []
        self.node_inputs: list[_NodeInput] = []
        self.next_group = 0
        self.rank = 0
        self.sent: list[_Sent] = []
        self.keys: dict[str, Work | Run] = {}
        self.hook_steps: list[_Step] = []
        self.hooks_made: set[str] = set()
        self.send_step: _Step | None = None
        self.send_answer: SendAnswer | None = None

    def next_rank(self) -> int:
        """The next rank of a queued attempt or dispatch: one counter for the whole case, so ranks of runs compare."""
        self.rank += 1
        return self.rank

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
        point = PickChoice(key, allowed, taken, defaulted)
        if len(allowed) > 1 and point not in self.choice_points:
            self.choice_points.append(point)  # one fact of the engine is one point, however often the model asks for it
        return taken

    # --- run starts ------------------------------------------------------------------------------------------

    def start_run(self, spec: Run, parent: _Run | None, keep_running: bool, starter: _Run | None = None) -> _Run:
        """A run begins. `parent`: the run whose step or node it is. `starter`: the run whose `StartRun` made it, a root of its
        own tree that no end of the starter reaches. Its first wake-up comes right after the wake-up of its maker, before every
        attempt (design 3.1), so it has the moment of its maker."""
        run = _Run(spec, parent, self.window, keep_running, starter=starter)
        maker = starter if parent is None else parent
        if maker is not None:
            run.moment = maker.moment
            run.possible = self.never_existed(maker)
        if isinstance(spec, Durable):
            run.body = spec.body
            run.current_ending = spec.ending
            run.current_version = spec.version
        self.runs.append(run)
        self.by_path[spec.path] = run
        if parent is not None:
            parent.children_started.append(run)
        if isinstance(spec, Graph):
            run.nodes = {n.id: _Node(i, 'waiting') for i, n in enumerate(spec.nodes)}
        return run

    def start_step(self, run: _Run, work: Work, kind: StepKindName, first_rank: int | None = None) -> _Step:
        step = self.simulate_work(run, work, kind, self.window, run.moment.pass_number, first_rank)
        step.start_wakes = run.wakes
        step.possible = self.never_existed(run)
        run.steps.append(step)
        return step

    def simulate_work(
        self, run: _Run | None, work: Work, kind: StepKindName, start_window: int, start_pass: int, first_rank: int | None = None
    ) -> _Step:
        """The attempts of one task run whose first attempt is in `start_window`, with the attempts that a fault took."""
        lost = self.choices.lost_attempts.get(work.path, {})
        extra_starts = self.choices.extra_database_starts.get(work.path, {})
        allowed = loss_codes_of_mode(self.case.mode, CRASH_POINTS, self.case.runtime)
        for number, code in sorted(lost.items()):
            if code not in allowed:
                raise ModelRefusal(work.path, f'attempt {number} ended {code}: no crash point gives it in mode {self.case.mode}')
        return _simulate_step(work, kind, start_window, start_pass, lost, extra_starts, run, self.next_rank, first_rank)

    # --- sends: task runs that a body does not wait for --------------------------------------------------------

    def send(self, run: _Run, work: Work, key: SendKey | None, index: int) -> str:
        """The answer word of one `Send` (`entry['answer']`). A key that names a run answers before the limit is asked. A
        refused send makes no run and records no key."""
        limit = LIMIT_OF_TASK.get(work.palette_task)
        if key is not None and key.text in self.keys:
            return 'replayed' if self.keys[key.text] == work else 'key_conflict'
        start_window = self.window
        match limit:
            case None:
                pass
            case 'REFUSE':
                if self.limit_is_full(run, work, index):
                    return 'run_limit_full'  # S11: a refused send leaves no key row, so `self.keys` stays as it was
            case 'WAIT':
                start_window = self.place_window(work)
        step = self.simulate_work(run, work, 'queued', start_window, 0)
        step.possible = self.never_existed(run)
        sent = _Sent(step, run, self.window, run.wakes)
        self.sent.append(sent)
        run.sent.append(sent)
        if key is not None:
            self.keys[key.text] = work
        return 'sent'

    def start_root(self, run: _Run, child: Run, key: SendKey | None) -> str:
        """The answer word of one `StartRun`: `started`, `replayed` (the key names a run of an equal earlier start) or
        `key_conflict`. The started run is a root of its own tree: the end of `run` does not reach it, and its end does not
        wake `run`."""
        if key is not None and key.text in self.keys:
            return 'replayed' if self.keys[key.text] == child else 'key_conflict'
        made = self.start_run(child, None, True, starter=run)
        run.started.append(made)
        if key is not None:
            self.keys[key.text] = child
        return 'started'

    def holders_of(self, work: Work) -> list[_Sent]:
        return [s for s in self.sent if s.step.work.palette_task == work.palette_task]

    def limit_is_full(self, run: _Run, work: Work, index: int) -> bool:
        """Whether the one place of a REFUSE limit is held at this send. A holder keeps its place until its run ends (a retry
        keeps it). One that ends in a later window holds it now. One that ends in this window holds it when the same body
        execution sent it (no engine step ran between the two calls); a holder of an earlier execution may or may not have run
        its attempt yet: a pick."""
        held = False
        unsure = False
        for holder in self.holders_of(work):
            end = holder.step.end_window
            if end > self.window or (end == self.window and holder.sender is run and holder.execution == run.wakes):
                held = True
            elif end == self.window:
                unsure = True
        if held:
            return True
        if not unsure:
            return False
        return self.pick(f'send_limit:{run.path}:{index}', frozenset({'sent', 'run_limit_full'})) == 'run_limit_full'

    def place_window(self, work: Work) -> int:
        """The window of the first attempt of a run that waits for the one place of a WAIT limit: the window in which the run
        before it in the line ends (the place passes at that end), or this window when no earlier run is still open."""
        return max([self.window, *(h.step.end_window for h in self.holders_of(work))])

    # --- the window loop -------------------------------------------------------------------------------------

    def resolve_start_answer(self) -> StartAnswer:
        """The answer of the first call of the root start. A fault of the case at step 0 with the point `AFTER_SEND_COMMIT` is
        armed before the call, and the point fires after the commit of a call that creates runs: the call answers
        `MaybeStarted` (p4-binding-design: a crash at `AFTER_SEND_COMMIT` during an app call gives the lost-reply form, D8).
        A lost reply (Q-LOST-START-REPLY-ANSWER) is repaired inside the call; with both, the engine's word is a pick."""
        crash = any(f.step_index == 0 and f.point == 'AFTER_SEND_COMMIT' for f in self.case.faults)
        lost = isinstance(self.case.root_start, KeyedStart) and self.case.root_start.lose_first_reply
        if crash and lost:
            taken = self.pick(f'start_answer:{self.case.program.path}', frozenset({'started', 'maybe_started'}))
            return 'maybe_started' if taken == 'maybe_started' else 'started'
        if crash:
            return 'maybe_started'
        return 'started'

    def repeat_may_meet_a_crash(self) -> bool:
        """Whether a repeat of the start can take a fault of the case at `AFTER_SEND_COMMIT`: such a fault armed after the
        first call (step above 0), or one at step 0 that the first call may not have taken (a lost reply)."""
        lost = isinstance(self.case.root_start, KeyedStart) and self.case.root_start.lose_first_reply
        return any(f.point == 'AFTER_SEND_COMMIT' and (f.step_index > 0 or lost) for f in self.case.faults)

    def apply_repeat_start(self, index: int, kind: RepeatStart) -> None:
        """A repeat of the keyed start: `replayed` for the same input, `key_conflict` for another; a crash armed for the call
        gives `maybe_started` instead (the engine's word is a pick; the checker bounds how many calls a case's faults can take)."""
        word: DeliveryOutcome = 'replayed' if kind.same_input else 'key_conflict'
        if self.repeat_may_meet_a_crash():
            taken = self.pick(f'repeat_answer:{index}', frozenset({word, 'maybe_started'}))
            word = 'maybe_started' if taken == 'maybe_started' else word
        self.facts[index] = _Fact(index, word)

    def simulate_root_send(self, root: KeyedSendRoot) -> SendAnswer:
        """A keyed send from outside the program tree: a second root task run. A repaired lost reply answers what
        the first call caused: `sent` (already_sent false); the engine answers `replayed` today. The task starts in window
        0."""
        self.window = 0
        step = self.simulate_work(None, root.work, 'queued', 0, 0)
        step.maker_override = 'caller'
        self.send_step = step
        return 'sent'

    def simulate(self) -> None:
        self.start_answer = self.resolve_start_answer()
        if self.case.root_send is not None:
            self.send_answer = self.simulate_root_send(self.case.root_send)
        self.start_run(self.case.program, None, False)
        last_event = max((e.window for e in self.case.events), default=0)
        for window in range(MAX_WINDOWS):
            self.window = window
            self.apply_events(window)
            self.resolve_graph_signal_nodes()
            self.settle()
            self.finish_window(window)
            if window >= last_event and all(r.end is not None for r in self.runs):
                break

    def settle(self) -> None:
        """Runs the window to its end: every run moves as far as it can in the wake-up that it is in; then the one event with
        the lowest key is taken (`take_event`); then the runs move again; and so on. A wait that only a pick decides is resolved
        when nothing else can move."""
        while True:
            if self.advance_all():
                continue
            if self.take_event():
                continue
            if self.resolve_waits():
                continue
            return

    def advance_all(self) -> bool:
        """Moves each open run once, in the engine's start order. Gives whether any run moved."""
        progressed = False
        for run in self.in_start_order([r for r in self.runs if r.end is None]):
            if run.end is None:
                progressed = self.advance(run) or progressed
        return progressed

    def in_start_order(self, runs: list[_Run]) -> list[_Run]:
        """The runs in the order in which the engine began them: sibling child runs begin in the order of the lowest begin
        rank inside each (`Choices.start_ranks`); a run with no begin inside goes after the ranked ones, in creation order."""
        ranks = self.choices.start_ranks
        if not ranks:
            return runs
        after_every_rank = max(ranks.values()) + 1

        def lowest_rank(run: _Run) -> int:
            prefix = f'{run.path}.'
            return min((rank for path, rank in ranks.items() if path.startswith(prefix)), default=after_every_rank)

        return sorted(runs, key=lowest_rank)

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

    def apply_event(self, index: int, kind: EventKind) -> None:
        match kind:
            case SendSignal():
                self.apply_signal(index, kind)
            case CancelRun():
                self.apply_cancel(index, kind)
            case PauseRun():
                self.apply_pause(index, kind)
            case ResumeRun():
                self.apply_resume(index, kind)
            case MoveToVersion():
                self.apply_move(index, kind)
            case RepeatStart():
                self.apply_repeat_start(index, kind)

    def apply_cancel(self, index: int, kind: CancelRun) -> None:
        """R31, R32: an outside cancel ends the run `Cancelled`. A run that has ended refuses it (Q-CANCEL-OF-AN-ENDED-RUN)."""
        run = self.by_path.get(kind.path)
        fact = _Fact(index, 'not_sent')
        self.facts[index] = fact
        if run is None or self.never_existed(run):
            return
        if run.end is not None:
            fact.outcome = 'run_already_ended'
            return
        fact.outcome = 'applied'
        self.cancel_run_now(run, 'operator')

    def apply_move(self, index: int, kind: MoveToVersion) -> None:
        """D38, D44: an outside version move of a durable run to a registered version. The move is recorded and applies at the
        next wake-up; a move to the current version clears a pending move. A graph run, an ended run and a quarantined run are
        refused."""
        run = self.by_path.get(kind.path)
        fact = _Fact(index, 'not_sent')
        self.facts[index] = fact
        if run is None or self.never_existed(run):
            return
        if not isinstance(run.spec, Durable):
            fact.outcome = 'not_allowed_in_state'
            return
        if run.end is not None:
            fact.outcome = 'run_already_ended'
            return
        if kind.version not in (1, 2):
            fact.outcome = 'version_not_registered'
            return
        fact.outcome = 'move_recorded'
        if kind.version == run.current_version:
            run.pending_version = None
        elif run.pending_version != kind.version:
            run.pending_version = kind.version

    def set_paused(self, run: _Run, paused: bool) -> None:
        run.paused = paused
        for child in run.children_started:
            if child.end is None:
                self.set_paused(child, paused)

    def apply_pause(self, index: int, kind: PauseRun) -> None:
        """R34, question 19: a pause applies to an active durable run and cascades to its open children; a run already paused
        answers `already_in_target_state`; an ended run `run_already_ended`; a quarantined run `not_allowed_in_state`."""
        run = self.by_path.get(kind.path)
        fact = _Fact(index, 'not_sent')
        self.facts[index] = fact
        if run is None or self.never_existed(run):
            return
        if run.end is not None:
            fact.outcome = 'run_already_ended'
            return
        if run.quarantined:
            fact.outcome = 'not_allowed_in_state'
            return
        if run.paused:
            fact.outcome = 'already_in_target_state'
            return
        fact.outcome = 'applied'
        self.set_paused(run, True)

    def apply_resume(self, index: int, kind: ResumeRun) -> None:
        run = self.by_path.get(kind.path)
        fact = _Fact(index, 'not_sent')
        self.facts[index] = fact
        if run is None or self.never_existed(run):
            return
        if run.end is not None:
            fact.outcome = 'run_already_ended'
            return
        if run.quarantined:
            fact.outcome = 'not_allowed_in_state'
            return
        if not run.paused:
            fact.outcome = 'already_in_target_state'
            return
        fact.outcome = 'applied'
        self.set_paused(run, False)

    def cancel_run_now(self, run: _Run, cause: Literal['parent_ended', 'operator']) -> None:
        """Ends `run` cancelled at the start of this window, before any of its work of this window runs. Its steps that have not
        ended stop with the attempts of this window and later never made (R18: the ending cancels them in the one write). A
        `CANCEL` child gets the cancel as every cascade does (R32): at the end of the window, so work that is due in the
        window may have run first (the pick `cancel_race`). `KEEP_RUNNING` children go on."""
        run.end = EndCancelled(cause)
        run.end_window = self.window
        run.moment = window_start(self.window)
        run.block = None
        run.consumers = []
        for step in run.steps:
            if (step.end_window >= self.window or step.held_open) and not isinstance(step.view, ViewCancelled):
                step.attempts = [a for a in step.attempts if a.window < self.window]
                step.view = step.natural_view = ViewCancelled('parent_ended')
                step.end_window = self.window
                step.held_open = False
        for child in run.children_started:
            if child.end is None and not child.keep_running:
                self.cancel_queue.append(_CancelRun(child))  # a cascade is not atomic with the cancel: the window-end race

    def never_existed(self, run: _Run) -> bool:
        """True when the engine never made `run`: its start was refused in the window of a cancel, or its maker never existed
        (`possible`). The engine's fact is a pick (`run_exists:<path>`); a run that is not `possible` always exists. A run that
        never existed makes no step, no send and no run in any later window; a `KEEP_RUNNING` child that exists goes on, so
        everything it makes after the cancel must exist (D16p)."""
        return run.possible and self.pick(f'run_exists:{run.path}', frozenset({'exists', 'never_existed'})) == 'never_existed'

    def apply_signal(self, index: int, kind: SendSignal) -> None:
        run = self.by_path.get(kind.path)
        fact = _Fact(index, 'not_sent')
        self.facts[index] = fact
        if run is None:
            return
        if self.never_existed(run):
            return  # the start was refused in a cancel window: no run existed, so nothing ended and nothing can be signalled
        scope = kind.dedup_key
        if scope is not None and scope in run.dedup_seen:
            fact.outcome = 'duplicate' if run.dedup_seen[scope] == _content_of(kind) else 'conflict'
            return
        if run.end is not None:
            fact.outcome = 'run_ended'
            return
        consumer = self.open_consumer(run, kind)
        if consumer is not None:
            consumer.delivered_event = index
            run.delivered_groups.add(consumer.group)
            fact.outcome = 'delivered'
            fact.consumed_by = consumer.label
            if scope is not None:
                run.dedup_seen[scope] = _content_of(kind)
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
        return None

    def buffer_event(self, run: _Run, index: int, kind: SendSignal, fact: _Fact, scope: str | None) -> None:
        queue = run.buffer.setdefault(kind.signal, [])
        if len(queue) >= SIGNAL_BUFFER_LIMITS[kind.signal]:
            fact.outcome = 'buffer_full'
            if scope is not None:
                run.refused_dedup.add(scope)
            return
        queue.append(_Buffered(index, kind.payload, kind.match_key))
        fact.outcome = 'buffered'
        if scope is not None:
            run.dedup_seen[scope] = _content_of(kind)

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

    def signal_event(self, index: int) -> SendSignal:
        """The signal that event `index` sends. A defect when the event is not a signal."""
        kind = self.case.events[index].kind
        assert isinstance(kind, SendSignal), f'event {index} is not a signal'
        return kind

    def event_payload(self, index: int) -> str:
        return self.signal_event(index).payload

    # --- durable runs ----------------------------------------------------------------------------------------

    def advance_durable(self, run: _Run, spec: Durable) -> bool:
        progressed = False
        if run.pending_version is not None and not run.paused and not run.quarantined:
            run.current_version = run.pending_version
            run.pending_version = None
            run.moves += 1
            run.wakes += 1
        while run.end is None:
            block = run.block
            match block:
                case _WaitBlock() | _QuarantineBlock():
                    return progressed
                case _SleepBlock(until=until):
                    if self.window < until:
                        return progressed
                    run.block = None
                    run.pc += 1
                    run.wakes += 1
                case _HandlesBlock():
                    if not self.handles_ready(block.handles) or self.end_of_handles(run, block.handles) > run.moment:
                        return progressed  # a later end wakes the run: `take_event` takes it in its turn
                    self.resume_handles(run, block)
                case None:
                    self.wake(run, window_start(self.window))
                    if run.pc >= len(run.body):
                        self.finish_durable(run, spec)
                    elif run.paused and self.starts_new_work(run.body[run.pc]):
                        return progressed
                    else:
                        self.execute(run, run.body[run.pc], spec)
            progressed = True
        return progressed

    def starts_new_work(self, stmt: object) -> bool:  # SAFETY: the statement or the node is a case type of the palette, matched by its class
        """R34, question 19: the calls that start a new run or attempt suspend the body while paused; waits, reads, publishes,
        records, stops and sleeps keep resolving."""
        match stmt:
            case RunStep() | StartStep() | StartStepList() | RunChild() | StartChild() | Send() | StartRun():
                return True
            case WaitFirst() | WaitAll() | WaitAllList() | StopSteps() | Sleep() | Publish() | Read() | Record():
                return False
            case _:
                raise AssertionError(f'unknown statement {stmt!r}')

    def wake(self, run: _Run, at: Key) -> None:
        """The durable run `run` is in a wake-up at `at`. A wake-up of this window is not before the start of the window."""
        run.moment = max(run.moment, window_start(self.window), at)

    def handles_ready(self, handles: list[_Handle]) -> bool:
        return all((end := h.end_window()) is not None and end <= self.window for h in handles)

    def end_of_handles(self, run: _Run, handles: list[_Handle]) -> Key:
        """The moment at which the last of `handles` had ended, as their run `run` sees it."""
        ends: list[Key] = []
        for handle in handles:
            ends.extend(self.end_of_step(run, step) for step in handle.steps)
            if handle.child is not None:
                ends.append(handle.child.moment)
        return max(ends)

    def end_of_step(self, run: _Run, step: _Step) -> Key:
        """A queued step ends with its last attempt. An inline or a database step runs inside the wake-up of `run`: its first
        attempt ends there, and a retry needs a wake-up of its own, which comes before the attempts of its pass (design 3.1)."""
        last = step.attempts[-1].key
        match step.kind:
            case 'queued':
                return last
            case 'inline' | 'database':
                return run.moment if len(step.attempts) == 1 else Key(last.window, last.pass_number, DUE_AT_WINDOW_START, 0)

    def finish_durable(self, run: _Run, spec: Durable) -> None:
        ending_spec = run.current_ending
        assert ending_spec is not None, f'{run.path}: a durable run with no ending'
        match ending_spec:
            case ReturnOk():
                self.finish(run, EndCompleted(None))
            case ReturnErr(code=code):
                self.finish(run, EndFailed(ViewDeclared(code)))
            case NewSegment(version=version, body=body, ending=next_ending):
                assert not run.handles or all(h.consumed or h.stopped for h in run.handles.values()), \
                    f'{run.path}: a new segment with an open handle'
                run.segment += 1
                run.segments += 1
                run.current_version = version
                run.body = body
                run.current_ending = next_ending
                run.pc = 0
                run.handles = {}
                run.entries = []
                run.pending_version = None
                run.wakes += 1
            case BodyRaises():
                # D34p: the run blocks and has no end. Its open steps and children keep their state; only a later cancel ends
                # them by its policy.
                run.block = _QuarantineBlock(self.window)
                run.quarantined = True
                run.consumers = []
                for handle in run.handles.values():
                    if not handle.consumed and not handle.stopped:
                        for step in handle.steps:
                            self.hold_step(run, step)

    def hold_step(self, run: _Run, step: _Step) -> None:
        """The body of `run` raised while `step` was open. The step keeps its state (D34p): the attempts that had begun stay, no
        other attempt begins, and the step waits for the cancel. An attempt of an earlier window had begun. An attempt that is
        due in this window had begun when the engine took it before the wake-up in which the body raised; how many had is a
        pick (`quarantine_attempts:<path>`), because steps that are due together begin in any order (G1) and a step may wait
        for a place of its limit (D17p). A step that this same wake-up started has no attempt: a wake-up comes before an
        attempt (design 3.1)."""
        if step.end_window < self.window or isinstance(step.view, ViewCancelled):
            return
        earlier = sum(1 for a in step.attempts if a.window < self.window)
        started_now = step.start == self.window and step.start_wakes == run.wakes
        due = earlier if started_now else sum(1 for a in step.attempts if a.window <= self.window)
        allowed = frozenset(str(count) for count in range(earlier, due + 1))
        begun = int(self.pick(f'quarantine_attempts:{step.work.path}', allowed))
        if begun < len(step.attempts):
            step.held_open = True
            step.attempts = step.attempts[:begun]

    def finish(self, run: _Run, end: RunEnd) -> None:
        """Ends `run` in this window. Its open handles are cancelled at the window's end (D16, D18, R32)."""
        run.end = end
        run.end_window = self.window
        run.block = None
        run.consumers = []
        self.cancel_open_handles(run)

    def cancel_open_handles(self, run: _Run) -> None:
        """D16, D18, R32: the steps and `CANCEL` children that no wait or stop used are cancelled at the end of the window."""
        for handle in run.handles.values():
            if handle.consumed or handle.stopped:
                continue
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

    def execute(self, run: _Run, stmt: object, spec: Durable) -> None:  # SAFETY: the statement or the node is a case type of the palette, matched by its class
        index = run.pc
        entry: dict[str, object] = {'i': index}  # SAFETY: a JSON object of the model forms: text keys, values of any JSON type
        match stmt:
            case RunStep(kind=kind, work=work, on_fail=on_fail):
                step = self.start_step(run, work, kind)
                entry['s'] = 'run_step'
                run.block = _HandlesBlock([_Handle('step', [step], None, False)], 'run_step', on_fail, entry)
            case StartStep(label=label, work=work):
                run.handles[label] = _Handle('step', [self.start_step(run, work, 'queued')], None, False)
                run.pc += 1
            case StartStepList(label=label, works=works):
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
            case Publish(text=text):
                entry['s'] = 'publish'
                run.published.append(text)
                run.published_windows.append(self.window)
                run.entries.append(entry)
                run.pc += 1
            case Read(kind=kind):
                entry['s'] = 'read'
                entry['kind'] = kind
                run.reads.append((index, kind))
                run.entries.append(entry)
                run.pc += 1
            case Record(text=text):
                entry['s'] = 'record'
                entry['value'] = text
                run.reads.append((index, 'record'))
                run.entries.append(entry)
                run.pc += 1
            case Send(work=work, key=key):
                entry['s'] = 'send'
                entry['answer'] = self.send(run, work, key, index)
                run.entries.append(entry)
                run.pc += 1
            case StartRun(child=child, key=key):
                entry['s'] = 'start_run'
                entry['answer'] = self.start_root(run, child, key)
                run.entries.append(entry)
                run.pc += 1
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

    def stop_steps(self, run: _Run, labels: tuple[str, ...], entry: dict[str, object]) -> None:  # SAFETY: a JSON object of the model forms: text keys, values of any JSON type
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

    def open_wait(self, run: _Run, stmt: WaitFirst, entry: dict[str, object]) -> None:  # SAFETY: a JSON object of the model forms: text keys, values of any JSON type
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
        """Members that can answer the wait now: every member ready by the end of this window, the signal that an event
        delivered to the wait, and the timer. A member end wins over a delivered signal in the same window, and a timer wins
        a tie with a delivered signal; the signal stays buffered."""
        w = self.window
        due = w >= block.opened_at + block.stmt.until
        pending: set[str] = set()
        ready: set[str] = set()
        for member in block.stmt.members:
            match member:
                case PendingMember(label=label):
                    end = run.handles[label].end_window()
                    if end is not None and end <= w:
                        pending.add(label)
                case ArrivalMember(label=label, signal=signal, match_key=key):
                    if self.peek_buffered(run, signal, key) is not None:
                        ready.add(label)
        ready.update(pending)
        if due:
            ready.add(TIME_REACHED)
        if not pending:
            delivered = [c.label for c in block.consumers.values() if c.delivered_event is not None]
            if delivered:
                ready.add(delivered[0])
        return frozenset(ready)

    def resolve_waits(self) -> bool:
        """Resolves the waits that are ready, deepest run first, so that every member has reached its end of window."""
        candidates: list[tuple[_Run, frozenset[str]]] = []
        for run in self.runs:
            if run.end is None and isinstance(run.block, _WaitBlock):
                allowed = self.wait_allowed(run, run.block)
                if allowed:
                    candidates.append((run, allowed))
        runs_waiting = [c[0] for c in candidates]
        resolved = False
        for run, allowed in candidates:
            if any(_is_descendant(other, run) for other in runs_waiting):
                continue
            self.resolve_wait(run, allowed)
            resolved = True
        return resolved

    def resolve_wait(self, run: _Run, allowed: frozenset[str]) -> None:
        block = run.block
        assert isinstance(block, _WaitBlock)
        key = f'wait_first:{run.path}:{run.pc}'
        winner = self.pick(key, allowed)
        entry = block.entry
        entry['winner'] = winner
        delivered = [c for c in block.consumers.values() if c.delivered_event is not None]
        match winner:
            case 'TIME_REACHED':
                self.timer_decided.add(run.path)
                for consumer in delivered:
                    self.demote_delivery(run, consumer)
            case label if label in block.consumers:
                consumer = block.consumers[label]
                for other in delivered:
                    if other is not consumer:
                        self.return_delivery_to_buffer(run, other)
                entry['signal'] = consumer.signal
                if consumer.delivered_event is not None:
                    entry['payload'] = self.event_payload(consumer.delivered_event)
                else:
                    taken = self.take_buffered(run, consumer.signal, consumer.key)
                    assert taken is not None
                    entry['payload'] = taken.payload
                    self.facts[taken.event_index].consumed_by = label
            case label:
                for consumer in delivered:
                    self.return_delivery_to_buffer(run, consumer)
                handle = run.handles[label]
                handle.consumed = True
                self.wake(run, self.end_of_handles(run, [handle]))
                entry['view'] = view_json(self.handle_view(handle))
        run.consumers = [c for c in run.consumers if c.group != block.group]
        run.entries.append(entry)
        run.block = None
        run.pc += 1
        run.wakes += 1

    def return_delivery_to_buffer(self, run: _Run, consumer: _Consumer) -> None:
        """A signal that an event delivered to the wait lost the answer to a member that ended in the same window: it stays
        unconsumed and waits in the buffer for a later wait. The caller's answer (`delivered`) was given when the signal was
        accepted, so the fact keeps its word."""
        assert consumer.delivered_event is not None
        index = consumer.delivered_event
        fact = self.facts[index]
        kind = self.signal_event(index)
        fact.consumed_by = None
        run.buffer.setdefault(kind.signal, []).append(_Buffered(index, kind.payload, kind.match_key))

    def demote_delivery(self, run: _Run, consumer: _Consumer) -> None:
        """A timer that wins the wait leaves the delivered signal unconsumed and buffered for a later wait; the sender's
        answer stays `delivered` (the signal reached the open wait when it was accepted)."""
        assert consumer.delivered_event is not None
        index = consumer.delivered_event
        fact = self.facts[index]
        kind = self.signal_event(index)
        fact.consumed_by = None
        run.buffer.setdefault(kind.signal, []).append(_Buffered(index, kind.payload, kind.match_key))

    # --- graph runs ------------------------------------------------------------------------------------------
    #
    # A graph run is event driven. Each node end is an event with a `Key`. The run takes its events in key order. One
    # event is one wake-up (G18: the end of a step writes its inbox item and its wake-up in one transaction): the wake-up
    # skips the nodes whose join can no longer hold (G2), looks at the end join (G4), and dispatches the nodes that
    # became ready. G4: a graph whose end join can no longer hold enters its ENDING. No node starts after that, no
    # retry starts, and the run ends only when every node is terminal.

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
            return 'impossible'
        return 'pending'

    def advance_graph(self, run: _Run, spec: Graph) -> bool:
        """The first wake-up of a graph run. The events of its nodes are taken by `take_event`, one at a time over all runs.
        Gives whether anything happened."""
        if run.begun:
            return False
        run.begun = True
        self.wake_up(run, spec, run.moment)
        return True

    def take_event(self) -> bool:
        """Takes the one event with the lowest `Key` over all open runs of this window and gives whether there was one. An event is
        the end of a graph node, or the end of the last thing that a durable body waits for.

        The engine does one wake-up or one attempt at a time and a wake-up comes before an attempt (design 3.1), so a wake-up
        that an attempt causes comes before the next attempt of any run. Keys compare across runs because ranks are one
        counter. Taking one event at a time lets a run that the event began take its first wake-up before the next event, and
        gives the work of each wake-up its rank in the order in which the engine queues it. Equal keys (timers at the start of
        a window) go in the start order of the runs. The order between the nodes of two wake-ups is no pick: the claim order is
        the due time (C2), so a node of an earlier wake-up begins first."""
        best: tuple[Key, int, str, _Run] | None = None
        for position, run in enumerate(self.in_start_order([r for r in self.runs if r.end is None])):
            for key, node_id in self.due_events(run):
                if best is None or (key, position, node_id) < best[:3]:
                    best = (key, position, node_id, run)
        if best is None:
            return False
        key, _, node_id, run = best
        match run.spec:
            case Graph():
                run.events.remove((key, node_id))
                self.end_node(run, run.spec, node_id, key)
            case Durable():
                assert isinstance(run.block, _HandlesBlock), f'{run.path}: only a wait for handles has an event'
                self.wake(run, key)
                self.resume_handles(run, run.block)
        return True

    def due_events(self, run: _Run) -> list[tuple[Key, str]]:
        """The events of `run` that this window holds, with the node of a graph event (empty text for a durable run)."""
        match run.spec:
            case Graph():
                self.schedule_child_ends(run, run.spec)
                return [(key, node_id) for key, node_id in run.events if key.window <= self.window]
            case Durable():
                if isinstance(run.block, _HandlesBlock) and self.handles_ready(run.block.handles):
                    return [(self.end_of_handles(run, run.block.handles), '')]
                return []

    def schedule_child_ends(self, run: _Run, spec: Graph) -> None:
        """A child node ends when its child run has ended, at the moment of the child's last wake-up. A durable body returns after
        its last wait: a step or a child that no wait used is stopped or goes on by itself, and the end does not wait for it
        (D16p, D18p)."""
        for node in spec.nodes:
            state = run.nodes[node.id]
            if isinstance(node, ChildNode) and state.state == 'running' and not state.end_scheduled:
                assert state.child is not None
                if state.child.end is not None:
                    state.end_scheduled = True
                    run.events.append((state.child.moment, node.id))

    def end_node(self, run: _Run, spec: Graph, node_id: str, at: Key) -> None:
        """The end of node `node_id` at `at`: its view is set, then the wake-up that the end causes."""
        node = next(n for n in spec.nodes if n.id == node_id)
        state = run.nodes[node_id]
        state.state = 'done'
        state.end_window = at[0]
        match node:
            case TaskNode():
                assert state.step is not None
                state.view = state.step.view
            case SleepNode():
                state.view = ViewCompleted()
            case ChildNode():
                assert state.child is not None and state.child.end is not None
                state.view = end_view(state.child.end)
            case SignalWaitNode() | JoinNode():
                pass  # the view of a signal wait is set when it is resolved
        self.wake_up(run, spec, at)

    def node_join(self, node: Node) -> Join | None:
        match node:
            case JoinNode(join=join):
                return join
            case TaskNode(waits_for=join) | ChildNode(waits_for=join) | SignalWaitNode(waits_for=join) | SleepNode(waits_for=join):
                return join

    def wake_up(self, run: _Run, spec: Graph, at: Key) -> None:
        """One wake-up slice of a graph at `at`: skip, look at the end join (G4), dispatch, until nothing changes."""
        run.moment = at
        while run.end is None:
            self.skip_and_ready(run, spec, at)
            if self.join_status(run, spec.end.completes_when) == 'impossible':
                self.enter_ending(run, spec, at)
                return
            if not self.dispatch(run, spec, at):
                break
        if run.end is None and all(n.state == 'done' for n in run.nodes.values()):
            self.finish(run, EndCompleted(None))

    def skip_and_ready(self, run: _Run, spec: Graph, at: Key) -> None:
        """G2: a node whose join cannot hold is skipped; a join node whose join holds completes; a node whose join holds
        is ready. Repeats until no node changes (a skip can make another node skip)."""
        changed = True
        while changed:
            changed = False
            for node in spec.nodes:
                state = run.nodes[node.id]
                if state.state != 'waiting':
                    continue
                join = self.node_join(node)
                status = 'satisfied' if join is None else self.join_status(run, join)
                match status:
                    case 'pending':
                        pass
                    case 'impossible':
                        state.state = 'done'
                        state.view = ViewSkipped()
                        state.end_window = at[0]
                        changed = True
                    case 'satisfied' if isinstance(node, JoinNode):
                        state.state = 'done'
                        state.view = ViewCompleted()
                        state.end_window = at[0]
                        changed = True
                    case 'satisfied':
                        state.state = 'ready'
                        state.ready_window = at[0]

    def dispatch(self, run: _Run, spec: Graph, at: Key) -> bool:
        """Starts the ready nodes at `at`. Gives whether one of them ended at once (a signal wait that found its signal)."""
        ready = [node for node in spec.nodes if run.nodes[node.id].state == 'ready']
        ended_at_once = False
        tasks = [node for node in ready if isinstance(node, TaskNode)]
        task_ranks = {node.id: self.next_rank() for node in self.order_batch(run, tasks)}
        for node in ready:
            state = run.nodes[node.id]
            match node:
                case TaskNode():
                    self.start_task_node(run, node, state, at, task_ranks[node.id])
                case ChildNode(child=child):
                    state.child = self.start_run(child, run, False)
                    state.state = 'running'
                case SleepNode(units=units):
                    state.state = 'running'
                    run.events.append((window_start(at.window + units), node.id))
                case SignalWaitNode():
                    ended_at_once = self.start_signal_node(run, node, state, at) or ended_at_once
                case JoinNode():
                    raise AssertionError('a join node completes when its join holds')
        return ended_at_once

    def order_batch(self, run: _Run, tasks: list[TaskNode]) -> list[TaskNode]:
        """The order in which the task nodes of one wake-up were queued: the engine's order (`start_ranks`), a node that
        never began after the ones that did, node order among equals."""
        if len(tasks) < 2:
            return tasks
        ranks = self.choices.start_ranks
        after_every_rank = max(ranks.values(), default=-1) + 1
        position = {node.id: index for index, node in enumerate(tasks)}

        def rank_of(node: TaskNode) -> int:
            """The begin rank of the node's first attempt; a node that never began has none and sorts after every ranked one."""
            return ranks.get(node.work.path, after_every_rank)

        ordered = sorted(tasks, key=lambda node: (rank_of(node), position[node.id]))
        members = tuple(node.id for node in tasks)
        defaulted = all(node.work.path not in ranks for node in tasks)
        self.choice_points.append(
            OrderChoice(f'start_order:{run.path}:{",".join(members)}', members, tuple(n.id for n in ordered), defaulted)
        )
        return ordered

    def start_task_node(self, run: _Run, node: TaskNode, state: _Node, at: Key, first_rank: int | None = None) -> None:
        step = self.start_step(run, node.work, 'queued', first_rank)
        state.step = step
        state.view = step.view
        state.state = 'running'
        run.events.append((step.attempts[-1].key, node.id))
        has_outcome = any(isinstance(b, OutcomeOf) for b in node.bind)
        if has_outcome and isinstance(node.waits_for, (AnyOf, QuorumOf)):
            self.snapshots.append(_Snapshot(run, node.id, self.window))
        elif node.bind:
            self.node_inputs.append(_NodeInput(run.path, node.id, None))

    def start_signal_node(self, run: _Run, node: SignalWaitNode, state: _Node, at: Key) -> bool:
        """Gives whether the node ended at once (a buffered signal was taken)."""
        taken = self.take_buffered(run, node.signal, node.match_key)
        if taken is not None:
            self.facts[taken.event_index].consumed_by = node.id
            state.state = 'done'
            state.view = ViewCompleted()
            state.value = taken.payload
            state.has_value = True
            state.end_window = at[0]
            return True
        self.next_group += 1
        consumer = _Consumer(node.signal, node.match_key, node.id, self.window, self.next_group)
        run.consumers.append(consumer)
        state.consumer = consumer
        state.state = 'running'
        return False

    def enter_ending(self, run: _Run, spec: Graph, at: Key) -> None:
        """G4, G9: the end join can no longer hold. Nodes that have no task run or child are skipped. Everything open is
        ended: an attempt that has not begun is cancelled and none retries; a sleep and a signal wait are cancelled; a child
        is cancelled with the run. Every attempt that ran before `at` stays. Then the run ends `EndJoinNotMet`."""
        run.ending = True
        for node in spec.nodes:
            state = run.nodes[node.id]
            match state.state:
                case 'done':
                    continue
                case 'waiting' | 'ready':
                    state.view = ViewSkipped()
                case 'running':
                    state.view = ViewCancelled('parent_ended')
                    self.cancel_open_node(run, node, state, at)
            state.state = 'done'
            state.end_window = at[0]
        run.events = []
        self.finish(run, EndFailed(ViewEndJoinNotMet()))

    def cancel_open_node(self, run: _Run, node: Node, state: _Node, at: Key) -> None:
        match node:
            case TaskNode():
                step = state.step
                assert step is not None
                self.cut_task_node(run, step, at)
            case ChildNode():
                assert state.child is not None
                self.cancel_queue.append(_CancelRun(state.child))
            case SleepNode() | SignalWaitNode():
                pass
            case JoinNode():
                raise AssertionError('a join node is never running')

    def cut_task_node(self, run: _Run, step: _Step, at: Key) -> None:
        """The ending of a graph reaches a task node that has not ended. The attempts before `at` stay. The first later
        attempt (if there is one) did one of three things. On the test runtime its stepping order decides: the cancel comes
        first and the attempt never begins. A live engine has no order between a wake-up and an attempt, so the attempt may
        also have begun before the cancel reached it. The ending lets such an attempt finish. Only the cancel of an ended
        ancestor can stop it (the stop is cooperative: its body may have applied its effect). The engine's pick is the number of attempts that began
        (`ending_attempts:<path>`) and, when one began after `at`, how it ended (`ending_end:<path>`). Only an attempt that is due
        in the window of the ending can be in that race; an attempt due in a later window (a retry after a delay) cannot have
        begun, and no retry starts after an ending (G4): a retry that the attempt would have made is cancelled. When an ended
        ancestor cancels this graph in the same window, its cancel may have come before the graph's own ending, so any smaller
        number of attempts is allowed too."""
        final = step.attempts[-1]
        later = [a for a in step.attempts if a.key > at]
        kept = [a for a in step.attempts if a.key <= at]
        began = False
        if later:
            races_the_ending = later[0].key[0] == at[0]  # an attempt due in a later window cannot have begun (G4: no retry starts)
            most = len(kept) + 1 if self.case.runtime == 'live' and races_the_ending else len(kept)
            fewest = 0 if self.ancestor_ended(run) else len(kept)
            begun = int(self.pick(f'ending_attempts:{step.work.path}', frozenset(str(n) for n in range(fewest, most + 1))))
            began = begun > len(kept)
            kept = kept[:begun]
        if not began:
            step.attempts = kept
            step.natural_view = step.view = ViewCancelled('parent_ended')
        else:
            first = later[0]
            step.attempts = [*kept, first]
            ends = frozenset({'ran_to_end', 'stopped'}) if self.ancestor_ended(run) else frozenset({'ran_to_end'})
            ended = self.pick(f'ending_end:{step.work.path}', ends)
            match ended:
                case 'ran_to_end':
                    step.natural_view = step.view = _view_of(first) if first is final else ViewCancelled('parent_ended')
                case _:
                    step.natural_view = step.view = ViewCancelled('parent_ended')
                    step.stopped_attempt = True
                    step.stop_may_apply = first.result == 'ok'
        step.end_window = step.attempts[-1].window if step.attempts else at[0]

    def ancestor_ended(self, run: _Run) -> bool:
        """Whether the end of an ancestor reaches `run`: an ancestor has ended, and no run between them is kept running."""
        while run.parent is not None and not run.keep_running:
            run = run.parent
            if run.end is not None:
                return True
        return False

    def resolve_graph_signal_nodes(self) -> None:
        """At the start of a window, after the outside events: a signal wait node that was open before the window ends by
        its signal or by its timeout. Both facts are known now. It ends first in its window (`window_start`)."""
        for run in self.runs:
            if run.end is not None or not isinstance(run.spec, Graph):
                continue
            for node in run.spec.nodes:
                state = run.nodes[node.id]
                if not isinstance(node, SignalWaitNode) or state.state != 'running' or state.consumer is None:
                    continue
                consumer = state.consumer
                due = self.window >= consumer.opened_at + node.until
                options: set[str] = {'signal'} if consumer.delivered_event is not None else set()
                if due:
                    options.add('timeout')
                if options:
                    self.resolve_signal_node(run, node.id, frozenset(options))
                    run.events.append((window_start(self.window), node.id))

    def resolve_signal_node(self, run: _Run, node_id: str, allowed: frozenset[str]) -> None:
        state = run.nodes[node_id]
        consumer = state.consumer
        assert consumer is not None
        taken = self.pick(f'signal_wait:{run.path}.{node_id}', allowed)
        run.consumers = [c for c in run.consumers if c is not consumer]
        match taken:
            case 'signal':
                assert consumer.delivered_event is not None
                state.view = ViewCompleted()
                state.value = self.event_payload(consumer.delivered_event)
                state.has_value = True
            case _:
                self.timer_decided.add(run.path)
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
        self.make_hooks(window)
        for snapshot in self.snapshots:
            self.record_snapshot(snapshot, window)
        self.snapshots = []

    def make_hooks(self, window: int) -> None:
        """R18, R56: a step end hook starts a task run when a step with `hook=True` ends, in the end window of the step."""
        for run in self.runs:
            for step in list(run.steps):
                if not step.work.hook or step.work.path in self.hooks_made or step.end_window > window or step.held_open:
                    continue
                self.hooks_made.add(step.work.path)
                hook_work = Work(f'{step.work.path}.hook', 'gen_hook_task', (ScriptOk(),))
                hook = self.simulate_work(run, hook_work, 'queued', step.end_window, 0)
                hook.maker_override = step.work.path
                hook.possible = step.possible
                self.hook_steps.append(hook)

    def cancel_step(self, item: _CancelStep, window: int) -> None:
        """A cancel at the end of `window`. A step that ended earlier is untouched; one that ends in this window may have
        run before the cancel (a pick point); a later one is stopped."""
        step = item.step
        was_held = step.held_open
        if step.held_open:
            step.end_window = window
            step.held_open = False
        if step.end_window < window or isinstance(step.view, ViewCancelled):
            return
        if step.end_window == window and not was_held:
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
        for sent in run.sent:
            if sent.created == window:
                sent.step.possible = True
        for started in run.started:
            self.mark_possible(started, window)
        for child in run.children_started:
            if child.keep_running:
                self.mark_possible(child, window)
            else:
                self.cancel_queue.append(_CancelRun(child))

    def mark_possible(self, run: _Run, window: int) -> None:
        """A cancel in `window` may have kept `run` and what it made in this window from being made. What it makes in a later
        window follows the engine's fact (`never_existed`)."""
        if run.start == window:
            run.possible = True
        for step in run.steps:
            if step.start == window:
                step.possible = True
        for sent in run.sent:
            if sent.created == window:
                sent.step.possible = True
        for started in run.started:
            self.mark_possible(started, window)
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

    def node_value(self, run: _Run, node: Node) -> object:
        state = run.nodes[node.id]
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
            wakes = self.wake_causes(run)
            form: Literal['durable', 'graph'] = 'durable' if isinstance(run.spec, Durable) else 'graph'
            maker = run.starter.path if run.starter is not None else (None if run.parent is None else run.parent.path)
            runs[run.path] = RunExpectation(
                run.path,
                form,
                run.start,
                end,
                run.end_window,
                run.possible,
                wakes,
                maker,
                self.published_of(run, end),
                tuple(run.reads),
                QuarantinedByRaisedBody() if run.quarantined else NeverQuarantined(),
                run.current_version if isinstance(run.spec, Durable) else 1,
                run.segments,
            )
            for step in run.steps:
                works[step.work.path] = self.work_expectation(step)
        for sent in self.sent:
            works[sent.step.work.path] = self.work_expectation(sent.step)
        for hook_step in self.hook_steps:
            works[hook_step.work.path] = self.work_expectation(hook_step)
        if self.send_step is not None:
            works[self.send_step.work.path] = self.work_expectation(self.send_step)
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
            start_answer=self.start_answer,
            timer_decided=frozenset(self.timer_decided),
            send_answer=self.send_answer,
        )

    def published_of(self, run: _Run, end: RunEnd) -> PublishedExpectation:
        """What a read of the published value gives after the run ended."""
        if not run.published:
            return PublishedNone()
        if isinstance(end, EndCancelled):
            assert run.end_window is not None, f'a cancelled run without an end window: {run.path}'
            before_cancel = sum(1 for window in run.published_windows if window < run.end_window)
            return PublishedAnyPrefix(tuple(run.published), 0 if run.possible else before_cancel)
        return PublishedLatest(run.published[-1])

    def wake_causes(self, run: _Run) -> int:
        """The causes that wake `run` (G18: the end of a step, a child or an outside signal writes its inbox item and its
        wake-up in one transaction, so each wakes the run whether or not a wait uses it): the first wake, each resolved
        wait or timer, each step and child that the run made, each outside signal that the run accepted."""
        signals = sum(
            1
            for fact in self.facts.values()
            if fact.outcome in ('delivered', 'buffered', 'duplicate') and self.case.events[fact.event_index].kind.path == run.path
        )
        cancels = sum(
            1
            for fact in self.facts.values()
            if fact.outcome == 'applied' and self.case.events[fact.event_index].kind.path == run.path
        )
        own = len(run.steps) + len(run.children_started) + signals + cancels
        match run.spec:
            case Durable():
                return run.wakes + own + run.moves + (run.segments - 1)
            case Graph():
                return 1 + 2 * len(run.nodes) + own

    def check_lost_attempts_used(self, works: dict[str, WorkExpectation]) -> None:
        for path in self.choices.lost_attempts:
            if path not in works and self.choices.lost_attempts[path]:
                raise ModelRefusal(path, 'lost attempts were given for a task run that the model did not start')
        for path in self.choices.extra_database_starts:
            if path not in works and self.choices.extra_database_starts[path]:
                raise ModelRefusal(path, 'extra body starts were given for a task run that the model did not start')

    def loss_may_follow_body(self, step: _Step) -> bool:
        """Whether a lost attempt of `step` may have run its body before the loss (design 3.5). `AFTER_BEGIN_COMMIT` loses the
        attempt before its body ran; `BEFORE_END_COMMIT` loses a queued attempt after its body.
        `CHILD_PROCESS_DIES_IN_BODY` lets the body run to its end in the test runtime, and a live worker kills the child
        before the effect; a wake-up loss takes an inline step whose body ran in that wake-up. The case's faults decide: a lost
        attempt that no fault of the case can explain after a body gives no effect."""
        points = {fault.point for fault in self.case.faults}
        match step.kind:
            case 'queued':
                body_ran_and_child_died = self.case.runtime == 'test_runtime' and 'CHILD_PROCESS_DIES_IN_BODY' in points
                return 'BEFORE_END_COMMIT' in points or body_ran_and_child_died
            case 'inline':
                return bool(points & WAKE_UP_LOSS_POINTS)
            case 'database':
                return False

    def work_expectation(self, step: _Step) -> WorkExpectation:
        natural_ok = isinstance(step.natural_view, ViewCompleted)
        total = len(step.attempts)
        body_may_have_run = any(a.result == 'lost' for a in step.attempts) and self.loss_may_follow_body(step)
        cancel = step.uncertain_from
        if cancel is None:
            effect: EffectExpectation = 'required' if natural_ok else ('possible' if body_may_have_run else 'absent')
            low = high = total
        else:
            before = sum(1 for a in step.attempts if a.window < cancel)
            upto = sum(1 for a in step.attempts if a.window <= cancel)
            low, high = before, upto
            if not natural_ok or step.end_window > cancel:
                effect = 'possible' if body_may_have_run else 'absent'
            else:
                effect = 'required' if step.end_window < cancel else 'possible'
        if step.possible:
            low = 0
            effect = 'possible' if effect == 'required' else effect
        if step.stop_may_apply:
            effect = 'possible'
        maker = step.maker_override
        if maker is None:
            assert step.owner is not None, f'{step.work.path}: a step without an owner'
            maker = step.owner.path
        effect_kind = 'hook' if step.work.palette_task == 'gen_hook_task' else step.kind
        return WorkExpectation(
            step.work.path,
            (effect_kind, step.work.path),
            step.view,
            low,
            high,
            effect,
            maker,
            step.start,
            1 if step.stopped_attempt else 0,
            step.possible,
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

    def node_input_views(self) -> dict[str, tuple[View | object, ...]]:  # SAFETY: the inputs of a node are views or plain values, by node name
        found: dict[str, tuple[View | object, ...]] = {}  # SAFETY: the inputs of a node are views or plain values, by node name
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
