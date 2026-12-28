# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The driver of a case on the test runtime (design 3.2, 3.3).

Window `w` starts at `base + w * TIME_UNIT`. The outside events of a later window are sent in case order `EVENT_HEADROOM`
before its start, and no engine step runs between them and the jump to the start. Then the window settles: the driver steps
the engine one step at a time (so it counts steps and arms each fault before its step index), and between two idle runs it
advances the clock by `SETTLE_STEP` until a run to idle does no work past `SETTLE_ZONE`. When nothing more can be due in
the zone, the rest of it passes in one advance (`idle_settle_steps`). A case that leaves the grid is a harness
failure (`GridViolation`), reported apart from product failures.

The driver reads the state of the engine only through the public surfaces: the run lists, the inputs, the health.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Final, Literal

import perennial
from tests.e2e.generated.bounds import (
    EVENT_HEADROOM_SECONDS,
    IDLE_STEPS,
    KEY_KEEP_LONG_UNITS,
    MAX_WINDOWS,
    RUN_TO_IDLE_REAL_SECONDS_MAXIMUM,
    SETTLE_STEP_SECONDS,
    SETTLE_ZONE_SECONDS,
    TIME_UNIT_SECONDS,
    WINDOW_REAL_SECONDS_MAXIMUM,
)
from tests.e2e.generated.case import (
    Case,
    Durable,
    Event,
    Fault,
    CancelRun,
    KeyedStart,
    MoveToVersion,
    PauseRun,
    PlainStart,
    ResumeRun,
    RepeatStart,
    RunningStepsName,
    SendKey,
    SendSignal,
)
from tests.e2e.generated.model import DeliveryOutcome
from tests.e2e.generated.interpreter_support import SendRecord
from tests.e2e.generated.palette import Palette
from tests.e2e.generated.palette_types import (
    GenAsk,
    GenError,
    GenNote,
    GenTight,
    KeyedGenAsk,
    KeyedGenNote,
    KeyedGenTight,
    NodeValue,
    RunIn,
    RunSummary,
)
from tests.e2e.generated.program_text import run_input, work_input
from tests.e2e.generated.runs import EngineFailure, RunHandle, index_runs, open_run_count

SETTLE_STEP: Final = timedelta(seconds=SETTLE_STEP_SECONDS)
SETTLE_ZONE: Final = timedelta(seconds=SETTLE_ZONE_SECONDS)
TIME_UNIT: Final = timedelta(seconds=TIME_UNIT_SECONDS)
WINDOW_REAL_MAXIMUM: Final = timedelta(seconds=WINDOW_REAL_SECONDS_MAXIMUM)
EVENT_HEADROOM: Final = timedelta(seconds=EVENT_HEADROOM_SECONDS)
RUN_TO_IDLE_REAL_MAXIMUM: Final = timedelta(seconds=RUN_TO_IDLE_REAL_SECONDS_MAXIMUM)


@dataclass(frozen=True, slots=True)
class FaultReport:
    """What happened to one fault of the case.

    - `armed_at_step`: the engine step before which the driver armed it; `None`: the case ended before that step.
    - `fired_at_step`: the step after which a fresh worker was seen (the engine died and recovered); `None`: not seen. The
      point `CHILD_PROCESS_DIES_IN_BODY` replaces no worker: its firing is read from the attempts.
    - `superseded`: another fault was armed before this one fired (the engine keeps one armed point).
    """

    step_index: int
    point: str
    armed_at_step: int | None
    fired_at_step: int | None
    superseded: bool


@dataclass(frozen=True, slots=True)
class EventReport:
    """What an outside event did: the model's delivery word, and the engine's own answer text."""

    index: int
    window: int
    outcome: DeliveryOutcome
    answer: str


@dataclass(frozen=True, slots=True)
class WindowReport:
    """The cost of one window: engine steps that did work, the `SETTLE_STEP`s of test time that passed (`advances`), real
    seconds (rounded to a whole number)."""

    window: int
    working_steps: int
    advances: int
    real_seconds: int


StartedHow = Literal['started', 'replayed', 'maybe_started']
"""How the first call of the root start answered: `started` is `Started`, `replayed` is `AlreadyStarted`."""
SendStartedHow = Literal['sent', 'replayed', 'maybe_started']
"""How the outside keyed send root answered."""


@dataclass(frozen=True, slots=True)
class Driven:
    """The case was driven to the end of its last window."""

    root: RunHandle
    started_how: StartedHow
    send_started_how: SendStartedHow | None
    steps: int
    windows: tuple[WindowReport, ...]
    faults: tuple[FaultReport, ...]
    events: tuple[EventReport, ...]
    ended_all: bool


@dataclass(frozen=True, slots=True)
class GridViolation:
    """The case left the time grid: a harness failure, not a product failure."""

    window: int
    cause: Literal['step_cap', 'work_after_zone', 'work_after_idle', 'window_too_slow', 'run_to_idle_too_slow', 'clock_behind']
    detail: str


DriveResult = Driven | GridViolation | EngineFailure


class _Counter:
    """The engine steps taken so far and the fault bookkeeping. `pending` holds `(index in the case, fault)`."""

    def __init__(self, faults: tuple[Fault, ...]) -> None:
        self.steps = 0
        self.pending: list[tuple[int, Fault]] = sorted(enumerate(faults), key=lambda item: item[1].step_index)
        self.armed: tuple[int, Fault] | None = None
        self.reports: dict[int, FaultReport] = {
            index: FaultReport(fault.step_index, fault.point, None, None, False) for index, fault in enumerate(faults)
        }
        self.baseline: frozenset[object] = frozenset()
        self.latest_work = timedelta(0)
        """The latest test time after a window start at which a step did work, over all windows so far."""

    def take_due(self) -> list[tuple[int, Fault]]:
        """The faults whose step index is the next step. They leave the pending list."""
        due = [item for item in self.pending if item[1].step_index == self.steps]
        self.pending = [item for item in self.pending if item[1].step_index != self.steps]
        return due

    def pass_idle_steps(self, count: int) -> None:
        """Counts `count` engine steps that were not run because nothing was due. No fault is due at one of them."""
        assert not self.fault_due_within(count), f'a fault is due in the {count} steps after step {self.steps}'
        self.steps += count

    def fault_due_within(self, count: int) -> bool:
        """Whether a fault is due at one of the next `count` steps."""
        return any(self.steps <= fault.step_index < self.steps + count for _, fault in self.pending)

    def mark(self, index: int, *, armed: bool = False, fired: bool = False, superseded: bool = False) -> None:
        report = self.reports[index]
        self.reports[index] = FaultReport(
            report.step_index,
            report.point,
            self.steps if armed else report.armed_at_step,
            self.steps if fired else report.fired_at_step,
            True if superseded else report.superseded,
        )


async def live_worker_ids(app: perennial.AsyncPerennial) -> frozenset[object] | EngineFailure:
    health = await app.ops.health()
    if not isinstance(health, perennial.Found):
        return EngineFailure('ops.health', repr(health))
    return frozenset(w.id for w in health.value.workers if w.state is perennial.WorkerStateCode.LIVE)


def _signal_payload(kind: SendSignal) -> GenNote | GenTight | GenAsk:
    keyed = kind.match_key is not None
    match kind.signal:
        case 'GenNote':
            return KeyedGenNote(text=kind.payload) if keyed else GenNote(text=kind.payload)
        case 'GenTight':
            return KeyedGenTight(word=kind.payload) if keyed else GenTight(word=kind.payload)
        case 'GenAsk':
            return KeyedGenAsk(question=kind.payload) if keyed else GenAsk(question=kind.payload)


async def _signal(app: perennial.AsyncPerennial, ref: perennial.AnyWorkflowRunRef, kind: SendSignal) -> object:
    """The outside signal of an event. A dedup key is passed only when the event has one."""
    payload = _signal_payload(kind)
    if isinstance(payload, GenAsk):
        assert isinstance(ref, perennial.DurableRunRef), f'request-reply signal GenAsk requires a durable run, got {ref}'
        if kind.dedup_key is None:
            return await app.signal(ref, payload, match_key=kind.match_key)
        return await app.signal(ref, payload, match_key=kind.match_key, dedup_key=kind.dedup_key)
    if kind.dedup_key is None:
        return await app.signal(ref, payload, match_key=kind.match_key)
    return await app.signal(ref, payload, match_key=kind.match_key, dedup_key=kind.dedup_key)


def _delivery_word(delivery: perennial.SignalDelivery) -> DeliveryOutcome:
    match delivery:
        case perennial.SignalDelivery.DELIVERED:
            return 'delivered'
        case perennial.SignalDelivery.BUFFERED:
            return 'buffered'
        case perennial.SignalDelivery.DUPLICATE:
            return 'duplicate'


def _delivery_of(answer: object) -> DeliveryOutcome:  # SAFETY: the answer of an app call on the test runtime, of the classes of the call that the function matches
    """The model's delivery word for the engine's answer to an outside signal."""
    match answer:
        case perennial.Signaled(sent=sent):
            return _delivery_word(sent.delivery)
        case perennial.NotSignaled(reason=perennial.SignalBufferFull()):
            return 'buffer_full'
        case perennial.NotSignaled(reason=perennial.SignalDedupKeyConflict()):
            return 'conflict'
        case perennial.NotSignaled(reason=perennial.RunAlreadyEnded()):
            return 'run_ended'
        case perennial.NotSignaled(reason=perennial.SignalRefusedWorkflowRunEnding()):
            return 'run_ending'
        case _:
            raise AssertionError(f'a signal answer that the driver has no delivery word for: {answer!r}')


def _running_steps(name: RunningStepsName) -> perennial.RunningSteps:
    match name:
        case 'LET_RUNNING_STEPS_FINISH':
            return perennial.RunningSteps.LET_RUNNING_STEPS_FINISH
        case 'STOP_RUNNING_STEPS':
            return perennial.RunningSteps.STOP_RUNNING_STEPS


def _command_word(answer: object) -> DeliveryOutcome:  # SAFETY: the answer of an app call on the test runtime, of the classes of the call that the function matches
    """The model's word for the engine's answer to an outside command."""
    match answer:
        case perennial.Applied():
            return 'applied'
        case perennial.AlreadyInTargetState():
            return 'already_in_target_state'
        case perennial.NotApplied(reason=perennial.RunAlreadyEnded()):
            return 'run_already_ended'
        case perennial.NotApplied(reason=perennial.CommandNotAllowedInState()):
            return 'not_allowed_in_state'
        case _:
            raise AssertionError(f'a command answer that the driver has no word for: {answer!r}')


def _move_word(answer: object) -> DeliveryOutcome:  # SAFETY: the answer of an app call on the test runtime, of the classes of the call that the function matches
    match answer:
        case perennial.VersionMoveRecorded():
            return 'move_recorded'
        case perennial.NotApplied(reason=perennial.CommandNotAllowedInState()):
            return 'not_allowed_in_state'
        case perennial.NotApplied(reason=perennial.RunAlreadyEnded()):
            return 'run_already_ended'
        case _:
            raise AssertionError(f'a move-to-version answer that the driver has no word for: {answer!r}')


async def send_event(
    app: perennial.AsyncPerennial, pal: Palette, index: int, event: Event
) -> EventReport | EngineFailure:
    """Sends one outside event of a case through `app` (the test runtime's app, or a live caller's) and gives the model's
    word for the answer."""
    kind = event.kind
    indexed = await index_runs(app, pal)
    if isinstance(indexed, EngineFailure):
        return indexed
    target = indexed.get(kind.path)
    if target is None or target.workflow_ref is None:
        return EventReport(index, event.window, 'not_sent', f'no run at {kind.path}')
    match kind:
        case SendSignal():
            answer = await _signal(app, target.workflow_ref, kind)
            return EventReport(index, event.window, _delivery_of(answer), type(answer).__name__)
        case RepeatStart():
            raise AssertionError('a repeat of the root start is sent by `repeat_start`, which has the case')
        case CancelRun(running_steps=running_steps):
            answer = await app.cancel(
                target.workflow_ref, running_steps=_running_steps(running_steps), reason='generated case'
            )
            return EventReport(index, event.window, _command_word(answer), type(answer).__name__)
        case PauseRun():
            answer = await app.pause(target.workflow_ref, reason='generated case')
            return EventReport(index, event.window, _command_word(answer), type(answer).__name__)
        case ResumeRun():
            answer = await app.resume(target.workflow_ref, reason='generated case')
            return EventReport(index, event.window, _command_word(answer), type(answer).__name__)
        case MoveToVersion(version=version):
            ref = target.workflow_ref
            assert isinstance(ref, perennial.DurableRunRef), f'a version move of a non-durable run {event.kind.path}'
            answer = await app.move_to_version(ref, version=version, reason='generated case')
            return EventReport(index, event.window, _move_word(answer), type(answer).__name__)


@dataclass(frozen=True, slots=True)
class _StepCap:
    """A run to idle that needed `IDLE_STEPS` steps without going idle."""


async def _run_to_idle(runtime: perennial.TestRuntime, counter: _Counter) -> int | EngineFailure | _StepCap:
    """Steps until a step does no work; arms the faults before their steps. Gives the steps that did work."""
    worked = 0
    for _ in range(IDLE_STEPS):
        failure = await _arm_due(runtime, counter)
        if failure is not None:
            return failure
        stepped = await runtime.run_next()
        if isinstance(stepped, perennial.Err):
            return EngineFailure('test_runtime.step', repr(stepped.error))
        counter.steps += 1
        failure = await _note_fired(runtime, counter)
        if failure is not None:
            return failure
        if not stepped.value:
            return worked
        worked += 1
    return _StepCap()


async def _arm_due(runtime: perennial.TestRuntime, counter: _Counter) -> EngineFailure | None:
    """Arms the fault that is due before the next step. The engine keeps one armed point: an earlier fault that is still
    armed, or due in the same step, is superseded (design 3.3)."""
    due = counter.take_due()
    if not due:
        return None
    if counter.armed is not None:
        counter.mark(counter.armed[0], superseded=True)
        counter.armed = None
    for index, _ in due[:-1]:
        counter.mark(index, armed=True, superseded=True)
    index, fault = due[-1]
    baseline = await live_worker_ids(runtime.app)
    if isinstance(baseline, EngineFailure):
        return baseline
    counter.baseline = baseline
    runtime.crash_at(perennial.CrashPoint[fault.point])
    counter.armed = (index, fault)
    counter.mark(index, armed=True)
    return None


async def _note_fired(runtime: perennial.TestRuntime, counter: _Counter) -> EngineFailure | None:
    """After a step with an armed fault: a changed set of live workers means that the engine died and recovered. The point
    `CHILD_PROCESS_DIES_IN_BODY` replaces no worker; its firing is read from the attempts."""
    if counter.armed is None or counter.armed[1].point == 'CHILD_PROCESS_DIES_IN_BODY':
        return None
    now = await live_worker_ids(runtime.app)
    if isinstance(now, EngineFailure):
        return now
    if now != counter.baseline:
        counter.mark(counter.armed[0], fired=True)
        counter.armed = None
        counter.baseline = now
    return None


def overrun_of(real: timedelta, bound: timedelta) -> timedelta | None:
    """How far `real` is past `bound`, or `None` when it is inside."""
    return real - bound if real > bound else None


def idle_settle_steps(elapsed: timedelta, worked: int, counter: _Counter) -> int:
    """How many `SETTLE_STEP`s the next advance of the clock takes: 1, or all that are left of the zone.

    All that are left when nothing was due in a whole step past `counter.latest_work`. A fast retry, a lease and a recovery are
    due within one step of the work that made them. A timer of whole units is due as late in its window as the work that made
    it was in an earlier one, plus less than one step of real time. So the steps between would run the engine with nothing to
    do. They still count as engine steps, so a fault keeps its step; when a fault is due at one of them, the driver takes them
    one by one. Work that is due all the same is the grid violation `work_after_idle`."""
    left = -(-(SETTLE_ZONE - elapsed) // SETTLE_STEP)
    if worked > 0 or elapsed <= counter.latest_work or left <= 1 or counter.fault_due_within(left - 1):
        return 1
    return left


async def _settle(
    runtime: perennial.TestRuntime, counter: _Counter, window: int, window_started: float
) -> WindowReport | EngineFailure | GridViolation:
    """Settles one window. `window_started`: the monotonic time at which the window began (its clock jump and its outside
    events count toward its real time). Each run to idle and the whole window are measured against their bounds."""
    elapsed = timedelta(0)
    working = 0
    advances = 0
    steps = 1
    while True:
        idle_started = time.monotonic()
        worked = await _run_to_idle(runtime, counter)
        idle_overrun = overrun_of(timedelta(seconds=time.monotonic() - idle_started), RUN_TO_IDLE_REAL_MAXIMUM)
        if idle_overrun is not None:
            return GridViolation(
                window, 'run_to_idle_too_slow', f'one run to idle took {idle_overrun} more than {RUN_TO_IDLE_REAL_MAXIMUM} of real time'
            )
        if isinstance(worked, _StepCap):
            return GridViolation(window, 'step_cap', f'{IDLE_STEPS} engine steps in one run to idle')
        if isinstance(worked, EngineFailure):
            return worked
        working += worked
        if worked > 0 and steps > 1:
            return GridViolation(window, 'work_after_idle', f'work at {elapsed} after the window start, after an advance over {steps} steps')
        if worked > 0:
            counter.latest_work = max(counter.latest_work, elapsed)
        if worked > 0 and elapsed >= SETTLE_ZONE + SETTLE_STEP:
            return GridViolation(window, 'work_after_zone', f'work at {elapsed} after the window start')
        if worked == 0 and elapsed >= SETTLE_ZONE:
            break
        steps = idle_settle_steps(elapsed, worked, counter)
        advanced = await runtime.clock.advance(SETTLE_STEP * steps)
        if isinstance(advanced, perennial.Err):
            return EngineFailure('clock.advance', repr(advanced.error))
        counter.pass_idle_steps(steps - 1)
        elapsed += SETTLE_STEP * steps
        advances += steps
    real = timedelta(seconds=time.monotonic() - window_started)
    window_overrun = overrun_of(real, WINDOW_REAL_MAXIMUM)
    if window_overrun is not None:
        return GridViolation(window, 'window_too_slow', f'{real} of real time in one window: {window_overrun} more than {WINDOW_REAL_MAXIMUM}')
    return WindowReport(window, working, advances, round(real.total_seconds()))


async def _jump_to(runtime: perennial.TestRuntime, target: datetime, window: int) -> EngineFailure | GridViolation | None:
    now = await runtime.clock.now()
    if isinstance(now, perennial.Err):
        return EngineFailure('clock.now', repr(now.error))
    ahead = target - now.value
    if ahead <= timedelta(0):
        return GridViolation(window, 'clock_behind', f'the clock is {-ahead} past the start of the window')
    advanced = await runtime.clock.advance(ahead)
    if isinstance(advanced, perennial.Err):
        return EngineFailure('clock.advance', repr(advanced.error))
    return None


def root_key(case: Case) -> perennial.Once:
    """The key of the keyed start of the root: one per case, kept for the whole clock span of a case (`KEY_KEEP_LONG_UNITS`
    windows), so a repeat in any window finds it."""
    return perennial.Once(f'gen-root-{case.seed}', keep=TIME_UNIT * KEY_KEEP_LONG_UNITS)


def root_workflow(
    case: Case, pal: Palette
) -> perennial.DurableFunction[RunIn, RunSummary, GenError] | perennial.Graph[RunIn, NodeValue]:
    """The workflow definition of the root run."""
    match case.program:
        case Durable(version=1):
            return pal.workflows.durable_v1
        case Durable(version=2):
            return pal.workflows.durable_v2
        case _:
            return pal.workflows.graph


async def call_root_start(app: perennial.AsyncPerennial, pal: Palette, case: Case) -> object:
    """The call that starts the root: unkeyed, or keyed. It arms nothing: a lost reply is armed by `drive` before the call."""
    workflow = root_workflow(case, pal)
    match case.root_start:
        case PlainStart():
            return await app.start(workflow, run_input(case.program))
        case KeyedStart():
            return await app.start_keyed(workflow, run_input(case.program), key=root_key(case))


async def _start_root(case: Case, pal: Palette, runtime: perennial.TestRuntime) -> object:
    """The first call that starts the root, with the reply of the committed start lost once when the case says so."""
    match case.root_start:
        case KeyedStart(lose_first_reply=lose):
            match lose:
                case True:
                    runtime.lose_next_reply(perennial.CallName.START)
                case False:
                    pass
        case PlainStart():
            pass
    return await call_root_start(runtime.app, pal, case)


def _repeat_word(answer: object) -> DeliveryOutcome:  # SAFETY: the answer of an app call on the test runtime, of the classes of the call that the function matches
    match answer:
        case perennial.AlreadyStarted():
            return 'replayed'
        case perennial.KeyConflict():
            return 'key_conflict'
        case perennial.MaybeKeyedStarted():
            return 'maybe_started'
        case _:
            return 'not_sent'


async def repeat_start(app: perennial.AsyncPerennial, pal: Palette, case: Case, index: int, event: Event) -> EventReport:
    """The same keyed start of the root again, with the input of the case or with another input (the text of the case and one
    more space), and the model's word for the answer. `not_sent` for any answer that is neither a replay, a key conflict nor a `MaybeKeyedStarted` (the
    checker then names the difference)."""
    kind = event.kind
    assert isinstance(kind, RepeatStart), f'event {index} is not a repeat of the root start'
    given = run_input(case.program)
    sent = given if kind.same_input else RunIn(text=given.text + ' ')
    answer = await app.start_keyed(root_workflow(case, pal), sent, key=root_key(case))
    return EventReport(index, event.window, _repeat_word(answer), type(answer).__name__)


def _task_of(pal: Palette, name: str) -> object:
    match name:
        case 'gen_task_none':
            return pal.tasks.gen_task_none
        case 'gen_task_declared':
            return pal.tasks.gen_task_declared
        case 'gen_task_loss':
            return pal.tasks.gen_task_loss
        case 'gen_task_exponential':
            return pal.tasks.gen_task_exponential
        case 'gen_task_slow':
            return pal.tasks.gen_task_slow
        case 'gen_task_fanout':
            return pal.tasks.gen_task_fanout
        case 'gen_task_refuse':
            return pal.tasks.gen_task_refuse
        case 'gen_task_wait':
            return pal.tasks.gen_task_wait
        case _:
            raise AssertionError(f'unknown palette task {name}')


def _once_of(key: SendKey) -> perennial.Once:
    match key.keep:
        case 'forever':
            return perennial.Once.forever(key.text)
        case 'long':
            return perennial.Once(key.text, keep=TIME_UNIT * KEY_KEEP_LONG_UNITS)


async def start_root_send(
    case: Case, pal: Palette, runtime: perennial.TestRuntime
) -> SendStartedHow | None | EngineFailure:
    """Starts the outside keyed send root when the case has one; loses its reply once when the case says so."""
    root = case.root_send
    if root is None:
        return None
    if root.lose_first_reply:
        runtime.lose_next_reply(perennial.CallName.SEND)
    task = _task_of(pal, root.work.palette_task)
    answer = await runtime.app.send_keyed(task, work_input(root.work, 'queued'), key=_once_of(root.key))  # type: ignore[arg-type]  # SAFETY: `_task_of` gives the palette task by name as `object`; `send_keyed` takes a `Task`
    match answer:
        case perennial.Sent(run=run) | perennial.AlreadySent(run=run):
            pal.send_log.append(SendRecord('caller', root.work.path, root.work.palette_task, run))
            return 'replayed' if isinstance(answer, perennial.AlreadySent) else 'sent'
        case perennial.MaybeKeyedSent():
            return 'maybe_started'
        case _:
            return EngineFailure('app.send_keyed', repr(answer))


async def drive(case: Case, pal: Palette, runtime: perennial.TestRuntime) -> DriveResult:
    """Runs `case` on `runtime` window by window. The ledger tables and the database-step table exist already."""
    counter = _Counter(case.faults)
    base = await runtime.clock.now()
    if isinstance(base, perennial.Err):
        return EngineFailure('clock.now', repr(base.error))
    failure = await _arm_due(runtime, counter)
    if failure is not None:
        return failure
    started = await _start_root(case, pal, runtime)
    match started:
        case perennial.Started():
            started_how: StartedHow = 'started'
        case perennial.AlreadyStarted():
            started_how = 'replayed'
        case perennial.MaybeStarted() | perennial.MaybeKeyedStarted():
            started_how = 'maybe_started'
        case _:
            return EngineFailure('app.start', repr(started))
    send_how = await start_root_send(case, pal, runtime)
    if isinstance(send_how, EngineFailure):
        return send_how
    return await _windows(case, pal, runtime, counter, base.value, started.run, started_how, send_how)


async def _windows(
    case: Case,
    pal: Palette,
    runtime: perennial.TestRuntime,
    counter: _Counter,
    base: datetime,
    root_ref: perennial.DurableRunRef[object, object, object] | perennial.GraphRunRef[object, object],
    started_how: StartedHow,
    send_started_how: SendStartedHow | None,
) -> DriveResult:
    reports: list[WindowReport] = []
    events: list[EventReport] = []
    last_event_window = max((e.window for e in case.events), default=0)
    ended_all = False
    for window in range(MAX_WINDOWS):
        window_started = time.monotonic()
        window_start = base + TIME_UNIT * window
        window_events = [(index, event) for index, event in enumerate(case.events) if event.window == window]
        if window > 0 and window_events:
            failure = await _jump_to(runtime, window_start - EVENT_HEADROOM, window)
            if failure is not None:
                return failure
        for index, event in window_events:
            sent = (
                await repeat_start(runtime.app, pal, case, index, event)
                if isinstance(event.kind, RepeatStart)
                else await send_event(runtime.app, pal, index, event)
            )
            if isinstance(sent, EngineFailure):
                return sent
            events.append(sent)
        if window > 0:
            failure = await _jump_to(runtime, window_start, window)
            if failure is not None:
                return failure
        settled = await _settle(runtime, counter, window, window_started)
        if isinstance(settled, (EngineFailure, GridViolation)):
            return settled
        reports.append(settled)
        open_runs = await open_run_count(runtime.app)
        if isinstance(open_runs, EngineFailure):
            return open_runs
        ended_all = open_runs == 0
        if ended_all and window >= last_event_window:
            break
    indexed = await index_runs(runtime.app, pal)
    if isinstance(indexed, EngineFailure):
        return indexed
    root = next(h for h in indexed.values() if h.workflow_ref is not None and h.workflow_ref.id == root_ref.id)
    return Driven(
        root=root,
        started_how=started_how,
        send_started_how=send_started_how,
        steps=counter.steps,
        windows=tuple(reports),
        faults=_fault_reports(case.faults, counter),
        events=tuple(events),
        ended_all=ended_all,
    )


def _fault_reports(faults: tuple[Fault, ...], counter: _Counter) -> tuple[FaultReport, ...]:
    return tuple(counter.reports[index] for index in range(len(faults)))
