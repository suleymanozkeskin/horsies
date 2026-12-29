# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The driver of a case on live workers (design 6.3): real processes, a real database, real time.

`run_live_case(plan)` creates a database, starts a worker, starts the case's root run and walks the case's windows:

1. wait for the quiet state (`live_quiet`): every open run waits for an outside cause, no task run is open;
2. send the window's outside events in case order;
3. after the last window, wait for the quiet state once more, then observe.

Faults take their live form (`live_filter.LiveFault`): the target task run is held at a ledger gate (`live_hold`). When its
body stands at the gate, the driver kills the whole worker tree (and starts a second worker, which recovers the lost
attempts) or only the child process of the body, then opens the gates. While a held body stands at its gate the state is
never quiet, so a fault is always fired inside a wait.

The observation is the one of the test runtime (`observe.observe`), read through the caller's app; the `drive` facts are
those of a live run (no engine steps). `read_defects` also holds the panic lines of the worker logs.
"""

from __future__ import annotations

import asyncio
import dataclasses
import pathlib
import tempfile
import time
from dataclasses import dataclass
from datetime import timedelta
from typing import Final, Literal

import perennial
import psycopg
from tests.conftest import create_temp_database, drop_temp_database
from tests.e2e.generated.case import Case, Mode, RepeatStart
from tests.e2e.generated.driver import Driven, EventReport, FaultReport, WindowReport, call_root_start, repeat_start, send_event
from tests.e2e.generated.live_app import locator_of
from tests.e2e.generated.live_filter import LiveFault, LivePlan
from tests.e2e.generated.live_hold import HOLD_VARIABLE, PLANT_VARIABLE, PlantedBug, gate_name, hold_text
from tests.e2e.generated.live_quiet import Busy, Quiet, QuietDefect, in_flight_task_runs, read_quiet
from tests.e2e.generated.observe import observe
from tests.e2e.generated.palette import Palette, palette
from tests.e2e.generated.runs import EngineFailure, index_runs, open_run_count
from tests.e2e.generated.tasks import DB_ROWS_SCHEMA
from tests.e2e.generated.views import JsonObject
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.harness import (
    POLL,
    WorkerProcess,
    Workers,
    live_worker_id,
    producer,
    wait_for_workers,
    when_range_open,
)
from tests.e2e.scenarios.mix import RECOVERY_BOUND, STEP_BOUND, kill_child

QUIET_BOUND: Final[timedelta] = STEP_BOUND
"""How long one wait for the quiet state may take without a kill: the bound of a step on a loaded machine
(`mix.STEP_BOUND`). A kill extends the wait to `RECOVERY_BOUND` from the kill: the death span, two reaper passes and the boot
of the second worker (`mix.RECOVERY_BOUND`)."""

PANIC_MARKER: Final[str] = 'panicked at'
"""A line of a worker log that holds this text is a panic of the engine (`engine_clean`)."""

BODY_KIND: Final[str] = 'queued'
"""The ledger kind of the bodies that a fault holds: queued palette tasks."""


@dataclass(frozen=True, slots=True)
class LiveStuck:
    """The live run did not reach the state that the driver waits for within its bound: a harness or product failure that the
    driver cannot tell apart; `detail` names what was seen last."""

    window: int
    waiting_for: Literal['quiet_state', 'second_worker']
    detail: str


@dataclass(frozen=True, slots=True)
class LiveTimes:
    """Seconds of each part of one live case: database and first worker, drive, observation, clean-up."""

    boot: float
    drive: float
    observe: float
    close: float

    @property
    def total(self) -> float:
        return self.boot + self.drive + self.observe + self.close


@dataclass(frozen=True, slots=True)
class LiveObserved:
    """A driven and observed live case. `problems`: what the clean-up found (child processes that outlived their worker)."""

    observation: JsonObject
    driven: Driven
    times: LiveTimes
    problems: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class LiveNotObserved:
    """No observation: the driver gave up (`LiveStuck`) or the engine refused a call of the driver."""

    failure: LiveStuck | EngineFailure
    seed: str
    times: LiveTimes
    log_tails: str


LiveResult = LiveObserved | LiveNotObserved


class _Faults:
    """The live faults of a case: which are still held, which were killed. A fault fires when its body stands at its gate."""

    def __init__(self, plan: LivePlan, url: str, workers: Workers, app: perennial.AsyncPerennial, worker_env: dict[str, str]) -> None:
        self.url = url
        self.workers = workers
        self.app = app
        self.worker_env = worker_env
        self.mode: Mode = plan.case.mode
        self.pending: list[LiveFault] = list(plan.faults)
        self.reports: dict[int, FaultReport] = {
            f.case_index: FaultReport(plan.case.faults[f.case_index].step_index, f.point, None, None, False) for f in plan.faults
        }
        self.kills = 0
        self.replacements = 0
        self.last_kill_at: float | None = None

    def _starts_of(self, path: str) -> list[ledger.BodyStart]:
        return [s for s in ledger.body_starts(self.url, BODY_KIND) if s.key == path]

    def _applies_of(self, path: str) -> int:
        """How often a body applied its effect for `path`: the first apply and every repeat."""
        first = sum(1 for e in ledger.effects(self.url) if e.effect == BODY_KIND and e.key == path)
        again = sum(1 for r in ledger.repeats(self.url) if r.effect == BODY_KIND and r.key == path)
        return first + again

    def _at_gate(self, fault: LiveFault) -> int | None:
        """The pid of the newest body of `fault` when it stands at its gate; `None` while it has not reached it. The newest
        body is the one that can be alive: an earlier one was taken by a kill. A body stands at the gate after its effect
        when it applied one: every start has an apply."""
        starts = self._starts_of(fault.path)
        if not starts:
            return None
        pid = starts[-1].pid
        match fault.form:
            case 'kill_worker_tree_before_effect' | 'kill_child_before_effect':
                return pid
            case 'kill_worker_tree_after_effect':
                return pid if self._applies_of(fault.path) >= len(starts) else None

    def _owner_of(self, pid: int) -> WorkerProcess | None:
        for worker in self.workers.started:
            if worker.alive() and pid in {member.pid for member in worker.descendants()}:
                return worker
        return None

    def _open_gate(self, fault: LiveFault) -> None:
        ledger.open_gate(self.url, gate_name(fault.stage, fault.path))

    async def fire_due(self) -> LiveStuck | EngineFailure | None:
        """Fires the faults whose bodies stand at their gates, all together, once no other attempt is in flight: a kill of a
        worker takes every attempt it holds, so a held body must be the only attempt that a worker holds (each fault takes
        one attempt, design 3.5). Gives `LiveStuck` when the second worker does not come up."""
        ready: list[tuple[LiveFault, WorkerProcess, int]] = []
        for fault in self.pending:
            pid = self._at_gate(fault)
            owner = None if pid is None else self._owner_of(pid)
            if pid is not None and owner is not None:  # no owner: the body ended between the two reads
                ready.append((fault, owner, pid))
        if not ready:
            return None
        in_flight = await in_flight_task_runs(self.app)
        if isinstance(in_flight, EngineFailure):
            return in_flight
        if in_flight != len(ready):
            return None  # another attempt is in flight: wait until the held bodies stand alone
        for fault, owner, pid in ready:
            self.pending.remove(fault)
            stuck = await self._kill(fault, owner, pid)
            if stuck is not None:
                return stuck
        return None

    async def _kill(self, fault: LiveFault, owner: WorkerProcess, pid: int) -> LiveStuck | None:
        step_index = self.reports[fault.case_index].step_index
        self.reports[fault.case_index] = FaultReport(step_index, fault.point, self.kills, self.kills, False)
        self.kills += 1
        match fault.form:
            case 'kill_worker_tree_before_effect' | 'kill_worker_tree_after_effect':
                if owner.alive():  # an earlier fault of this firing may have taken this worker's tree already
                    owner.kill_tree()
                    self.replacements += 1
                    second = self.workers.start(
                        locator_of(self.mode), name=f'replacement{self.replacements}', env=self.worker_env
                    )
                    try:
                        await live_worker_id(self.app, second.pid)
                    except AssertionError as late:
                        return LiveStuck(0, 'second_worker', str(late))
            case 'kill_child_before_effect':
                kill_child(owner, pid)
        self._open_gate(fault)
        self.last_kill_at = time.monotonic()
        return None

    def finish(self) -> None:
        """Opens the gates of the faults that were never reached (their bodies may still start)."""
        for fault in self.pending:
            self._open_gate(fault)
        self.pending = []


async def _wait_quiet(
    app: perennial.AsyncPerennial, pal: Palette, faults: _Faults, window: int
) -> Quiet | LiveStuck | EngineFailure:
    """Waits for the quiet state; fires the faults whose bodies stand at their gates meanwhile."""
    deadline = time.monotonic() + QUIET_BOUND.total_seconds()
    last = 'no read yet'
    while True:
        stuck = await faults.fire_due()
        if stuck is not None:
            return stuck
        if faults.last_kill_at is not None:
            deadline = max(deadline, faults.last_kill_at + RECOVERY_BOUND.total_seconds())
        read = await read_quiet(app, pal)
        match read:
            case Quiet():
                return read
            case EngineFailure():
                return read
            case Busy(subject=subject, cause=cause):
                last = f'{subject}: {cause}'
            case QuietDefect(call=call, subject=subject, text=text):
                last = f'{call} {subject} raised a defect: {text}'
        if time.monotonic() >= deadline:
            return LiveStuck(window, 'quiet_state', last)
        await asyncio.sleep(POLL.total_seconds())


def _panic_lines(workers: Workers) -> list[JsonObject]:
    """Every line of every worker log that holds `PANIC_MARKER`, as a read defect (`engine_clean`)."""
    found: list[JsonObject] = []
    for worker in workers.started:
        text = worker.log_path.read_text(encoding='utf-8', errors='replace')
        for line in text.splitlines():
            if PANIC_MARKER in line:
                found.append({'call': 'worker.log', 'subject': worker.name, 'text': line.strip()})
    return found


async def _start_root(plan: LivePlan, pal: Palette, app: perennial.AsyncPerennial) -> perennial.Started | EngineFailure:
    """Starts the root run; waits while a fresh database has no id range open yet."""
    case = plan.case
    started = await when_range_open(lambda: call_root_start(app, pal, case))
    if not isinstance(started, perennial.Started):
        return EngineFailure('app.start', repr(started))
    return started


async def _send_window(app: perennial.AsyncPerennial, pal: Palette, case: Case, window: int) -> list[EventReport] | EngineFailure:
    """Sends the outside events of `window` in case order."""
    sent: list[EventReport] = []
    for index, event in enumerate(case.events):
        if event.window == window:
            report = (
                await repeat_start(app, pal, case, index, event)
                if isinstance(event.kind, RepeatStart)
                else await send_event(app, pal, index, event)
            )
            if isinstance(report, EngineFailure):
                return report
            sent.append(report)
    return sent


async def _drive(
    plan: LivePlan,
    pal: Palette,
    app: perennial.AsyncPerennial,
    faults: _Faults,
    started: perennial.Started,
    window_zero: list[EventReport],
) -> Driven | LiveStuck | EngineFailure:
    """Walks the windows after the root started. `window_zero`: the events of window 0, which `drive_live` sent before the
    workers ran (a window-0 event reaches a run that has not worked yet, as on the test runtime)."""
    case = plan.case
    reports: list[WindowReport] = []
    events: list[EventReport] = list(window_zero)
    event_windows = sorted({event.window for event in case.events})
    for window in event_windows:
        if window == 0:
            reports.append(WindowReport(0, 0, 0, 0))
            continue
        began = time.monotonic()
        quiet = await _wait_quiet(app, pal, faults, window)
        if isinstance(quiet, (LiveStuck, EngineFailure)):
            return quiet
        sent = await _send_window(app, pal, case, window)
        if isinstance(sent, EngineFailure):
            return sent
        events.extend(sent)
        reports.append(WindowReport(window, 0, 0, round(time.monotonic() - began)))
    final_window = event_windows[-1] + 1 if event_windows else 0
    began = time.monotonic()
    quiet = await _wait_quiet(app, pal, faults, final_window)
    if isinstance(quiet, (LiveStuck, EngineFailure)):
        return quiet
    reports.append(WindowReport(final_window, 0, 0, round(time.monotonic() - began)))
    faults.finish()
    open_runs = await open_run_count(app)
    if isinstance(open_runs, EngineFailure):
        return open_runs
    indexed = await index_runs(app, pal)
    if isinstance(indexed, EngineFailure):
        return indexed
    root = next(h for h in indexed.values() if h.workflow_ref is not None and h.workflow_ref.id == started.run.id)
    return Driven(
        root=root,
        started_how='started',
        send_started_how=None,
        steps=0,
        windows=tuple(reports),
        faults=tuple(faults.reports[index] for index in sorted(faults.reports)),
        events=tuple(events),
        ended_all=open_runs == 0,
    )


async def _boot_and_start(
    plan: LivePlan, pal: Palette, app: perennial.AsyncPerennial, workers: Workers, worker_env: dict[str, str]
) -> tuple[perennial.Started, list[EventReport]] | EngineFailure:
    """Boots the first worker, starts the root and sends the events of window 0. Gives the started root and the reports of
    the window-0 events.

    With no window-0 event the worker boots first. With one, a worker boots only to open the id range of the database
    (a fresh database has none) and stops; the root starts and the events are sent while no worker runs, and then the
    worker that serves the case boots. So a window-0 event reaches a run that has not worked yet, as on the test runtime."""
    case = plan.case
    locator = locator_of(case.mode)
    if not any(event.window == 0 for event in case.events):
        workers.start(locator, name='first', env=worker_env)
        await wait_for_workers(app, 1)
        started = await _start_root(plan, pal, app)
        return started if isinstance(started, EngineFailure) else (started, [])
    opener = workers.start(locator, name='range_opener', env=worker_env)
    await live_worker_id(app, opener.pid)
    opener.terminate()
    started = await _start_root(plan, pal, app)
    if isinstance(started, EngineFailure):
        return started
    sent = await _send_window(app, pal, case, 0)
    if isinstance(sent, EngineFailure):
        return sent
    first = workers.start(locator, name='first', env=worker_env)
    await live_worker_id(app, first.pid)
    return started, sent


async def drive_live(plan: LivePlan, url: str, workers: Workers, planted: PlantedBug) -> LiveResult:
    """Runs the case of `plan` on live workers in the database `url` and observes it. The caller owns the database, the
    workers' folder and the stop of the workers (`run_live_case` does all three)."""
    case = plan.case
    assert case.runtime == 'live', f'seed {case.seed}: a live case has runtime live, not {case.runtime}'
    pal = palette(case.mode)
    # The palette is one object per mode in the process, and its logs belong to the process that runs bodies. A live case runs its
    # bodies in worker processes, so these logs hold only what an earlier test-runtime case of the same process left behind.
    pal.read_log.clear()
    pal.send_log.clear()
    pal.start_log.clear()
    pal.hook_log.clear()
    worker_env: dict[str, str] = {PLANT_VARIABLE: planted.value}
    if plan.held_gates:
        worker_env[HOLD_VARIABLE] = hold_text(plan.held_gates)
    started = time.monotonic()
    with psycopg.connect(url, autocommit=True) as connection:
        connection.execute(DB_ROWS_SCHEMA)
    app = producer(pal.definitions, url)
    async with app:
        booting = await _boot_and_start(plan, pal, app, workers, worker_env)
        booted = time.monotonic()
        if isinstance(booting, EngineFailure):
            return LiveNotObserved(booting, case.seed, LiveTimes(booted - started, 0.0, 0.0, 0.0), workers.tails())
        root_started, window_zero = booting
        faults = _Faults(plan, url, workers, app, worker_env)
        driven = await _drive(plan, pal, app, faults, root_started, window_zero)
        driven_at = time.monotonic()
        if not isinstance(driven, Driven):
            return LiveNotObserved(driven, case.seed, LiveTimes(booted - started, driven_at - booted, 0.0, 0.0), workers.tails())
        observation = await observe(case, pal, app, url, driven)
        observed_at = time.monotonic()
    if isinstance(observation, EngineFailure):
        return LiveNotObserved(
            observation, case.seed, LiveTimes(booted - started, driven_at - booted, observed_at - driven_at, 0.0), workers.tails()
        )
    defects = observation['read_defects']
    assert isinstance(defects, list)
    defects.extend(_panic_lines(workers))
    times = LiveTimes(booted - started, driven_at - booted, observed_at - driven_at, 0.0)
    return LiveObserved(observation, driven, times, ())


async def run_live_case(plan: LivePlan, planted: PlantedBug = PlantedBug.NONE) -> LiveResult:
    """Creates a database and a folder for the worker logs, drives the case live, and drops the database."""
    admin_url, name, url = create_temp_database()
    try:
        ledger.install(url)
        with tempfile.TemporaryDirectory(prefix='perennial-genlive-') as folder:
            workers = Workers(url, pathlib.Path(folder), extra_env={})
            result: LiveResult | None = None
            try:
                result = await drive_live(plan, url, workers, planted)
            finally:
                closing = time.monotonic()
                problems = tuple(workers.close())
                close_seconds = time.monotonic() - closing
            match result:
                case LiveObserved():
                    return dataclasses.replace(
                        result, times=dataclasses.replace(result.times, close=close_seconds), problems=problems
                    )
                case LiveNotObserved():
                    return dataclasses.replace(result, times=dataclasses.replace(result.times, close=close_seconds))
    finally:
        drop_temp_database(admin_url, name)
