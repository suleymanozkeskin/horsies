# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-05: a rolling restart (a remote drain, then a SIGTERM drain) under a durable run."""

from __future__ import annotations

import asyncio
import signal
from datetime import datetime, timedelta
from enum import Enum
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WORKER_STOP_BOUND, WorkerProcess, live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_attempts_match_ledger, check_fresh_app_reads, describe_run, wait_for_end, worker_facts
from tests.e2e.scenarios.helpers_i import CHILD_KILL_WAIT, RECOVERED_WORK_BOUND, attempt_interval
from tests.e2e.scenarios.mix import lost_wake_up_codes, start_run, wait_body_starts
from tests.e2e.scenarios.programs.common import BEAT_INTERVAL, SHUTDOWN_WAIT_LIMIT, Mode
from tests.e2e.scenarios.programs.rolling_restart import (
    DRAIN_KEY,
    HELD_KEYS,
    LONG_KEY,
    QUICK_KEYS,
    STEP_ORDER,
    BatchDone,
    BatchIn,
    Program,
    StepDone,
    StepIn,
    hold_gate,
    program,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC, Mode.SHARED_THREAD)]
BATCH: Final = 'batch-1'
CLEAN_EXIT: Final = 0
"""The exit code of a worker that stopped after its drain (`WorkerExitCode.STOPPED`)."""

# The specification of FLT-05 (catalog entry): the eight steps each apply their effect once; the long step's first
# attempt is lost at the shutdown of its worker and runs again; every other step runs once.
EXPECTED_DONE: Final = BatchDone(batch_id=BATCH, keys=STEP_ORDER)
EXPECTED_EFFECTS: Final[dict[str, set[str]]] = {'quick': set(QUICK_KEYS), 'held': set(HELD_KEYS)}
EXPECTED_BODY_STARTS: Final = (
    {('quick', key): 1 for key in QUICK_KEYS} | {('held', DRAIN_KEY): 1} | {('held', LONG_KEY): 2}
)
NOT_LOST_WAKE_UP_ENDS: Final = frozenset({
    perennial.WakeUpEndCode.SUSPENDED, perennial.WakeUpEndCode.RE_ARMED, perennial.WakeUpEndCode.YIELDED,
    perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED, perennial.WakeUpEndCode.WORKER_SHUTDOWN_DRAIN_BOUND,
})
"""How the wake-ups of the run may end here: a wake-up suspends, ends the run, or (past the drain bound) is ended by the
shutdown. Any loss code (the worker declared dead, a lost child process) is a failure of the scenario."""


async def wait_worker_state(
    app: perennial.AsyncPerennial, pid: int, state: perennial.WorkerStateCode, *, what: str
) -> None:
    async def read() -> bool | None:
        health = await app.ops.health()
        if not isinstance(health, perennial.Found):
            return None
        for facts in health.value.workers:
            if isinstance(facts, perennial.WorkerFacts) and facts.pid == pid and facts.state is state:
                return True
        return None

    await wait_until(read, bound=STEP_BOUND, what=what)


BEATS_THAT_PROVE_A_READ_DRAIN: Final = 3
"""How many different beats of a worker prove that it has read a drain request that is already committed. The first beat
may be older than the request. The worker reads the request from the answer of the second beat, and it sends the third
beat only when it has handled that answer. So the third beat proves that its claim gate is closed."""


async def wait_drain_read(app: perennial.AsyncPerennial, pid: int) -> None:
    """Wait until the worker `pid` has read a drain request that is already committed. `DRAIN_REQUESTED` in
    `ops.health()` proves only the commit: until its next beat the worker may still claim."""
    beats: set[datetime] = set()

    async def read() -> bool | None:
        health = await app.ops.health()
        if not isinstance(health, perennial.Found):
            return None
        for facts in health.value.workers:
            if isinstance(facts, perennial.WorkerFacts) and facts.pid == pid:
                beats.add(facts.last_beat_at)
        return True if len(beats) >= BEATS_THAT_PROVE_A_READ_DRAIN else None

    await wait_until(read, bound=STEP_BOUND, what=f'the beats of worker {pid} that read its drain request')


async def step_refs(app: perennial.AsyncPerennial, prog: Program, run: Any) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """The task run ref of each step of the batch, by key: the steps of the run in the order of its code."""
    tasks = sorted((s for s in await inv.steps(app, run) if s.kind is perennial.StepKind.TASK), key=lambda s: s.number)
    # guarantee: L12
    assert len(tasks) == len(STEP_ORDER), f'{len(tasks)} task steps: {tasks}'
    refs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for key, step in zip(STEP_ORDER, tasks, strict=True):
        # guarantee: D54p
        assert isinstance(step.run, perennial.StepHasRun), f'step of {key}: {step}'
        definition = prog.held if key in HELD_KEYS else prog.quick
        # guarantee: D55p
        assert isinstance(step.run.run_id, perennial.TaskRunId), f'step of {key}: {step}'
        refs[key] = definition.ref(step.run.run_id)
    return refs


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_flt_05_a_remote_drain_and_a_sigterm_drain_lose_no_step_and_no_effect(
    scenario: Scenario, mode: Mode
) -> None:
    prog: Program = program(mode)
    locator = f'tests.e2e.scenarios.programs.rolling_restart:app_{mode.value}'
    worker_a = scenario.workers.start(locator, name='wA')
    async with open_app(prog.definitions, scenario.url) as app:
        id_a = await live_worker_id(app, worker_a.pid)
        run = await start_run(app, prog.onboarding_batch, BatchIn(batch_id=BATCH))
        await wait_body_starts(scenario.url, 'held', DRAIN_KEY, 1)  # A holds the step, its wake-up lingers or suspends

        # Step 1: the remote drain of A. Its running step is let finish; it claims nothing new; B takes the rest.
        drained = await app.ops.drain_worker(id_a, reason='flt05: rolling restart')
        # guarantee: R10
        assert isinstance(drained, perennial.Applied), drained
        worker_b = scenario.workers.start(locator, name='wB')
        id_b = await live_worker_id(app, worker_b.pid)
        await wait_worker_state(app, worker_a.pid, perennial.WorkerStateCode.DRAIN_REQUESTED, what='A in DRAIN_REQUESTED')
        await wait_drain_read(app, worker_a.pid)
        # guarantee: P4
        assert not any(e.effect == 'held' for e in ledger.effects(scenario.url)), 'the step of A ended before its gate opened'
        ledger.open_gate(scenario.url, hold_gate(DRAIN_KEY))
        a_exit = await wait_until(
            lambda: _exit_code(worker_a), bound=WORKER_STOP_BOUND, what='worker A to stop after its drain'
        )
        assert a_exit == CLEAN_EXIT, f'worker A exit code {a_exit}: {worker_a.log_tail()}'
        await wait_worker_state(app, worker_a.pid, perennial.WorkerStateCode.STOPPED, what='A in STOPPED')

        # Step 2: B runs the steps after the drain and holds the long step; A2 starts; B gets SIGTERM with the step still
        # at its gate, longer than its shutdown_wait_limit: the attempt is lost at the shutdown and runs on A2.
        await wait_body_starts(scenario.url, 'held', LONG_KEY, 1)
        worker_a2 = scenario.workers.start(locator, name='wA2')
        id_a2 = await live_worker_id(app, worker_a2.pid)
        b_exit = worker_b.terminate()
        assert b_exit == CLEAN_EXIT, f'worker B exit code {b_exit}: {worker_b.log_tail()}'
        await wait_body_starts(scenario.url, 'held', LONG_KEY, 2)  # the retry stands at the gate, on A2
        ledger.open_gate(scenario.url, hold_gate(LONG_KEY))
        end = await wait_for_end(app, run, bound=RECOVERED_WORK_BOUND)

        # The outcome: every step ran, in order, read the same on every surface.
        assert end == perennial.Completed(EXPECTED_DONE), f'{end}: {await describe_run(app, run)}'
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        inv.check_effects_once(scenario.url, EXPECTED_EFFECTS)
        inv.check_body_starts(scenario.url, EXPECTED_BODY_STARTS)

        # crash_traceable: which worker ran which step, and how the long step's first attempt ended.
        refs = await step_refs(app, prog, run)
        attempts = {key: await inv.attempts(app, ref) for key, ref in refs.items()}
        workers_of = {key: [a.worker for a in facts] for key, facts in attempts.items()}
        assert workers_of['k1'] == [id_a] and workers_of['k2'] == [id_a], workers_of
        assert workers_of[DRAIN_KEY] == [id_a], f'the step that A held at the drain did not finish on A: {workers_of}'
        for key in ('k4', 'k5'):
            assert workers_of[key] == [id_b], f'{key} ran on {workers_of[key]}, not on B: A claimed work after its drain'
        assert workers_of[LONG_KEY] == [id_b, id_a2], workers_of
        for key in ('k7', 'k8'):
            assert workers_of[key] == [id_a2], f'{key}: {workers_of[key]}'
        first_long, second_long = attempts[LONG_KEY]
        assert isinstance(first_long, perennial.AttemptEnded) and isinstance(first_long.end, perennial.AttemptEndedByEngine), first_long
        assert first_long.end.code is perennial.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN, first_long
        assert isinstance(second_long, perennial.AttemptEnded) and isinstance(second_long.end, perennial.AttemptCompleted), second_long
        assert attempt_interval(second_long)[0] >= first_long.end.ended_at, 'the retry began before the shutdown loss ended'
        for key in (*QUICK_KEYS, DRAIN_KEY):
            assert len(attempts[key]) == 1 and isinstance(attempts[key][0], perennial.AttemptEnded), f'{key}: {attempts[key]}'
            assert isinstance(attempts[key][0].end, perennial.AttemptCompleted), f'{key}: {attempts[key]}'
        inv.check_tokens_grow(scenario.url, 'held')
        await check_attempts_match_ledger(
            app, scenario.url,
            {('quick', key): refs[key] for key in QUICK_KEYS} | {('held', key): refs[key] for key in HELD_KEYS},
        )

        # The wake-ups: none was lost; each ended by a suspend or the end of the run, or by the drain bound.
        events = await inv.history(app, run)
        assert lost_wake_up_codes(events) == [], f'a wake-up was lost: {lost_wake_up_codes(events)}'
        ends = [e.ended_how for e in inv.events_of(events, perennial.WakeUpEndedEvent)]
        assert set(ends) <= NOT_LOST_WAKE_UP_ENDS, f'wake-up ends {ends}'
        wake_ups = inv.events_of(events, perennial.WakeUpEndedEvent)
        on_a = [w for w in wake_ups if w.worker == id_a]
        assert on_a and all(w.began_at <= drained.applied_at for w in on_a), (
            f'A began a wake-up after its drain request at {drained.applied_at}: {on_a}'
        )
        assert on_a[-1].ended_how in {perennial.WakeUpEndCode.SUSPENDED, perennial.WakeUpEndCode.WORKER_SHUTDOWN_DRAIN_BOUND}, on_a
        assert {w.worker for w in wake_ups} == {id_a, id_b, id_a2}, f'wake-ups ran on {[w.worker for w in wake_ups]}'
        await inv.check_no_stuck_run(app)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])
        _ = (id_b, id_a2)


async def _exit_code(worker: WorkerProcess) -> int | None:
    return worker.process.poll()


async def wait_until_worker_read_drain(
    app: perennial.AsyncPerennial, worker: perennial.WorkerId, requested_at: datetime
) -> None:
    """A worker learns of a remote drain from its next beat; `ops.health` shows DRAIN_REQUESTED before that. A beat after
    the request carries it, and the beat after that one shows that the worker ran with it."""
    seen = requested_at
    for _ in range(2):

        async def later_beat() -> datetime | None:
            beat = (await worker_facts(app, worker)).last_beat_at
            return beat if beat > seen else None

        seen = await wait_until(later_beat, bound=STEP_BOUND, what=f'a beat of {worker} after {seen}')


class StopKind(Enum):
    SIGTERM = 'sigterm'
    REMOTE_DRAIN = 'remote_drain'


NEW_WORK_WAIT: Final = timedelta(seconds=6)
"""Longer than one claim poll of a worker (5 s): a worker that still claims takes a waiting run within it."""


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('stop', [pytest.param(kind, id=kind.value) for kind in StopKind])
async def test_flt_05_a_stopping_worker_claims_nothing_and_ends_within_its_shutdown_wait_limit(
    scenario: Scenario, stop: StopKind
) -> None:
    prog: Program = program(Mode.SHARED_ASYNC)
    locator = 'tests.e2e.scenarios.programs.rolling_restart:app_shared_async'
    worker = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)
        held = await app.send(prog.held, StepIn(batch_id=BATCH, key='stop-held'))
        assert isinstance(held, perennial.Sent), held
        await wait_body_starts(scenario.url, 'held', 'stop-held', 1)  # the gate stays closed: only the limit ends it
        match stop:
            case StopKind.SIGTERM:
                stopped_at = ledger.database_time(scenario.url)
                worker.process.send_signal(signal.SIGTERM)
            case StopKind.REMOTE_DRAIN:
                drained = await app.ops.drain_worker(worker_id, reason='flt05: drain with a body at its gate')
                assert isinstance(drained, perennial.Applied), drained
                stopped_at = drained.applied_at
                await wait_worker_state(app, worker.pid, perennial.WorkerStateCode.DRAIN_REQUESTED, what='draining')
                await wait_until_worker_read_drain(app, worker_id, drained.applied_at)

        # The only worker is stopping and still alive, so a run that is sent now has no other worker.
        quick = await app.send(prog.quick, StepIn(batch_id=BATCH, key='stop-quick'))
        assert isinstance(quick, perennial.Sent), quick
        await asyncio.sleep(NEW_WORK_WAIT.total_seconds())
        assert worker.process.poll() is None, f'the worker stopped before its limit: {worker.log_tail()}'
        state = await app.state(quick.run)
        # guarantee: L12
        assert (
            isinstance(state, perennial.Found)
            and isinstance(state.value.state, perennial.TaskRunOpen)
            and state.value.state.code is perennial.TaskRunStateCode.WAITING
            and await inv.attempts(app, quick.run) == ()
        ), f'new run during the stop: {state}'

        exit_code = await wait_until(
            lambda: _exit_code(worker), bound=WORKER_STOP_BOUND, what='the worker to stop after its drain'
        )
        assert exit_code == CLEAN_EXIT, f'worker exit code {exit_code}: {worker.log_tail()}'
        first = (await inv.attempts(app, held.run))[0]
        assert isinstance(first, perennial.AttemptEnded) and isinstance(first.end, perennial.AttemptEndedByEngine), first
        assert first.end.code is perennial.BuiltInCode.ATTEMPT_LOST_AT_WORKER_SHUTDOWN, first
        drain_took = first.end.ended_at - stopped_at
        # The killed child may take CHILD_KILL_WAIT to exit, and the end is written within one beat.
        # guarantee: L12
        assert SHUTDOWN_WAIT_LIMIT <= drain_took <= SHUTDOWN_WAIT_LIMIT + CHILD_KILL_WAIT + BEAT_INTERVAL, f'drain within the wait limit: {drain_took}'

        scenario.workers.start(locator, name='w2')
        ledger.open_gate(scenario.url, hold_gate('stop-held'))
        assert await app.wait(quick.run, max_wait=RECOVERED_WORK_BOUND) == perennial.Completed(StepDone(key='stop-quick'))
        assert await app.wait(held.run, max_wait=RECOVERED_WORK_BOUND) == perennial.Completed(StepDone(key='stop-held'))
        await inv.check_no_stuck_run(app)
