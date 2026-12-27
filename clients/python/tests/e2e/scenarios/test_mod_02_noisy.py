# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""MOD-02: a body that spoils a shared child (a blocked event loop, a thread that never ends) beside a durable wake-up."""

from __future__ import annotations

from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, check_fresh_app_reads
from tests.e2e.scenarios.helpers_j import attempts_of_run, starts_of, wait_child_modes
from tests.e2e.scenarios.mix import LOOP_BLOCK_BOUND, send_task, start_run, task_step_run, wait_body_starts
from tests.e2e.scenarios.programs.common import BEAT_INTERVAL, Mode
from tests.e2e.scenarios.programs.noisy import (
    HOLD_GATE,
    SNAPSHOT_SEEN_DRAIN,
    THREAD_CULPRIT_TIMEOUT,
    Held,
    Hold,
    InlineLost,
    Spoil,
    Spoiled,
    Watched,
    program,
)

KEY: Final = 'run-4'
SHARED_MODES: Final = [pytest.param(Mode.SHARED_ASYNC, id='shared_async'), pytest.param(Mode.SHARED_THREAD, id='shared_thread')]
HELD_STEP_NUMBER: Final = 1
"""The step number of the queued step of `watch` (the first call of its body)."""
ENDINGS_THAT_ARE_NOT_LOSSES: Final = frozenset({
    perennial.WakeUpEndCode.SUSPENDED, perennial.WakeUpEndCode.RE_ARMED, perennial.WakeUpEndCode.YIELDED,
    perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED,
})
"""The wake-up ends of a run that nothing hurt."""


def expected_codes(mode: Mode) -> tuple[perennial.BuiltInCode, perennial.BuiltInCode, perennial.WakeUpEndCode]:
    """The specification (README rule 4, spec 4.10): the culprit's first attempt, the neighbour's first attempt, and the
    end of the neighbour wake-up."""
    match mode:
        case Mode.SHARED_ASYNC:
            return (
                perennial.BuiltInCode.TASK_BLOCKED_EVENT_LOOP, perennial.BuiltInCode.NEIGHBOUR_BLOCKED_LOOP,
                perennial.WakeUpEndCode.KILLED_AS_NEIGHBOUR_OF_BLOCKED_LOOP,
            )
        case Mode.SHARED_THREAD:
            return (
                perennial.BuiltInCode.TASK_STUCK, perennial.BuiltInCode.NEIGHBOUR_STUCK,
                perennial.WakeUpEndCode.KILLED_AS_NEIGHBOUR_OF_STUCK_OCCUPANT,
            )
        case Mode.ISOLATED:
            raise ValueError('MOD-02 has no isolated case')


def end_code(attempt: perennial.AttemptEnded) -> perennial.BuiltInCode:
    # guarantee: X5
    assert isinstance(attempt.end, perennial.AttemptEndedByEngine), attempt
    code = attempt.end.code
    # guarantee: X6
    assert isinstance(code, perennial.BuiltInCode), attempt
    return code


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', SHARED_MODES)
async def test_mod_02_a_spoiled_shared_child_kills_its_neighbours_and_the_durable_run_still_completes(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    culprit_code, neighbour_code, wake_up_code = expected_codes(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.noisy:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)
        root = await start_run(app, prog.watch, Hold(key=KEY))
        await wait_body_starts(scenario.url, 'step', KEY, 1)
        await wait_body_starts(scenario.url, 'inline', KEY, 1)  # the wake-up holds its seat in the shared child
        step_run = await task_step_run(app, root, HELD_STEP_NUMBER, prog.held_step)
        culprit = await send_task(app, prog.culprit, Spoil(key=KEY))
        await wait_body_starts(scenario.url, 'culprit', KEY, 1)
        # The worker finds the spoiled child, kills it, and the neighbours start again.
        for body in ('step', 'culprit'):
            await wait_body_starts(scenario.url, body, KEY, 2)
        first = {body: starts_of(scenario.url, body, KEY)[0].pid for body in ('step', 'inline', 'culprit')}
        second = {body: starts_of(scenario.url, body, KEY)[1].pid for body in ('step', 'culprit')}
        # guarantee: X7
        assert len(set(first.values())) == 1, f'the three bodies did not share one child: {first}'
        # guarantee: D60p
        assert second['culprit'] != second['step'], f'the culprit retried in the neighbours child: {second}'
        # guarantee: B08
        assert second['culprit'] != first['culprit'], 'the culprit retried in the child that was killed'
        if mode is Mode.SHARED_ASYNC:
            await wait_child_modes(
                app, worker.pid, {second['culprit']}, perennial.ExecutionKind.ISOLATED,
                what='shared_async: the async culprit retries on an isolated seat',
            )

        ledger.open_gate(scenario.url, HOLD_GATE)
        end = await app.wait(root, max_wait=LOOP_BLOCK_BOUND)
        culprit_end = await app.wait(culprit, max_wait=LOOP_BLOCK_BOUND)
        expected = Watched(key=KEY, step=Held(key=KEY), inline=InlineLost(code=neighbour_code.value))
        assert end == perennial.Completed(expected), end
        assert culprit_end == perennial.Completed(Spoiled(key=KEY)), culprit_end

        # outcome_everywhere
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        task_end = await app.state(culprit)
        assert isinstance(task_end, perennial.Found) and task_end.value.state == perennial.RunEnded(end=perennial.RunEndKind.COMPLETED)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(root, end), (culprit, culprit_end)])
        # effects_once, bodies_bounded
        inv.check_effects_once(scenario.url, {'step': {KEY}, 'culprit': {KEY}})
        inv.check_body_starts(scenario.url, {('step', KEY): 2, ('inline', KEY): 1, ('culprit', KEY): 2})
        inv.check_tokens_grow(scenario.url, 'step')
        inv.check_tokens_grow(scenario.url, 'culprit')
        # history_matches_effects, crash_traceable
        await check_attempts_match_ledger(app, scenario.url, {('step', KEY): step_run, ('culprit', KEY): culprit})
        for name, run, code in (('culprit', culprit, culprit_code), ('neighbour step', step_run, neighbour_code)):
            attempts = await attempts_of_run(app, run)
            assert len(attempts) == 2, f'{name}: {attempts}'
            assert attempts[0].worker == worker_id, f'{name}: ended on {attempts[0].worker}'
            assert isinstance(attempts[1].end, perennial.AttemptCompleted), f'{name}: {attempts[1]}'
            # guarantee: R16
            assert end_code(attempts[0]) is code, f'{name}: first attempt ended {end_code(attempts[0])}, expected {code}'
        events = await inv.history(app, root)
        ends = [e.ended_how for e in inv.events_of(events, perennial.WakeUpEndedEvent)]
        hurt = [code for code in ends if code not in ENDINGS_THAT_ARE_NOT_LOSSES]
        assert hurt == [wake_up_code], f'the wake-up ends that a spoiled child caused: {hurt}, expected one {wake_up_code}'
        # The kill was not counted: the worker's crash limit is 1, so a counted crash would quarantine the run; the
        # root ended COMPLETED with no quarantine event, and no_stuck_run (below) reads no quarantined run.
        assert inv.events_of(events, perennial.WorkflowRunQuarantinedEvent) == [], events
        root_state = await app.state(root)
        assert isinstance(root_state, perennial.Found) and root_state.value.state == perennial.RunEnded(
            end=perennial.RunEndKind.COMPLETED
        ), root_state
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_mod_02_a_draining_thread_child_takes_no_new_task_and_its_neighbours_end_at_the_drain_bound(
    scenario: Scenario,
) -> None:
    drain = SNAPSHOT_SEEN_DRAIN
    prog = program(Mode.SHARED_THREAD, drain)
    worker = scenario.workers.start('tests.e2e.scenarios.programs.noisy:app_shared_thread_long_drain', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        root = await start_run(app, prog.watch, Hold(key=KEY))
        await wait_body_starts(scenario.url, 'step', KEY, 1)
        await wait_body_starts(scenario.url, 'inline', KEY, 1)
        step_run = await task_step_run(app, root, HELD_STEP_NUMBER, prog.held_step)
        culprit = await send_task(app, prog.culprit, Spoil(key=KEY))
        await wait_body_starts(scenario.url, 'culprit', KEY, 1)
        stuck_pid = starts_of(scenario.url, 'culprit', KEY)[0].pid

        async def draining() -> perennial.DrainClockRunning | None:
            for child in await inv.draining_children(app):
                if child.pid == stuck_pid and isinstance(child.drain, perennial.DrainClockRunning):
                    return child.drain
            return None

        clock = await wait_until(draining, bound=LOOP_BLOCK_BOUND, what='the child of the stuck thread reads DRAINING')
        quick = await send_task(app, prog.quick, Hold(key=KEY))
        quick_end = await app.wait(quick, max_wait=LOOP_BLOCK_BOUND)
        assert quick_end == perennial.Completed(Held(key=KEY)), quick_end
        quick_starts = starts_of(scenario.url, 'quick', KEY)
        # guarantee: X6
        assert len(quick_starts) == 1 and quick_starts[0].pid != stuck_pid, f'new task on the draining child: {(stuck_pid, quick_starts)}'
        (quick_attempt,) = await attempts_of_run(app, quick)
        assert isinstance(quick_attempt.end, perennial.AttemptCompleted), quick_attempt

        # The neighbour stands at its gate, so only the kill at the drain bound can end its first attempt.
        async def neighbour_ended() -> perennial.AttemptEnded | None:
            attempts = await inv.attempts(app, step_run)
            return attempts[0] if attempts and isinstance(attempts[0], perennial.AttemptEnded) else None

        # Five drain bounds: a worker that keeps the child too long fails at the drain assertion, not at this wait.
        step_first = await wait_until(neighbour_ended, bound=5 * drain.max_drain_time, what='the neighbour ended')
        culprit_first = (await inv.attempts(app, culprit))[0]
        assert isinstance(culprit_first, perennial.AttemptEnded) and culprit_first.began_at is not None, culprit_first
        # A thread is stuck when it did not stop after its timeout and its cancel grace: the clock starts then.
        assert clock.started_at >= culprit_first.began_at + THREAD_CULPRIT_TIMEOUT, (clock, culprit_first)
        drained_for = step_first.end.ended_at - clock.started_at
        # The worker sees the drain bound at a beat, so one beat lies between the bound and the end.
        # guarantee: X5
        # guarantee: X6
        assert drain.max_drain_time - BEAT_INTERVAL <= drained_for <= drain.max_drain_time + BEAT_INTERVAL, (
            f'drain bound of the stuck child: {(drained_for, culprit_first, step_first)}'
        )
        await wait_body_starts(scenario.url, 'step', KEY, 2)
        ledger.open_gate(scenario.url, HOLD_GATE)
        assert await app.wait(culprit, max_wait=LOOP_BLOCK_BOUND) == perennial.Completed(Spoiled(key=KEY))
        end = await app.wait(root, max_wait=LOOP_BLOCK_BOUND)
        assert isinstance(end, perennial.Completed), end
        await inv.check_no_stuck_run(app)
