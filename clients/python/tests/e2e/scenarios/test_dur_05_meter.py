# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-05 (durable): a meter rolls into new segments and moves to version 2, with a worker killed before the
roll; a run that ignores the segment size quarantines."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final, Never

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    STEP_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    describe_run,
    live_worker_id,
    wait_for_end,
)
from tests.e2e.scenarios.helpers_g import pids_of
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.meter import (
    GREEDY_SEGMENT_STEPS,
    ROLL_GATE,
    TOTAL_USAGES,
    Billed,
    GreedyIn,
    GreedyOut,
    DEFAULT_SEGMENT_STEPS,
    GREEDY_STEPS,
    PROBE_SLEEP,
    ProbeIn,
    ProbeOut,
    MeterIn,
    MeterOut,
    Program,
    Usage,
    program,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.SHARED_ASYNC, Mode.SHARED_THREAD)]

CUSTOMER: Final = 'c1'
# The specification of DUR-05: usage n bills 10 * n cents; version 1 has 12 steps per segment and a usage takes 3 of
# them (the record of the steps left, the wait and the bill), so with the roll below 5 steps left, version 1 bills 3
# usages (12 - 3 * 3 = 3 < 5; after 2 usages 6 are left).
CENTS_OF_USAGE: Final = {n: 10 * n for n in range(1, TOTAL_USAGES + 1)}
EXPECTED_TOTAL_CENTS: Final = sum(CENTS_OF_USAGE.values())
USAGES_IN_FIRST_SEGMENT: Final = 3
EXPECTED_STEPS_LEFT: Final = (12, 9, 6, 3, 1_000)
"""The steps left at each record of them: version 1 before each of its three usages and before its checkpoint, then
version 2 at its first line, which has recorded no step of the new segment (1,000: a version that names no limit)."""
REPEATED_KEYS: Final = (2, 9)
"""Usages that the caller sends a second time with the same dedup key."""


async def segment_full_run(
    app: perennial.AsyncPerennial, prog: Program, name: str
) -> perennial.DurableRunRef[GreedyIn, GreedyOut, Never]:
    """Start a greedy run and wait until it is quarantined SEGMENT_FULL, with its fifth recorded value as its last step."""
    started = await when_range_open(lambda: app.start(prog.greedy, GreedyIn(name=name)))
    assert isinstance(started, perennial.Started), started
    run = started.run

    async def quarantined() -> perennial.WorkflowRunQuarantined | None:
        read = await app.state(run)
        assert isinstance(read, perennial.Found), read
        status = read.value.state
        return status if isinstance(status, perennial.WorkflowRunQuarantined) else None

    status = await wait_until(quarantined, bound=STEP_BOUND, what=f'the greedy run {name} quarantined')
    assert status.code is perennial.WorkflowRunStateCode.QUARANTINED, status
    assert status.quarantine.reason is perennial.QuarantineReason.SEGMENT_FULL, status
    recorded = [s for s in await inv.steps(app, run) if s.kind is perennial.StepKind.RECORDED_VALUE]
    assert len(recorded) == GREEDY_SEGMENT_STEPS, recorded
    return run


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_05_a_meter_rolls_into_a_new_segment_on_version_2_through_a_kill_and_a_greedy_run_quarantines(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.meter:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed_worker = await live_worker_id(app, first.pid)
        started = await when_range_open(
            lambda: app.start(prog.meter_v1, MeterIn(customer=CUSTOMER, billed=0, cents=0, steps_left=()))
        )
        # guarantee: D45p
        assert isinstance(started, perennial.Started), started
        run = started.run

        # The usages come with dedup keys; the repeats of two keys are reported DUPLICATE and never consumed.
        deliveries: list[perennial.SignalDelivery] = []
        for number, cents in CENTS_OF_USAGE.items():
            sent = await app.signal(run, Usage(usage_id=f'u{number}', cents=cents), dedup_key=f'u{number}')
            # guarantee: D46p
            assert isinstance(sent, perennial.Signaled), sent
            deliveries.append(sent.sent.delivery)
            # guarantee: D47p
            assert sent.sent.delivery in (perennial.SignalDelivery.DELIVERED, perennial.SignalDelivery.BUFFERED), sent
        for number in REPEATED_KEYS:
            again = await app.signal(
                run, Usage(usage_id=f'u{number}', cents=CENTS_OF_USAGE[number]), dedup_key=f'u{number}'
            )
            # guarantee: D49p
            assert isinstance(again, perennial.Signaled), again
            assert again.sent.delivery is perennial.SignalDelivery.DUPLICATE, again

        # Version 1 bills its usages, then stands in the inline step before the roll: kill the worker there.
        async def checkpoint_stands() -> bool | None:
            return True if ledger.body_starts(scenario.url, 'checkpoint') else None

        try:
            await wait_until(checkpoint_stands, bound=STEP_BOUND, what='the checkpoint standing at its gate')
        except AssertionError as failure:
            raise AssertionError(
                f'{failure}: {await describe_run(app, run)}; bills {[e.key for e in ledger.effects(scenario.url)]}'
            ) from failure
        first_try = ledger.body_starts(scenario.url, 'checkpoint')
        assert len(first_try) == 1 and first_try[0].pid in pids_of(first), first_try
        billed_before_roll = {e.key for e in ledger.effects(scenario.url) if e.effect == 'bill'}
        # guarantee: R33p
        assert billed_before_roll == {f'u{n}' for n in range(1, USAGES_IN_FIRST_SEGMENT + 1)}, billed_before_roll
        run_id_before_roll = run.id
        before_roll = await inv.history(app, run)
        # guarantee: D03p
        assert before_roll and all(e.run_id == run_id_before_roll for _, e in before_roll), before_roll
        # guarantee: D48p
        assert len(inv.events_of(before_roll, perennial.WorkflowRunStartedEvent)) == 1, before_roll
        first.kill_tree()
        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        ledger.open_gate(scenario.url, ROLL_GATE)

        end = await wait_for_end(app, run, bound=RECOVERY_BOUND)
        assert isinstance(end, perennial.Completed), f'{end}: {await describe_run(app, run)}'
        # The values come from the record: the wake-up that rolled replayed all four of version 1, in a new process.
        # guarantee: D50p
        assert end.value.steps_left == EXPECTED_STEPS_LEFT, end
        # guarantee: D53p
        assert end.value == MeterOut(
            customer=CUSTOMER, usages=TOTAL_USAGES, cents=EXPECTED_TOTAL_CENTS, steps_left=EXPECTED_STEPS_LEFT
        ), end

        # outcome_everywhere; the run keeps its id and reads version 2.
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])
        state = await app.state(run)
        # guarantee: X02p
        assert isinstance(state, perennial.Found) and state.value.workflow_version == 2, state
        assert state.value.workflow_name == prog.meter_v2.name

        # history_matches_effects: one roll; no quarantine; the wake-ups that the kill ended name the killed worker.
        events = await inv.history(app, run)
        assert run.id == run_id_before_roll
        assert events and all(e.run_id == run.id for _, e in events), events
        assert len(inv.events_of(events, perennial.WorkflowRunStartedEvent)) == 1, events
        wake_ups = inv.events_of(events, perennial.WakeUpEndedEvent)
        rolls = [w for w in wake_ups if w.ended_how is perennial.WakeUpEndCode.NEW_SEGMENT]
        assert len(rolls) == 1, [w.ended_how for w in wake_ups]
        causes = await inv.state_causes(app, run)
        assert not any('QUARANTINE' in cause.value for cause in causes), causes
        await inv.check_lost_wake_ups(app, run, killed_worker)

        # effects_once, bodies_bounded: each usage billed once; the checkpoint started twice (one try lost).
        inv.check_effects_once(scenario.url, {'bill': {f'u{n}' for n in CENTS_OF_USAGE}})
        expected_starts: dict[tuple[str, str], int] = {('bill', f'u{n}'): 1 for n in CENTS_OF_USAGE}
        expected_starts[('checkpoint', CUSTOMER)] = 2
        inv.check_body_starts(scenario.url, expected_starts)
        # The steps of two segments never share an operation key (step numbers restart in each segment).
        keys = [e.operation_key for e in ledger.effects(scenario.url) if e.effect == 'bill']
        assert len(set(keys)) == TOTAL_USAGES, keys

        # history_matches_effects: each bill step has one task run with one completed attempt and its effect.
        bill_steps = [s for s in await inv.steps(app, run) if s.kind is perennial.StepKind.TASK]
        assert len(bill_steps) == TOTAL_USAGES, bill_steps
        bill_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        bill_task_reads: list[tuple[Any, object]] = []
        for number, step in enumerate(bill_steps, start=1):
            usage_id = f'u{number}'
            found = await app.step(run, step.number, prog.bill_usage)
            assert isinstance(found, perennial.Found) and found.value.outcome == perennial.Completed(Billed(usage_id=usage_id)), (
                usage_id, found,
            )
            made = await inv.step_run_id(app, run, step.number, prog.bill_usage)
            assert made is not None, f'{usage_id}: bill step made no run'
            ref = prog.bill_usage.ref(made)
            bill_runs[('bill', usage_id)] = ref
            bill_task_end = await app.wait(ref, max_wait=timedelta(0))
            assert bill_task_end == perennial.Completed(Billed(usage_id=usage_id)), (usage_id, bill_task_end)
            bill_task_reads.append((ref, bill_task_end))
        await check_attempts_match_ledger(app, scenario.url, bill_runs)
        await check_fresh_app_reads(prog.definitions, scenario.url, bill_task_reads)

        # The inline checkpoint: first try lost with the killed worker and recovered, second try completed.
        inline_steps = [s for s in await inv.steps(app, run) if s.kind is perennial.StepKind.INLINE_TASK]
        assert len(inline_steps) == 2 and all(isinstance(s, perennial.StepEnded) for s in inline_steps), inline_steps
        first_inline, second_inline = inline_steps
        first_step = await app.step(run, first_inline.number, prog.checkpoint)
        assert isinstance(first_step, perennial.Found), first_step
        first_outcome = first_step.value.outcome
        assert isinstance(first_outcome, perennial.NotCompleted) and isinstance(first_outcome.reason, perennial.BuiltInFailure), first_outcome
        assert first_outcome.reason.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, first_outcome
        first_inline_run = prog.checkpoint.ref(inv.task_run_id_of_step(first_step.value.facts))
        first_inline_attempts = await inv.attempts(app, first_inline_run)
        assert len(first_inline_attempts) == 1 and isinstance(first_inline_attempts[0], perennial.AttemptEnded), first_inline_attempts
        lost_end = first_inline_attempts[0].end
        assert isinstance(lost_end, perennial.AttemptEndedByEngine), first_inline_attempts[0]
        assert lost_end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER and lost_end.ended_by is perennial.EndedBy.RECOVERY, first_inline_attempts[0]
        assert first_inline_attempts[0].worker == killed_worker, first_inline_attempts[0]
        second_step = await app.step(run, second_inline.number, prog.checkpoint)
        assert isinstance(second_step, perennial.Found) and isinstance(second_step.value.outcome, perennial.Completed), second_step
        second_inline_run = prog.checkpoint.ref(inv.task_run_id_of_step(second_step.value.facts))
        second_inline_attempts = await inv.attempts(app, second_inline_run)
        assert len(second_inline_attempts) == 1 and isinstance(second_inline_attempts[0], perennial.AttemptEnded), second_inline_attempts
        assert isinstance(second_inline_attempts[0].end, perennial.AttemptCompleted), second_inline_attempts[0]

        # signals_once: the 20 accepted usages, in order, each consumed once; the repeats are not accepted.
        await inv.check_signals_once(
            app, run, [(delivery, inv.SignalResolution.CONSUMED) for delivery in deliveries]
        )
        assert len(inv.events_of(events, perennial.SignalConsumedEvent)) == TOTAL_USAGES, events
        assert inv.events_of(events, perennial.SignalNotConsumedAtEndEvent) == [], events
        await inv.check_origin(app, run, perennial.SentByCaller())

        # Two greedy runs ignore their segment size: each is quarantined SEGMENT_FULL after its fifth step. The operator
        # cancels one and fails the other.
        to_cancel = await segment_full_run(app, prog, 'to_cancel')
        to_fail = await segment_full_run(app, prog, 'to_fail')
        cancelled = await app.cancel(to_cancel, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end')
        assert isinstance(cancelled, perennial.Applied), cancelled
        gone = await wait_for_end(app, to_cancel, bound=STEP_BOUND)
        # guarantee: D51p
        assert isinstance(gone, perennial.NotCompleted) and isinstance(gone.reason, perennial.Cancelled), gone
        await inv.check_workflow_end(app, to_cancel, perennial.RunEndKind.CANCELLED, gone)
        failed = await app.fail(to_fail, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end')
        # guarantee: D51p
        assert isinstance(failed, perennial.Applied), f'the operator cannot fail the SEGMENT_FULL run: {failed}'
        failure = await wait_for_end(app, to_fail, bound=STEP_BOUND)
        # guarantee: D51p
        assert isinstance(failure, perennial.NotCompleted) and isinstance(failure.reason, perennial.BuiltInFailure), failure
        await inv.check_workflow_not_completed(
            app, to_fail, perennial.RunEndKind.FAILED, perennial.BuiltInFailure, perennial.WorkflowFailureCause.FAILED_BY_OPERATOR
        )
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end), (to_cancel, gone), (to_fail, failure)])
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_05_repro_segment_steps_left_gives_the_same_number_on_every_replay(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.meter:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.steps_left_probe, ProbeIn(name='probe')))
        assert isinstance(started, perennial.Started), started
        end = await wait_for_end(app, started.run, bound=STEP_BOUND + PROBE_SLEEP)
        assert end == perennial.Completed(ProbeOut(left_at_start=DEFAULT_SEGMENT_STEPS)), (
            f'{end}: {await describe_run(app, started.run)}'
        )


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_05_a_segment_full_run_quarantines_again_on_the_same_build_and_completes_on_a_build_with_a_larger_limit(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    low_locator = f'tests.e2e.scenarios.programs.meter:app_{mode.value}'
    high_locator = f'tests.e2e.scenarios.programs.meter:app_large_{mode.value}'
    url = scenario.url
    w1 = scenario.workers.start(low_locator, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, w1.pid)
        started = await when_range_open(lambda: app.start(prog.greedy, GreedyIn(name='greedy')))
        assert isinstance(started, perennial.Started), started
        run = started.run

        async def state_of() -> perennial.WorkflowRunState:
            read = await app.state(run)
            assert isinstance(read, perennial.Found), read
            return read.value.state

        async def quarantined() -> perennial.WorkflowRunQuarantined | None:
            status = await state_of()
            if (
                isinstance(status, perennial.WorkflowRunQuarantined)
                and status.code is perennial.WorkflowRunStateCode.QUARANTINED
                and status.quarantine.reason is perennial.QuarantineReason.SEGMENT_FULL
            ):
                return status
            return None

        first = await wait_until(quarantined, bound=STEP_BOUND, what='the greedy run quarantined SEGMENT_FULL')
        recorded = [s for s in await inv.steps(app, run) if s.kind is perennial.StepKind.RECORDED_VALUE]
        assert len(recorded) == GREEDY_SEGMENT_STEPS, recorded
        same_build = await app.unblock(run, quarantine=first.quarantine.id, reason='x04p: unblock on the same build')
        assert isinstance(same_build, perennial.Applied), same_build

        async def quarantined_again() -> perennial.WorkflowRunQuarantined | None:
            status = await state_of()
            if (
                isinstance(status, perennial.WorkflowRunQuarantined)
                and status.code is perennial.WorkflowRunStateCode.QUARANTINED
                and status.quarantine.reason is perennial.QuarantineReason.SEGMENT_FULL
                and status.quarantine.id != first.quarantine.id
            ):
                return status
            return None

        again = await wait_until(
            quarantined_again, bound=STEP_BOUND, what='the greedy run quarantined again on the same build'
        )
        recorded = [s for s in await inv.steps(app, run) if s.kind is perennial.StepKind.RECORDED_VALUE]
        assert len(recorded) == GREEDY_SEGMENT_STEPS, recorded

        w1.kill_tree()
        w2 = scenario.workers.start(high_locator, name='w2')
        await live_worker_id(app, w2.pid)
        raised = await app.unblock(run, quarantine=again.quarantine.id, reason='x04p: unblock on the build with the raised limit')
        assert isinstance(raised, perennial.Applied), raised
        end = await wait_for_end(app, run, bound=STEP_BOUND)
        # guarantee: X04p
        assert end == perennial.Completed(GreedyOut(steps=GREEDY_STEPS)), f'{end}: {await describe_run(app, run)}'
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        recorded = [s for s in await inv.steps(app, run) if s.kind is perennial.StepKind.RECORDED_VALUE]
        assert len(recorded) == GREEDY_STEPS and len({s.number for s in recorded}) == GREEDY_STEPS, recorded
        await inv.check_no_stuck_run(app)
