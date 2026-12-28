"""Scenario DUR-07 (durable): the wait_all load point.

One durable run starts 1,000 queued step members and waits on all of them with wait_all. The members stand at a gate
until every member started; the test opens the gate and every member ends. The scenario asserts that no wake-up
suspends early beside running members, that the wait is answered once, that the answer carries exactly 1,000 outcomes in order, that every member ended once, that no wake-up
is left open, and that the history checks hold. A second variant starts two workers, has every member start at the
gate, lets one member end, kills one worker while the other members wait, and opens the second gate: the run still
wakes once and no member ends twice or applies its effect twice.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import pytest

import perennial

import perennial.sets
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    STEP_BOUND,
    check_fresh_app_reads,
    describe_run,
    live_worker_id,
    suspended_in_step_of_kind,
    wait_for_end,
)
from tests.e2e.scenarios.helpers_g import pids_of
from tests.e2e.scenarios.programs.load_point import (
    FINISH_GATE,
    HOLD_GATE,
    MEMBER_COUNT,
    WAKE_UP_LINGER,
    LoadDone,
    LoadIn,
    Member,
    MemberIn,
    program,
)

ALL_KEYS: Final = frozenset(str(number) for number in range(MEMBER_COUNT))
ALL_MEMBERS: Final = tuple(range(MEMBER_COUNT))

START_BOUND: Final = timedelta(seconds=120)
"""How long 1,000 member starts may take: the worker claims all 1,000 and each records its start in the ledger."""
END_BOUND: Final = timedelta(seconds=180)
"""How long the end of the run may take after the gate opens: 1,000 member ends and one completion wake-up."""
KILL_END_BOUND: Final = RECOVERY_BOUND + END_BOUND
"""How long the end of the kill variant may take: the recovery of the killed worker and the member ends."""


async def _wait_all_started(url: str, count: int, what: str) -> None:
    async def read() -> bool | None:
        return True if len(ledger.body_starts(url, 'member')) >= count else None

    await wait_until(read, bound=START_BOUND, what=what)


async def _wait_suspended_in_wait(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef) -> None:
    """The run opened its wait_all step and its first wake-up ended SUSPENDED: the wait holds the run."""

    async def read() -> bool | None:
        return True if await suspended_in_step_of_kind(app, run, perennial.StepKind.WAIT_FOR_ALL) else None

    await wait_until(read, bound=STEP_BOUND, what='the run suspended in wait_all')


async def _check_load_end(
    app: perennial.AsyncPerennial,
    url: str,
    run: perennial.DurableRunRef[LoadIn, LoadDone, object],
    end: perennial.sets.DurableWaitOutcome[LoadDone, object],
    *,
    expected_starts: dict[tuple[str, str], int],
    ends_together: bool,
) -> None:
    """The specification of DUR-07 over the ended run: exact answer, one wake for the wait, one end per member, no
    repeated or missing effect, and the history checks."""
    # guarantee: D15p
    assert end == perennial.Completed(LoadDone(count=MEMBER_COUNT, members=ALL_MEMBERS)), end

    # outcome_everywhere: wait, state, history end event and the feed end event (the fresh-app read follows in the test).
    await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)

    events = await inv.history(app, run)
    wake_ups = inv.check_wake_ups_serial(events)
    wake_details = '\n'.join(
        f'{event.ended_how.value} gen={event.generation} worker={event.worker} steps={event.steps_recorded} '
        f'{event.began_at.isoformat()}..{event.ended_at.isoformat()}'
        for event in wake_ups
    )
    if ends_together:
        assert len(wake_ups) >= 2, f'one wake-up opens the wait, a later one ends the run:\n{wake_details}'
        # The member ends arm the run: a wake-up folds them and keeps its claim while members are in flight. It suspends
        # with the wait still open only when its time slice (10 s) is over, or when no end came for the linger time. So a
        # machine that needs longer for the 1,000 ends gives more wake-ups, and none of them is shorter than the linger
        # time. A wake-up for each end, or one that suspends beside running members, is shorter.
        # guarantee: D15p
        assert all(event.ended_at - event.began_at >= WAKE_UP_LINGER for event in wake_ups[1:-1]), wake_details
    # guarantee: D15p
    assert [event.ended_how for event in wake_ups[:-1]] == [
        perennial.WakeUpEndCode.SUSPENDED for _ in wake_ups[:-1]
    ], wake_details
    # guarantee: D15p
    assert wake_ups[-1].ended_how is perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED, wake_details
    # guarantee: D15p
    assert sum(1 for event in wake_ups if event.ended_how is perennial.WakeUpEndCode.WORKFLOW_RUN_ENDED) == 1, wake_details

    # The steps: 1,000 task steps in program order, then the one wait_all step. Every member ended once.
    steps = await inv.steps(app, run)
    task_steps = [step for step in steps if step.kind is perennial.StepKind.TASK]
    wait_steps = [step for step in steps if step.kind is perennial.StepKind.WAIT_FOR_ALL]
    # guarantee: D15p
    assert len(task_steps) == MEMBER_COUNT, len(task_steps)
    assert [step.number for step in task_steps] == list(range(1, MEMBER_COUNT + 1)), task_steps[:2]
    # guarantee: D15p
    assert all(
        isinstance(step, perennial.StepEnded) and step.end is perennial.RunEndKind.COMPLETED for step in task_steps
    ), [step for step in task_steps if not isinstance(step, perennial.StepEnded) or step.end is not perennial.RunEndKind.COMPLETED][:3]
    assert len(wait_steps) == 1 and isinstance(wait_steps[0], perennial.StepEnded), wait_steps
    assert wait_steps[0].end is perennial.RunEndKind.COMPLETED and wait_steps[0].number == MEMBER_COUNT + 1, wait_steps[0]

    # The wait_all step has one end record in the history; a task step carried by a task run writes none.
    succeeded_waits = [
        event.step
        for _, event in events
        if isinstance(event, perennial.StepRecordedEvent)
        and event.kind is perennial.StepKind.WAIT_FOR_ALL
        and event.state is perennial.StepStateCode.SUCCEEDED
    ]
    assert succeeded_waits == [MEMBER_COUNT + 1], succeeded_waits

    # Every member ended once: each task step made one task run and each task run is ended COMPLETED.
    member_runs: list[perennial.TaskRunId] = []
    for step in task_steps:
        assert isinstance(step.run, perennial.StepHasRun) and isinstance(step.run.run_id, perennial.TaskRunId), step
        member_runs.append(step.run.run_id)
    assert len(set(member_runs)) == MEMBER_COUNT, len(member_runs)
    for run_id in member_runs:
        read = await app.state(perennial.TaskRunRef.of_id(run_id))
        assert isinstance(read, perennial.Found) and read.value.state == perennial.RunEnded(end=perennial.RunEndKind.COMPLETED), (
            run_id, read,
        )

    # effects_once, bodies_bounded: every member applied its effect once and started its body as the faults give.
    inv.check_effects_once(url, {'member': set(ALL_KEYS)})
    inv.check_body_starts(url, expected_starts)

    # no_stuck_run: no task or workflow run is open and no wake-up is left open on a live worker.
    async def wake_ups_closed() -> bool | None:
        return True if await inv.open_wake_up_count(app) == 0 else None

    await wait_until(wake_ups_closed, bound=STEP_BOUND, what='no wake-up left open on a live worker')
    # guarantee: D15p
    assert await inv.open_wake_up_count(app) == 0
    await inv.check_no_stuck_run(app)


async def _task_refs[E](
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, definition: perennial.Task[MemberIn, Member, E]
) -> dict[str, perennial.TaskRunRef[MemberIn, Member, E]]:
    refs: dict[str, perennial.TaskRunRef[MemberIn, Member, E]] = {}
    for step in await inv.steps(app, run):
        if step.kind is perennial.StepKind.TASK:
            made = await inv.step_run_id(app, run, step.number, definition)
            assert isinstance(made, perennial.TaskRunId), (step.number, made)
            refs[str(step.number - 1)] = definition.ref(made)
    return refs


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dur_07_one_thousand_members_ending_together_wake_the_run_once_with_every_outcome(
    scenario: Scenario,
) -> None:
    prog = program()
    locator = 'tests.e2e.scenarios.programs.load_point:app_shared_async'
    worker = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.load_point, LoadIn(members=MEMBER_COUNT, finish=False)))
        # guarantee: D15p
        assert isinstance(started, perennial.Started), started
        run = started.run

        await _wait_all_started(scenario.url, MEMBER_COUNT, f'{MEMBER_COUNT} member bodies at the hold gate')
        await _wait_suspended_in_wait(app, run)
        starts = ledger.body_starts(scenario.url, 'member')
        assert {start.key for start in starts} == ALL_KEYS, len(starts)
        assert all(start.attempt == 1 and start.pid in pids_of(worker) for start in starts), starts[:2]

        ledger.open_gate(scenario.url, HOLD_GATE)
        end = await wait_for_end(app, run, bound=END_BOUND)
        try:
            expected_starts = {('member', key): 1 for key in ALL_KEYS}
            await _check_load_end(app, scenario.url, run, end, expected_starts=expected_starts, ends_together=True)
        except AssertionError as failure:
            raise AssertionError(f'{failure}: {await describe_run(app, run)}') from failure
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_dur_07_a_worker_kill_during_the_member_ending_keeps_one_wake_and_one_end_per_member(
    scenario: Scenario,
) -> None:
    prog = program()
    locator = 'tests.e2e.scenarios.programs.load_point:app_shared_async'
    workers = [scenario.workers.start(locator, name='w1'), scenario.workers.start(locator, name='w2')]
    async with open_app(prog.definitions, scenario.url) as app:
        worker_ids = [await live_worker_id(app, worker.pid) for worker in workers]
        started = await when_range_open(lambda: app.start(prog.load_point, LoadIn(members=MEMBER_COUNT, finish=True)))
        # guarantee: D15p
        assert isinstance(started, perennial.Started), started
        run = started.run

        await _wait_all_started(scenario.url, MEMBER_COUNT, f'{MEMBER_COUNT} member bodies at the hold gate')
        await _wait_suspended_in_wait(app, run)
        starts_before_hold = ledger.body_starts(scenario.url, 'member')
        assert {start.key for start in starts_before_hold} == ALL_KEYS, len(starts_before_hold)

        ledger.open_gate(scenario.url, HOLD_GATE)
        # Member 0 has no finish gate: it ends first, so the kill lands after the ending began.
        async def first_member_ended() -> bool | None:
            return True if any(effect.key == '0' for effect in ledger.effects(scenario.url)) else None

        await wait_until(first_member_ended, bound=STEP_BOUND, what='the first member ended')
        # The end of member 0 woke one slice that folded it and suspended again; the kill lands while the run holds no seat.
        async def member_zero_folded() -> bool | None:
            events = await inv.history(app, run)
            wake_ups = inv.events_of(events, perennial.WakeUpEndedEvent)
            if len(wake_ups) < 2 or wake_ups[-1].ended_how is not perennial.WakeUpEndCode.SUSPENDED:
                return None
            return True if await inv.open_wake_up_count(app) == 0 else None

        await wait_until(member_zero_folded, bound=STEP_BOUND, what='member 0 end folded and the run suspended')
        starts = ledger.body_starts(scenario.url, 'member')
        victim_index = 0 if any(s.pid in pids_of(workers[0]) and s.key != '0' for s in starts) else 1
        victim = workers[victim_index]
        survivor = workers[1 - victim_index]
        victim_pids = pids_of(victim)
        victim_member_starts = [s for s in starts if s.pid in victim_pids]
        assert any(s.key != '0' for s in victim_member_starts), (
            f'the victim worker holds no member waiting at the finish gate: {victim_member_starts[:3]}'
        )
        killed_worker = worker_ids[victim_index]
        lost_keys = {s.key for s in victim_member_starts if s.key != '0'}
        victim.kill_tree()
        ledger.open_gate(scenario.url, FINISH_GATE)

        end = await wait_for_end(app, run, bound=KILL_END_BOUND)
        try:
            expected_starts: dict[tuple[str, str], int] = {
                ('member', key): 2 if key in lost_keys else 1 for key in ALL_KEYS
            }
            await _check_load_end(app, scenario.url, run, end, expected_starts=expected_starts, ends_together=False)
            lost_wake_ups = await inv.check_lost_wake_ups(app, run, killed_worker, require_loss=False)
            assert lost_wake_ups == 0, (
                lost_wake_ups,
                [(e.ended_how.value, e.generation, str(e.worker)) for _, e in await inv.history(app, run)
                 if isinstance(e, perennial.WakeUpEndedEvent)],
            )
            survivor_worker = worker_ids[1 - victim_index]
            refs = await _task_refs(app, run, prog.member)
            lost_checked = 0
            for key in sorted(lost_keys, key=int):
                facts = await inv.attempts(app, refs[key])
                inv.check_attempt_sequence(facts, subject=f'member {key}')
                assert len(facts) == 2, ('attempts', key, facts)
                first, second = facts
                assert isinstance(first, perennial.AttemptEnded), (key, first)
                assert isinstance(first.end, perennial.AttemptEndedByEngine), (key, first)
                assert first.end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, (key, first)
                assert first.worker == killed_worker, (key, first, killed_worker)
                assert isinstance(second, perennial.AttemptEnded), (key, second)
                assert isinstance(second.end, perennial.AttemptCompleted), (key, second)
                assert second.worker == survivor_worker, (key, second, survivor_worker)
                lost_checked += 1
            assert lost_checked == len(lost_keys) and lost_checked > 0, (
                'lost_checked', lost_checked, len(lost_keys),
            )
            # No member body starts after its task run ended: every start is of an attempt of that run, and the
            # second attempt starts after the lost attempt ended (check_attempt_starts).
            all_starts = ledger.body_starts(scenario.url, 'member')
            for key in sorted(lost_keys, key=int):
                facts = await inv.attempts(app, refs[key])
                inv.check_attempt_starts(
                    [start for start in all_starts if start.key == key], facts, subject=f'member {key}'
                )
            await inv.check_no_stuck_run(app)
        except AssertionError as failure:
            raise AssertionError(f'{failure}: {await describe_run(app, run)}') from failure
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])
        assert survivor.alive()
