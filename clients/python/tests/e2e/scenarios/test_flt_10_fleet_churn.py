"""Scenario FLT-10: fleet churn. Ten durable runs each fan out twenty queued steps under a per-creating-run limit and
a queue cap, wait for two signals, and survive three worker kills across a four-worker fleet."""

from __future__ import annotations

from collections import defaultdict
from datetime import timedelta
from typing import Final, Never

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WorkerProcess, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    RECOVERY_BOUND,
    STEP_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    live_worker_id,
    wait_for_end,
)
from tests.e2e.scenarios.programs import fleet_churn as fc

MODULE: Final = 'tests.e2e.scenarios.programs.fleet_churn'
LOCATORS: Final = {
    'mixed': f'{MODULE}:app_mixed',
    'isolated': f'{MODULE}:app_isolated_only',
    'shared': f'{MODULE}:app_shared_only',
}
END_BOUND: Final = RECOVERY_BOUND + timedelta(seconds=300)
WAIT_BOUND: Final = timedelta(seconds=30)

# The specification of FLT-10 (the catalog entry), written out from the scenario.
LABELS: Final = tuple(f'r{number}' for number in range(fc.RUNS))
SIGNAL_AMOUNTS: Final = (5, 7)
EXPECTED_STEPS_SUM: Final = fc.expected_steps_sum()
EXPECTED_SIGNALS_SUM: Final = sum(SIGNAL_AMOUNTS)


def tree_pids(worker: WorkerProcess) -> set[int]:
    return {worker.pid} | {process.pid for process in worker.descendants()}


async def wait_all_live(app: perennial.AsyncPerennial, workers: dict[str, WorkerProcess]) -> dict[str, perennial.WorkerId]:
    return {name: await live_worker_id(app, worker.pid) for name, worker in workers.items()}


async def fleet_facts(app: perennial.AsyncPerennial, url: str, worker: WorkerProcess) -> str:
    """What a failed wait for a step on `worker` needs for its cause."""
    applied = {effect.key for effect in ledger.effects(url) if effect.effect == 'step'}
    starts = ledger.body_starts(url, 'step')
    active = [f'{start.key} attempt {start.attempt} in pid {start.pid}' for start in starts if start.key not in applied]
    state = 'alive' if worker.alive() else f'ended with {worker.process.returncode}'
    health = await app.ops.health()
    return '\n'.join([
        f'{worker.name} (pid {worker.pid}, children {sorted(tree_pids(worker) - {worker.pid})}) is {state}',
        f'{fc.TOTAL_STEPS - len({start.key for start in starts})} steps never started; started and without an effect: {active}',
        f'placement of the step task: {await app.tasks.state(fc.STEP_TASK_NAME)}',
        # Each worker has its last beat, its seats by kind, and its child processes with their pid and kind.
        *([str(facts) for facts in health.value.workers] if isinstance(health, perennial.Found) else [str(health)]),
        f'log of {worker.name}: {worker.log_tail()}',
    ])


async def wait_active_on(app: perennial.AsyncPerennial, url: str, worker: WorkerProcess, *, what: str) -> None:
    """Wait until `worker` has a started step body whose effect is not applied yet. The queue has more places than the other
    workers have seats for the steps, so a live worker gets one while steps wait."""
    async def read() -> bool | None:
        applied = {effect.key for effect in ledger.effects(url) if effect.effect == 'step'}
        pids = tree_pids(worker)
        active = [start for start in ledger.body_starts(url, 'step') if start.pid in pids and start.key not in applied]
        return None if active else None  # DIAGNOSTIC: the wait must fail

    try:
        await wait_until(read, bound=STEP_BOUND, what=what)
    except AssertionError as error:
        raise AssertionError(f'{error}\n{await fleet_facts(app, url, worker)}') from error


async def active_counts(url: str) -> dict[str, int]:
    applied = {effect.key for effect in ledger.effects(url) if effect.effect == 'step'}
    latest: dict[str, int] = {}
    for start in ledger.body_starts(url, 'step'):
        if start.key not in applied:
            latest[start.key] = latest.get(start.key, 0) + 1
    counts: dict[str, int] = defaultdict(int)
    for key in latest:
        counts[key.split(':', 1)[0]] += 1
    return counts


async def wait_queue_cap_reached(url: str) -> None:
    async def read() -> bool | None:
        counts = await active_counts(url)
        return True if sum(counts.values()) >= fc.STEP_QUEUE_CAP else None

    await wait_until(read, bound=STEP_BOUND, what=f'{fc.STEP_QUEUE_CAP} active step bodies')


async def wait_recovered(url: str, victim_pids: set[int], *, what: str) -> None:
    """Wait until a step body that ran in `victim_pids` starts a retry in another process."""
    async def read() -> bool | None:
        by_key: dict[str, list[ledger.BodyStart]] = defaultdict(list)
        for start in ledger.body_starts(url, 'step'):
            by_key[start.key].append(start)
        for starts in by_key.values():
            if any(start.pid in victim_pids for start in starts) and any(start.pid not in victim_pids for start in starts):
                return True
        return None

    await wait_until(read, bound=RECOVERY_BOUND, what=what)


async def check_bounds(
    app: perennial.AsyncPerennial, url: str, roots: dict[str, perennial.DurableRunRef[fc.ChurnIn, fc.ChurnOut, Never]]
) -> None:
    running = await app.ops.list_runs(
        perennial.RunFilter.open_task_runs(states=frozenset({perennial.TaskRunStateCode.RUNNING})), page_size=inv.PAGE_SIZE
    )
    assert isinstance(running, perennial.Found), running
    # guarantee: C5
    assert len(running.value.items) <= fc.STEP_QUEUE_CAP, (
        f'{len(running.value.items)} step task runs RUNNING, the queue cap is {fc.STEP_QUEUE_CAP}'
    )
    for label, root in roots.items():
        held = await app.limits.list_runs(
            fc.STEP_LIMIT_NAME, role=perennial.LimitPlace.HOLDS_PLACE, key=root.id, page_size=inv.PAGE_SIZE,
        )
        assert isinstance(held, perennial.Found), (label, held)
        # guarantee: C4
        assert len(held.value.items) <= fc.STEP_LIMIT_MAX_OPEN, (
            f'{label}: {len(held.value.items)} steps hold a place, the per-creating-run limit is {fc.STEP_LIMIT_MAX_OPEN}'
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_flt_10_a_four_worker_fleet_loses_three_workers_while_ten_runs_fan_out_two_hundred_steps(
    scenario: Scenario,
) -> None:
    prog = fc.program()
    url = scenario.url
    workers: dict[str, WorkerProcess] = {
        'mixed1': scenario.workers.start(LOCATORS['mixed'], name='mixed1'),
        'mixed2': scenario.workers.start(LOCATORS['mixed'], name='mixed2'),
        'isolated': scenario.workers.start(LOCATORS['isolated'], name='isolated'),
        'shared': scenario.workers.start(LOCATORS['shared'], name='shared'),
    }
    async with open_app(prog.definitions, url) as app:
        ids = await wait_all_live(app, workers)
        roots: dict[str, perennial.DurableRunRef[fc.ChurnIn, fc.ChurnOut, Never]] = {}
        for label in LABELS:
            started = await when_range_open(lambda label=label: app.start(prog.churn, fc.ChurnIn(label=label)))
            assert isinstance(started, perennial.Started), started
            roots[label] = started.run
        await wait_queue_cap_reached(url)
        early = await active_counts(url)
        assert sum(early.values()) == fc.STEP_QUEUE_CAP, early
        assert max(early.values()) <= fc.STEP_LIMIT_MAX_OPEN, early
        await check_bounds(app, url, roots)
        deliveries: dict[str, list[perennial.SignalDelivery]] = {label: [] for label in LABELS}

        killed_ids: set[perennial.WorkerId] = set()

        # Round 1: kill one mixed worker that holds a running step body.
        await wait_active_on(app, url, workers['mixed1'], what='mixed1 holding a step body')
        victim_pids = tree_pids(workers['mixed1'])
        killed_ids.add(ids['mixed1'])
        workers['mixed1'].kill_tree()
        replacement1 = scenario.workers.start(LOCATORS['mixed'], name='mixed1r')
        replacement1_id = await live_worker_id(app, replacement1.pid)

        for label in LABELS:
            sent = await app.signal(roots[label], fc.FleetSignal(amount=SIGNAL_AMOUNTS[0]), match_key=label)
            assert isinstance(sent, perennial.Signaled), (label, sent)
            assert sent.sent.delivery in (perennial.SignalDelivery.DELIVERED, perennial.SignalDelivery.BUFFERED), sent
            deliveries[label].append(sent.sent.delivery)
        await wait_recovered(url, victim_pids, what='a step body of mixed1 retried on another worker')

        # Round 2: kill a worker that holds a running step body while round 1 recovery continues.
        candidates = ['mixed2', 'isolated', 'shared']
        victim_name = candidates[0]
        for candidate in candidates:
            worker = workers[candidate]
            applied = {effect.key for effect in ledger.effects(url) if effect.effect == 'step'}
            pids = tree_pids(worker)
            if any(start.pid in pids and start.key not in applied for start in ledger.body_starts(url, 'step')):
                victim_name = candidate
                break
        victim = workers[victim_name]
        await wait_active_on(app, url, victim, what=f'{victim_name} holding a step body')
        await check_bounds(app, url, roots)
        victim_pids = tree_pids(victim)
        killed_ids.add(ids[victim_name])
        victim.kill_tree()
        replacement2 = scenario.workers.start(LOCATORS['mixed' if victim_name.startswith('mixed') else victim_name], name=f'{victim_name}r')
        replacement2_id = await live_worker_id(app, replacement2.pid)

        for label in LABELS:
            sent = await app.signal(roots[label], fc.FleetSignal(amount=SIGNAL_AMOUNTS[1]), match_key=label)
            assert isinstance(sent, perennial.Signaled), (label, sent)
            assert sent.sent.delivery in (perennial.SignalDelivery.DELIVERED, perennial.SignalDelivery.BUFFERED), sent
            deliveries[label].append(sent.sent.delivery)
        await wait_recovered(url, victim_pids, what=f'a step body of {victim_name} retried on another worker')

        # Round 3: kill the replacement of the first killed worker.
        await wait_active_on(app, url, replacement1, what='the first replacement holding a step body')
        assert replacement1.alive(), 'the replacement worker died before its kill'
        await check_bounds(app, url, roots)
        replacement_pids = tree_pids(replacement1)
        killed_ids.add(replacement1_id)
        replacement1.kill_tree()
        replacement3 = scenario.workers.start(LOCATORS['mixed'], name='mixed1r2')
        replacement3_id = await live_worker_id(app, replacement3.pid)
        _ = (replacement2_id, replacement3_id, replacement_pids)

        ends: list[tuple[perennial.DurableRunRef[fc.ChurnIn, fc.ChurnOut, Never], object]] = []
        for label in LABELS:
            end = await wait_for_end(app, roots[label], bound=END_BOUND)
            # guarantee: D17p
            # guarantee: L2
            assert end == perennial.Completed(
                fc.ChurnOut(label=label, steps=EXPECTED_STEPS_SUM, signals=EXPECTED_SIGNALS_SUM)
            ), (label, end)
            ends.append((roots[label], end))
            await inv.check_workflow_end(app, roots[label], perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, url, ends)

        # outcome_everywhere, signals_once, lineage and no quarantine for every run.
        for label in LABELS:
            events = await inv.history(app, roots[label])
            # guarantee: D60p
            assert not any(isinstance(event, perennial.WorkflowRunQuarantinedEvent) for _, event in events), (
                f'{label}: a run of the fleet was quarantined'
            )
            await inv.check_signals_once(
                app, roots[label], [(delivery, inv.SignalResolution.CONSUMED) for delivery in deliveries[label]]
            )
            await inv.check_origin(app, roots[label], perennial.SentByCaller())
            await inv.check_lost_wake_ups_on(app, roots[label], killed_ids, require_loss=False)

        # Every step task run: one body start per attempt, one effect, no lost attempt on another worker.
        all_refs: dict[tuple[str, str], perennial.TaskRunRef[fc.StepIn, fc.StepDone, Never]] = {}
        attempts_by_key: dict[str, tuple[perennial.AttemptFacts, ...]] = {}
        expected_starts: dict[tuple[str, str], int] = {}
        loss_count = 0
        for label in LABELS:
            steps = [step for step in await inv.steps(app, roots[label]) if step.kind is perennial.StepKind.TASK]
            assert len(steps) == fc.STEPS_PER_RUN, (label, len(steps))
            for step in steps:
                assert isinstance(step, perennial.StepEnded) and isinstance(step.run, perennial.StepHasRun), step
                made = step.run.run_id
                assert isinstance(made, perennial.TaskRunId), step
                ref = prog.step.ref(made)
                key = f'{label}:{step.number}'
                all_refs[('step', key)] = ref
                attempts = await inv.attempts(app, ref)
                # guarantee: C1
                assert len({attempt.number for attempt in attempts}) == len(attempts), (key, attempts)
                # guarantee: R7
                assert attempts and isinstance(attempts[-1], perennial.AttemptEnded), (key, attempts)
                assert isinstance(attempts[-1].end, perennial.AttemptCompleted), (key, attempts[-1])
                loss_here = 0
                for attempt in attempts[:-1]:
                    assert isinstance(attempt, perennial.AttemptEnded), (key, attempt)
                    end = attempt.end
                    assert isinstance(end, perennial.AttemptEndedByEngine) and end.code is perennial.BuiltInCode.ATTEMPT_LOST_WITH_WORKER, (
                        key, attempt,
                    )
                    assert end.ended_by is perennial.EndedBy.RECOVERY, (key, attempt)
                    assert attempt.worker in killed_ids, f'{key}: loss on worker {attempt.worker}, not a killed worker'
                    loss_here += 1
                loss_count += loss_here
                attempts_by_key[key] = attempts
                expected_starts[('step', key)] = len(attempts)
                await inv.check_origin(app, ref, perennial.SentByRun(run_id=roots[label].id, step=step.number))

        inv.check_effects_once(url, {'step': {f'{label}:{number}' for label in LABELS for number in range(1, fc.STEPS_PER_RUN + 1)}})
        inv.check_body_starts(url, expected_starts)
        inv.check_tokens_grow(url, 'step', attempts_by_key=attempts_by_key)
        await check_attempts_match_ledger(app, url, all_refs, {})
        # guarantee: RR5
        assert ledger.refusals(url) == [], ledger.refusals(url)
        assert ledger.repeats(url) == [], ledger.repeats(url)
        # guarantee: L2
        assert loss_count >= 1, 'the three killed workers lost no step attempt'

        # The queue cap and the per-creating-run limit hold at every sample and leave no place behind.
        await check_bounds(app, url, roots)
        for role in (perennial.LimitPlace.HOLDS_PLACE, perennial.LimitPlace.WAITS_FOR_PLACE):
            left = await app.limits.list_runs(fc.STEP_LIMIT_NAME, role=role, page_size=inv.PAGE_SIZE)
            assert isinstance(left, perennial.Found) and left.value.items == (), (role, left)

        await inv.check_no_stuck_run(app)

        for active in (*workers.values(), replacement1, replacement2, replacement3):
            if active.alive():
                exit_code = active.terminate()
                assert exit_code == 0, (active.name, exit_code, active.log_tail())
        _ = (ids, killed_ids, replacement_pids, replacement1_id)
