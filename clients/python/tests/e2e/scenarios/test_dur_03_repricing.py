# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario DUR-03 (durable): bulk re-pricing under a per-creating-run limit, through the kill of a worker."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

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
    live_worker_id,
)
from tests.e2e.scenarios.helpers_g import max_overlap, pids_of, task_run_refs
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.repricing import (
    GATED_SKUS,
    LIMIT_MAX_OPEN,
    LIMIT_NAME,
    PRICE_GATE,
    PROBE_REGIONS,
    PROBES_NEEDED,
    SKU_COUNT,
    Price,
    Repriced,
    RepriceIn,
    program,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in Mode]

# The specification of DUR-03, written out from the scenario (not read from the program under test).
ALL_SKUS: Final = {str(n) for n in range(SKU_COUNT)}
COMPLETING_PROBE_REGIONS: Final = {str(n) for n in range(PROBES_NEEDED)}
HELD_PROBE_REGIONS: Final = {str(n) for n in range(PROBES_NEEDED, PROBE_REGIONS)}


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_dur_03_a_per_creating_run_limit_paces_forty_steps_through_a_worker_kill_and_a_first_k_wait_stops_the_rest(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    locator = f'tests.e2e.scenarios.programs.repricing:app_{mode.value}'
    workers = [scenario.workers.start(locator, name='w1')]
    async with open_app(prog.definitions, scenario.url) as app:
        worker_ids = {'w1': await live_worker_id(app, workers[0].pid)}
        started = await when_range_open(lambda: app.start(prog.reprice, RepriceIn(skus=SKU_COUNT, gated=GATED_SKUS)))
        # guarantee: D15p
        assert isinstance(started, perennial.Started), started
        run = started.run

        # W1 claims at least one price body before W2 starts, so the kill of W1 finds one of its bodies in flight.
        async def w1_holds_body() -> bool | None:
            return True if any(s.pid in pids_of(workers[0]) for s in ledger.body_starts(scenario.url, 'price')) else None

        await wait_until(w1_holds_body, bound=STEP_BOUND, what='W1 holding a price body')
        second = scenario.workers.start(locator, name='w2')
        workers.append(second)
        worker_ids['w2'] = await live_worker_id(app, second.pid)

        # limit_where per_creating_run: the limit admits four of the forty runs of this creating run, and the other
        # thirty-six wait for a place, in the bucket of the run that made them.
        async def four_stand_at_gate() -> int | None:
            held = await app.limits.list_runs(
                LIMIT_NAME, role=perennial.LimitPlace.HOLDS_PLACE, key=run.id, page_size=inv.PAGE_SIZE
            )
            waiting = await app.limits.list_runs(
                LIMIT_NAME, role=perennial.LimitPlace.WAITS_FOR_PLACE, key=run.id, page_size=inv.PAGE_SIZE
            )
            # guarantee: D17p
            assert isinstance(held, perennial.Found) and isinstance(waiting, perennial.Found), (held, waiting)
            stands = len(ledger.body_starts(scenario.url, 'price'))
            if len(held.value.items) == LIMIT_MAX_OPEN and len(waiting.value.items) == SKU_COUNT - LIMIT_MAX_OPEN:
                return stands if stands >= LIMIT_MAX_OPEN else None
            return None

        stands = await wait_until(four_stand_at_gate, bound=STEP_BOUND, what='four places held, thirty-six runs waiting')
        # guarantee: D57p
        assert stands == LIMIT_MAX_OPEN, f'{stands} price bodies started under a limit of {LIMIT_MAX_OPEN}'
        at_gate = ledger.body_starts(scenario.url, 'price')
        # guarantee: D13p
        assert {s.key for s in at_gate} == {'0', '1', '2', '3'}, f'places go in arrival order: {at_gate}'

        # Kill W1: the bodies that it held at the kill retry on W2 or W3.
        victim = workers[0]
        lost_skus = {s.key for s in at_gate if s.pid in pids_of(victim)}
        # guarantee: D16p
        assert lost_skus, f'W1 holds no price body at the kill: {at_gate}'
        killed_worker = worker_ids['w1']
        victim.kill_tree()
        replacement = scenario.workers.start(locator, name='w3')
        replacement_worker = await live_worker_id(app, replacement.pid)
        ledger.open_gate(scenario.url, PRICE_GATE)

        end = await app.wait(run, max_wait=RECOVERY_BOUND)
        # guarantee: D05p
        assert end == perennial.Completed(Repriced(count=SKU_COUNT, probes=PROBES_NEEDED, stopped=PROBE_REGIONS - PROBES_NEEDED)), end

        # outcome_everywhere.
        await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, end)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(run, end)])

        # The steps: forty price steps and five probe steps, in program order.
        steps = await inv.steps(app, run)
        task_numbers = [s.number for s in steps if s.kind is perennial.StepKind.TASK]
        # guarantee: R2
        assert len(task_numbers) == SKU_COUNT + PROBE_REGIONS, task_numbers
        price_refs = await task_run_refs(app, run, prog.price_sku, task_numbers[:SKU_COUNT])
        probe_refs = await task_run_refs(app, run, prog.probe, task_numbers[SKU_COUNT:])
        for number, sku in zip(task_numbers[:SKU_COUNT], range(SKU_COUNT), strict=True):
            found = await app.step(run, number, prog.price_sku)
            assert isinstance(found, perennial.Found), found
            assert found.value.outcome == perennial.Completed(Price(sku=sku)), (sku, found.value.outcome)
        waits_all = [s for s in steps if s.kind is perennial.StepKind.WAIT_FOR_ALL]
        assert len(waits_all) == 1 and isinstance(waits_all[0], perennial.StepEnded), waits_all
        stops = [s for s in steps if s.kind is perennial.StepKind.STOP_STEPS]
        assert len(stops) == 1, stops
        probe_ends: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for number, region in zip(task_numbers[SKU_COUNT:], range(PROBE_REGIONS), strict=True):
            found = await app.step(run, number, prog.probe)
            assert isinstance(found, perennial.Found), found
            probe_ends[str(region)] = found.value
        for region in COMPLETING_PROBE_REGIONS:
            assert isinstance(probe_ends[region].outcome, perennial.Completed), (region, probe_ends[region])
        for region in HELD_PROBE_REGIONS:
            outcome = probe_ends[region].outcome
            assert isinstance(outcome, perennial.NotCompleted) and isinstance(outcome.reason, perennial.Cancelled), (region, outcome)
            assert outcome.reason.code is perennial.CancelCause.STOPPED_BY_WORKFLOW_CODE, (region, outcome)

        # The limit: no moment had more than four of the price runs open, and the places are all back.
        starts = ledger.start_times(scenario.url, 'price')
        applied = ledger.effect_times(scenario.url, 'price')
        assert set(starts) == ALL_SKUS and set(applied) == ALL_SKUS
        open_spans = [(starts[sku][0], applied[sku]) for sku in ALL_SKUS]
        # guarantee: D20p
        assert max_overlap(open_spans) == LIMIT_MAX_OPEN, f'{max_overlap(open_spans)} price runs open at once'
        for role in (perennial.LimitPlace.HOLDS_PLACE, perennial.LimitPlace.WAITS_FOR_PLACE):
            left = await app.limits.list_runs(LIMIT_NAME, role=role, page_size=inv.PAGE_SIZE)
            assert isinstance(left, perennial.Found) and left.value.items == (), (role, left)

        # effects_once, bodies_bounded: a body that the kill ended started a second time, every other once.
        inv.check_effects_once(scenario.url, {'price': ALL_SKUS, 'probe': COMPLETING_PROBE_REGIONS})
        expected_starts: dict[tuple[str, str], int] = {('price', sku): (2 if sku in lost_skus else 1) for sku in ALL_SKUS}
        expected_starts.update({('probe', region): 1 for region in COMPLETING_PROBE_REGIONS | HELD_PROBE_REGIONS})
        inv.check_body_starts(scenario.url, expected_starts)
        price_attempts = {str(sku): await inv.attempts(app, ref) for sku, ref in enumerate(price_refs)}
        inv.check_tokens_grow(scenario.url, 'price', attempts_by_key=price_attempts)

        # history_matches_effects: attempts per price run and every probe run equal the body starts; the completed
        # attempts equal the effects. Held probes are cancelled with no effect.
        runs: dict[tuple[str, str], perennial.AnyTaskRunRef] = {('price', str(sku)): ref for sku, ref in enumerate(price_refs)}
        runs.update({('probe', str(region)): ref for region, ref in enumerate(probe_refs)})
        await check_attempts_match_ledger(app, scenario.url, runs)
        for region, ref in enumerate(probe_refs):
            waited = await app.wait(ref, max_wait=timedelta(0))
            step_outcome = probe_ends[str(region)].outcome
            if str(region) in COMPLETING_PROBE_REGIONS:
                assert isinstance(waited, perennial.Completed) and isinstance(step_outcome, perennial.Completed), (
                    region, waited, step_outcome,
                )
                assert type(waited.value) is type(step_outcome.value), (region, waited, step_outcome)
            else:
                assert isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.Cancelled), (region, waited)
                assert isinstance(step_outcome, perennial.NotCompleted) and isinstance(step_outcome.reason, perennial.Cancelled), (
                    region, step_outcome,
                )
                assert waited.reason.code is perennial.CancelCause.STOPPED_BY_WORKFLOW_CODE, (region, waited)
                assert step_outcome.reason.code is waited.reason.code, (region, waited, step_outcome)
            state = await app.state(ref)
            expected_end = (
                perennial.RunEndKind.COMPLETED if str(region) in COMPLETING_PROBE_REGIONS else perennial.RunEndKind.CANCELLED
            )
            assert isinstance(state, perennial.Found) and state.value.state == perennial.RunEnded(end=expected_end), (
                region, state,
            )

        # crash_traceable: each lost body's first attempt reads ATTEMPT_LOST_WITH_WORKER on the killed worker.
        lost_count = 0
        for sku, ref in enumerate(price_refs):
            facts = price_attempts[str(sku)]
            if str(sku) in lost_skus:
                assert len(facts) == 2, (sku, facts)
                lost_count += inv.check_lost_then_retried(facts, worker=killed_worker, subject=f'price {sku}')
                retry = facts[1]
                assert isinstance(retry, perennial.AttemptEnded) and isinstance(retry.end, perennial.AttemptCompleted), (sku, retry)
                assert retry.number == 2 and retry.worker in {worker_ids['w2'], replacement_worker}, (sku, retry)
            else:
                assert len(facts) == 1 and isinstance(facts[0], perennial.AttemptEnded), (sku, facts)
        assert lost_count == len(lost_skus), (lost_count, lost_skus)
        await inv.check_lost_wake_ups(app, run, killed_worker, require_loss=False)

        # The wait_all_list step ended once, after the last price effect; every wake-up ran on one of the three
        # workers, and the wake-ups continued on a worker that survived the kill (W2 or W3). Which surviving worker
        # claims a doorbell wake-up is a scheduling matter, so no named worker is required to claim one.
        last_effect = max(applied.values())
        ended_all = [at for at, e in await inv.history(app, run)
                     if isinstance(e, perennial.StepRecordedEvent) and e.kind is perennial.StepKind.WAIT_FOR_ALL
                     and e.state is perennial.StepStateCode.SUCCEEDED]
        assert len(ended_all) == 1 and ended_all[0] >= last_effect, (ended_all, last_effect)
        known = {worker_ids['w1'], worker_ids['w2'], replacement_worker}
        survivors = {worker_ids['w2'], replacement_worker}
        wake_up_workers: set[Any] = set()
        for _, event in await inv.history(app, run):
            if isinstance(event, perennial.WakeUpEndedEvent):
                assert event.worker in known, f'a wake-up ran on an unknown worker: {event}'
                wake_up_workers.add(event.worker)
        assert wake_up_workers & survivors, (
            f'no wake-up ran on a surviving worker: wake-ups ran on {wake_up_workers}, survivors are {survivors}'
        )

        # lineage and no_stuck_run.
        await inv.check_origin(app, run, perennial.SentByCaller())
        for number, ref in zip(task_numbers, (*price_refs, *probe_refs), strict=True):
            state = await app.state(ref)
            assert isinstance(state, perennial.Found), state
            assert state.value.origin == perennial.SentByRun(run_id=run.id, step=number), (number, state.value.origin)
        await inv.check_no_stuck_run(app)
