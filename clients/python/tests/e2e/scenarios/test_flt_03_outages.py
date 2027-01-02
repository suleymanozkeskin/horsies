# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-03: database outages during a composed program (short: nothing is lost; long: every worker stops)."""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from typing import Any, Final, overload

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import (
    STEP_BOUND,
    check_attempts_match_ledger,
    check_fresh_app_reads,
    describe_run,
    last_wake_up_suspended,
    state_at_next_beat,
    wait_for_end,
    worker_facts,
)
from tests.e2e.scenarios.helpers_i import DEATH_WATCH_BOUND, RECOVERED_WORK_BOUND, DatabaseOutage, attempt_interval
from tests.e2e.scenarios.mix import start_run, wait_body_starts
from tests.e2e.scenarios.programs.common import BEAT_INTERVAL, Mode
from tests.e2e.scenarios.programs.region_sync import (
    DURABLE_LEAF_KEY,
    FIRST_WAVE_KEYS,
    GRAPH_IN_DURABLE_KEY,
    GRAPH_LEAF_KEY,
    REGION_A_KEY,
    REGION_B_KEY,
    ROOT_KEY,
    STEP_KEYS,
    SYNC_GATE,
    Program,
    RegionDone,
    RegionIn,
    Synced,
    program,
)
from tests.e2e.scenarios.worker_outage import WorkerOutage

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]
REGION: Final = 'region-1'

SHORT_OUTAGE: Final = BEAT_INTERVAL
"""The short outage: one beat interval, so it always meets a beat, and the liveness of a worker survives it."""
OUTAGE_AFTER_BEAT: Final = timedelta(milliseconds=300)
"""The short outage begins this long after the scenario saw a beat of W1, so between two beats. The next beat, 1 s after that one,
and its retry 250 ms later (`BEAT_RETRY_FIRST_DELAY` of core/worker/src/worker/runner_beats.rs, doubled each time) meet the
outage. The next retries come 1.75 s and 2.75 s after the beat, both before the self-stop (3 s): the first one lands
with more than 1 s left, and on a slow machine the second one is still in time."""
LONG_OUTAGE: Final = timedelta(seconds=8)
"""The long outage (the catalog): above `self_stop_after` + `liveness_margin` (4 s), so the worker stops itself."""
SELF_STOPPED_BY_LIVENESS_EXIT: Final = 5
"""The exit code `SELF_STOPPED_BY_LIVENESS` of `perennial worker` (core/worker/src/worker/run_end.rs; `WorkerExitCode`)."""

# The specification of FLT-03 (catalog entry), written from the scenario: the region reports its keys in code order; the
# five steps of the first wave each lose one attempt to the long outage and run again; `region-b` runs once.
EXPECTED_REGION: Final = RegionDone(
    region_id=REGION, keys=(REGION_A_KEY, DURABLE_LEAF_KEY, GRAPH_IN_DURABLE_KEY, REGION_B_KEY)
)
EXPECTED_BODY_STARTS: Final = {('sync', key): 2 for key in FIRST_WAVE_KEYS} | {('sync', REGION_B_KEY): 1}


async def region_runs(app: perennial.AsyncPerennial, prog: Program, root: perennial.AnyWorkflowRunRef) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """The runs of the scenario, as refs, once every first-wave step has made its run: the five task runs of the first
    wave by key, and the workflow runs `d_child`, `g_child`, `d_leaf` and `g_in_d`."""
    runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    runs[ROOT_KEY] = prog.sync.ref(await wait_made(app, root, 'root_sync', prog.sync))
    g_child_id = await wait_made(app, root, 'g_child', prog.leaf_graph)
    runs['g_child'] = prog.leaf_graph.ref(g_child_id)
    runs[GRAPH_LEAF_KEY] = prog.sync.ref(await wait_made(app, runs['g_child'], 'sync', prog.sync))
    d_child_id = await wait_made(app, root, 'd_child', prog.region_durable)
    runs['d_child'] = prog.region_durable.ref(d_child_id)

    async def region_steps() -> list[perennial.StepFacts] | None:
        facts = [
            s for s in await inv.steps(app, runs['d_child'])
            if s.kind in (perennial.StepKind.TASK, perennial.StepKind.CHILD)
        ]
        made = all(isinstance(s.run, perennial.StepHasRun) for s in facts)
        return facts if len(facts) >= 3 and made else None

    facts = await wait_until(region_steps, bound=STEP_BOUND, what='the task step and the two child steps of the region')
    tasks = [s for s in facts if s.kind is perennial.StepKind.TASK]
    children = [s for s in facts if s.kind is perennial.StepKind.CHILD]
    assert len(tasks) == 1 and len(children) == 2, f'region steps: {facts}'
    runs[REGION_A_KEY] = prog.sync.ref(inv.task_run_id_of_step(tasks[0]))
    runs['d_leaf'] = prog.leaf_durable.ref(inv.workflow_run_id_of_step(children[0]))
    runs['g_in_d'] = prog.leaf_graph.ref(inv.workflow_run_id_of_step(children[1]))
    runs[DURABLE_LEAF_KEY] = prog.sync.ref(await wait_made(app, runs['d_leaf'], 1, prog.sync))
    runs[GRAPH_IN_DURABLE_KEY] = prog.sync.ref(await wait_made(app, runs['g_in_d'], 'sync', prog.sync))
    return runs


@overload
async def wait_made[In, T, E](
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, node: str | int, definition: perennial.Task[In, T, E]
) -> perennial.TaskRunId: ...


@overload
async def wait_made[In, T, E](
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, node: str | int, definition: perennial.DurableFunction[In, T, E]
) -> perennial.WorkflowRunId: ...


@overload
async def wait_made[In, T](
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, node: str | int, definition: perennial.Graph[In, T]
) -> perennial.WorkflowRunId: ...


async def wait_made(
    app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, node: str | int, definition: inv.AnyDefinition
) -> perennial.TaskRunId | perennial.WorkflowRunId:
    async def read() -> perennial.TaskRunId | perennial.WorkflowRunId | None:
        return await inv.step_run_id(app, run, node, definition)

    return await wait_until(read, bound=STEP_BOUND, what=f'the run of node {node} of {run.id}')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_flt_03_outages_a_short_one_loses_nothing_and_a_long_one_stops_every_worker(
    scenario: Scenario, mode: Mode
) -> None:
    prog: Program = program(mode)
    locator = f'tests.e2e.scenarios.programs.region_sync:app_{mode.value}'
    outage = DatabaseOutage.create(scenario.url)
    short_outage = WorkerOutage(scenario.url)
    try:
        first = scenario.workers.start(locator, name='w1', env={'DATABASE_URL': short_outage.url})
        async with open_app(prog.definitions, scenario.url) as app:
            killed = await live_worker_id(app, first.pid)
            root = await start_run(app, prog.region_sync, RegionIn(region_id=REGION))
            for key in FIRST_WAVE_KEYS:
                await wait_body_starts(scenario.url, 'sync', key, 1)
            runs = await region_runs(app, prog, root)
            first_wave = {key: runs[key] for key in FIRST_WAVE_KEYS}

            # Step 1: a short outage of W1 alone. A peer keeps its connections and watches the beats of W1. W1 keeps its
            # process, the peer does not recover it, and every attempt stays open on W1.
            peer = scenario.workers.start(locator, name='peer')
            await live_worker_id(app, peer.pid)
            workflows = [root, runs['g_child'], runs['d_child'], runs['d_leaf'], runs['g_in_d']]

            async def every_run_waits() -> bool | None:
                return True if all([await last_wake_up_suspended(app, run) for run in workflows]) else None

            await wait_until(every_run_waits, bound=STEP_BOUND, what='no wake-up of the region runs')
            await state_at_next_beat(app, killed, (await worker_facts(app, killed)).last_beat_at)
            await asyncio.sleep(OUTAGE_AFTER_BEAT.total_seconds())
            short_outage.begin()
            last_beat = (await worker_facts(app, killed)).last_beat_at
            await asyncio.sleep(SHORT_OUTAGE.total_seconds())  # the fault's duration, not a wait for a state
            assert (await worker_facts(app, killed)).last_beat_at == last_beat, 'W1 reached the database in its outage'
            short_outage.end()
            state_after = await state_at_next_beat(app, killed, last_beat)
            # guarantee: L4
            assert state_after is perennial.WorkerStateCode.LIVE, f'a peer read {state_after} of W1 after {SHORT_OUTAGE}'
            # A peer that counted the outage as the start of a death span would act by the end of this wait.
            await asyncio.sleep(DEATH_WATCH_BOUND.total_seconds())
            state_after = (await worker_facts(app, killed)).state
            # guarantee: L4
            assert state_after is perennial.WorkerStateCode.LIVE, f'a peer read {state_after} of W1 after its death span'
            # guarantee: L5
            assert first.alive(), f'the worker stopped in an outage of {SHORT_OUTAGE}: {first.log_tail()}'
            for key, run in first_wave.items():
                facts = await inv.attempts(app, run)
                # guarantee: RR5
                assert len(facts) == 1 and isinstance(facts[0], perennial.AttemptOpen), f'{key} after the short outage: {facts}'
                # guarantee: L4
                assert facts[0].worker == killed, f'{key} after the short outage: {facts}'
                state = await app.state(run)
                # guarantee: W8
                assert isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.TaskRunOpen), (
                    f'{key} after the short outage: {state}'
                )
            inv.check_body_starts(scenario.url, {('sync', key): 1 for key in FIRST_WAVE_KEYS})
            peer_exit = peer.terminate()
            assert peer_exit == 0, f'the peer: exit code {peer_exit}: {peer.log_tail()}'

            # Step 2: a long outage. The worker stops itself; its child processes go with it.
            began = time.monotonic()
            outage.begin()

            async def stopped() -> int | None:
                return first.process.poll()

            exit_code = await wait_until(stopped, bound=LONG_OUTAGE, what='the worker to stop itself in the long outage')
            # guarantee: D01p
            assert exit_code == SELF_STOPPED_BY_LIVENESS_EXIT, f'worker exit code {exit_code}: {first.log_tail()}'
            await asyncio.sleep(max(0.0, LONG_OUTAGE.total_seconds() - (time.monotonic() - began)))  # the fault's duration
            outage.end()
            # guarantee: C21
            assert first.leaked_children() == [], 'child processes of the stopped worker are still running'
            second = scenario.workers.start(locator, name='w2')
            await live_worker_id(app, second.pid)
            for key in FIRST_WAVE_KEYS:
                await wait_body_starts(scenario.url, 'sync', key, 2)  # the retry of each lost step stands at the gate
            ledger.open_gate(scenario.url, SYNC_GATE)
            end = await wait_for_end(app, root, bound=RECOVERED_WORK_BOUND)

            # The outcome: the region report, read the same on every surface.
            assert end == perennial.Completed(EXPECTED_REGION), f'{end}: {await describe_run(app, root)}'
            await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
            children = {
                'g_child': (runs['g_child'], perennial.Completed(Synced(key=GRAPH_LEAF_KEY))),
                'd_child': (runs['d_child'], perennial.Completed(EXPECTED_REGION)),
                'd_leaf': (runs['d_leaf'], perennial.Completed(Synced(key=DURABLE_LEAF_KEY))),
                'g_in_d': (runs['g_in_d'], perennial.Completed(Synced(key=GRAPH_IN_DURABLE_KEY))),
            }
            for name, (run, outcome) in children.items():
                await inv.check_workflow_end(app, run, perennial.RunEndKind.COMPLETED, outcome)
                assert name in runs
            node_read = await app.step(root, 'g_child', prog.leaf_graph)
            assert isinstance(node_read, perennial.Found) and node_read.value.outcome == children['g_child'][1], node_read
            node_read = await app.step(root, 'd_child', prog.region_durable)
            assert isinstance(node_read, perennial.Found) and node_read.value.outcome == children['d_child'][1], node_read

            # effects_once, bodies_bounded: six syncs; the first five ran twice (one attempt lost), `region-b` once.
            inv.check_effects_once(scenario.url, {'sync': set(STEP_KEYS)})
            inv.check_body_starts(scenario.url, EXPECTED_BODY_STARTS)

            # crash_traceable, no_overlap: each first-wave attempt was lost with the stopped worker by recovery and
            # its retry began after it; the fencing tokens grow.
            region_b_id = [s for s in await inv.steps(app, runs['d_child']) if s.kind is perennial.StepKind.TASK][1].run.run_id
            region_b = prog.sync.ref(region_b_id)
            for key, run in first_wave.items():
                facts = await inv.attempts(app, run)
                assert inv.check_lost_then_retried(facts, worker=killed, subject=key) == 1, f'{key}: {facts}'
                first_end = attempt_interval(facts[0])[1]
                assert attempt_interval(facts[1])[0] >= first_end, f'{key}: the retry began before the loss ended: {facts}'
            assert len(await inv.attempts(app, region_b)) == 1
            inv.check_tokens_grow(scenario.url, 'sync')
            await check_attempts_match_ledger(
                app, scenario.url, {('sync', key): run for key, run in first_wave.items()} | {('sync', REGION_B_KEY): region_b}
            )
            for name in ('g_child', 'd_child', 'd_leaf', 'g_in_d'):
                await inv.check_lost_wake_ups(app, runs[name], killed, require_loss=False)
            await inv.check_lost_wake_ups(app, root, killed, require_loss=False)
            await inv.check_no_stuck_run(app)
            await check_fresh_app_reads(
                prog.definitions, scenario.url, [(root, end)] + [(run, outcome) for run, outcome in children.values()]
            )
    finally:
        short_outage.close()
        outage.close()
