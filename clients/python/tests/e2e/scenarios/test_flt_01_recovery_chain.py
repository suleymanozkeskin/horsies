# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-01: a graph loses its worker with two slow nodes in flight."""

from __future__ import annotations

from typing import Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, check_fresh_app_reads, describe_run, wait_for_end
from tests.e2e.scenarios.helpers_g import max_overlap
from tests.e2e.scenarios.helpers_i import (
    RECOVERED_WORK_BOUND,
    attempt_interval,
    check_lost_once,
    check_queue,
    is_lost_with_worker,
    node_read,
)
from tests.e2e.scenarios.mix import start_run, wait_body_starts
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.recovery_chain import (
    RECOVERY_QUEUE_NAME,
    AfterOut,
    ChainIn,
    Finished,
    Program,
    StepOut,
    program,
)

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]
CHAIN: Final = 'chain-1'
LOST: Final = horsies.BuiltInCode.ATTEMPT_LOST_WITH_WORKER.value

# The specification of FLT-01 (catalog entry), written from the scenario: C and D are lost with the worker and are not
# retried; E reads both as system failures; F reads E's value; the end join tolerates C and D, so the run completes
# with the value of F. (The catalog sketch has a plain C and D in the end join and the run failing with EndJoinNotMet;
# the engine ends such a graph at the first failed member and skips E and F, so the scenario follows the design.)
EXPECTED_E: Final = AfterOut(chain_id=CHAIN, c_code=LOST, d_code=LOST)
EXPECTED_F: Final = Finished(chain_id=CHAIN, seen=EXPECTED_E)
EXPECTED_EFFECTS: Final = {'A': {CHAIN}, 'B': {CHAIN}, 'E': {CHAIN}, 'F': {CHAIN}}
EXPECTED_BODY_STARTS: Final = {
    ('A', CHAIN): 1, ('B', CHAIN): 1, ('slow', 'C'): 1, ('slow', 'D'): 1, ('E', CHAIN): 1, ('F', CHAIN): 1,
}


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_flt_01_a_graph_that_loses_its_worker_with_two_slow_nodes_in_flight_ends_every_node(
    scenario: Scenario, mode: Mode
) -> None:
    prog: Program = program(mode)
    locator = f'tests.e2e.scenarios.programs.recovery_chain:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed = await live_worker_id(app, first.pid)
        root = await start_run(app, prog.recovery_chain, ChainIn(chain_id=CHAIN))
        for node_id in ('C', 'D'):
            await wait_body_starts(scenario.url, 'slow', node_id, 1)
        first.kill_tree()
        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        end = await wait_for_end(app, root, bound=RECOVERED_WORK_BOUND)

        # The graph: COMPLETED with the value of F (the end join tolerates the lost nodes), read the same everywhere.
        assert end == horsies.Completed(EXPECTED_F), f'{end}: {await describe_run(app, root)}'
        await inv.check_workflow_end(app, root, horsies.RunEndKind.COMPLETED, end)

        # Every node ended: A, B, E, F completed; C and D failed as lost with the worker.
        a = await node_read(app, root, 'A', prog.first)
        b = await node_read(app, root, 'B', prog.second)
        e = await node_read(app, root, 'E', prog.after)
        f = await node_read(app, root, 'F', prog.finish)
        assert a.outcome == horsies.Completed(StepOut(chain_id=CHAIN, name='A')), a
        assert b.outcome == horsies.Completed(StepOut(chain_id=CHAIN, name='B')), b
        assert e.outcome == horsies.Completed(EXPECTED_E), e
        assert f.outcome == horsies.Completed(EXPECTED_F), f
        lost_nodes = {node_id: await node_read(app, root, node_id, prog.slow) for node_id in ('C', 'D')}
        for node_id, read in lost_nodes.items():
            assert is_lost_with_worker(read.outcome), f'{node_id}: {read.outcome}'
            assert isinstance(read.facts, horsies.StepEnded) and read.facts.end is horsies.RunEndKind.FAILED, read.facts
        for node_id in ('A', 'B', 'C', 'D', 'E', 'F'):
            facts = [s for s in await inv.steps(app, root) if s.node == node_id]
            assert len(facts) == 1 and not isinstance(facts[0], horsies.StepOpen), f'node {node_id} did not end: {facts}'

        # effects_once, bodies_bounded: C and D started once and applied nothing; nothing ran twice.
        inv.check_effects_once(scenario.url, EXPECTED_EFFECTS)
        inv.check_body_starts(scenario.url, EXPECTED_BODY_STARTS)

        # crash_traceable, history_matches_effects: one attempt each of C and D, lost with the killed worker by recovery.
        runs = {
            ('A', CHAIN): await task_run(app, root, 'A', prog.first),
            ('B', CHAIN): await task_run(app, root, 'B', prog.second),
            ('slow', 'C'): await task_run(app, root, 'C', prog.slow),
            ('slow', 'D'): await task_run(app, root, 'D', prog.slow),
            ('E', CHAIN): await task_run(app, root, 'E', prog.after),
            ('F', CHAIN): await task_run(app, root, 'F', prog.finish),
        }
        for node_id in ('C', 'D'):
            await check_lost_once(app, runs[('slow', node_id)], worker=killed, subject=node_id)
        await check_attempts_match_ledger(app, scenario.url, runs)
        await inv.check_lost_wake_ups(app, root, killed, require_loss=False)

        # E and F ran on the capped queue, one at a time (E ended before F began).
        for name in ('E', 'F'):
            await check_queue(app, runs[(name, CHAIN)], RECOVERY_QUEUE_NAME, subject=name)
        intervals = []
        for name in ('E', 'F'):
            attempts = await inv.attempts(app, runs[(name, CHAIN)])
            assert len(attempts) == 1, f'{name}: {attempts}'
            intervals.append(attempt_interval(attempts[0]))
        assert max_overlap(intervals) == 1, f'E and F ran at the same time on a queue of one place: {intervals}'
        assert intervals[0][1] <= intervals[1][0], f'F began before E ended: {intervals}'

        await inv.check_no_stuck_run(app)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(root, end)])


async def task_run(app: horsies.AsyncHorsies, root: object, node_id: str, definition: object) -> object:  # SAFETY: `root` and `definition` are a run ref and a task or workflow definition of any kind; every definition has a `ref` that makes the ref of a child
    """The task run of the node `node_id`, as a ref of its definition."""
    made = await inv.step_run_id(app, root, node_id, definition)
    assert made is not None, f'node {node_id} made no run'
    return definition.ref(made)  # type: ignore[attr-defined]  # SAFETY: every task and workflow definition has a `ref` method; the checker does not know the class of `definition` here
