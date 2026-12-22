# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario FLT-02: a cancelled graph whose running node is still draining loses its worker."""

from __future__ import annotations

from typing import Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import STEP_BOUND, check_attempts_match_ledger, check_fresh_app_reads, describe_run, wait_for_end
from tests.e2e.scenarios.helpers_i import RECOVERED_WORK_BOUND, check_lost_once, is_lost_with_worker, node_read
from tests.e2e.scenarios.mix import start_run, wait_body_starts
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.draining_nodes import DEFAULT_LABEL, RETRIED_LABEL, Program, program
from tests.e2e.scenarios.programs.gated import Label

MODE_PARAMS: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]

# The specification of FLT-02 (catalog entry): both graphs end CANCELLED by the operator; the node of the retried graph
# ends cancelled by the ending graph (its retry is not begun); the node of the default graph ends failed, lost with the
# worker. No effect is applied (the gates stay closed); each body starts once.
EXPECTED_BODY_STARTS: Final = {('drain', RETRIED_LABEL): 1, ('drain', DEFAULT_LABEL): 1}


def is_cancelled_by_operator(outcome: object) -> bool:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    return (
        isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.Cancelled)
        and outcome.reason.code is horsies.CancelCause.CANCELLED_BY_OPERATOR
    )


def is_cancelled_by_ending(outcome: object) -> bool:  # SAFETY: `outcome` is a value of any type (an outcome, a read or a record of the scenario); the function checks its type before it reads it
    return (
        isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.Cancelled)
        and outcome.reason.code is horsies.CancelCause.CANCELLED_BY_WORKFLOW_ENDING
    )


async def wait_ending(app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, *, subject: str) -> None:
    async def read() -> bool | None:
        state = await app.state(run)
        # guarantee: G9
        assert isinstance(state, horsies.Found), state
        return True if state.value.state == horsies.WorkflowRunOpen(code=horsies.WorkflowRunStateCode.ENDING) else None

    await wait_until(read, bound=STEP_BOUND, what=f'{subject} ENDING')


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_flt_02_a_cancelled_graph_with_a_draining_node_that_loses_its_worker_ends_by_the_retry_rule(
    scenario: Scenario, mode: Mode
) -> None:
    prog: Program = program(mode)
    locator = f'tests.e2e.scenarios.programs.draining_nodes:app_{mode.value}'
    first = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        killed = await live_worker_id(app, first.pid)
        retried = await start_run(app, prog.drain_retried, Label(label=RETRIED_LABEL))
        default = await start_run(app, prog.drain_default, Label(label=DEFAULT_LABEL))
        for label in (RETRIED_LABEL, DEFAULT_LABEL):
            await wait_body_starts(scenario.url, 'drain', label, 1)
        for run in (retried, default):
            applied = await app.cancel(
                run, running_steps=horsies.RunningSteps.LET_RUNNING_STEPS_FINISH, reason='flt02: let the node finish'
            )
            # guarantee: G4
            assert isinstance(applied, horsies.Applied), applied
        for subject, run in (('drain_retried', retried), ('drain_default', default)):
            await wait_ending(app, run, subject=subject)
        first.kill_tree()
        second = scenario.workers.start(locator, name='w2')
        await live_worker_id(app, second.pid)
        ends = {
            'drain_retried': await wait_for_end(app, retried, bound=RECOVERED_WORK_BOUND),
            'drain_default': await wait_for_end(app, default, bound=RECOVERED_WORK_BOUND),
        }

        # Both runs end CANCELLED by the operator, read the same on every surface.
        for subject, run in (('drain_retried', retried), ('drain_default', default)):
            # guarantee: R10
            assert is_cancelled_by_operator(ends[subject]), f'{subject}: {ends[subject]}: {await describe_run(app, run)}'
            await inv.check_end_reads(app, run, horsies.RunEndKind.CANCELLED, is_cancelled_by_operator, subject=subject)

        # The nodes: the retried node ends cancelled (its retry is not begun), the default node ends failed as lost.
        retried_read = await node_read(app, retried, 'node', prog.retried_node)
        default_read = await node_read(app, default, 'node', prog.default_node)
        # guarantee: R31p
        # guarantee: R32p
        assert is_cancelled_by_ending(retried_read.outcome), retried_read
        assert isinstance(retried_read.facts, horsies.StepEnded) and retried_read.facts.end is horsies.RunEndKind.CANCELLED
        assert is_lost_with_worker(default_read.outcome), default_read
        assert isinstance(default_read.facts, horsies.StepEnded) and default_read.facts.end is horsies.RunEndKind.FAILED
        for run in (retried, default):
            facts = [s for s in await inv.steps(app, run)]
            assert len(facts) == 1 and not isinstance(facts[0], horsies.StepOpen), f'{run.id}: {facts}'

        # effects_once, bodies_bounded: no effect (the gates stayed closed); no retry attempt of the cancelled run began.
        inv.check_effects_once(scenario.url, {})
        inv.check_body_starts(scenario.url, EXPECTED_BODY_STARTS)

        # crash_traceable, history_matches_effects: one attempt each, lost with the killed worker by recovery.
        refs = {
            ('drain', RETRIED_LABEL): prog.retried_node.ref(await node_run_id(app, retried, prog.retried_node)),
            ('drain', DEFAULT_LABEL): prog.default_node.ref(await node_run_id(app, default, prog.default_node)),
        }
        for (_, label), ref in refs.items():
            await check_lost_once(app, ref, worker=killed, subject=f'node of {label}')
        await check_attempts_match_ledger(app, scenario.url, refs)
        for run in (retried, default):
            await inv.check_lost_wake_ups(app, run, killed, require_loss=False)
        await inv.check_no_stuck_run(app)
        await check_fresh_app_reads(
            prog.definitions, scenario.url, [(retried, ends['drain_retried']), (default, ends['drain_default'])]
        )


async def node_run_id(
    app: horsies.AsyncHorsies, run: horsies.AnyWorkflowRunRef, definition: inv.AnyDefinition
) -> horsies.TaskRunId:
    made = await inv.step_run_id(app, run, 'node', definition)
    assert isinstance(made, horsies.TaskRunId), f'{run.id}: the node made no task run ({made})'
    return made
