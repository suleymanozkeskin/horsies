# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-06 (composition): a durable parent returns with open children. Children that it started to cancel at its
end stop; children that it started to keep running are released, finish, and their step end hooks read the release."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads, live_worker_id
from tests.e2e.scenarios.helpers_e import STEP_BOUND, child_run, wait_body_keys, wait_effect_keys
from tests.e2e.scenarios.programs.campaign import (
    CAMPAIGN_ID,
    WAVE_LABELS,
    Campaign,
    Launched,
    Program,
    hook_key,
    program,
)
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import Done, gate_name

MODES: Final = [pytest.param(mode, id=mode.value) for mode in (Mode.ISOLATED, Mode.SHARED_ASYNC)]
KEPT: Final = ('send', 'report')
CANCELLED: Final = ('audit', 'audit_report')
STEP_OF: Final = {label: number for number, label in enumerate(WAVE_LABELS, start=1)}
"""The step number of each child in the parent: the four children start in this order."""


def definition_of(prog: Program, label: str) -> Any:
    return {
        'send': prog.send_wave, 'report': prog.wave_report, 'audit': prog.audit_wave, 'audit_report': prog.audit_report,
    }[label]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_cmp_06_a_returning_parent_cancels_its_cancel_children_and_releases_its_keep_children(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.campaign:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.launch_campaign, Campaign(campaign_id=CAMPAIGN_ID)))
        assert isinstance(started, horsies.Started), started
        root = started.run
        children = {
            label: await child_run(app, root, STEP_OF[label], definition_of(prog, label), what=f'the run of child {label}')
            for label in WAVE_LABELS
        }

        # All four children stand at their gate and the announce step stands at its own, before the parent returns.
        await wait_body_keys(scenario.url, 'wave', set(WAVE_LABELS))
        await wait_body_keys(scenario.url, 'announce', {CAMPAIGN_ID})
        for label in KEPT:
            assert isinstance(await app.wait(children[label], max_wait=timedelta(0)), horsies.StillOpen)
        ledger.open_gate(scenario.url, gate_name('announce', CAMPAIGN_ID))
        end = await app.wait(root, max_wait=STEP_BOUND)
        assert end == horsies.Completed(Launched(campaign_id=CAMPAIGN_ID)), end
        await inv.check_workflow_end(app, root, horsies.RunEndKind.COMPLETED, end)

        # The cancel children end CANCELLED_BY_PARENT; the keep children are open, and the parent's steps read RELEASED
        # with the child id; the parent's history records the release twice.
        for label in CANCELLED:

            async def ended(label: str = label) -> object | None:
                waited = await app.wait(children[label], max_wait=timedelta(0))
                return None if isinstance(waited, horsies.StillOpen) else waited

            waited = await wait_until(ended, bound=STEP_BOUND, what=f'{label} cancelled by its parent')
            assert isinstance(waited, horsies.NotCompleted) and isinstance(waited.reason, horsies.Cancelled), waited
            assert waited.reason.code is horsies.CancelCause.CANCELLED_BY_PARENT, waited
            await inv.check_end_reads(
                app, children[label], horsies.RunEndKind.CANCELLED,
                lambda o: isinstance(o, horsies.NotCompleted) and isinstance(o.reason, horsies.Cancelled), subject=label,
            )
            step = await app.step(root, STEP_OF[label], definition_of(prog, label))
            assert isinstance(step, horsies.Found), step
            assert isinstance(step.value.facts, horsies.StepEnded) and step.value.facts.end is horsies.RunEndKind.CANCELLED
        for label in KEPT:
            state = await app.state(children[label])
            assert isinstance(state, horsies.Found) and isinstance(state.value.state, horsies.WorkflowRunOpen), state
            assert isinstance(await app.wait(children[label], max_wait=timedelta(0)), horsies.StillOpen)
            released = await app.step(root, STEP_OF[label], definition_of(prog, label))
            assert isinstance(released, horsies.Found), released
            assert isinstance(released.value.facts, horsies.StepReleased), released.value.facts
            assert released.value.facts.child == children[label].id
            assert released.value.facts.state is horsies.StepStateCode.RELEASED
            outcome = released.value.outcome
            assert isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.ChildStepReleased), outcome
            assert outcome.reason.child == children[label].id
        release_events = inv.events_of(await inv.history(app, root), horsies.ChildStepReleasedEvent)
        assert sorted((e.step, e.child) for e in release_events) == sorted(
            (STEP_OF[label], children[label].id) for label in KEPT
        ), release_events

        # Released children finish when their gate opens; the step end hooks of the two released steps ran once each,
        # with the release as their input.
        hook_keys = {hook_key(STEP_OF[label], children[label].id.to_text()) for label in KEPT}
        await wait_effect_keys(scenario.url, 'hook_record', hook_keys)
        for label in KEPT:
            ledger.open_gate(scenario.url, gate_name('wave', label))
        finished: list[tuple[Any, object]] = [(root, end)]
        for label in KEPT:
            done = await app.wait(children[label], max_wait=STEP_BOUND)
            assert done == horsies.Completed(Done(stage='wave', label=label)), f'{label}: {done}'
            await inv.check_workflow_end(app, children[label], horsies.RunEndKind.COMPLETED, done)
            finished.append((children[label], done))
        await check_fresh_app_reads(prog.definitions, scenario.url, finished)
        # The released steps of the parent stay RELEASED after their children complete.
        for label in KEPT:
            released_after = await app.step(root, STEP_OF[label], definition_of(prog, label))
            assert isinstance(released_after, horsies.Found), released_after
            assert isinstance(released_after.value.facts, horsies.StepReleased), released_after.value.facts
            assert released_after.value.facts.child == children[label].id
            assert released_after.value.facts.state is horsies.StepStateCode.RELEASED
            outcome = released_after.value.outcome
            assert isinstance(outcome, horsies.NotCompleted) and isinstance(outcome.reason, horsies.ChildStepReleased), outcome
            assert outcome.reason.child == children[label].id

        # effects_once and bodies_bounded: announce once, the two kept waves, one hook record per released step; the
        # cancelled children applied nothing past their gate.
        inv.check_effects_once(
            scenario.url, {'announce': {CAMPAIGN_ID}, 'wave': set(KEPT), 'hook_record': hook_keys}
        )
        starts: dict[tuple[str, str], int] = {('wave', label): 1 for label in WAVE_LABELS}
        starts[('announce', CAMPAIGN_ID)] = 1
        starts.update({('hook_record', key): 1 for key in hook_keys})
        inv.check_body_starts(scenario.url, starts)

        # lineage and no_stuck_run.
        await inv.check_origin(app, root, horsies.SentByCaller())
        for label, child in children.items():
            await inv.check_origin(app, child, horsies.SentByRun(run=root.id, step=STEP_OF[label]))
        await inv.check_no_stuck_run(app)
