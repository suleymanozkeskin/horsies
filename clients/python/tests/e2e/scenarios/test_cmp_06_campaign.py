# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario CMP-06 (composition): a durable parent returns with open children. Children that it started to cancel at its
end stop; children that it started to keep running are released, finish, and their step end hooks read the release."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios.helpers_feed import feed_since, watch_feed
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
    HookDone,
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


def definition_of(prog: Program, label: str) -> perennial.AnyWorkflow:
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
        feed_start = await watch_feed(app, 'cmp06')
        started = await when_range_open(lambda: app.start(prog.launch_campaign, Campaign(campaign_id=CAMPAIGN_ID)))
        # guarantee: D16p
        assert isinstance(started, perennial.Started), started
        root = started.run
        children = {
            label: await child_run(app, root, STEP_OF[label], definition_of(prog, label), what=f'the run of child {label}')
            for label in WAVE_LABELS
        }

        # All four children stand at their gate, side stands at its gate, and announce stands at its own before return.
        await wait_body_keys(scenario.url, 'wave', set(WAVE_LABELS))
        await wait_body_keys(scenario.url, 'side', {CAMPAIGN_ID})
        await wait_body_keys(scenario.url, 'announce', {CAMPAIGN_ID})
        for label in KEPT:
            # guarantee: D18p
            assert isinstance(await app.wait(children[label], max_wait=timedelta(0)), perennial.StillOpen)
        ledger.open_gate(scenario.url, gate_name('announce', CAMPAIGN_ID))
        end = await app.wait(root, max_wait=STEP_BOUND)
        # guarantee: R32p
        assert end == perennial.Completed(Launched(campaign_id=CAMPAIGN_ID)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)

        # The cancel children end CANCELLED_BY_PARENT; the keep children are open, and the parent's steps read KEPT_RUNNING
        # with the child id; the parent's history records the release twice.
        all_outcomes: list[tuple[Any, object]] = [(root, end)]
        cancelled_outcomes: dict[str, object] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for label in CANCELLED:

            async def ended(label: str = label) -> object | None:
                waited = await app.wait(children[label], max_wait=timedelta(0))
                return None if isinstance(waited, perennial.StillOpen) else waited

            waited = await wait_until(ended, bound=STEP_BOUND, what=f'{label} cancelled by its parent')
            # guarantee: R18p
            assert isinstance(waited, perennial.NotCompleted) and isinstance(waited.reason, perennial.Cancelled), waited
            # guarantee: R28p
            assert waited.reason.code is perennial.CancelCause.CANCELLED_BY_PARENT, waited
            cancelled_outcomes[label] = waited
            all_outcomes.append((children[label], waited))
            await inv.check_end_reads(
                app, children[label], perennial.RunEndKind.CANCELLED,
                lambda o: isinstance(o, perennial.NotCompleted) and isinstance(o.reason, perennial.Cancelled), subject=label,
            )
            step = await app.step(root, STEP_OF[label], definition_of(prog, label))  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and an outcome
            # guarantee: X05p
            assert isinstance(step, perennial.Found), step
            assert isinstance(step.value.facts, perennial.StepEnded) and step.value.facts.end is perennial.RunEndKind.CANCELLED
        for label in KEPT:
            state = await app.state(children[label])
            assert isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.WorkflowRunOpen), state
            assert isinstance(await app.wait(children[label], max_wait=timedelta(0)), perennial.StillOpen)
            released = await app.step(root, STEP_OF[label], definition_of(prog, label))  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and an outcome
            assert isinstance(released, perennial.Found), released
            assert isinstance(released.value.facts, perennial.StepKeptRunning), released.value.facts
            assert released.value.facts.child == children[label].id
            assert released.value.facts.state is perennial.StepStateCode.KEPT_RUNNING
            outcome = released.value.outcome
            assert isinstance(outcome, perennial.NotCompleted) and isinstance(outcome.reason, perennial.ChildStepKeptRunning), outcome
            assert outcome.reason.child == children[label].id
        released = [e for e in await feed_since(app, 'cmp06', feed_start) if isinstance(e, perennial.ChildStepKeptRunningEvent)]
        # The parent left its two keep children running, and no other run has such a step.
        # guarantee: E11p
        assert sorted((e.step, e.child.to_text()) for e in released) == sorted((STEP_OF[label], children[label].id.to_text()) for label in KEPT), released
        assert {e.run_id for e in released} == {root.id}, released
        release_events = inv.events_of(await inv.history(app, root), perennial.ChildStepKeptRunningEvent)
        assert sorted((e.step, e.child) for e in release_events) == sorted(
            (STEP_OF[label], children[label].id) for label in KEPT
        ), release_events

        # Kept children finish when their gate opens; the step end hooks of the two kept steps ran once each,
        # with the release as their input.
        hook_keys = {hook_key(STEP_OF[label], children[label].id.to_text()) for label in KEPT}
        await wait_effect_keys(scenario.url, 'hook_record', hook_keys)
        for label in KEPT:
            ledger.open_gate(scenario.url, gate_name('wave', label))
        finished: list[tuple[Any, object]] = [(root, end), *[(children[label], outcome) for label, outcome in cancelled_outcomes.items()]]
        for label in KEPT:
            done = await app.wait(children[label], max_wait=STEP_BOUND)
            assert done == perennial.Completed(Done(stage='wave', label=label)), f'{label}: {done}'
            await inv.check_workflow_end(app, children[label], perennial.RunEndKind.COMPLETED, done)
            finished.append((children[label], done))
            found_hooks = await app.end_hooks(root, step=STEP_OF[label])
            assert isinstance(found_hooks, perennial.Found) and len(found_hooks.value.runs) == 1, (label, found_hooks)
            hook_ref = prog.record_child_end.ref(found_hooks.value.runs[0])
            hook_end = await app.wait(hook_ref, max_wait=STEP_BOUND)
            assert hook_end == perennial.Completed(HookDone(hook=hook_key(STEP_OF[label], children[label].id.to_text()))), (
                label, hook_end,
            )
            await inv.check_origin(app, hook_ref, perennial.EndHookOf(run_id=root.id, step=STEP_OF[label]))
            finished.append((hook_ref, hook_end))
        await check_fresh_app_reads(prog.definitions, scenario.url, finished)

        # history_matches_effects: every wave task run and the announce step made one ended attempt and its origin.
        for label, child in children.items():
            if label in ('report', 'audit_report'):
                step = await app.step(child, 'wave', prog.wave_node)  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: `child` for report and audit_report is a graph run and `wave` is its node
            else:
                step = await app.step(child, 1, prog.wave_step)  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: `child` for send and audit is a durable run and 1 is its step
            assert isinstance(step, perennial.Found) and isinstance(step.value.facts, perennial.StepEnded), (label, step)
            task_def = prog.wave_node if (label == 'report' or label == 'audit_report') else prog.wave_step
            task_ref = task_def.ref(inv.task_run_id_of_step(step.value.facts))
            attempts = await inv.attempts(app, task_ref)
            assert len(attempts) == 1 and isinstance(attempts[0], perennial.AttemptEnded), (label, attempts)
            await inv.check_origin(app, task_ref, perennial.SentByRun(run_id=child.id, step=step.value.facts.number))
        side_step = await app.step(root, 5, prog.side_step)
        # guarantee: D16p
        assert isinstance(side_step, perennial.Found) and isinstance(side_step.value.facts, perennial.StepEnded), side_step
        # guarantee: D16p
        assert side_step.value.facts.end is perennial.RunEndKind.CANCELLED, side_step
        side_ref = prog.side_step.ref(inv.task_run_id_of_step(side_step.value.facts))
        side_attempts = await inv.attempts(app, side_ref)
        # guarantee: D16p
        assert len(side_attempts) == 1 and isinstance(side_attempts[0], perennial.AttemptEnded), side_attempts
        # guarantee: D16p
        assert isinstance(side_attempts[0].end, perennial.AttemptCancelled), side_attempts[0]
        ledger.open_gate(scenario.url, gate_name('side', CAMPAIGN_ID))

        announce_step = await app.step(root, 6, prog.announce_step)
        assert isinstance(announce_step, perennial.Found)
        announce_ref = prog.announce_step.ref(inv.task_run_id_of_step(announce_step.value.facts))
        announce_attempts = await inv.attempts(app, announce_ref)
        assert len(announce_attempts) == 1 and isinstance(announce_attempts[0].end, perennial.AttemptCompleted), announce_attempts
        await inv.check_origin(app, announce_ref, perennial.SentByRun(run_id=root.id, step=6))
        # The kept steps of the parent stay KEPT_RUNNING after their children complete.
        for label in KEPT:
            released_after = await app.step(root, STEP_OF[label], definition_of(prog, label))  # pyright: ignore[reportCallIssue, reportArgumentType]  # SAFETY: the definition is a task, durable function or graph; each overload of app.step returns the step state of that definition kind, and all step states carry facts and outcomes
            assert isinstance(released_after, perennial.Found), released_after
            assert isinstance(released_after.value.facts, perennial.StepKeptRunning), released_after.value.facts
            assert released_after.value.facts.child == children[label].id
            assert released_after.value.facts.state is perennial.StepStateCode.KEPT_RUNNING
            outcome = released_after.value.outcome
            assert isinstance(outcome, perennial.NotCompleted) and isinstance(outcome.reason, perennial.ChildStepKeptRunning), outcome
            assert outcome.reason.child == children[label].id

        # effects_once and bodies_bounded: announce once, the two kept waves, one hook record per kept step; the
        # cancelled children applied nothing past their gate.
        inv.check_effects_once(
            scenario.url, {'announce': {CAMPAIGN_ID}, 'wave': set(KEPT), 'hook_record': hook_keys}
        )
        starts: dict[tuple[str, str], int] = {('wave', label): 1 for label in WAVE_LABELS}
        starts[('announce', CAMPAIGN_ID)] = 1
        starts[('side', CAMPAIGN_ID)] = 1
        starts.update({('hook_record', key): 1 for key in hook_keys})
        inv.check_body_starts(scenario.url, starts)

        # lineage and no_stuck_run.
        await inv.check_origin(app, root, perennial.SentByCaller())
        for label, child in children.items():
            await inv.check_origin(app, child, perennial.SentByRun(run_id=root.id, step=STEP_OF[label]))
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_cmp_06_a_member_that_lost_wait_first_is_stopped_when_the_parent_returns(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    label = 'race1'
    worker = scenario.workers.start(f'tests.e2e.scenarios.programs.campaign:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.race_return, Campaign(campaign_id=label)))
        assert isinstance(started, perennial.Started), started
        root = started.run
        await wait_body_keys(scenario.url, 'race_a', {label})
        await wait_body_keys(scenario.url, 'race_b', {label})
        ledger.open_gate(scenario.url, gate_name('race_a', label))
        end = await app.wait(root, max_wait=STEP_BOUND)
        assert end == perennial.Completed(Launched(campaign_id=label)), end
        await inv.check_workflow_end(app, root, perennial.RunEndKind.COMPLETED, end)
        ledger.open_gate(scenario.url, gate_name('race_b', label))

        loser_step = await app.step(root, 2, prog.race_b)
        # guarantee: D16p
        assert isinstance(loser_step, perennial.Found) and isinstance(loser_step.value.facts, perennial.StepEnded), loser_step
        # guarantee: D16p
        assert loser_step.value.facts.end is perennial.RunEndKind.CANCELLED, loser_step
        loser_ref = prog.race_b.ref(inv.task_run_id_of_step(loser_step.value.facts))
        loser_attempts = await inv.attempts(app, loser_ref)
        # guarantee: D16p
        assert len(loser_attempts) == 1 and isinstance(loser_attempts[0], perennial.AttemptEnded), loser_attempts
        # guarantee: D16p
        assert isinstance(loser_attempts[0].end, perennial.AttemptCancelled), loser_attempts[0]
        lost = [e for e in ledger.effects(scenario.url) if e.effect == 'race_b']
        # guarantee: D16p
        assert lost == [], lost
        inv.check_effects_once(scenario.url, {'race_a': {label}})
        inv.check_body_starts(scenario.url, {('race_a', label): 1, ('race_b', label): 1})
        await inv.check_no_stuck_run(app)
