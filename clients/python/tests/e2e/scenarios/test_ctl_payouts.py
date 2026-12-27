# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenarios CTL-02 and CTL-03: batch payouts. A durable function with a waited child, a child that ends with its parent
and a child that outlives its parent, the children being durable functions or graphs; the parent is paused and resumed,
cancelled with each running-steps policy (CTL-02), failed by the operator or ended by its deadline (CTL-03)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers, wait_until
from tests.e2e.scenarios.helpers_f import (
    STEP_BOUND,
    change_times,
    child_ref,
    start_workflow,
    wait_body_started,
    wait_effects,
    wait_end,
    wait_state,
)
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import Done, Label, gate_name
from tests.e2e.scenarios.programs.payouts import (
    CHILD_STEP_NUMBER,
    ROLES,
    ChildForm,
    Paid,
    PlanIn,
    Program,
    child_label,
    program,
)

CTL_02_MODES: Final = [pytest.param(mode, id=mode.value) for mode in Mode]
CTL_03_MODES: Final = [
    pytest.param(Mode.ISOLATED, id='isolated'),
    pytest.param(Mode.SHARED_ASYNC, id='shared_async'),
]

DEADLINE_OF_THE_DEADLINE_PARENTS: Final = timedelta(seconds=20)
"""The deadline that the two deadline parents of CTL-03 get: far above the time that three gated bodies need to stand
(a few seconds, longer on a loaded machine), far below the bound of any wait."""


@dataclass(frozen=True)
class Batch:
    """One parent run and the three child runs that it made."""

    label: str
    form: ChildForm
    root: Any
    children: dict[str, Any]  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key


async def start_batch(
    app: perennial.AsyncPerennial, prog: Program, url: str, label: str, form: ChildForm, *, deadline: timedelta | None = None
) -> Batch:
    """Start one parent and wait until the `payout` body of each of its three children stands at its gate."""
    root = await start_workflow(app, prog.batch, PlanIn(label=label, child_form=form), deadline=deadline)
    await wait_body_started(
        url, 'payout', {child_label(label, role) for role in ROLES}, what=f'{label}: the three payout bodies standing'
    )
    definition = prog.child_definition(form)
    children = {role: await child_ref(app, root, CHILD_STEP_NUMBER[role], definition) for role in ROLES}
    return Batch(label=label, form=form, root=root, children=children)


def open_payout_gates(url: str, batch: Batch, roles: tuple[str, ...] = ROLES) -> None:
    for role in roles:
        ledger.open_gate(url, gate_name('payout', child_label(batch.label, role)))


PARENT_PAUSED: Final = perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.OPERATOR)
CHILD_PAUSED: Final = perennial.WorkflowRunPaused(pause_reason=perennial.PauseReason.PARENT)


async def payout_step_ended(app: perennial.AsyncPerennial, prog: Program, batch: Batch, role: str) -> bool:
    """The `payout` step of a child (step 1 of a durable child, node `payout` of a graph child) has ended."""
    step: int | str = 1 if batch.form is ChildForm.DURABLE else 'payout'
    found = await app.step(batch.children[role], step, prog.payout)
    assert isinstance(found, perennial.Found), found
    return isinstance(found.value.facts, perennial.StepEnded)


async def wait_payout_steps_ended(app: perennial.AsyncPerennial, prog: Program, batch: Batch) -> None:
    async def read() -> bool | None:
        for role in ROLES:
            if not await payout_step_ended(app, prog, batch, role):
                return None
        return True

    await wait_until(read, bound=STEP_BOUND, what=f'{batch.label}: the payout steps ended while paused')


async def paused_batch(app: perennial.AsyncPerennial, prog: Program, url: str, label: str, form: ChildForm) -> Batch:
    """Pause the parent; every child, the keep child too, is paused by its parent; the running steps finish while paused
    and nothing new starts (`close` does not start); resume."""
    batch = await start_batch(app, prog, url, label, form)
    paused = await app.pause(batch.root, reason=f'{label}: pause')
    assert isinstance(paused, perennial.Applied), f'{label}: pause {paused}'
    await wait_state(app, batch.root, PARENT_PAUSED, f'{label}: paused')
    for role, child in batch.children.items():
        await wait_state(app, child, CHILD_PAUSED, f'{label}: the {role} child paused by its parent')
    open_payout_gates(url, batch)
    await wait_effects(url, 'payout', {child_label(label, role) for role in ROLES}, what=f'{label}: payouts applied while paused')
    await wait_payout_steps_ended(app, prog, batch)
    state = await app.state(batch.root)
    assert isinstance(state, perennial.Found) and state.value.state == PARENT_PAUSED, f'{label}: {state}'
    for role in ROLES:
        assert not any(
            s.key == child_label(label, role) for s in ledger.body_starts(url, 'close')
        ), f'{label}: the close of the {role} child started while its parent was paused'
    resumed = await app.resume(batch.root, reason=f'{label}: resume')
    assert isinstance(resumed, perennial.Applied), f'{label}: resume {resumed}'
    return batch


async def cancelled_batch(
    app: perennial.AsyncPerennial, prog: Program, url: str, label: str, form: ChildForm, running_steps: perennial.RunningSteps
) -> Batch:
    """Cancel the parent with `running_steps`. STOP_RUNNING_STEPS: the stopped children end first; their bodies stand
    at their gates until then, so a body that still ran would apply its effect when the gate opens. LET_RUNNING_STEPS_
    FINISH: the parent stays ENDING until the running steps finish, which the open gates allow."""
    batch = await start_batch(app, prog, url, label, form)
    cancelled = await app.cancel(batch.root, running_steps=running_steps, reason=f'{label}: cancel')
    assert isinstance(cancelled, perennial.Applied), f'{label}: cancel {cancelled}'
    match running_steps:
        case perennial.RunningSteps.STOP_RUNNING_STEPS:
            await wait_end(app, batch.root)
            for role in ('cancel', 'waited'):
                await wait_end(app, batch.children[role])
            open_payout_gates(url, batch)
        case perennial.RunningSteps.LET_RUNNING_STEPS_FINISH:
            await wait_state(
                app, batch.root, perennial.WorkflowRunOpen(code=perennial.WorkflowRunStateCode.ENDING),
                f'{label}: ENDING while the steps run',
            )
            open_payout_gates(url, batch)
            await wait_end(app, batch.root)
    await wait_end(app, batch.children['keep'])
    return batch


async def check_cancelled_children(app: perennial.AsyncPerennial, prog: Program, batch: Batch) -> None:
    """The waited child and the CANCEL child ended cancelled by their parent; the KEEP_RUNNING child was released and
    completed: the parent reads each child step, and the history of the parent names the release."""
    for role in ('cancel', 'waited'):
        await inv.check_workflow_not_completed(
            app, batch.children[role], perennial.RunEndKind.CANCELLED, perennial.Cancelled,
            perennial.CancelCause.CANCELLED_BY_PARENT,
        )
        step = await app.step(batch.root, CHILD_STEP_NUMBER[role], prog.child_definition(batch.form))
        assert isinstance(step, perennial.Found), step
        assert isinstance(step.value.facts, perennial.StepEnded), f'{batch.label} {role}: {step.value.facts}'
        assert step.value.facts.end is perennial.RunEndKind.CANCELLED, f'{batch.label} {role}: {step.value.facts}'
    keep = batch.children['keep']
    done = await app.wait(keep, max_wait=timedelta(0))
    assert done == perennial.Completed(Done(stage='close', label=child_label(batch.label, 'keep'))), done
    await inv.check_workflow_end(app, keep, perennial.RunEndKind.COMPLETED, done)
    step = await app.step(batch.root, CHILD_STEP_NUMBER['keep'], prog.child_definition(batch.form))
    assert isinstance(step, perennial.Found), step
    released = step.value.facts
    assert isinstance(released, perennial.StepKeptRunning), f'{batch.label} keep: {released}'
    assert released.child == keep.id, f'{batch.label}: released {released.child}, the keep child is {keep.id}'
    events = await inv.history(app, batch.root)
    release_events = inv.events_of(events, perennial.ChildStepKeptRunningEvent)
    assert [(e.step, e.child) for e in release_events] == [(CHILD_STEP_NUMBER['keep'], keep.id)], (
        f'{batch.label}: release events {release_events}'
    )
    child_causes = [await inv.state_causes(app, batch.children[role]) for role in ('cancel', 'waited')]
    for role, causes in zip(('cancel', 'waited'), child_causes, strict=True):
        assert perennial.StateChangeCause.ENDING_BY_PARENT_CANCEL in causes, f'{batch.label} {role}: {causes}'
    keep_causes = await inv.state_causes(app, keep)
    assert perennial.StateChangeCause.ENDING_BY_PARENT_CANCEL not in keep_causes, f'{batch.label} keep: {keep_causes}'


async def check_paused_batch(app: perennial.AsyncPerennial, url: str, batch: Batch) -> None:
    """A paused and resumed parent completes with all its children; each child was paused and resumed by its parent
    once, and its `close` step started after that resume."""
    end = await wait_end(app, batch.root)
    assert end == perennial.Completed(Paid(label=batch.label)), end
    await inv.check_workflow_end(app, batch.root, perennial.RunEndKind.COMPLETED, end)
    pause_cycle = [perennial.StateChangeCause.PAUSED_BY_OPERATOR, perennial.StateChangeCause.RESUMED_BY_OPERATOR]
    causes = await inv.state_causes(app, batch.root)
    assert [c for c in causes if c in pause_cycle] == pause_cycle, f'{batch.label}: {causes}'
    assert not inv.events_of(await inv.history(app, batch.root), perennial.ChildStepKeptRunningEvent)
    close_starts = ledger.start_times(url, 'close')
    for role, child in batch.children.items():
        done = await wait_end(app, child)
        assert done == perennial.Completed(Done(stage='close', label=child_label(batch.label, role))), done
        await inv.check_workflow_end(app, child, perennial.RunEndKind.COMPLETED, done)
        wanted = [perennial.StateChangeCause.PAUSED_BY_PARENT, perennial.StateChangeCause.RESUMED_BY_PARENT]
        child_causes = await inv.state_causes(app, child)
        assert [c for c in child_causes if c in wanted] == wanted, f'{batch.label} {role}: {child_causes}'
        resumed_at = change_times(await inv.history(app, child), perennial.StateChangeCause.RESUMED_BY_PARENT)
        started = close_starts[child_label(batch.label, role)]
        assert len(resumed_at) == 1 and len(started) == 1, (resumed_at, started)
        assert started[0] > resumed_at[0], f'{batch.label} {role}: close started at {started[0]}, before the resume at {resumed_at[0]}'


async def check_lineage(app: perennial.AsyncPerennial, prog: Program, batch: Batch) -> None:
    """lineage: each child names the step of its parent that made it."""
    await inv.check_origin(app, batch.root, perennial.SentByCaller())
    for role, child in batch.children.items():
        found = await app.step(batch.root, CHILD_STEP_NUMBER[role], prog.child_definition(batch.form))
        assert isinstance(found, perennial.Found), found
        await inv.check_origin(app, child, perennial.SentByRun(run_id=batch.root.id, step=found.value.facts.number))


async def check_payout_steps_match_effects(app: perennial.AsyncPerennial, prog: Program, url: str, batch: Batch) -> None:
    for role, child in batch.children.items():
        step: int | str = 1 if batch.form is ChildForm.DURABLE else 'payout'
        await inv.check_completed_iff_effect(
            app, url, child, step, prog.payout, effect='payout', key=child_label(batch.label, role)
        )


# --- CTL-02


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', CTL_02_MODES)
async def test_ctl_02_durable_parents_with_every_kind_of_child_under_pause_and_both_cancel_policies(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    entry = 'blocking_app' if mode.blocking else 'app'
    scenario.workers.start(f'tests.e2e.scenarios.programs.payouts:{entry}_{mode.value}', name='w1')
    forms = {'D': ChildForm.DURABLE, 'G': ChildForm.GRAPH}
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        paused: list[Batch] = []
        stopped: list[Batch] = []
        let_finish: list[Batch] = []
        for letter, form in forms.items():
            paused.append(await paused_batch(app, prog, url, f'P{letter}', form))
        for letter, form in forms.items():
            stopped.append(
                await cancelled_batch(app, prog, url, f'S{letter}', form, perennial.RunningSteps.STOP_RUNNING_STEPS)
            )
        for letter, form in forms.items():
            let_finish.append(
                await cancelled_batch(app, prog, url, f'L{letter}', form, perennial.RunningSteps.LET_RUNNING_STEPS_FINISH)
            )

        # outcome_everywhere, history: the six parents.
        for batch in paused:
            await check_paused_batch(app, url, batch)
        for batch in (*stopped, *let_finish):
            await inv.check_workflow_not_completed(
                app, batch.root, perennial.RunEndKind.CANCELLED, perennial.Cancelled, perennial.CancelCause.CANCELLED_BY_OPERATOR
            )
            await check_cancelled_children(app, prog, batch)
            causes = await inv.state_causes(app, batch.root)
            # guarantee: G20
            # guarantee: W3
            assert perennial.StateChangeCause.ENDING_BY_OPERATOR_CANCEL in causes, f'{batch.label}: {causes}'
        async with open_app(prog.definitions, url) as fresh:
            for batch in (*stopped, *let_finish):
                await inv.check_workflow_not_completed(
                    fresh, batch.root, perennial.RunEndKind.CANCELLED, perennial.Cancelled,
                    perennial.CancelCause.CANCELLED_BY_OPERATOR,
                )

        # effects_once: STOP_RUNNING_STEPS stops the steps of the cancelled children (no payout, no close); the
        # LET_RUNNING_STEPS_FINISH children finish their payout and start no close; a KEEP_RUNNING child is untouched.
        payouts = {child_label(b.label, r) for b in (*paused, *let_finish) for r in ROLES}
        payouts |= {child_label(b.label, 'keep') for b in stopped}
        closes = {child_label(b.label, r) for b in paused for r in ROLES}
        closes |= {child_label(b.label, 'keep') for b in (*stopped, *let_finish)}
        inv.check_effects_once(url, {'payout': payouts, 'close': closes})
        starts: dict[tuple[str, str], int] = {('payout', child_label(b.label, r)): 1 for b in (*paused, *stopped, *let_finish) for r in ROLES}
        starts.update({('close', key): 1 for key in closes})
        inv.check_body_starts(url, starts)
        for batch in (*paused, *stopped, *let_finish):
            await check_payout_steps_match_effects(app, prog, url, batch)
            await check_lineage(app, prog, batch)
        for batch in stopped:
            for role in ('cancel', 'waited'):
                step: int | str = 1 if batch.form is ChildForm.DURABLE else 'payout'
                found_step = await app.step(batch.children[role], step, prog.payout)
                # guarantee: W4
                assert isinstance(found_step, perennial.Found) and isinstance(found_step.value.facts, perennial.StepEnded), found_step
                # guarantee: R31p
                assert found_step.value.facts.end is perennial.RunEndKind.CANCELLED, (batch.label, role, found_step.value.facts)
        for batch in let_finish:
            for role in ROLES:
                step = 1 if batch.form is ChildForm.DURABLE else 'payout'
                found_step = await app.step(batch.children[role], step, prog.payout)
                # guarantee: R32p
                assert isinstance(found_step, perennial.Found) and isinstance(found_step.value.facts, perennial.StepEnded), found_step
                # guarantee: D18p
                assert found_step.value.facts.end is perennial.RunEndKind.COMPLETED, (batch.label, role, found_step.value.facts)
                ended_at = next(
                    at for at, event in await inv.history(app, batch.children[role])
                    if isinstance(event, perennial.WorkflowRunEndedEvent)
                )
                # guarantee: D66p
                assert found_step.value.facts.recorded_at <= ended_at, (batch.label, role, found_step.value.facts, ended_at)
        await inv.check_no_stuck_run(app)


# --- CTL-03


async def failed_batch(app: perennial.AsyncPerennial, prog: Program, url: str, label: str, form: ChildForm) -> Batch:
    """Fail the parent as the operator (STOP_RUNNING_STEPS)."""
    batch = await start_batch(app, prog, url, label, form)
    failed = await app.fail(batch.root, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason=f'{label}: fail')
    assert isinstance(failed, perennial.Applied), f'{label}: fail {failed}'
    await wait_end(app, batch.root)
    for role in ('cancel', 'waited'):
        await wait_end(app, batch.children[role])
    open_payout_gates(url, batch)
    await wait_end(app, batch.children['keep'])
    return batch


async def deadline_batch(app: perennial.AsyncPerennial, prog: Program, url: str, label: str, form: ChildForm) -> Batch:
    """Let the deadline of the parent pass while its bodies stand at their gates."""
    batch = await start_batch(app, prog, url, label, form, deadline=DEADLINE_OF_THE_DEADLINE_PARENTS)
    await wait_end(app, batch.root)
    for role in ('cancel', 'waited'):
        await wait_end(app, batch.children[role])
    open_payout_gates(url, batch)
    await wait_end(app, batch.children['keep'])
    return batch


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', CTL_03_MODES)
async def test_ctl_03_durable_parents_with_every_kind_of_child_failed_by_the_operator_or_ended_by_the_deadline(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    scenario.workers.start(f'tests.e2e.scenarios.programs.payouts:app_{mode.value}', name='w1')
    forms = {'D': ChildForm.DURABLE, 'G': ChildForm.GRAPH}
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        failed = [await failed_batch(app, prog, url, f'F{letter}', form) for letter, form in forms.items()]
        late = [await deadline_batch(app, prog, url, f'T{letter}', form) for letter, form in forms.items()]

        for batch in failed:
            await inv.check_workflow_not_completed(
                app, batch.root, perennial.RunEndKind.FAILED, perennial.BuiltInFailure,
                perennial.WorkflowFailureCause.FAILED_BY_OPERATOR,
            )
            event = await inv.end_event(app, batch.root)
            # guarantee: R42p
            assert event.cause is perennial.WorkflowFailureCause.FAILED_BY_OPERATOR, event
            causes = await inv.state_causes(app, batch.root)
            # guarantee: R52p
            assert perennial.StateChangeCause.ENDING_BY_OPERATOR_FAIL in causes, f'{batch.label}: {causes}'
        for batch in late:
            await inv.check_workflow_not_completed(
                app, batch.root, perennial.RunEndKind.DEADLINE_PASSED, perennial.DeadlinePassed,
                perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED,
            )
            event = await inv.end_event(app, batch.root)
            # guarantee: R32p
            assert event.cause is perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED, event
            causes = await inv.state_causes(app, batch.root)
            # guarantee: W3
            assert perennial.StateChangeCause.ENDING_BY_DEADLINE in causes, f'{batch.label}: {causes}'
        for batch in (*failed, *late):
            events = await inv.history(app, batch.root)
            ending = [
                i for i, (_, e) in enumerate(events)
                if isinstance(e, perennial.WorkflowRunStateChangedEvent) and e.run_id == batch.root.id
                and e.cause in (perennial.StateChangeCause.ENDING_BY_OPERATOR_FAIL, perennial.StateChangeCause.ENDING_BY_DEADLINE)
            ]
            ended = [i for i, (_, e) in enumerate(events) if isinstance(e, perennial.WorkflowRunEndedEvent)]
            # guarantee: D18p
            assert len(ending) == 1 and len(ended) == 1 and ending[0] < ended[0], (batch.label, ending, ended)
            await check_cancelled_children(app, prog, batch)
            await check_payout_steps_match_effects(app, prog, url, batch)
            await check_lineage(app, prog, batch)
            for role in ('cancel', 'waited'):
                step: int | str = 1 if batch.form is ChildForm.DURABLE else 'payout'
                found_step = await app.step(batch.children[role], step, prog.payout)
                assert isinstance(found_step, perennial.Found) and isinstance(found_step.value.facts, perennial.StepEnded), found_step
                assert found_step.value.facts.end is perennial.RunEndKind.CANCELLED, (batch.label, role, found_step.value.facts)
        async with open_app(prog.definitions, url) as fresh:
            for batch in failed:
                await inv.check_workflow_not_completed(
                    fresh, batch.root, perennial.RunEndKind.FAILED, perennial.BuiltInFailure,
                    perennial.WorkflowFailureCause.FAILED_BY_OPERATOR,
                )
            for batch in late:
                await inv.check_workflow_not_completed(
                    fresh, batch.root, perennial.RunEndKind.DEADLINE_PASSED, perennial.DeadlinePassed,
                    perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED,
                )

        keeps = {child_label(b.label, 'keep') for b in (*failed, *late)}
        inv.check_effects_once(url, {'payout': keeps, 'close': keeps})
        starts: dict[tuple[str, str], int] = {
            ('payout', child_label(b.label, r)): 1 for b in (*failed, *late) for r in ROLES
        }
        starts.update({('close', key): 1 for key in keeps})
        inv.check_body_starts(url, starts)
        await inv.check_no_stuck_run(app)


START_DELAY: Final = timedelta(seconds=3)
"""How far a deadline that counts from the start is before the right one."""
DEADLINE_OF_THE_DELAYED_RUN: Final = timedelta(seconds=12)
"""Time for the step to stand at its gate before the deadline: a due run and a new step can each wait for one claim poll of
5 s. It is above `START_DELAY` too: the run table takes no deadline at or before the due time, so a longer delay would hide
a deadline that counts from the start behind a refused start."""


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ctl_03_the_deadline_of_a_delayed_start_counts_from_its_due_time(scenario: Scenario) -> None:
    """The run is due three seconds after its start. Its step stands at a gate, so the run ends at its deadline: the due
    time and the time that the start gave, and not the start time and that time."""
    prog = program(Mode.SHARED_ASYNC)
    scenario.workers.start('tests.e2e.scenarios.programs.payouts:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        run = await start_workflow(
            app, prog.child_durable, Label(label='delayed'), delay=START_DELAY, deadline=DEADLINE_OF_THE_DELAYED_RUN
        )
        read = await app.state(run)
        assert isinstance(read, perennial.Found), read
        facts = read.value
        # A run starts at the start of its transaction, and its delay counts from the time of the call, a moment later.
        assert facts.due_at >= facts.started_at + START_DELAY, facts
        # guarantee: R52p
        assert facts.deadline == facts.due_at + DEADLINE_OF_THE_DELAYED_RUN, f'the deadline of the delayed start: {facts}'

        # The step stands at its gate from the due time on: only the deadline ends the run.
        await wait_body_started(scenario.url, 'payout', {'delayed'}, what='the payout step of the delayed run')
        [began] = ledger.start_times(scenario.url, 'payout')['delayed']
        assert began >= facts.due_at, (began, facts)
        end = await wait_end(app, run)
        # guarantee: R52p
        assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.DeadlinePassed), end
        await inv.check_workflow_not_completed(
            app, run, perennial.RunEndKind.DEADLINE_PASSED, perennial.DeadlinePassed,
            perennial.DeadlineCause.WORKFLOW_RUN_DEADLINE_PASSED,
        )
        [ended_at] = [at for at, event in await inv.history(app, run) if isinstance(event, perennial.WorkflowRunEndedEvent)]
        # guarantee: R52p
        assert ended_at >= facts.due_at + DEADLINE_OF_THE_DELAYED_RUN, f'ended at {ended_at}, before the deadline of {facts}'
        inv.check_effects_once(scenario.url, {})
        inv.check_body_starts(scenario.url, {('payout', 'delayed'): 1})
        await inv.check_no_stuck_run(app)
