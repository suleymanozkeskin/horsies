# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-05: graceful shutdown of import jobs. End requests to durable parents with every kind of open child:
the window passes (a job that does not look at the request, with durable or graph children) or the code accepts the
request; a second request keeps the first window."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, check_fresh_app_reads
from tests.e2e.scenarios.helpers_f import change_times, child_ref, start_workflow, wait_body_started, wait_end
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import Done, Label, gate_name
from tests.e2e.scenarios.programs.imports import (
    CHILD_STEP_NUMBER,
    ROLES,
    ChildForm,
    ChildSignalOut,
    ImportIn,
    Nudge,
    Program,
    child_label,
    program,
)

MODE_PARAMS: Final = [pytest.param(Mode.SHARED_ASYNC, id='shared_async'), pytest.param(Mode.ISOLATED, id='isolated')]
WINDOW: Final = timedelta(seconds=3)
JOBS: Final = {
    'JD': ImportIn(label='JD', child_form=ChildForm.DURABLE, accepting=False),
    'JG': ImportIn(label='JG', child_form=ChildForm.GRAPH, accepting=False),
    'JA': ImportIn(label='JA', child_form=ChildForm.DURABLE, accepting=True),
}
# The specification: how each job ends, and the state change that began its ending.
END_OF: Final = {
    'JD': (perennial.CancelCause.END_WINDOW_PASSED, perennial.StateChangeCause.ENDING_BY_END_WINDOW),
    'JG': (perennial.CancelCause.END_WINDOW_PASSED, perennial.StateChangeCause.ENDING_BY_END_WINDOW),
    'JA': (perennial.CancelCause.END_REQUEST_ACCEPTED_BY_CODE, perennial.StateChangeCause.ENDING_BY_CODE_AFTER_END_REQUEST),
}


async def children_of(app: perennial.AsyncPerennial, prog: Program, job: str, root: perennial.AnyWorkflowRunRef) -> dict[str, Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    definition = prog.child_definition(JOBS[job].child_form)
    return {role: await child_ref(app, root, CHILD_STEP_NUMBER[role], definition) for role in ROLES}


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_sig_05_end_requests_reach_durable_parents_with_every_kind_of_open_child(scenario: Scenario, mode: Mode) -> None:
    prog = program(mode)
    scenario.workers.start(f'tests.e2e.scenarios.programs.imports:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        roots = {job: await start_workflow(app, prog.import_job, value) for job, value in JOBS.items()}
        for job in JOBS:
            await wait_body_started(url, 'child', {child_label(job, r) for r in ROLES}, what=f'{job}: child bodies standing')
        kids = {job: await children_of(app, prog, job, root) for job, root in roots.items()}

        # The end request: recorded once per run; a second request keeps the first window.
        windows: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for job, root in roots.items():
            requested = await app.request_end(root, window=WINDOW, reason=f'{job}: shut down')
            # guarantee: P8-7
            assert isinstance(requested, perennial.EndRequestRecorded), requested
            windows[job] = requested.window_ends_at
        again = await app.request_end(roots['JD'], window=timedelta(minutes=5), reason='JD: a later request')
        # guarantee: D36p
        assert isinstance(again, perennial.EarlierEndRequestKept) and again.window_ends_at == windows['JD'], again

        for job, root in roots.items():
            await wait_end(app, root)
            for role in ('cancel', 'waited'):
                await wait_end(app, kids[job][role])
        for job in JOBS:
            for role in ROLES:
                ledger.open_gate(url, gate_name('child', child_label(job, role)))
        for job in JOBS:
            await wait_end(app, kids[job]['keep'])

        fresh_reads: list[tuple[Any, object]] = []
        task_runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        task_origins: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        flush_run: Any = None
        flush_run_seen = False
        for job, root in roots.items():
            cancel_code, ending_cause = END_OF[job]
            await inv.check_workflow_not_completed(
                app, root, perennial.RunEndKind.CANCELLED, perennial.Cancelled, cancel_code
            )
            fresh_reads.append((root, await app.wait(root, max_wait=timedelta(0))))
            events = await inv.history(app, root)
            # guarantee: R32p
            assert len(inv.events_of(events, perennial.EndRequestedEvent)) == 1, f'{job}: end requests recorded'
            # guarantee: D18p
            assert (await inv.state_causes(app, root)).count(ending_cause) == 1, job
            # Both times are of the database clock. The children of JD and JG stood at their gates and their code never
            # looked at the request, so only the window could end them; the code of JA ended it inside its window.
            [ending_at] = change_times(events, ending_cause)
            if cancel_code is perennial.CancelCause.END_WINDOW_PASSED:
                # guarantee: P8-7
                assert ending_at >= windows[job], f'{job}: the ending began at {ending_at}, before its window {windows[job]}'
            else:
                assert ending_at < windows[job], f'{job}: the code ended the run at {ending_at}, after its window {windows[job]}'
            if job == 'JA':
                flush_steps = [
                    s for s in await inv.steps(app, root)
                    if isinstance(s, perennial.StepEnded) and s.kind is perennial.StepKind.TASK
                ]
                # guarantee: D16p
                assert len(flush_steps) == 1, f'{job}: flush steps {flush_steps}'
                flush_step = await app.step(root, flush_steps[0].number, prog.flush)
                # guarantee: X07p
                assert isinstance(flush_step, perennial.Found) and isinstance(flush_step.value.outcome, perennial.Completed), flush_step
                ended_at = next(at for at, e in events if isinstance(e, perennial.WorkflowRunEndedEvent))
                assert flush_steps[0].recorded_at <= ended_at, (flush_steps[0].recorded_at, ended_at)
                flush_effect_at = next(at for at, e in events if isinstance(e, perennial.WorkflowRunEndedEvent))
                ledger_end = ledger.effect_times(url, 'flush').get('JA')
                assert ledger_end is not None and ledger_end <= flush_effect_at, (ledger_end, flush_effect_at)
                assert isinstance(flush_step.value.facts, (perennial.StepEnded, perennial.StepOpen)), flush_step.value.facts
                assert isinstance(flush_step.value.facts.run, perennial.StepHasRun), flush_step.value.facts
                flush_run_id = flush_step.value.facts.run.run_id
                assert isinstance(flush_run_id, perennial.TaskRunId), flush_run_id
                flush_run = prog.flush.ref(flush_run_id)
                flush_run_seen = True
                task_runs[('flush', 'JA')] = flush_run
                task_origins[('flush', 'JA')] = perennial.SentByRun(run_id=root.id, step=flush_steps[0].number)
            for role in ('cancel', 'waited'):
                child = kids[job][role]
                await inv.check_workflow_not_completed(
                    app, child, perennial.RunEndKind.CANCELLED, perennial.Cancelled,
                    perennial.CancelCause.CANCELLED_BY_PARENT,
                )
                fresh_reads.append((child, await app.wait(child, max_wait=timedelta(0))))
                child_step = await app.step(
                    child, 'child' if JOBS[job].child_form is ChildForm.GRAPH else 1, prog.child_step
                )
                assert isinstance(child_step, perennial.Found) and isinstance(child_step.value.facts, perennial.StepEnded), (
                    job, role, child_step,
                )
                if isinstance(child_step.value.facts.run, perennial.StepHasRun):
                    child_run_id = child_step.value.facts.run.run_id
                    assert isinstance(child_run_id, perennial.TaskRunId), child_run_id
                    task_runs[('child', child_label(job, role))] = prog.child_step.ref(child_run_id)
                    task_origins[('child', child_label(job, role))] = perennial.SentByRun(
                        run_id=child.id, step=child_step.value.facts.number
                    )
            keep = kids[job]['keep']
            done = await app.wait(keep, max_wait=timedelta(0))
            assert done == perennial.Completed(Done(stage='child', label=child_label(job, 'keep'))), done
            await inv.check_workflow_end(app, keep, perennial.RunEndKind.COMPLETED, done)
            fresh_reads.append((keep, done))
            keep_step = await app.step(
                keep, 'child' if JOBS[job].child_form is ChildForm.GRAPH else 1, prog.child_step
            )
            assert isinstance(keep_step, perennial.Found) and isinstance(keep_step.value.facts, perennial.StepEnded), keep_step
            assert isinstance(keep_step.value.facts.run, perennial.StepHasRun), keep_step.value.facts
            keep_run_id = keep_step.value.facts.run.run_id
            assert isinstance(keep_run_id, perennial.TaskRunId), keep_run_id
            task_runs[('child', child_label(job, 'keep'))] = prog.child_step.ref(keep_run_id)
            task_origins[('child', child_label(job, 'keep'))] = perennial.SentByRun(
                run_id=keep.id, step=keep_step.value.facts.number
            )
            step = await app.step(root, CHILD_STEP_NUMBER['keep'], prog.child_definition(JOBS[job].child_form))
            assert isinstance(step, perennial.Found) and isinstance(step.value.facts, perennial.StepKeptRunning), step
            assert step.value.facts.child == keep.id, f'{job}: released {step.value.facts.child}'
            for role, child in kids[job].items():
                await inv.check_origin(app, child, perennial.SentByRun(run_id=root.id, step=CHILD_STEP_NUMBER[role]))
            await inv.check_origin(app, root, perennial.SentByCaller())
        assert flush_run_seen and flush_run is not None
        for key, run in task_runs.items():
            await inv.check_origin(app, run, task_origins[key])

        # The accepting job ran its flush step once, before it ended; the others ran none.
        inv.check_effects_once(url, {'child': {child_label(job, 'keep') for job in JOBS}, 'flush': {'JA'}})
        starts: dict[tuple[str, str], int] = {('child', child_label(j, r)): 1 for j in JOBS for r in ROLES}
        starts[('flush', 'JA')] = 1
        inv.check_body_starts(url, starts)
        await check_attempts_match_ledger(app, url, task_runs)
        await check_fresh_app_reads(prog.definitions, url, fresh_reads)
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_sig_05_bug_the_history_of_a_run_that_received_an_end_request_is_readable(scenario: Scenario) -> None:
    mode = Mode.SHARED_ASYNC
    prog = program(mode)
    scenario.workers.start('tests.e2e.scenarios.programs.imports:app_shared_async', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        url = scenario.url
        root = await start_workflow(app, prog.import_job, JOBS['JD'])
        await wait_body_started(url, 'child', {child_label('JD', r) for r in ROLES}, what='child bodies standing')
        requested = await app.request_end(root, window=WINDOW, reason='JD: shut down')
        assert isinstance(requested, perennial.EndRequestRecorded), requested
        await wait_end(app, root)
        for role in ROLES:
            ledger.open_gate(url, gate_name('child', child_label('JD', role)))
        events = await inv.history(app, root)
        assert len(inv.events_of(events, perennial.EndRequestedEvent)) == 1
        causes = await inv.state_causes(app, root)
        assert causes.count(END_OF['JD'][1]) == 1, causes


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_sig_05_a_parent_signals_its_own_child_through_its_run_ref_and_never_routes_its_signal_to_it(
    scenario: Scenario, mode: Mode
) -> None:
    prog = program(mode)
    scenario.workers.start(f'tests.e2e.scenarios.programs.imports:app_{mode.value}', name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await wait_for_workers(app, 1)
        root = await start_workflow(app, prog.signal_parent, Label(label='SP'))
        child = await child_ref(app, root, 1, prog.signal_child)
        sent = await app.signal(root, Nudge(note='for-parent'))
        assert isinstance(sent, perennial.Signaled), sent
        await wait_end(app, root)
        await wait_end(app, child)
        expected = perennial.Completed(ChildSignalOut(note='forwarded:for-parent'))
        # guarantee: R16p
        assert await app.wait(root, max_wait=timedelta(0)) == expected
        # guarantee: R16b
        assert await app.wait(child, max_wait=timedelta(0)) == expected
        parent_events = await inv.history(app, root)
        child_events = await inv.history(app, child)
        # guarantee: R16p
        assert len(inv.events_of(parent_events, perennial.SignalAcceptedEvent)) == 1
        # guarantee: R16p
        assert len(inv.events_of(child_events, perennial.SignalAcceptedEvent)) == 1
        # guarantee: R16p
        assert len(inv.events_of(child_events, perennial.SignalConsumedEvent)) == 1
        await inv.check_no_stuck_run(app)
