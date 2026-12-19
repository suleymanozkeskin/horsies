# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario SIG-05: graceful shutdown of import jobs. End requests to durable parents with every kind of open child:
the window passes (a job that does not look at the request, with durable or graph children) or the code accepts the
request; a second request keeps the first window."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_for_workers
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads
from tests.e2e.scenarios.helpers_f import check_cancelled_by_reads, child_ref, start_workflow, wait_body_started, wait_end
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.gated import Done, gate_name
from tests.e2e.scenarios.programs.imports import (
    CHILD_STEP_NUMBER,
    ROLES,
    ChildForm,
    ImportIn,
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
    'JD': (horsies.CancelCause.END_WINDOW_PASSED, horsies.StateChangeCause.ENDING_BY_END_WINDOW),
    'JG': (horsies.CancelCause.END_WINDOW_PASSED, horsies.StateChangeCause.ENDING_BY_END_WINDOW),
    'JA': (horsies.CancelCause.END_REQUEST_ACCEPTED_BY_CODE, horsies.StateChangeCause.ENDING_BY_CODE_AFTER_END_REQUEST),
}


async def children_of(app: horsies.AsyncHorsies, prog: Program, job: str, root: Any) -> dict[str, Any]:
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
        windows: dict[str, Any] = {}
        for job, root in roots.items():
            requested = await app.request_end(root, window=WINDOW, reason=f'{job}: shut down')
            assert isinstance(requested, horsies.EndRequestRecorded), requested
            windows[job] = requested.window_ends_at
        again = await app.request_end(roots['JD'], window=timedelta(minutes=5), reason='JD: a later request')
        assert isinstance(again, horsies.EarlierEndRequestKept) and again.window_ends_at == windows['JD'], again

        for job, root in roots.items():
            await wait_end(app, root)
            for role in ('cancel', 'waited'):
                await wait_end(app, kids[job][role])
        for job in JOBS:
            for role in ROLES:
                ledger.open_gate(url, gate_name('child', child_label(job, role)))
        for job in JOBS:
            await wait_end(app, kids[job]['keep'])

        for job, root in roots.items():
            cancel_code, _ = END_OF[job]
            await check_cancelled_by_reads(app, root, cancel_code)
            if job == 'JA':  # (the history of a run that the window ended is the bug test below)
                await inv.check_workflow_not_completed(
                    app, root, horsies.RunEndKind.CANCELLED, horsies.Cancelled, cancel_code
                )
                events = await inv.history(app, root)
                assert len(inv.events_of(events, horsies.EndRequestedEvent)) == 1, f'{job}: end requests recorded'
                assert (await inv.state_causes(app, root)).count(END_OF[job][1]) == 1, job
                flush_steps = [
                    s for s in await inv.steps(app, root)
                    if isinstance(s, horsies.StepEnded) and s.kind is horsies.StepKind.TASK
                ]
                assert len(flush_steps) == 1, f'{job}: flush steps {flush_steps}'
                flush_step = await app.step(root, flush_steps[0].number, prog.flush)
                assert isinstance(flush_step, horsies.Found) and isinstance(flush_step.value.outcome, horsies.Completed), flush_step
                ended_at = next(at for at, e in events if isinstance(e, horsies.WorkflowRunEndedEvent))
                assert flush_steps[0].recorded_at <= ended_at, (flush_steps[0].recorded_at, ended_at)
            for role in ('cancel', 'waited'):
                await inv.check_workflow_not_completed(
                    app, kids[job][role], horsies.RunEndKind.CANCELLED, horsies.Cancelled,
                    horsies.CancelCause.CANCELLED_BY_PARENT,
                )
            keep = kids[job]['keep']
            done = await app.wait(keep, max_wait=timedelta(0))
            assert done == horsies.Completed(Done(stage='child', label=child_label(job, 'keep'))), done
            await inv.check_workflow_end(app, keep, horsies.RunEndKind.COMPLETED, done)
            step = await app.step(root, CHILD_STEP_NUMBER['keep'], prog.child_definition(JOBS[job].child_form))
            assert isinstance(step, horsies.Found) and isinstance(step.value.facts, horsies.StepReleased), step
            assert step.value.facts.child == keep.id, f'{job}: released {step.value.facts.child}'
            for role, child in kids[job].items():
                await inv.check_origin(app, child, horsies.SentByRun(run=root.id, step=CHILD_STEP_NUMBER[role]))
            await inv.check_origin(app, root, horsies.SentByCaller())

        # The accepting job ran its flush step once, before it ended; the others ran none.
        inv.check_effects_once(url, {'child': {child_label(job, 'keep') for job in JOBS}, 'flush': {'JA'}})
        starts: dict[tuple[str, str], int] = {('child', child_label(j, r)): 1 for j in JOBS for r in ROLES}
        starts[('flush', 'JA')] = 1
        inv.check_body_starts(url, starts)
        await check_fresh_app_reads(prog.definitions, url, [(kids[job]['keep'], horsies.Completed(Done(stage='child', label=child_label(job, 'keep')))) for job in JOBS])
        await inv.check_no_stuck_run(app)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    reason=(
        'The history of a durable run that received an end request cannot be read: app.history raises HorsiesDefect '
        '(conversion: HistoryReadContract) when the end window passed (ENDING_BY_END_WINDOW); the history of a run whose code '
        'accepted the request reads fine. Suspected: the decode of the state change cause ENDING_BY_END_WINDOW in '
        'core/src/feed/decode.rs'
    ),
)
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
        assert isinstance(requested, horsies.EndRequestRecorded), requested
        await wait_end(app, root)
        for role in ROLES:
            ledger.open_gate(url, gate_name('child', child_label('JD', role)))
        events = await inv.history(app, root)
        assert len(inv.events_of(events, horsies.EndRequestedEvent)) == 1
        causes = await inv.state_causes(app, root)
        assert causes.count(END_OF['JD'][1]) == 1, causes
