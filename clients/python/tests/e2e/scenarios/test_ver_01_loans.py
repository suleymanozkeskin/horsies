# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario VER-01: a patch keeps runs that began before the deploy on their old path and puts new runs on the new
one; `replay_test` of the new build is clean before the deploy."""

from __future__ import annotations

from datetime import timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import (
    check_attempts_match_ledger,
    check_fresh_app_reads,
    live_worker_id,
    suspended_in_step_of_kind,
)
from tests.e2e.scenarios.helpers_g import task_run_refs
from tests.e2e.scenarios.helpers_e import STEP_BOUND
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.loans import (
    BUILD_VARIABLE,
    PATCHED_BUILD,
    UNPATCHED_BUILD,
    Approval,
    Disbursed,
    Loan,
    program,
)

MODES: Final = [pytest.param(Mode.ISOLATED, id='isolated'), pytest.param(Mode.SHARED_ASYNC, id='shared_async')]
END_BOUND: Final = timedelta(seconds=60)
OLD_LOANS: Final = ('L1', 'L2')
NEW_LOAN: Final = 'L3'
ALL_LOANS: Final = (*OLD_LOANS, NEW_LOAN)


async def wait_at_approval(app: perennial.AsyncPerennial, run: perennial.AnyWorkflowRunRef, what: str) -> None:
    async def read() -> bool | None:
        return True if await suspended_in_step_of_kind(app, run, perennial.StepKind.WAIT_FOR_FIRST) else None

    await wait_until(read, bound=STEP_BOUND, what=what)


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODES)
async def test_ver_01_a_patch_keeps_old_runs_on_the_old_path_and_new_runs_on_the_new_one(scenario: Scenario, mode: Mode) -> None:
    old, new = program(mode, UNPATCHED_BUILD), program(mode, PATCHED_BUILD)
    locator = f'tests.e2e.scenarios.programs.loans:app_{mode.value}'
    build1 = scenario.workers.start(locator, name='build1', env={BUILD_VARIABLE: str(UNPATCHED_BUILD)})
    async with open_app(old.definitions, scenario.url) as app_old, open_app(new.definitions, scenario.url) as app_new:
        build1_id = await live_worker_id(app_old, build1.pid)
        runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for loan in OLD_LOANS:
            started = await when_range_open(lambda loan=loan: app_old.start(old.loan_application, Loan(loan_id=loan)))
            # guarantee: D43p
            assert isinstance(started, perennial.Started), started
            runs[loan] = new.loan_application.ref(started.run.id)
        for loan in OLD_LOANS:
            await wait_at_approval(app_old, runs[loan], f'{loan} waiting for its approval on build 1')

        # replay_test of build 2, run in a process that is no worker, answers clean: it tested both open runs.
        replay = await app_new.ops.replay_test(max_runs=100)
        # guarantee: C25p
        assert isinstance(replay, perennial.ReplayClean), replay
        # guarantee: C27p
        assert replay.report.tested == len(OLD_LOANS), replay.report
        # guarantee: D30p
        assert replay.report.not_tested == 0 and replay.report.could_not_test == (), replay.report

        # The deploy: build 1 drains, build 2 starts; the third loan begins on build 2.
        build1.terminate()
        build2 = scenario.workers.start(locator, name='build2', env={BUILD_VARIABLE: str(PATCHED_BUILD)})
        build2_id = await live_worker_id(app_new, build2.pid)
        started = await when_range_open(lambda: app_new.start(new.loan_application, Loan(loan_id=NEW_LOAN)))
        # guarantee: D57p
        assert isinstance(started, perennial.Started), started
        runs[NEW_LOAN] = started.run
        await wait_at_approval(app_new, runs[NEW_LOAN], f'{NEW_LOAN} waiting for its approval on build 2')

        for loan in ALL_LOANS:
            sent = await app_new.signal(runs[loan], Approval(approver=f'approver-{loan}'), match_key=loan)
            assert isinstance(sent, perennial.Signaled), (loan, sent)
        ends: list[tuple[Any, object]] = []
        for loan in ALL_LOANS:
            end = await app_new.wait(runs[loan], max_wait=END_BOUND)
            assert end == perennial.Completed(Disbursed(loan_id=loan, approver=f'approver-{loan}')), (loan, end)
            await inv.check_workflow_end(app_new, runs[loan], perennial.RunEndKind.COMPLETED, end)
            ends.append((runs[loan], end))
        await check_fresh_app_reads(new.definitions, scenario.url, ends)

        # The path of each run: the runs that began on build 1 ran no fraud check and recorded no patch value; the run
        # that began on build 2 recorded the patch value (true) and ran the fraud check between the credit check and
        # the wait.
        old_path = [perennial.StepKind.TASK, perennial.StepKind.WAIT_FOR_FIRST, perennial.StepKind.TASK]
        new_path = [
            perennial.StepKind.TASK, perennial.StepKind.RECORDED_VALUE, perennial.StepKind.TASK,
            perennial.StepKind.WAIT_FOR_FIRST, perennial.StepKind.TASK,
        ]
        for loan in OLD_LOANS:
            assert [s.kind for s in await inv.steps(app_new, runs[loan])] == old_path, loan
        assert [s.kind for s in await inv.steps(app_new, runs[NEW_LOAN])] == new_path, NEW_LOAN
        patch_step = (await inv.steps(app_new, runs[NEW_LOAN]))[1]
        assert isinstance(patch_step, perennial.StepEnded) and patch_step.end is perennial.RunEndKind.COMPLETED, patch_step

        # history: no run quarantined; the signal was delivered to the open wait once.
        for loan in ALL_LOANS:
            assert inv.events_of(await inv.history(app_new, runs[loan]), perennial.WorkflowRunQuarantinedEvent) == [], loan
            await inv.check_signals_once(app_new, runs[loan], [(perennial.SignalDelivery.DELIVERED, inv.SignalResolution.CONSUMED)])
            await inv.check_origin(app_new, runs[loan], perennial.SentByCaller())

        # The deploy: the old runs ran their first wake-ups on the worker of build 1 and every later one on build 2.
        for loan in OLD_LOANS:
            workers = [e.worker for e in inv.events_of(await inv.history(app_new, runs[loan]), perennial.WakeUpEndedEvent)]
            on_build1 = [w for w in workers if w == build1_id]
            assert workers == [*on_build1, *[build2_id] * (len(workers) - len(on_build1))], (loan, workers)
            assert on_build1 != [] and len(on_build1) < len(workers), (loan, workers, build1_id, build2_id)
        new_workers = {e.worker for e in inv.events_of(await inv.history(app_new, runs[NEW_LOAN]), perennial.WakeUpEndedEvent)}
        assert new_workers == {build2_id}, new_workers

        # effects_once and bodies_bounded: each check and each disbursement ran once.
        inv.check_effects_once(
            scenario.url,
            {'credit': set(ALL_LOANS), 'fraud': {NEW_LOAN}, 'disburse': set(ALL_LOANS)},
        )
        starts: dict[tuple[str, str], int] = {('credit', loan): 1 for loan in ALL_LOANS}
        starts.update({('fraud', NEW_LOAN): 1})
        starts.update({('disburse', loan): 1 for loan in ALL_LOANS})
        inv.check_body_starts(scenario.url, starts)

        # history_matches_effects: one attempt for each body start, completed.
        attempts: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for loan in OLD_LOANS:
            credit, disburse = await task_run_refs(app_new, runs[loan], new.check, [1]), await task_run_refs(app_new, runs[loan], new.disburse, [3])
            attempts[('credit', loan)], attempts[('disburse', loan)] = credit[0], disburse[0]
        credit, fraud, disburse = (
            await task_run_refs(app_new, runs[NEW_LOAN], new.check, [1]),
            await task_run_refs(app_new, runs[NEW_LOAN], new.check, [3]),
            await task_run_refs(app_new, runs[NEW_LOAN], new.disburse, [5]),
        )
        attempts[('credit', NEW_LOAN)], attempts[('fraud', NEW_LOAN)], attempts[('disburse', NEW_LOAN)] = credit[0], fraud[0], disburse[0]
        await check_attempts_match_ledger(app_new, scenario.url, attempts)
        await inv.check_no_stuck_run(app_new)
