# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""MOD-01: a page body kills its own child process, inside a durable function and beside the nodes of a graph."""

from __future__ import annotations

import pathlib
import signal
from datetime import datetime, timedelta
from typing import Any, Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import live_worker_id, open_app, wait_until
from tests.e2e.scenarios.helpers_a import check_attempts_match_ledger, check_fresh_app_reads
from tests.e2e.scenarios.helpers_j import (
    DEATH_BOUND,
    MODE_PARAMS,
    attempts_of_run,
    helper_pids,
    starts_of,
    wait_child_modes,
    wait_process_gone,
)
from tests.e2e.scenarios.mix import STEP_BOUND, lost_wake_up_codes, send_task, start_run, task_step_run, wait_body_starts
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.render_jobs import (
    HELPER_FOLDER_VARIABLE,
    HELPER_LIFETIME,
    KILL_GATE,
    KILLING_PAGE,
    NODES_PER_SHEET,
    PAGES_PER_JOB,
    RELEASE_GATE,
    NodeDone,
    Program,
    RenderIn,
    Rendered,
    SheetIn,
    node_key,
    page_key,
    program,
)

DEAD_CHILD_END_BOUND: Final = timedelta(seconds=8)
"""The most from the kill of a child to the end of its attempts. The worker sees the exit at once, then reads the channel of
the dead child to its end for at most 5 s (`DRAIN_DEADLINE` of core/worker/src/worker/executor/supervisor/channel.rs); the helper
holds that channel open. 3 s more cover the write of the end on a loaded host."""

JOB: Final = 'job-7'
"""The job (and the sheet) of the scenario; the key of a body is derived from it."""


def expected_rendered() -> Rendered:
    """The specification of `render_job`: one page per number, in the order that the durable started them."""
    return Rendered(job=JOB, pages=tuple(range(1, PAGES_PER_JOB + 1)))


def expected_sheet() -> NodeDone:
    """The specification of `render_sheet`: the output is the last node."""
    return NodeDone(job=JOB, node=NODES_PER_SHEET)


def all_keys() -> list[tuple[str, str]]:
    """Every body of the scenario as `(body, key)`: the four pages, then the three nodes."""
    pages = [('page', page_key(JOB, page)) for page in range(1, PAGES_PER_JOB + 1)]
    nodes = [('node', node_key(JOB, node)) for node in range(1, NODES_PER_SHEET + 1)]
    return pages + nodes


def lost_with_the_child(mode: Mode) -> frozenset[tuple[str, str]]:
    """The bodies whose first attempt the death of the killing page's child process ended, by the specification: on an
    isolated seat only the killing page (each body has its own child process); on a shared seat every occupant of the
    one shared child, which is every body that stood at its gate."""
    match mode:
        case Mode.ISOLATED:
            return frozenset({('page', page_key(JOB, KILLING_PAGE))})
        case Mode.SHARED_ASYNC | Mode.SHARED_THREAD:
            return frozenset(all_keys())


async def body_runs(app: perennial.AsyncPerennial, prog: Program, job: Any, sheet: Any) -> dict[tuple[str, str], Any]:  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    """The task run of each page (a step of the durable) and each node (a node of the graph), once each made its run."""
    runs: dict[tuple[str, str], Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
    for page in range(1, PAGES_PER_JOB + 1):
        runs[('page', page_key(JOB, page))] = await task_step_run(app, job, page, prog.render_page)
    for node in range(1, NODES_PER_SHEET + 1):

        async def read(node: int = node) -> perennial.TaskRunId | None:
            return await inv.step_run_id(app, sheet, f'node_{node}', prog.render_node)

        run_id = await wait_until(read, bound=STEP_BOUND, what=f'node_{node} of the sheet')
        runs[('node', node_key(JOB, node))] = prog.render_node.ref(run_id)
    return runs


def check_first_attempt_end(
    mode: Mode, key: tuple[str, str], attempt: perennial.AttemptEnded, worker: perennial.WorkerId
) -> None:
    """crash_traceable: the first attempt that the death ended names the worker, the code and the exit of the child."""
    # guarantee: R14
    assert attempt.worker == worker, f'{key}: ended on {attempt.worker}, the worker is {worker}'
    # guarantee: R10
    assert isinstance(attempt.end, perennial.AttemptEndedByEngine), f'{key}: {attempt}'
    match mode:
        case Mode.ISOLATED:
            code = perennial.BuiltInCode.ATTEMPT_CRASHED_ITS_CHILD_PROCESS
        case Mode.SHARED_ASYNC | Mode.SHARED_THREAD:
            code = perennial.BuiltInCode.ATTEMPT_LOST_WITH_SHARED_CHILD_PROCESS
    # guarantee: X1
    assert attempt.end.code is code, f'{key}: ended {attempt.end.code}, expected {code}'
    # guarantee: X2
    assert attempt.exit_kind is perennial.ChildProcessExitKind.OS_SIGNAL, f'{key}: exit kind {attempt.exit_kind}'
    # guarantee: R15
    assert attempt.exit_value == signal.SIGKILL, f'{key}: exit value {attempt.exit_value}'


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize('mode', MODE_PARAMS)
async def test_mod_01_a_page_that_kills_its_child_process_costs_its_neighbours_only_on_a_shared_seat(
    scenario: Scenario, mode: Mode, tmp_path: pathlib.Path
) -> None:
    prog = program(mode)
    helpers = tmp_path / 'helpers'
    helpers.mkdir()
    worker = scenario.workers.start(
        f'tests.e2e.scenarios.programs.render_jobs:app_{mode.value}', name='w1',
        env={HELPER_FOLDER_VARIABLE: str(helpers)},
    )
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)
        job = await start_run(app, prog.render_job, RenderIn(job=JOB))
        sheet = await start_run(app, prog.render_sheet, SheetIn(job=JOB))
        for body, key in all_keys():
            await wait_body_starts(scenario.url, body, key, 1)  # every body of the first attempts stands at a gate
        runs = await body_runs(app, prog, job, sheet)
        first_pids = {key: starts_of(scenario.url, *key)[0].pid for key in all_keys()}
        match mode:
            case Mode.ISOLATED:
                assert len(set(first_pids.values())) == len(first_pids), f'isolated bodies share a process: {first_pids}'
            case Mode.SHARED_ASYNC | Mode.SHARED_THREAD:
                assert len(set(first_pids.values())) == 1, f'shared bodies did not share one child: {first_pids}'

        ledger.open_gate(scenario.url, KILL_GATE)  # the killing page forks its helper and kills its own child process
        lost = lost_with_the_child(mode)
        # With no watch of the exit, the death shows only when the helper ends: this wait is longer than its life.
        first_ends: list[tuple[tuple[str, str], perennial.AttemptEnded]] = []
        for lost_key in sorted(lost):

            async def first_attempt_ended() -> perennial.AttemptEnded | None:
                attempts = await inv.attempts(app, runs[lost_key])
                return attempts[0] if attempts and isinstance(attempts[0], perennial.AttemptEnded) else None

            ended = await wait_until(
                first_attempt_ended, bound=HELPER_LIFETIME + STEP_BOUND, what=f'the end of the first attempt of {lost_key}'
            )
            first_ends.append((lost_key, ended))
        (marker,) = helpers.iterdir()
        killed_at = datetime.fromisoformat(marker.read_text(encoding='utf-8').split('\n')[1])
        for lost_key, ended in first_ends:
            # The helper holds the channel of the dead child open, so only the exit of the child can end the attempt
            # before the helper ends.
            # guarantee: R14
            assert ended.end.ended_at - killed_at < DEAD_CHILD_END_BOUND, f'exit of the child seen at once: {(lost_key, killed_at, ended)}'
        for key in all_keys():
            await wait_body_starts(scenario.url, *key, 2 if key in lost else 1)
        helper = helper_pids(helpers)
        assert len(helper) == 1, f'one helper process was forked: {helper}'
        # The helper lives for HELPER_LIFETIME and holds the descriptors of the dead child: the retry started within
        # DEATH_BOUND, so the death was found by the child's exit, not by the end of its pipes. The worker then ends the
        # whole session of the dead child, the helper with it.
        await wait_process_gone(helper[0], what='the helper process after the death of its child')

        retry_pids = {key: starts_of(scenario.url, *key)[-1].pid for key in lost}
        assert len(set(retry_pids.values())) == len(retry_pids), f'retries share a process: {retry_pids}'
        assert not set(retry_pids.values()) & set(first_pids.values()), 'a retry ran in the child that died'
        await wait_child_modes(
            app, worker.pid, set(retry_pids.values()), perennial.ExecutionKind.ISOLATED,
            what=f'{mode.value}: the retries run on isolated seats',
        )

        ledger.open_gate(scenario.url, RELEASE_GATE)
        rendered = await app.wait(job, max_wait=DEATH_BOUND)
        drawn = await app.wait(sheet, max_wait=DEATH_BOUND)
        assert rendered == perennial.Completed(expected_rendered()), rendered
        assert drawn == perennial.Completed(expected_sheet()), drawn

        # outcome_everywhere
        await inv.check_workflow_end(app, job, perennial.RunEndKind.COMPLETED, rendered)
        await inv.check_workflow_end(app, sheet, perennial.RunEndKind.COMPLETED, drawn)
        await check_fresh_app_reads(prog.definitions, scenario.url, [(job, rendered), (sheet, drawn)])
        # effects_once, bodies_bounded
        inv.check_effects_once(
            scenario.url,
            {
                'page': {page_key(JOB, page) for page in range(1, PAGES_PER_JOB + 1)},
                'node': {node_key(JOB, node) for node in range(1, NODES_PER_SHEET + 1)},
            },
        )
        inv.check_body_starts(scenario.url, {key: 2 if key in lost else 1 for key in all_keys()})
        inv.check_tokens_grow(scenario.url, 'page')
        inv.check_tokens_grow(scenario.url, 'node')
        # history_matches_effects, crash_traceable
        await check_attempts_match_ledger(app, scenario.url, runs)
        for key, run in runs.items():
            attempts = await attempts_of_run(app, run)
            if key in lost:
                assert len(attempts) == 2, f'{key}: {attempts}'
                check_first_attempt_end(mode, key, attempts[0], worker_id)
            else:
                assert len(attempts) == 1, f'{key}: a body that no death touched has {attempts}'
            assert isinstance(attempts[-1].end, perennial.AttemptCompleted), f'{key}: {attempts[-1]}'
        for run in (job, sheet):
            codes = lost_wake_up_codes(await inv.history(app, run))
            match mode:
                case Mode.ISOLATED:
                    assert codes == [], f'{run.id}: an isolated wake-up was lost: {codes}'
                case Mode.SHARED_ASYNC | Mode.SHARED_THREAD:
                    assert set(codes) <= {perennial.WakeUpEndCode.LOST_WITH_SHARED_CHILD_PROCESS}, f'{run.id}: {codes}'
        await inv.check_no_stuck_run(app)
        _ = send_task
