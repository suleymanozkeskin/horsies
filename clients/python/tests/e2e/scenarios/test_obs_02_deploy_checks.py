# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""Scenario OBS-02: deploy checks. `ops.check_live` and `perennial check --live` with open runs that a deploy would break,
a database URL that the configuration refuses, a port with no server, and work that no live worker serves."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from datetime import timedelta
from typing import Any, Final, Never, cast

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import PYTHON_ROOT, open_app, when_range_open
from tests.e2e.scenarios.helpers_a import check_fresh_app_reads, live_worker_id
from tests.e2e.scenarios.helpers_h import wait_suspended_in
from tests.e2e.scenarios.programs.deploy_check import (
    BUILD_VARIABLE,
    NOTICE_BUILD,
    PERMIT_BUILD,
    PERMIT_WORKFLOW,
    SHARED_WORKER_BUILD,
    URL_VARIABLE,
    VERDICT_SIGNAL,
    Filed,
    Permit,
    Stamped,
    Verdict,
    program,
    other_service_definitions,
)

LOCATOR: Final = 'tests.e2e.scenarios.programs.deploy_check:app'
CLI_BOUND: Final = timedelta(seconds=60)
"""The longest run of one `perennial check --live` process: the import of the app, one connect and the reads of the live
phases (one connect attempt waits at most 10 s)."""
END_BOUND: Final = timedelta(seconds=60)
EXIT_OK: Final = 0
EXIT_TRANSIENT: Final = 4
EXIT_IMPORT_ERROR: Final = 6
EXIT_FINDINGS: Final = 7
EXIT_PROBLEMS: Final = 8
"""The exit codes of `perennial check` (clients/python/perennial/core/cli.py): none, a transient fault, an app module that
raised, findings only, and a problem."""
UNREACHABLE_URL: Final = 'postgresql://postgres:unused@127.0.0.1:1/perennial'
"""A URL whose port has no server (port 1); it holds a password, so the connect reads no password source."""
P1, P2 = 'P1', 'P2'


async def run_check(url: str, build: int) -> subprocess.CompletedProcess[str]:
    """`perennial check <locator> --live` as a process, on the database `url`, for build `build`."""
    environment = {k: v for k, v in os.environ.items() if k not in ('PERENNIAL_FORCE_COLOR', 'FORCE_COLOR')}
    environment.update(
        {'NO_COLOR': '1', 'PYTHONPATH': str(PYTHON_ROOT), URL_VARIABLE: url, BUILD_VARIABLE: str(build)}
    )
    return await asyncio.to_thread(
        subprocess.run,
        [sys.executable, '-m', 'perennial.core.cli', 'check', LOCATOR, '--live'],
        env=environment, cwd=str(PYTHON_ROOT), capture_output=True, text=True, timeout=CLI_BOUND.total_seconds(),
        check=False,
    )


def problems_of(checked: Any) -> dict[perennial.CheckProblemCode, list[Any]]:  # SAFETY: the problems are collected by code from the result of a check: problem objects of any code, in lists by code
    # guarantee: K9
    assert isinstance(checked, perennial.LiveCheckReport), checked
    found: dict[perennial.CheckProblemCode, list[Any]] = {}  # SAFETY: the problems are collected by code from the result of a check: problem objects of any code, in lists by code
    for problem in (*checked.problems, *checked.findings):
        found.setdefault(problem.code, []).append(problem)
    return found


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_02_check_live_names_what_a_deploy_would_break_and_the_command_exits_by_the_kind_of_problem(
    scenario: Scenario,
) -> None:
    permit, notice = program(PERMIT_BUILD), program(NOTICE_BUILD)
    permit_review = permit.permit_review
    file_permit = permit.file_permit
    lookup = permit.lookup
    # guarantee: C18p
    assert permit_review is not None and file_permit is not None and lookup is not None, 'build 1 has the review workflow and its tasks'
    url = scenario.url
    worker = scenario.workers.start(LOCATOR, name='w3', env={URL_VARIABLE: url, BUILD_VARIABLE: str(SHARED_WORKER_BUILD)})
    async with open_app(permit.definitions, url) as app, open_app(notice.definitions, url) as app_notice:
        await live_worker_id(app, worker.pid)

        # The test server has settings of its own that the live check names (they have the subject `server`); they are
        # the same in every check of this scenario. Every other problem belongs to the program.
        baseline = server_problems(await app.ops.check_live())
        idle_codes = (
            perennial.CheckProblemCode.IDLE_TRANSACTION_TIMEOUT_OFF,
            perennial.CheckProblemCode.IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT,
        )
        # guarantee: C20p
        assert not [problem for problem in baseline if problem[0] in idle_codes], baseline
        worker_check = await run_check(url, SHARED_WORKER_BUILD)
        # guarantee: C21p
        assert not [code for code in idle_codes if code.value in worker_check.stderr], worker_check.stderr
        runs: dict[str, Any] = {}  # SAFETY: the values differ by key (refs, outcomes or facts of different kinds and type arguments); the code that reads a value knows its kind from the key
        for label in (P1, P2):
            started = await when_range_open(lambda label=label: app.start(permit_review, Permit(permit_id=label)))
            # guarantee: K10
            assert isinstance(started, perennial.Started), started
            runs[label] = started.run
            await wait_suspended_in(app, started.run, perennial.StepKind.WAIT_FOR_FIRST, what=f'{label} waiting for its verdict')

        # check_live of the build that the runs were made on: nothing beyond the server's own settings. Of the build that
        # drops their version, their signal and the tasks that they wait on: one problem for each, with its subject.
        same_build = await app.ops.check_live()
        assert server_problems(same_build) == baseline
        assert program_problems(same_build) == []
        dropping = await app_notice.ops.check_live()
        assert server_problems(dropping) == baseline
        removed = [(p.code, p.severity, p.subject.text, p.detail) for p in program_problems(dropping)]
        workflow_version = f'workflow {PERMIT_WORKFLOW} version 1'
        other_targets = f'{workflow_version} waits on it; this build does not declare it'
        assert removed == [
            (perennial.CheckProblemCode.VERSION_WITH_OPEN_RUNS_REMOVED, 'PROBLEM', workflow_version,
             '2 open runs; this build does not declare the version'),
            (perennial.CheckProblemCode.AWAITED_SIGNAL_REMOVED, 'PROBLEM', f'workflow {PERMIT_WORKFLOW} signal {VERDICT_SIGNAL}',
             '2 runs await it; this build does not declare it'),
            (perennial.CheckProblemCode.REFERENCED_TASK_REMOVED, 'PROBLEM', file_permit.name, other_targets),
            (perennial.CheckProblemCode.REFERENCED_TASK_REMOVED, 'PROBLEM', lookup.name, other_targets),
        ], removed

        # Another service declares the signal of the running build with no match key. Its live check names the difference.
        async with open_app(other_service_definitions(), url) as app_other:
            other_service = await app_other.ops.check_live()
        rules = [
            (p.severity, p.subject.text, p.detail)
            for p in program_problems(other_service)
            if p.code is perennial.CheckProblemCode.SIGNAL_MATCH_KEY_RULE_CHANGED
        ]
        assert rules == [
            ('FINDING', f'workflow {PERMIT_WORKFLOW} signal {VERDICT_SIGNAL}',
             'the registry holds the match key rule REQUIRED, this build declares NOT_TAKEN'),
        ], program_problems(other_service)

        # The command: the exit code says the worst kind of problem (none 0, findings 7, problems 8) and the lines name
        # each problem. The build that drops the version exits 8 and prints the four problems of the program.
        same_run = await run_check(url, PERMIT_BUILD)
        assert same_run.returncode == expected_exit(baseline), (same_run.returncode, same_run.stderr)
        assert 'VERSION_WITH_OPEN_RUNS_REMOVED' not in same_run.stderr
        drop_run = await run_check(url, NOTICE_BUILD)
        assert drop_run.returncode == EXIT_PROBLEMS, (drop_run.returncode, drop_run.stderr)
        for code, _, subject, detail in removed:
            assert f'[PROBLEM] {code.value} ({subject}): {detail}' in drop_run.stderr, (code, drop_run.stderr)

        # A URL that the configuration refuses never reaches the database: the app module raises (exit 6) and the
        # message names the cause. A port with no server is a transient fault of the connect (exit 4).
        scheme = await run_check('postgresql+psycopg://postgres@127.0.0.1:55433/postgres', PERMIT_BUILD)
        assert scheme.returncode == EXIT_IMPORT_ERROR and 'invalid database_url scheme "postgresql+psycopg"' in scheme.stderr, scheme
        # The parameter joins the query of the test URL (which may already hold one, as `?sslmode=disable`).
        setting = await run_check(f"{url}{'&' if '?' in url else '?'}keepalives=1", PERMIT_BUILD)
        assert setting.returncode == EXIT_IMPORT_ERROR and 'the parameter keepalives is refused' in setting.stderr, setting
        unreachable = await run_check(UNREACHABLE_URL, PERMIT_BUILD)
        assert unreachable.returncode == EXIT_TRANSIENT and 'DATABASE_UNREACHABLE' in unreachable.stderr, unreachable
        for refused in (scheme, setting, unreachable):
            assert refused.stdout == '', refused

        # Work that no live worker serves. The live worker has shared async children only: a task of the isolated
        # route waits, and the check says so. After the worker stops, a task of the shared async route waits too.
        registrar = scenario.workers.start(
            'tests.e2e.scenarios.programs.deploy_check:registrar_app', name='registrar', env={URL_VARIABLE: url}
        )
        await live_worker_id(app, registrar.pid)
        registrar.terminate()
        isolated_report = permit.isolated_report
        assert isolated_report is not None, 'build 1 has isolated_report'
        # SAFETY: build 1 has isolated_report as a task from Permit to Stamped; the Program field is Any | None
        isolated_report_task = cast('perennial.Task[Permit, Stamped, Never]', isolated_report)
        isolated = await app.send(isolated_report_task, Permit(permit_id='R1'))
        assert isinstance(isolated, perennial.Sent), isolated
        with_worker = route_problems(await app.ops.check_live())
        assert list(with_worker) == ['queue default ISOLATED'], with_worker
        assert 'no live worker serves the route' in with_worker['queue default ISOLATED'].detail
        assert with_worker['queue default ISOLATED'].severity == 'FINDING'
        worker.terminate()
        # SAFETY: build 1 has lookup as a task from Permit to Stamped; the Program field is Any | None
        lookup_task = cast('perennial.Task[Permit, Stamped, Never]', lookup)
        shared = await app.send(lookup_task, Permit(permit_id='R2'))
        assert isinstance(shared, perennial.Sent), shared
        without_worker = route_problems(await app.ops.check_live())
        assert sorted(without_worker) == ['queue default ISOLATED', 'queue default SHARED_ASYNC'], without_worker

        # The worker comes back: the waiting task is served, the verdicts complete both permits, and the task of the
        # isolated route, which nobody serves, is cancelled.
        worker2 = scenario.workers.start(LOCATOR, name='w3b', env={URL_VARIABLE: url, BUILD_VARIABLE: str(SHARED_WORKER_BUILD)})
        await live_worker_id(app, worker2.pid)
        assert isinstance(await app.wait(shared.run, max_wait=END_BOUND), perennial.Completed)
        for label in (P1, P2):
            sent = await app.signal(runs[label], Verdict(officer=f'officer-{label}'), match_key=label)
            assert isinstance(sent, perennial.Signaled), (label, sent)
        ends: list[tuple[Any, object]] = []
        for label in (P1, P2):
            end = await app.wait(runs[label], max_wait=END_BOUND)
            assert end == perennial.Completed(Filed(permit_id=label, officer=f'officer-{label}')), (label, end)
            await inv.check_workflow_end(app, runs[label], perennial.RunEndKind.COMPLETED, end)
            ends.append((runs[label], end))
        await check_fresh_app_reads(permit.definitions, url, ends)
        cancelled = await app.cancel(
            isolated.run, scope=perennial.CancelScope.STOP_IF_RUNNING, reason='no worker serves the isolated route'
        )
        assert isinstance(cancelled, perennial.Applied), cancelled
        inv.check_effects_once(url, {'lookup': {P1, P2, 'R2'}, 'file': {P1, P2}})
        await inv.check_no_stuck_run(app)
        assert program_problems(await app.ops.check_live()) == []


def server_problems(checked: object) -> list[tuple[perennial.CheckProblemCode, str, str, str]]:  # SAFETY: `checked` is the result of ops.check_live; the function narrows it by isinstance
    """The problems of the live check that name the server, as (code, severity, subject, detail)."""
    if isinstance(checked, perennial.LiveCheckPassed):
        return []
    assert isinstance(checked, perennial.LiveCheckReport), checked
    return [(p.code, p.severity, p.subject.text, p.detail) for p in (*checked.problems, *checked.findings) if p.subject.text == 'server']


def program_problems(checked: object) -> list[perennial.ConfigProblem]:  # SAFETY: `checked` is the result of ops.check_live; the function narrows it by isinstance
    """The problems of the live check that do not name the server, in the order of the check."""
    if isinstance(checked, perennial.LiveCheckPassed):
        return []
    assert isinstance(checked, perennial.LiveCheckReport), checked
    return [p for p in (*checked.problems, *checked.findings) if p.subject.text != 'server']


def route_problems(checked: Any) -> dict[str, Any]:  # SAFETY: the problems are collected by code from the result of a check: problem objects of any code, in lists by code
    """The waiting-work-on-an-unserved-route problems by route subject (`queue default ISOLATED`)."""
    return {
        p.subject.text: p for p in program_problems(checked) if p.code is perennial.CheckProblemCode.WAITING_WORK_ON_UNSERVED_ROUTE
    }


def expected_exit(server: list[tuple[Any, str, str, str]]) -> int:
    """The exit code that the command gives for a check with only the server's own problems: the contract of the command
    (problems 8, findings only 7, none 0)."""
    if any(severity == 'PROBLEM' for _, severity, _, _ in server):
        return EXIT_PROBLEMS
    return EXIT_FINDINGS if server else EXIT_OK
