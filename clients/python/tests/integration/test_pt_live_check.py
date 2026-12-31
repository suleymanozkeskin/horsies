# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The live check as a Python caller sees it: a problem of the server reaches the caller with its code, severity,
subject and text; a worker that needs more connections than the server allows is a problem; a check that is not live
does not connect."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from datetime import timedelta
from pathlib import Path

import psycopg
import pytest

import perennial

import perennial.sets
from tests.flow_support import ok_task, open_runtime

_PY_CLIENT_DIR = Path(__file__).resolve().parents[2]
DEFINITIONS = perennial.Definitions(tasks=(ok_task,))


@perennial.task(
    'pt_live_check_one',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _one(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value)


@perennial.graph(
    'pt_live_check_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(1,),
)
def _graph(g: perennial.GraphBuilder, data: int) -> perennial.GraphEnd[int]:
    only = g.task('only', _one, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


WORKFLOW_DEFINITIONS = perennial.Definitions(tasks=(_one,), workflows=(_graph,))
"""The connections of the children of a worker depend on its workload: a worker that serves tasks only has children
that hold no connection, and a worker that serves a graph has children that hold their own pools."""


def _database_name(url: str) -> str:
    return url.rsplit('/', 1)[1].split('?', 1)[0]


async def _check_live(
    db_url: str, worker: perennial.Worker | None = None, definitions: perennial.Definitions = DEFINITIONS
) -> perennial.sets.LiveCheckOutcome:
    runtime = await open_runtime(definitions, db_url)
    async with runtime:
        created = perennial.AsyncPerennial.create(definitions, database=perennial.Database(url=db_url), worker=worker)
        assert isinstance(created, perennial.Ok), created
        async with created.value as app:
            return await app.ops.check_live()


def _set_idle_timeout(db_url: str, setting: str) -> None:
    with psycopg.connect(db_url, autocommit=True) as conn:
        conn.execute(f'ALTER DATABASE "{_database_name(db_url)}" SET idle_in_transaction_session_timeout = {setting}')  # pyright: ignore[reportArgumentType, reportCallIssue]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_problem_of_the_server_reaches_the_caller_with_its_code_its_severity_its_subject_and_its_text(
    db_url: str,
) -> None:
    _set_idle_timeout(db_url, '0')
    outcome = await _check_live(db_url)
    assert isinstance(outcome, perennial.LiveCheckReport), outcome
    found = [p for p in (*outcome.problems, *outcome.findings) if p.code is perennial.CheckProblemCode.IDLE_TRANSACTION_TIMEOUT_OFF]
    assert len(found) == 1, (*outcome.problems, *outcome.findings)
    problem = found[0]
    assert problem.severity == 'PROBLEM' and problem.subject.text == 'server'
    assert problem.detail == 'idle_in_transaction_session_timeout is 0: a frozen client holds its locks'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_problem_of_the_idle_timeout_is_gone_when_the_server_setting_is_set(db_url: str) -> None:
    _set_idle_timeout(db_url, '60000')
    outcome = await _check_live(db_url)
    problems = (*outcome.problems, *outcome.findings) if isinstance(outcome, perennial.LiveCheckReport) else ()
    assert perennial.CheckProblemCode.IDLE_TRANSACTION_TIMEOUT_OFF not in {p.code for p in problems}


def _server_connection_limit(db_url: str) -> int:
    with psycopg.connect(db_url) as conn:
        row = conn.execute('SHOW max_connections').fetchone()  # pyright: ignore[reportArgumentType, reportCallIssue]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
    assert row is not None
    return int(row[0])


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_worker_that_needs_more_connections_than_the_server_allows_is_a_problem_with_its_subject_and_text(
    db_url: str,
) -> None:
    if _server_connection_limit(db_url) >= 1024:
        pytest.skip('the test server allows as many connections as the largest worker needs')
    worker = perennial.Worker(
        'wide',
        isolated=perennial.IsolatedProcesses(count=1024),
        workflows=perennial.WorkflowPolicy(wake_up_crash_limit=2),
    )
    outcome = await _check_live(db_url, worker, WORKFLOW_DEFINITIONS)
    assert isinstance(outcome, perennial.LiveCheckReport), outcome
    found = [p for p in (*outcome.problems, *outcome.findings) if p.code is perennial.CheckProblemCode.CONNECTIONS_ABOVE_SERVER_LIMIT]
    assert len(found) == 1, (*outcome.problems, *outcome.findings)
    assert found[0].severity == 'PROBLEM' and found[0].subject.text.startswith('profile wide on ')
    assert 'needs ' in found[0].detail and 'the server allows' in found[0].detail


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_children_of_a_worker_that_serves_tasks_only_hold_no_connection_so_their_count_is_no_connection_problem(
    db_url: str,
) -> None:
    worker = perennial.Worker('wide-tasks', isolated=perennial.IsolatedProcesses(count=1024))
    outcome = await _check_live(db_url, worker)
    problems = (*outcome.problems, *outcome.findings) if isinstance(outcome, perennial.LiveCheckReport) else ()
    assert perennial.CheckProblemCode.CONNECTIONS_ABOVE_SERVER_LIMIT not in {p.code for p in problems}, problems


# --- a check that is not live does not connect ----------------------------------------------------------------------

_APP_MODULE = textwrap.dedent(
    """
    from datetime import timedelta
    import perennial

    @perennial.task(
        'pt_check_echo',
        execution=perennial.Execution.SHARED,
        timeout=timedelta(seconds=5),
        cancel_grace=timedelta(seconds=1),
        retry=perennial.Retry.none(),
        retention=perennial.Retention.days(1),
    )
    async def echo(attempt: perennial.AsyncAttempt, value: str) -> perennial.TaskResult[str]:
        return perennial.Ok(value)

    APP = perennial.AsyncPerennial.create(
        perennial.Definitions(tasks=(echo,)),
        database=perennial.Database(url='postgresql://u@127.0.0.1:1/never_reached'),
    ).value
    """
)

_RUN_CHECK = """
import sys
sys.path.insert(0, sys.argv[1])
import perennial._core as core
from perennial.core import cli
code = cli.main(['check', 'pt_check_app:APP'])
print('EXIT=' + str(code) + ' OK=' + str(code == cli.EXIT_OK) + ' CORE=' + core.core_state())
"""


def test_a_check_of_an_app_without_live_passes_and_does_not_start_the_core_or_connect(tmp_path: Path) -> None:
    (tmp_path / 'pt_check_app.py').write_text(_APP_MODULE)
    res = subprocess.run(
        [sys.executable, '-c', _RUN_CHECK, str(tmp_path)],
        cwd=str(_PY_CLIENT_DIR),
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert res.returncode == 0, f'the child failed:\n{res.stdout}\n{res.stderr}'
    assert res.stdout.strip().splitlines()[-1].endswith('OK=True CORE=not_started'), res.stdout
