# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The live check as a Python caller sees it: a problem of the server reaches the caller with its code, severity,
subject and text; a worker that needs more connections than the server allows is a problem; a check that is not live
does not connect."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Any

import psycopg
import pytest

import horsies
from tests.flow_support import ok_task, open_runtime

_PY_CLIENT_DIR = Path(__file__).resolve().parents[2]
DEFINITIONS = horsies.Definitions(tasks=(ok_task,))


def _database_name(url: str) -> str:
    return url.rsplit('/', 1)[1].split('?', 1)[0]


async def _check_live(db_url: str, worker: horsies.Worker | None = None) -> Any:
    runtime = await open_runtime(DEFINITIONS, db_url)
    async with runtime:
        created = horsies.AsyncHorsies.create(DEFINITIONS, database=horsies.Database(url=db_url), worker=worker)
        assert isinstance(created, horsies.Ok), created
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
    assert isinstance(outcome, horsies.LiveCheckFoundProblems), outcome
    found = [p for p in outcome.problems if p.code is horsies.CheckProblemCode.IDLE_TRANSACTION_TIMEOUT_OFF]
    assert len(found) == 1, outcome.problems
    problem = found[0]
    assert problem.severity == 'PROBLEM' and problem.subject.text == 'server'
    assert problem.detail == 'idle_in_transaction_session_timeout is 0: a frozen client holds its locks'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_problem_of_the_idle_timeout_is_gone_when_the_server_setting_is_set(db_url: str) -> None:
    _set_idle_timeout(db_url, '60000')
    outcome = await _check_live(db_url)
    problems = outcome.problems if isinstance(outcome, horsies.LiveCheckFoundProblems) else ()
    assert horsies.CheckProblemCode.IDLE_TRANSACTION_TIMEOUT_OFF not in {p.code for p in problems}


def _server_connection_limit(db_url: str) -> int:
    with psycopg.connect(db_url) as conn:
        row = conn.execute('SHOW max_connections').fetchone()  # pyright: ignore[reportArgumentType, reportCallIssue]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
    assert row is not None
    return int(row[0])


@pytest.mark.xfail(
    strict=True,
    reason='open item: core item 6 (the bridges never set AppConfig.worker_profiles). A worker that needs more connections than the server allows is a live check problem CONNECTIONS_ABOVE_SERVER_LIMIT: the check of an app with such a Worker reports the server findings only (seen: SYNCHRONOUS_REPLICATION_OFF and the autovacuum finding, no CONNECTIONS_ABOVE_SERVER_LIMIT; the core reads the worker profiles of its own config, and the Python client gives it none)',
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_worker_that_needs_more_connections_than_the_server_allows_is_a_problem_with_its_subject_and_text(
    db_url: str,
) -> None:
    if _server_connection_limit(db_url) >= 1024:
        pytest.skip('the test server allows as many connections as the largest worker needs')
    worker = horsies.Worker('wide', isolated=horsies.IsolatedProcesses(count=1024))
    outcome = await _check_live(db_url, worker)
    assert isinstance(outcome, horsies.LiveCheckFoundProblems), outcome
    found = [p for p in outcome.problems if p.code is horsies.CheckProblemCode.CONNECTIONS_ABOVE_SERVER_LIMIT]
    assert len(found) == 1, outcome.problems
    assert found[0].severity == 'PROBLEM' and found[0].subject.text.startswith('profile wide on ')
    assert 'needs ' in found[0].detail and 'the server allows' in found[0].detail


# --- a check that is not live does not connect ----------------------------------------------------------------------

_APP_MODULE = textwrap.dedent(
    """
    from datetime import timedelta
    import horsies

    @horsies.task(
        'pt_check_echo',
        execution=horsies.Execution.SHARED,
        timeout=timedelta(seconds=5),
        cancel_grace=timedelta(seconds=1),
        retry=horsies.Retry.none(),
        retention=horsies.Retention.days(1),
    )
    async def echo(attempt: horsies.AsyncAttempt, value: str) -> horsies.TaskResult[str]:
        return horsies.Ok(value)

    APP = horsies.AsyncHorsies.create(
        horsies.Definitions(tasks=(echo,)),
        database=horsies.Database(url='postgresql://u@127.0.0.1:1/never_reached'),
    ).value
    """
)

_RUN_CHECK = """
import sys
sys.path.insert(0, sys.argv[1])
import horsies._core as core
from horsies.core import cli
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
