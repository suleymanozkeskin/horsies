# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The install of the `perennial` schema and the admission of a database by a handle: what a Python caller sees."""

from __future__ import annotations

import asyncio
import os
import pathlib
import subprocess
import sys
import uuid
from collections.abc import Callable
from datetime import timedelta
from typing import Any, Never

import psycopg
import pytest

import perennial

import perennial.sets

NEWEST_BASELINE_VERSION = 1
PY_ROOT = pathlib.Path(__file__).resolve().parents[2]
LOCATOR = 'tests.e2e.integration_behaviour_apps:ig_one_child_app'


@perennial.task(
    'adm_double',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(7),
)
async def _double(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


@perennial.task(
    'adm_double_14',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.days(14),
)
async def _double_14(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


@perennial.task(
    'adm_double_forever',
    execution=perennial.Execution.SHARED,
    timeout=timedelta(seconds=10),
    cancel_grace=timedelta(seconds=1),
    retention=perennial.Retention.forever(),
)
async def _double_forever(attempt: perennial.AsyncAttempt, value: int) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value * 2)


DEFS = perennial.Definitions(tasks=(_double, _double_14, _double_forever))


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    return created.value


def _sql(db_url: str, statement: str) -> None:
    with psycopg.connect(db_url, autocommit=True) as connection:
        connection.execute(statement)  # pyright: ignore[reportArgumentType, reportCallIssue]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)


def _rows(db_url: str, query: str) -> list[tuple[Any, ...]]:
    with psycopg.connect(db_url) as connection:
        return connection.execute(query).fetchall()  # pyright: ignore[reportArgumentType, reportCallIssue]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)


async def _send_through_a_second_handle(db_url: str) -> perennial.sets.SendOutcome[perennial.TaskRunRef[int, int, Never]]:
    """The answer of a send from a handle that did not install the schema: it admits the database before it writes."""
    created = perennial.AsyncPerennial.create(DEFS, database=perennial.Database(url=db_url))
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        return await app.send(_double, 1)


def _deploy_code_of(answer: perennial.sets.SendOutcome[perennial.TaskRunRef[int, int, Never]]) -> perennial.DeployCode:
    assert isinstance(answer, perennial.NotSent) and isinstance(answer.reason, perennial.DeployError), answer
    return answer.reason.code


# --- what an install records


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_fresh_install_records_the_whole_chain_and_the_python_client_family(db_url: str) -> None:
    async with await _open(db_url):
        migrations = _rows(db_url, 'SELECT version, description FROM perennial.perennial_migrations ORDER BY version')
        family = _rows(db_url, 'SELECT only_row, family FROM perennial.perennial_client_family')
    assert migrations == [(1, 'baseline schema'), (2, 'work that its worker does not hold')]
    assert family == [(True, 'PYTHON')]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_fresh_install_with_no_worker_cancels_a_pending_task_and_expires_a_task_whose_deadline_passed(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        cancelled = await rt.app.send(_double, 1)
        assert isinstance(cancelled, perennial.Sent), cancelled
        cancel = await rt.app.cancel(cancelled.run, scope=perennial.CancelScope.ONLY_IF_NOT_RUNNING, reason='no longer needed')
        assert isinstance(cancel, perennial.Applied), cancel
        again = await rt.app.cancel(cancelled.run, scope=perennial.CancelScope.ONLY_IF_NOT_RUNNING, reason='again')
        assert isinstance(again, perennial.NotApplied) and isinstance(again.reason, perennial.RunAlreadyEnded), again
        assert again.reason.end is perennial.RunEndKind.CANCELLED, again

        expired = await rt.app.send(_double, 2, start_by=perennial.FirstAttempt(timedelta(seconds=5)))
        assert isinstance(expired, perennial.Sent), expired
        advanced = await rt.clock.advance(timedelta(seconds=30))
        assert isinstance(advanced, perennial.Ok), advanced
        _ = await rt.run_until_idle(max_items=500)

        ended_cancel = await rt.app.wait(cancelled.run, max_wait=timedelta(seconds=5))
        ended_expiry = await rt.app.wait(expired.run, max_wait=timedelta(seconds=5))
    assert isinstance(ended_cancel, perennial.NotCompleted) and isinstance(ended_cancel.reason, perennial.Cancelled)
    assert isinstance(ended_expiry, perennial.NotCompleted) and isinstance(ended_expiry.reason, perennial.DeadlinePassed)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_tasks_of_each_declared_retention_period_and_of_forever_can_be_cancelled_after_a_fresh_install(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        runs = [await rt.app.send(task, 1) for task in (_double, _double_14, _double_forever)]
        assert all(isinstance(run, perennial.Sent) for run in runs), runs
        cancels = [
            await rt.app.cancel(run.run, scope=perennial.CancelScope.ONLY_IF_NOT_RUNNING, reason='cleanup')
            for run in runs
            if isinstance(run, perennial.Sent)
        ]
        ends = [
            await rt.app.wait(run.run, max_wait=timedelta(seconds=5)) for run in runs if isinstance(run, perennial.Sent)
        ]
    assert all(isinstance(cancel, perennial.Applied) for cancel in cancels), cancels
    assert all(isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.Cancelled) for end in ends), ends


@pytest.mark.integration
@pytest.mark.asyncio
async def test_tables_of_the_0x_layout_in_the_public_schema_stay_untouched_and_the_install_runs(db_url: str) -> None:
    _sql(db_url, 'CREATE TABLE public.perennial_schema_version (version integer PRIMARY KEY, applied_at timestamptz)')
    _sql(db_url, 'INSERT INTO public.perennial_schema_version VALUES (61, now())')
    _sql(db_url, 'CREATE TABLE public.perennial_tasks (id uuid PRIMARY KEY)')
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_double, 4)
        assert isinstance(sent, perennial.Sent), sent
        _ = await rt.run_until_idle(max_items=500)
        end = await rt.app.wait(sent.run, max_wait=timedelta(seconds=5))
    assert end == perennial.Completed(8)
    assert _rows(db_url, 'SELECT version FROM public.perennial_schema_version') == [(61,)]
    assert _rows(db_url, 'SELECT count(*) FROM public.perennial_tasks') == [(0,)]


# --- the refusal of a database that another build left in another state

Tamper = Callable[[str], None]


def _edit_checksum(db_url: str) -> None:
    _sql(db_url, "UPDATE perennial.perennial_migrations SET checksum = '\\x00'::bytea")


def _other_family(family: str) -> Tamper:
    def apply(db_url: str) -> None:
        _sql(db_url, f"UPDATE perennial.perennial_client_family SET family = '{family}'")

    return apply


def _newer_migration_nobody_older_may_use(db_url: str) -> None:
    _sql(
        db_url,
        'INSERT INTO perennial.perennial_migrations (version, description, installed_on, checksum, execution_time, '
        "min_compatible_version) SELECT max(version) + 1, 'later', now(), '\\x01'::bytea, 1, max(version) + 1 "
        'FROM perennial.perennial_migrations',
    )


def _no_family_row(db_url: str) -> None:
    _sql(db_url, 'DELETE FROM perennial.perennial_client_family')


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('tamper', 'code'),
    [
        (_edit_checksum, perennial.DeployCode.DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT),
        (_other_family('RUST'), perennial.DeployCode.DATABASE_OF_OTHER_CLIENT_FAMILY),
        (_other_family('TYPESCRIPT'), perennial.DeployCode.DATABASE_OF_OTHER_CLIENT_FAMILY),
        (_newer_migration_nobody_older_may_use, perennial.DeployCode.DATABASE_SCHEMA_NEWER_THAN_CLIENT),
        (_no_family_row, perennial.DeployCode.DATABASE_SCHEMA_NOT_OWN_CHAIN),
    ],
    ids=['checksum_edited', 'rust_family', 'typescript_family', 'newer_schema', 'no_family_row'],
)
async def test_a_send_to_an_installed_database_that_is_in_another_state_is_refused_with_its_deploy_code_and_writes_nothing(
    db_url: str, tamper: Tamper, code: perennial.DeployCode
) -> None:
    async with await _open(db_url):
        tamper(db_url)
        before = _rows(db_url, 'SELECT count(*) FROM perennial.perennial_task_runs')
        answer = await _send_through_a_second_handle(db_url)
        after = _rows(db_url, 'SELECT count(*) FROM perennial.perennial_task_runs')
    assert _deploy_code_of(answer) is code, answer
    assert before == after == [(0,)]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_refusal_for_the_family_names_the_stored_family_and_the_own_family_and_leaves_the_row(
    db_url: str,
) -> None:
    async with await _open(db_url):
        _other_family('RUST')(db_url)
        answer = await _send_through_a_second_handle(db_url)
        stored = _rows(db_url, 'SELECT family FROM perennial.perennial_client_family')
    assert isinstance(answer, perennial.NotSent) and isinstance(answer.reason, perennial.DeployError)
    assert 'RUST' in answer.reason.detail and 'PYTHON' in answer.reason.detail, answer.reason.detail
    assert stored == [('RUST',)]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_database_with_no_family_row_is_refused_and_no_row_is_written_by_the_refusal(db_url: str) -> None:
    async with await _open(db_url):
        _no_family_row(db_url)
        answer = await _send_through_a_second_handle(db_url)
        rows = _rows(db_url, 'SELECT count(*) FROM perennial.perennial_client_family')
    assert isinstance(answer, perennial.NotSent) and isinstance(answer.reason, perennial.DeployError)
    assert 'client family' in answer.reason.detail, answer.reason.detail
    assert rows == [(0,)]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_later_migration_that_stays_compatible_with_this_build_admits_the_database_and_keeps_the_bookkeeping(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        _sql(
            db_url,
            'INSERT INTO perennial.perennial_migrations (version, description, installed_on, checksum, execution_time, '
            "min_compatible_version) SELECT max(version) + 1, 'later', now(), '\\x01'::bytea, 1, max(version) "
            'FROM perennial.perennial_migrations',
        )
        before = _rows(db_url, 'SELECT version, installed_on FROM perennial.perennial_migrations ORDER BY version')
        answer = await _send_through_a_second_handle(db_url)
        after = _rows(db_url, 'SELECT version, installed_on FROM perennial.perennial_migrations ORDER BY version')
        _ = rt
    assert isinstance(answer, perennial.Sent), answer
    assert before == after and [row[0] for row in after] == [1, 2, 3]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_family_value_outside_the_known_families_is_a_loud_defect_that_names_the_stored_value_and_changes_nothing(
    db_url: str,
) -> None:
    async with await _open(db_url):
        _sql(db_url, 'ALTER TABLE perennial.perennial_client_family DROP CONSTRAINT perennial_client_family_family_known')
        _other_family('GO')(db_url)
        with pytest.raises(perennial.PerennialDefect) as raised:
            _ = await _send_through_a_second_handle(db_url)
        stored = _rows(db_url, 'SELECT family FROM perennial.perennial_client_family')
    assert '"GO"' in str(raised.value) and 'perennial_client_family.family' in str(raised.value), raised.value
    assert stored == [('GO',)]


# --- the installation id


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_live_check_of_a_database_with_no_schema_is_not_checked_with_the_missing_object_code(
    db_url: str,
) -> None:
    created = perennial.AsyncPerennial.create(DEFS, database=perennial.Database(url=db_url))
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        outcome = await app.ops.check_live()
    assert isinstance(outcome, perennial.NotChecked) and isinstance(outcome.reason, perennial.DeployError), outcome
    assert outcome.reason.code is perennial.DeployCode.DATABASE_SCHEMA_OBJECT_MISSING, outcome


def _installation_command(db_url: str, *arguments: str) -> subprocess.CompletedProcess[str]:
    environment = dict(os.environ, DATABASE_URL=db_url, PYTHONPATH=str(PY_ROOT), PYTHONDONTWRITEBYTECODE='1')
    return subprocess.run(
        [sys.executable, '-m', 'perennial.core.cli', 'installation', 'reset', LOCATOR, *arguments],
        cwd=str(PY_ROOT),
        env=environment,
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )


def _stored_installation_id(db_url: str) -> uuid.UUID:
    ((stored,),) = _rows(db_url, 'SELECT installation_id FROM perennial.perennial_installation')
    assert isinstance(stored, uuid.UUID)
    return stored


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_reset_command_refuses_another_id_and_changes_nothing_and_a_reset_of_the_stored_id_prints_both_ids(
    db_url: str,
) -> None:
    async with await _open(db_url):
        stored = _stored_installation_id(db_url)
        other = uuid.uuid4()
        refused = await asyncio.to_thread(_installation_command, db_url, '--current', str(other))
        unchanged = _stored_installation_id(db_url)
        reset = await asyncio.to_thread(_installation_command, db_url, '--current', str(stored))
        replaced = _stored_installation_id(db_url)
        bad_text = await asyncio.to_thread(_installation_command, db_url, '--current', 'not-a-uuid')
    assert refused.returncode == 3 and f'stored {stored}' in refused.stderr, (refused.returncode, refused.stderr)
    assert unchanged == stored
    assert reset.returncode == 0 and reset.stdout.strip() == f'installation reset: {stored} -> {replaced}', reset
    assert replaced != stored
    assert bad_text.returncode != 0 and 'invalid installation UUID' in bad_text.stderr, bad_text.stderr
