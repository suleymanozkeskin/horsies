"""Scenario OBS-02: the app database installation-id check refuses the horsies database itself, and an unreachable app database does not refuse the boot."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import pytest

import horsies
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WORKER_STOP_BOUND, WorkerProcess, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end
from tests.e2e.scenarios.programs import app_database_identity as identity

LOCATOR: Final = 'tests.e2e.scenarios.programs.app_database_identity:app'
DEPLOYMENT_PROBLEM_EXIT_CODE: Final = 3
UNREACHABLE_URL: Final = 'postgresql://postgres:unused@127.0.0.1:1/horsies_identity_missing'


def _client_app(definitions: horsies.Definitions, url: str, app_db_url: str) -> horsies.AsyncHorsies:
    created = horsies.AsyncHorsies.create(
        definitions,
        database=horsies.Database(url=url),
        app_databases=(identity.app_database(app_db_url),),
    )
    assert isinstance(created, horsies.Ok), created
    return created.value


async def _poll_or_none(worker: WorkerProcess) -> bool | None:
    return True if worker.process.poll() is not None else None


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_02_the_installation_id_check_refuses_the_horsies_database_as_an_app_database(
    scenario: Scenario,
) -> None:
    prog = identity.program()
    url = scenario.url
    unreachable = scenario.workers.start(
        LOCATOR, name='unreachable', env={identity.APP_DATABASE_URL_VARIABLE: UNREACHABLE_URL}
    )
    async with open_app(prog.definitions, url) as client:
        await live_worker_id(client, unreachable.pid)
        sent = await when_range_open(lambda: client.send(prog.ping, identity.IdIn(label='unreachable')))
        # guarantee: O03p
        assert isinstance(sent, horsies.Sent), sent
        end = await wait_for_end(client, sent.run, bound=STEP_BOUND)
        # guarantee: O03p
        assert end == horsies.Completed(identity.IdOut(label='unreachable')), end

    app = _client_app(prog.definitions, url, url)
    async with app:
        installed = await app.ops.install_outbox(identity.APP_DATABASE_NAME)
        # guarantee: O03p
        assert isinstance(installed, horsies.OutboxNotInstalled), installed
        # guarantee: O03p
        assert isinstance(installed.reason, horsies.DeployError) and installed.reason.code is horsies.DeployCode.APP_DATABASE_IS_HORSIES_DATABASE, installed

        checked = await app.ops.check_live()
        assert isinstance(checked, horsies.LiveCheckFoundProblems), checked
        same_problems = [
            problem for problem in checked.problems
            if problem.code is horsies.CheckProblemCode.APP_DATABASE_IS_HORSIES_DATABASE
        ]
        # guarantee: O03p
        assert len(same_problems) == 1 and same_problems[0].subject.text == identity.APP_DATABASE_NAME, checked

    same_worker = scenario.workers.start(LOCATOR, name='same', env={identity.APP_DATABASE_URL_VARIABLE: url})
    await wait_until(
        lambda: _poll_or_none(same_worker), bound=WORKER_STOP_BOUND, what='the worker with the horsies database as its app database to refuse'
    )
    exit_code = same_worker.process.poll()
    # guarantee: O03p
    assert exit_code == DEPLOYMENT_PROBLEM_EXIT_CODE, (exit_code, same_worker.log_tail())
    lines = same_worker.log_tail().splitlines()
    # guarantee: O03p
    assert any(line.startswith('worker refused (APP_DATABASE_IS_HORSIES_DATABASE)') for line in lines), lines
    assert same_worker.leaked_children() == [], f'same left child processes: {same_worker.leaked_children()}'

    exit_code = unreachable.terminate()
    assert exit_code == 0, (exit_code, unreachable.log_tail())
    assert unreachable.leaked_children() == [], f'unreachable left child processes: {unreachable.leaked_children()}'
