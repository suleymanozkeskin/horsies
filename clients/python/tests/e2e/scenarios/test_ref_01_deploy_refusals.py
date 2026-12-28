"""Scenario REF-01: deployment refusals that depend on what the live workers registered.

Workers of a build register a subset of the definitions of the producer app. Each call to an unregistered target
answers its exact `DeployError` code and writes nothing; a worker whose build conflicts with a registered definition
is refused at registration and writes nothing.
"""

from __future__ import annotations

import asyncio
import time
from typing import Final

import psycopg
import pytest

import perennial

import perennial.sets
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app
from tests.e2e.scenarios.helpers_a import live_worker_id
from tests.e2e.scenarios.programs import deploy_refusals as ref

SUBSET_LOCATOR: Final = 'tests.e2e.scenarios.programs.deploy_refusals:app_subset'
CONFLICT_LOCATOR: Final = 'tests.e2e.scenarios.programs.deploy_refusals:app_conflict'
WORKER_EXIT_BOUND: Final = 60.0
DEPLOYMENT_PROBLEM_EXIT_CODE: Final = 3


def _counts(url: str) -> dict[str, int]:
    tables = (
        'perennial_task_runs',
        'perennial_workflow_runs',
        'perennial_schedule_definitions',
        'perennial_schedule_names',
        'perennial_workers',
    )
    with psycopg.connect(url, autocommit=True) as connection:
        counts: dict[str, int] = {}
        for table in tables:
            row = connection.execute(f'SELECT count(*) FROM perennial.{table}').fetchone()
            assert row is not None
            counts[table] = int(row[0])
        return counts


def _deploy_error(outcome: perennial.sets.AnyOutcome, code: perennial.DeployCode, subject: str) -> None:
    assert isinstance(outcome, perennial.NotSent | perennial.NotStarted | perennial.NotApplied | perennial.NotRead | perennial.ScheduleNotCreated), (
        subject,
        outcome,
    )
    assert outcome.reason.code is code, (subject, outcome.reason)
    assert isinstance(outcome.reason, perennial.DeployError), (subject, outcome)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_ref_01_calls_to_unregistered_targets_answer_their_exact_code_and_write_nothing(
    scenario: Scenario,
) -> None:
    prog = ref.program()
    url = scenario.url
    worker = scenario.workers.start(SUBSET_LOCATOR, name='subset')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        before = _counts(url)

        # d_task_target: an unregistered task, an unregistered queue, an unregistered retention class.
        absent_task = await app.send(prog.absent_task, ref.RefIn(label='absent-task'))
        _deploy_error(absent_task, perennial.DeployCode.TASK_NOT_REGISTERED, 'send absent task')
        absent_queue = await app.send(prog.known_task, ref.RefIn(label='absent-queue'), queue=ref.ABSENT_QUEUE)
        _deploy_error(absent_queue, perennial.DeployCode.QUEUE_NOT_REGISTERED, 'send to absent queue')
        absent_retention = await app.send(
            prog.known_task, ref.RefIn(label='absent-retention'), retention=ref.ABSENT_RETENTION
        )
        _deploy_error(absent_retention, perennial.DeployCode.RETENTION_CLASS_NOT_REGISTERED, 'send absent retention')

        # d_workflow_target: an unregistered workflow version and an unregistered retention class of a run.
        absent_workflow = await app.start(prog.absent_flow, ref.RefIn(label='absent-flow'))
        # guarantee: D40p
        assert _deploy_error(
            absent_workflow, perennial.DeployCode.WORKFLOW_VERSION_NOT_REGISTERED, 'start absent workflow'
        ) is None
        flow_retention = await app.start(
            prog.known_flow, ref.RefIn(label='flow-retention'), retention=ref.ABSENT_RETENTION
        )
        _deploy_error(flow_retention, perennial.DeployCode.RETENTION_CLASS_NOT_REGISTERED, 'start absent retention')

        # d_queue: the state read and the pause command of an unregistered queue.
        queue_state = await app.queues.state(ref.ABSENT_QUEUE.name)
        _deploy_error(queue_state, perennial.DeployCode.QUEUE_NOT_REGISTERED, 'queue state')
        queue_pause = await app.queues.pause(ref.ABSENT_QUEUE.name, reason='ref01')
        _deploy_error(queue_pause, perennial.DeployCode.QUEUE_NOT_REGISTERED, 'queue pause')

        # d_run_limit: the state read, the bound command and the run list of an unregistered limit.
        limit_state = await app.limits.state(ref.ABSENT_LIMIT)
        _deploy_error(limit_state, perennial.DeployCode.RUN_LIMIT_NOT_REGISTERED, 'limit state')
        limit_set = await app.limits.set_max_open(ref.ABSENT_LIMIT, max_open=2, reason='ref01')
        _deploy_error(limit_set, perennial.DeployCode.RUN_LIMIT_NOT_REGISTERED, 'limit set_max_open')
        limit_runs = await app.limits.list_runs(ref.ABSENT_LIMIT, page_size=10)
        _deploy_error(limit_runs, perennial.DeployCode.RUN_LIMIT_NOT_REGISTERED, 'limit list_runs')

        # d_schedule: the state read and the pause command of an absent schedule, and a create for an absent task.
        schedule_state = await app.schedules.state(ref.ABSENT_SCHEDULE)
        _deploy_error(schedule_state, perennial.DeployCode.SCHEDULE_NOT_REGISTERED, 'schedule state')
        schedule_pause = await app.schedules.pause(ref.ABSENT_SCHEDULE, reason='ref01')
        _deploy_error(schedule_pause, perennial.DeployCode.SCHEDULE_NOT_REGISTERED, 'schedule pause')
        schedule_create = await app.schedules.create(
            'ref01_data_schedule',
            prog.absent_task,
            ref.RefIn(label='absent-target'),
            pattern=ref.PATTERN,
            timezone=ref.UTC,
            catch_up=1,
            reason='ref01',
        )
        # guarantee: SC12
        assert _deploy_error(
            schedule_create, perennial.DeployCode.SCHEDULE_TARGET_NOT_REGISTERED, 'schedule create'
        ) is None

        # d_name: an unregistered workflow name and an unregistered version of a known workflow.
        absent_name = await app.ops.registered_workflow(ref.ABSENT_WORKFLOW_NAME)
        _deploy_error(absent_name, perennial.DeployCode.NAME_NEVER_REGISTERED, 'registered workflow name')
        absent_version = await app.ops.registered_workflow(ref.KNOWN_WORKFLOW_NAME, version=2)
        _deploy_error(absent_version, perennial.DeployCode.WORKFLOW_VERSION_NOT_REGISTERED, 'registered workflow version')

        # The registered target is still readable and no call wrote a run or a schedule.
        found = await app.ops.registered_workflow(ref.KNOWN_WORKFLOW_NAME)
        assert isinstance(found, perennial.Found), found
        assert [version.version for version in found.value.versions] == [1], found
        # guarantee: S19
        assert _counts(url) == before, (_counts(url), before)

    # d_registration: a worker whose build conflicts with the registered version is refused at registration.
    before_conflict = _counts(url)
    conflict = scenario.workers.start(CONFLICT_LOCATOR, name='conflict')
    deadline = time.monotonic() + WORKER_EXIT_BOUND
    while time.monotonic() < deadline and conflict.process.poll() is None:
        await asyncio.sleep(0.1)
    code = conflict.process.poll()
    assert code == DEPLOYMENT_PROBLEM_EXIT_CODE, (code, conflict.log_tail())
    lines = conflict.log_tail().splitlines()
    assert any(line.startswith('worker refused (VERSION_DEFINITION_CONFLICT)') for line in lines), lines
    assert _counts(url) == before_conflict
