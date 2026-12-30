"""Scenario OBS-01: JSON log lines of a live worker name the task run, its step, the wake-up and the worker."""

from __future__ import annotations

import json
from typing import Final

import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WORKER_STOP_BOUND, WorkerProcess, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_h import wait_quarantined
from tests.e2e.scenarios.mix import start_run
from tests.e2e.scenarios.programs import observed_logs
from tests.json_support import JsonObject, json_object
from tests.ss_support import uuid_of

LOCATOR: Final = 'tests.e2e.scenarios.programs.observed_logs:app_shared_async'
STATEMENT_LOG_LOCATOR: Final = 'tests.e2e.scenarios.programs.observed_logs:app_statement_log'
HELD_LOCATOR: Final = 'tests.e2e.scenarios.programs.observed_logs:app_isolated'
LABEL: Final = 'e13p'
CLEAN_EXIT: Final = 0
WORKER_LOGGER: Final = 'perennial.worker'
STATEMENT_LOGGER: Final = 'perennial.sql'
BOOT_LINE_START: Final = 'worker boot: '
BOOT_STEPS: Final = (
    'memory_fit', 'database_start', 'connection_fit', 'registration', 'beat_runtime', 'partition_coverage',
    'app_outbox_relays', 'notices', 'children', 'serving',
)
"""The steps of a worker boot, in their order. The worker logs one line for each step."""
STOP_GRACE_LINE_START: Final = 'worker boot: a graceful stop takes at most '
"""The boot line that is no step: it names the stop grace that the process supervisor has to give."""


def json_lines_of(worker: WorkerProcess) -> list[JsonObject]:
    lines: list[JsonObject] = []
    for line in worker.log_path.read_text(encoding='utf-8').splitlines():
        if line.startswith('{'):
            lines.append(json_object(json.loads(line)))
    return lines


def lines_with(lines: list[JsonObject], field: str, value: str) -> list[JsonObject]:
    return [line for line in lines if line.get(field) == value]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_json_log_lines_name_the_task_run_and_the_worker_in_the_api_text_form(
    scenario: Scenario,
) -> None:
    prog = observed_logs.program()
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        worker_id = await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.duty, observed_logs.LogIn(label=LABEL)))
        assert isinstance(started, perennial.Started), started
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        # guarantee: E13p
        assert end == perennial.Completed(observed_logs.LogOut(label=LABEL, timed_out=True)), end

        steps = await inv.steps(app, started.run)
        task_steps = [step for step in steps if step.kind is perennial.StepKind.TASK]
        assert len(task_steps) == 1, steps
        task_step = task_steps[0]
        assert isinstance(task_step.run, perennial.StepHasRun) and isinstance(task_step.run.run_id, perennial.TaskRunId), task_step
        task_text = task_step.run.run_id.to_text()
        worker_text = worker_id.to_text()

        drained = await app.ops.drain_worker(worker_id, reason='e13p log fields')
        assert isinstance(drained, perennial.Applied), drained
        await wait_until(
            lambda: _poll_or_none(worker), bound=WORKER_STOP_BOUND, what='the drained worker to stop'
        )
        exit_code = worker.process.poll()
        assert exit_code == CLEAN_EXIT, (exit_code, worker.log_tail())

        lines = json_lines_of(worker)
        task_lines = lines_with(lines, 'task_run_id', task_text)
        worker_lines = lines_with(lines, 'worker_id', worker_text)
        # guarantee: E13p
        assert task_text.startswith('tr_') and task_text != str(uuid_of(task_step.run.run_id)), task_text
        # guarantee: E13p
        assert worker_text.startswith('wk_'), worker_text
        # guarantee: E13p
        assert task_lines, [line for line in lines if line.get('task_run_id') is not None]
        timeout_lines = [line for line in task_lines if 'timeout' in str(line.get('message', ''))]
        assert timeout_lines, task_lines
        # guarantee: E13p
        assert timeout_lines[0]['task_run_id'] == task_text and timeout_lines[0]['attempt'] == 1, timeout_lines[0]
        # guarantee: E13p
        assert timeout_lines[0]['workflow_run_id'] == started.run.id.to_text(), timeout_lines[0]
        # guarantee: E13p
        assert timeout_lines[0]['step_seq'] == task_step.number, timeout_lines[0]
        # guarantee: E13p
        assert worker_lines, [line for line in lines if line.get('worker_id') is not None]
        drain_lines = [line for line in worker_lines if 'drain' in str(line.get('message', ''))]
        assert drain_lines, worker_lines
        # guarantee: E13p
        assert drain_lines[0]['worker_id'] == worker_text, drain_lines[0]

        boot_lines = [line for line in lines if str(line.get('message', '')).startswith(BOOT_LINE_START)]
        step_lines = [line for line in boot_lines if not str(line['message']).startswith(STOP_GRACE_LINE_START)]
        assert len(boot_lines) - len(step_lines) == 1, boot_lines
        assert [line['message'] for line in step_lines] == [f'{BOOT_LINE_START}{step}' for step in BOOT_STEPS], boot_lines
        assert all(line['logger'] == WORKER_LOGGER for line in boot_lines), boot_lines

        assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_01_the_log_line_of_a_wake_up_names_its_run_and_its_generation(scenario: Scenario) -> None:
    prog = observed_logs.held_program()
    worker = scenario.workers.start(HELD_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_run(app, prog.held, observed_logs.LogIn(label=LABEL))
        quarantine = await wait_quarantined(app, run, what='the run whose wake-up did not stop to be quarantined')
        wake_ups = inv.events_of(await inv.history(app, run), perennial.WakeUpEndedEvent)
        assert len(wake_ups) == 1, (quarantine, wake_ups)
        assert wake_ups[0].ended_how is perennial.WakeUpEndCode.STUCK_CHILD_KILLED, wake_ups

        run_lines = lines_with(json_lines_of(worker), 'workflow_run_id', run.id.to_text())
        stuck_lines = [line for line in run_lines if 'did not stop within its cancel grace' in str(line.get('message', ''))]
        # guarantee: E13p
        assert len(stuck_lines) == 1, run_lines
        # guarantee: E13p
        assert stuck_lines[0]['wake_up_generation'] == wake_ups[0].generation, (stuck_lines[0], wake_ups[0])
        assert stuck_lines[0]['step_seq'] is None and stuck_lines[0]['task_run_id'] is None, stuck_lines[0]


@pytest.mark.e2e
@pytest.mark.asyncio
@pytest.mark.parametrize(('locator', 'logs_statements'), [(STATEMENT_LOG_LOCATOR, True), (LOCATOR, False)])
async def test_obs_01_the_statement_log_has_the_statements_of_the_worker_and_of_its_children(
    scenario: Scenario, locator: str, logs_statements: bool
) -> None:
    prog = observed_logs.program()
    worker = scenario.workers.start(locator, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        run = await start_run(app, prog.duty, observed_logs.LogIn(label=LABEL))
        end = await wait_for_end(app, run, bound=STEP_BOUND)
        assert end == perennial.Completed(observed_logs.LogOut(label=LABEL, timed_out=True)), end

        # The durable function runs in a child process, which commits its segments itself.
        statements = lines_with(json_lines_of(worker), 'logger', STATEMENT_LOGGER)
        of_worker = [line for line in statements if line['process'] == worker.pid]
        of_children = [line for line in statements if line['process'] != worker.pid]
        assert (bool(of_worker), bool(of_children)) == (logs_statements, logs_statements), (len(of_worker), len(of_children))


async def _poll_or_none(worker: WorkerProcess) -> bool | None:
    return True if worker.process.poll() is not None else None
