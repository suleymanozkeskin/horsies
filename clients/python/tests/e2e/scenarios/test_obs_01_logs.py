"""Scenario OBS-01: JSON log lines of a live worker name the task run and the worker in the API text form."""

from __future__ import annotations

import json
from typing import Final

import pytest

import horsies
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import WORKER_STOP_BOUND, WorkerProcess, open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end
from tests.e2e.scenarios.programs import observed_logs
from tests.json_support import JsonObject, json_object
from tests.ss_support import uuid_of

LOCATOR: Final = 'tests.e2e.scenarios.programs.observed_logs:app_shared_async'
LABEL: Final = 'e13p'
CLEAN_EXIT: Final = 0
WORKER_LOGGER: Final = 'horsies.worker'
BOOT_LINE_START: Final = 'worker boot: '
BOOT_STEPS: Final = (
    'memory_fit', 'database_start', 'connection_fit', 'registration', 'beat_runtime', 'partition_coverage',
    'app_outbox_relays', 'notices', 'children', 'serving',
)
"""The steps of a worker boot, in their order. The worker logs one line for each step."""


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
        assert isinstance(started, horsies.Started), started
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        # guarantee: E13p
        assert end == horsies.Completed(observed_logs.LogOut(label=LABEL, timed_out=True)), end

        steps = await inv.steps(app, started.run)
        task_steps = [step for step in steps if step.kind is horsies.StepKind.TASK]
        assert len(task_steps) == 1, steps
        task_step = task_steps[0]
        assert isinstance(task_step.run, horsies.StepHasRun) and isinstance(task_step.run.run, horsies.TaskRunId), task_step
        task_text = task_step.run.run.to_text()
        worker_text = worker_id.to_text()

        drained = await app.ops.drain_worker(worker_id, reason='e13p log fields')
        assert isinstance(drained, horsies.Applied), drained
        await wait_until(
            lambda: _poll_or_none(worker), bound=WORKER_STOP_BOUND, what='the drained worker to stop'
        )
        exit_code = worker.process.poll()
        assert exit_code == CLEAN_EXIT, (exit_code, worker.log_tail())

        lines = json_lines_of(worker)
        task_lines = lines_with(lines, 'task_run_id', task_text)
        worker_lines = lines_with(lines, 'worker_id', worker_text)
        # guarantee: E13p
        assert task_text.startswith('tr_') and task_text != str(uuid_of(task_step.run.run)), task_text
        # guarantee: E13p
        assert worker_text.startswith('wk_'), worker_text
        # guarantee: E13p
        assert task_lines, [line for line in lines if line.get('task_run_id') is not None]
        timeout_lines = [line for line in task_lines if 'timeout' in str(line.get('message', ''))]
        assert timeout_lines, task_lines
        # guarantee: E13p
        assert timeout_lines[0]['task_run_id'] == task_text and timeout_lines[0]['attempt'] == 1, timeout_lines[0]
        # guarantee: E13p
        assert worker_lines, [line for line in lines if line.get('worker_id') is not None]
        drain_lines = [line for line in worker_lines if 'drain' in str(line.get('message', ''))]
        assert drain_lines, worker_lines
        # guarantee: E13p
        assert drain_lines[0]['worker_id'] == worker_text, drain_lines[0]

        boot_lines = [line for line in lines if str(line.get('message', '')).startswith(BOOT_LINE_START)]
        assert [line['message'] for line in boot_lines] == [f'{BOOT_LINE_START}{step}' for step in BOOT_STEPS], boot_lines
        assert all(line['logger'] == WORKER_LOGGER for line in boot_lines), boot_lines

        assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'


async def _poll_or_none(worker: WorkerProcess) -> bool | None:
    return True if worker.process.poll() is not None else None
