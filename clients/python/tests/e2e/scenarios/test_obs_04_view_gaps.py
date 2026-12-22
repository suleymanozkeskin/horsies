"""Scenario OBS-04: the web UI run views that the promises name and the live routes do not carry yet.

These are the smallest failing tests for the product gaps found while writing the live web route test.
"""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Final

import pytest

import horsies
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end
from tests.e2e.scenarios.programs import web_ui as obs
from tests.integration.test_pt_web_shell import _asgi_get
from tests.json_support import JsonObject, json_object
from tests.ss_support import uuid_of

LOCATOR: Final = 'tests.e2e.scenarios.programs.web_ui:app_shared_async'


async def get_json(asgi: horsies.AsgiApp, path: str) -> JsonObject:
    status, headers, body = await _asgi_get(asgi, path)
    assert status == 200, (path, status, body[:500])
    assert headers['content-type'].startswith('application/json'), (path, headers)
    return json_object(json.loads(body))


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_04_durable_detail_warns_near_the_segment_fill_level(scenario: Scenario) -> None:
    """The durable run detail warns when the segment is at its fill level."""
    prog = obs.program()
    url = scenario.url
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.segment, obs.WorkIn(label='segment')))
        assert isinstance(started, horsies.Started), started
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        assert isinstance(end, horsies.Completed), end
        detail = await get_json(app.ops.web_ui(allow_commands=False), f'/api/workflows/{uuid_of(started.run)}')
        run = json_object(detail['run'])
        assert detail.get('segment_fill_warning') is not None or run.get('segment_fill_warning') is not None, (
            'the durable run view carries no segment fill warning:', detail
        )


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_04_workflow_detail_shows_the_run_key(scenario: Scenario) -> None:
    """The run view shows the run key."""
    prog = obs.program()
    url = scenario.url
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        key = horsies.Once('obs04-run-key', keep=timedelta(hours=1))
        started = await when_range_open(
            lambda: app.start_keyed(prog.child, obs.WorkIn(label='keyed'), key=key)
        )
        assert isinstance(started, horsies.Started), started
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        assert isinstance(end, horsies.Completed), end
        detail = await get_json(app.ops.web_ui(allow_commands=False), f'/api/workflows/{uuid_of(started.run)}')
        run = json_object(detail['run'])
        assert run.get('idempotency_key') == 'obs04-run-key', ('the run view has no run key:', run)


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_04_durable_detail_shows_wake_up_turns_with_their_workers_and_ends(scenario: Scenario) -> None:
    """The durable run view shows its wake-up turns with workers and ended_how."""
    prog = obs.program()
    url = scenario.url
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.child, obs.WorkIn(label='turns')))
        assert isinstance(started, horsies.Started), started
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        assert isinstance(end, horsies.Completed), end
        detail = await get_json(app.ops.web_ui(allow_commands=False), f'/api/workflows/{uuid_of(started.run)}')
        wake_ups = detail.get('wake_ups')
        if wake_ups is None:
            wake_ups = json_object(detail['run']).get('wake_ups')
        assert isinstance(wake_ups, list) and wake_ups, ('the durable run view has no wake-up turns:', detail)
        first = json_object(wake_ups[0])  # SAFETY: json_object asserts the JSON object type
        assert 'worker_id' in first and 'ended_how' in first, first


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_04_a_parent_waiting_on_a_quarantined_child_names_that_wait(scenario: Scenario) -> None:
    """The UI says waiting on a blocked child."""
    prog = obs.program()
    url = scenario.url
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.wait_bad, obs.WorkIn(label='wait-bad')))
        assert isinstance(started, horsies.Started), started
        child_id = None

        async def child_quarantined() -> bool | None:
            nonlocal child_id
            detail = await get_json(app.ops.web_ui(allow_commands=False), f'/api/workflows/{uuid_of(started.run)}')
            steps = detail.get('steps')
            if not isinstance(steps, list):
                return None
            for raw in steps:
                step = json_object(raw)  # SAFETY: json_object asserts the JSON object type
                if step.get('node_id') != 'bad':
                    continue
                candidate = step.get('child_workflow_run_id')
                if not isinstance(candidate, str):
                    return None
                child = await get_json(app.ops.web_ui(allow_commands=False), f'/api/workflows/{candidate}')
                if json_object(child['run'])['state'] == 'QUARANTINED':
                    child_id = candidate
                    return True
            return None

        assert await wait_until(child_quarantined, bound=STEP_BOUND, what='the child quarantined')
        assert child_id is not None
        detail = await get_json(app.ops.web_ui(allow_commands=False), f'/api/workflows/{uuid_of(started.run)}')
        run = json_object(detail['run'])
        assert run['state'] == 'ACTIVE', run
        wait = run.get('wait_summary')
        if wait is None:
            wait = run.get('current_wait')
        assert isinstance(wait, str) and ('quarantined' in wait or 'blocked' in wait), (
            'the parent run view has no wait-in-words on its quarantined child:', run
        )
