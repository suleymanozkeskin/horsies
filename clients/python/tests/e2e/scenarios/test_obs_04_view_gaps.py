"""Scenario OBS-04: the web UI run views over HTTP on live workers: the segment fill warning, the run key, the
wake-up turns and mismatch diff, and the wait line of a parent and of a quarantined run that holds a limit place."""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Final

import psycopg
import pytest

import horsies
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_e import wait_body_keys
from tests.e2e.scenarios.helpers_h import wait_quarantined, wait_suspended_in
from tests.e2e.scenarios.programs import web_ui as obs
from tests.e2e.scenarios.programs.claim_flow import (
    BUILD_VARIABLE,
    FIRST_BUILD,
    REORDERED_BUILD,
    Claim,
    Decision,
    program as claim_program,
)
from tests.e2e.scenarios.programs.common import Mode
from tests.integration.test_pt_web_shell import _asgi_get
from tests.json_support import JsonObject, json_list, json_object
from tests.ss_support import uuid_of

LOCATOR: Final = 'tests.e2e.scenarios.programs.web_ui:app_shared_async'
CLAIM_LOCATOR: Final = 'tests.e2e.scenarios.programs.claim_flow:app_shared_async'


async def get_json(asgi: horsies.AsgiApp, path: str, *, query: bytes = b'') -> JsonObject:
    status, headers, body = await _asgi_get(asgi, path, query=query)
    assert status == 200, (path, status, body[:500])
    assert headers['content-type'].startswith('application/json'), (path, headers)
    return json_object(json.loads(body))


def worker_id_of(url: str, pid: int) -> int:
    with psycopg.connect(url, autocommit=True) as connection:
        row = connection.execute('SELECT worker_id FROM horsies.horsies_workers WHERE pid = %s', (pid,)).fetchone()
    assert row is not None, pid
    return int(row[0])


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
        warning_raw = run.get('segment_fill_warning')
        assert isinstance(warning_raw, dict), ('the durable run view carries no segment fill warning:', detail)
        warning = json_object(warning_raw)
        # guarantee: D52p
        assert warning.get('segment') == 1 and warning.get('steps_used') == 4 and warning.get('step_limit') == 4, warning


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_04_workflow_detail_shows_the_run_key(scenario: Scenario) -> None:
    """The run view shows the run key of a durable run and of a graph run in an open and an ended state."""
    prog = obs.program()
    url = scenario.url
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        web = app.ops.web_ui(allow_commands=False)
        key = horsies.Once('obs04-run-key', keep=timedelta(hours=1))
        started = await when_range_open(
            lambda: app.start_keyed(prog.child, obs.WorkIn(label='keyed'), key=key)
        )
        assert isinstance(started, horsies.Started), started
        end = await wait_for_end(app, started.run, bound=STEP_BOUND)
        assert isinstance(end, horsies.Completed), end
        detail = await get_json(web, f'/api/workflows/{uuid_of(started.run)}')
        run = json_object(detail['run'])
        # guarantee: E02p
        assert run.get('idempotency_key') == 'obs04-run-key' and run.get('idempotency_key_erased') is False, run

        graph_key = horsies.Once('obs04-graph-key', keep=timedelta(hours=1))
        graph_started = await when_range_open(
            lambda: app.start_keyed(prog.graph, obs.WorkIn(label='keyed-graph'), key=graph_key)
        )
        assert isinstance(graph_started, horsies.Started), graph_started
        graph_id = uuid_of(graph_started.run)

        async def graph_waiting() -> bool | None:
            detail_now = await get_json(web, f'/api/workflows/{graph_id}')
            steps = json_list(detail_now['steps'])
            return True if any(isinstance(step, dict) and step.get('node_id') == 'approval' for step in steps) else None

        await wait_until(graph_waiting, bound=STEP_BOUND, what='the keyed graph run waiting at approval')
        active = await get_json(web, f'/api/workflows/{graph_id}')
        active_run = json_object(active['run'])
        # guarantee: E02p
        assert active_run.get('idempotency_key') == 'obs04-graph-key' and active_run['state'] == 'ACTIVE', active_run
        sent = await app.signal(graph_started.run, obs.Go(label='keyed-graph'), match_key='keyed-graph')
        assert isinstance(sent, horsies.Signaled), sent
        graph_end = await wait_for_end(app, graph_started.run, bound=STEP_BOUND + timedelta(seconds=10))
        assert graph_end == horsies.Completed(obs.WorkOut(label='keyed-graph')), graph_end
        finished = await get_json(web, f'/api/workflows/{graph_id}')
        finished_run = json_object(finished['run'])
        # guarantee: E02p
        assert finished_run.get('idempotency_key') == 'obs04-graph-key' and finished_run['end_kind'] == 'COMPLETED', finished_run


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_04_durable_detail_shows_recorded_steps_wake_up_turns_and_mismatch_diff(scenario: Scenario) -> None:
    """The durable run view lists the steps in order, the wake-up turns with their workers and ends, and the diff."""
    first = claim_program(Mode.SHARED_ASYNC, FIRST_BUILD)
    url = scenario.url
    worker = scenario.workers.start(CLAIM_LOCATOR, name='build1', env={BUILD_VARIABLE: str(FIRST_BUILD)})
    async with open_app(first.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(first.claim_flow, Claim(claim_id='R7')))
        assert isinstance(started, horsies.Started), started
        run = started.run
        await wait_suspended_in(app, run, horsies.StepKind.WAIT_FOR_FIRST, what='R7 waiting for its decision')
        await wait_body_keys(url, 'review', {'R7'})
        worker.terminate()

        second = scenario.workers.start(CLAIM_LOCATOR, name='build2', env={BUILD_VARIABLE: str(REORDERED_BUILD)})
        await live_worker_id(app, second.pid)
        sent = await app.signal(run, Decision(adjuster='e04p'), match_key='R7')
        assert isinstance(sent, horsies.Signaled), sent
        held = await wait_quarantined(app, run, what='R7 quarantined by the reordered build')
        assert held.reason is horsies.QuarantineReason.JOURNAL_MISMATCH, held

        detail = await get_json(app.ops.web_ui(allow_commands=False), f'/api/workflows/{uuid_of(run)}')
        run_view = json_object(detail['run'])
        steps = [json_object(item) for item in json_list(detail['steps'])]
        seqs = [int(step['step_seq']) for step in steps]
        kinds = [step['kind'] for step in steps]
        # guarantee: E04p
        assert seqs == sorted(seqs) and kinds[:3] == ['QUEUED_TASK', 'QUEUED_TASK', 'QUEUED_TASK'], steps
        # guarantee: E04p
        assert 'WAIT_FOR_FIRST' in kinds, steps
        detail_text = run_view.get('quarantine_detail')
        # guarantee: E04p
        assert run_view['quarantine_reason'] == 'JOURNAL_MISMATCH' and isinstance(detail_text, str), run_view
        # guarantee: E04p
        # guarantee: D31p
        assert 'step 2' in detail_text and 'ver02_assess' in detail_text and 'ver02_review' in detail_text, detail_text

        wake_ups = [json_object(item) for item in json_list(detail['wake_ups'])]
        # guarantee: E04p
        assert wake_ups and all(
            'worker_id' in turn and 'ended_how' in turn and 'exit_kind' in turn and 'exit_value' in turn
            for turn in wake_ups
        ), wake_ups
        first_id = worker_id_of(url, worker.pid)
        second_id = worker_id_of(url, second.pid)
        # guarantee: E04p
        assert wake_ups[-1]['ended_how'] == 'QUARANTINED_WORKFLOW_RUN' and wake_ups[-1]['worker_id'] == second_id, (
            wake_ups,
            first_id,
            second_id,
        )
        # guarantee: E04p
        assert any(turn['ended_how'] == 'SUSPENDED' and turn['worker_id'] == first_id for turn in wake_ups), wake_ups
        cancelled = await app.cancel(run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end')
        assert isinstance(cancelled, horsies.Applied), cancelled


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_04_a_parent_waiting_on_a_quarantined_child_names_that_wait(scenario: Scenario) -> None:
    """The UI says waiting on a quarantined child and that a quarantined run holds a limit place."""
    prog = obs.program()
    url = scenario.url
    worker = scenario.workers.start(LOCATOR, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        web = app.ops.web_ui(allow_commands=False)
        started = await when_range_open(lambda: app.start(prog.wait_bad, obs.WorkIn(label='wait-bad')))
        assert isinstance(started, horsies.Started), started
        child_id = None

        async def child_quarantined() -> bool | None:
            nonlocal child_id
            detail = await get_json(web, f'/api/workflows/{uuid_of(started.run)}')
            steps = detail.get('steps')
            if not isinstance(steps, list):
                return None
            for raw in steps:
                step = json_object(raw)
                if step.get('node_id') != 'bad':
                    continue
                candidate = step.get('child_workflow_run_id')
                if not isinstance(candidate, str):
                    return None
                child = await get_json(web, f'/api/workflows/{candidate}')
                if json_object(child['run'])['state'] == 'QUARANTINED':
                    child_id = candidate
                    return True
            return None

        assert await wait_until(child_quarantined, bound=STEP_BOUND, what='the child quarantined')
        assert child_id is not None
        detail = await get_json(web, f'/api/workflows/{uuid_of(started.run)}')
        run = json_object(detail['run'])
        assert run['state'] == 'ACTIVE', run
        wait = run.get('wait_summary')
        # guarantee: E05p
        assert isinstance(wait, str) and 'quarantined child' in wait, (
            'the parent run view has no wait-in-words on its quarantined child:', run
        )

        child = await get_json(web, f'/api/workflows/{child_id}')
        child_run = json_object(child['run'])
        # guarantee: E05p
        assert child_run.get('limit_place_warning') == 'limit place held by a quarantined run', child_run
        holders = await get_json(
            web, f'/api/run-limits/{obs.LIMIT_NAME}/runs', query=b'role=HOLDS_PLACE&key=EVERY_KEY'
        )
        entries = [json_object(item) for item in json_list(holders['entries'])]
        matching = [entry for entry in entries if json_object(entry['run'])['run_id'] == child_id]
        # guarantee: E05p
        assert len(matching) == 1 and matching[0].get('line') == 'limit place held by a quarantined run', holders

        cancelled = await app.cancel(started.run, running_steps=horsies.RunningSteps.STOP_RUNNING_STEPS, reason='scenario end')
        assert isinstance(cancelled, horsies.Applied), cancelled
