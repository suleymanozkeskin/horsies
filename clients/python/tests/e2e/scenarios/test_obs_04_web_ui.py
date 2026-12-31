"""Scenario OBS-04: the web UI routes read against live workers, and published values with no worker running."""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from typing import Final

import psycopg
import pytest

import perennial
from tests.e2e.scenarios import invariants as inv
from tests.e2e.scenarios import ledger
from tests.e2e.scenarios.conftest import Scenario
from tests.e2e.scenarios.harness import open_app, wait_until, when_range_open
from tests.e2e.scenarios.helpers_a import STEP_BOUND, live_worker_id, wait_for_end
from tests.e2e.scenarios.helpers_g import ended_steps_of_kind
from tests.e2e.scenarios.programs import web_ui as obs
from tests.e2e.scenarios.programs.common import Mode
from tests.e2e.scenarios.programs.price_watch import (
    PERSIST_GATE,
    QUOTE,
    QUOTE_COUNT,
    WATCH,
    QuotesDone,
    WatchIn,
    program,
    quote_gate,
)
from tests.integration.test_pt_web_shell import asgi_get
from tests.json_support import JsonObject, json_int, json_list, json_object
from tests.ss_support import uuid_of

SKU: Final = 'obs04watch'
PRICE_WATCH_LOCATOR: Final = 'tests.e2e.scenarios.programs.price_watch:app_shared_async'
WEB_UI_LOCATOR: Final = 'tests.e2e.scenarios.programs.web_ui:app_shared_async'


async def get_json(asgi: perennial.AsgiApp, path: str, *, query: bytes = b'') -> JsonObject:
    status, headers, body = await asgi_get(asgi, path, query=query)
    assert status == 200, (path, query, status, body[:500])
    assert headers['content-type'].startswith('application/json'), (path, headers)
    return json_object(json.loads(body))


async def shown_values(asgi: perennial.AsgiApp, path: str) -> list[JsonObject]:
    """The published values that the run detail at `path` shows, with no time."""
    detail = await get_json(asgi, path)
    values = [json_object(item) for item in json_list(detail['published_values'])]
    return [{key: value[key] for key in ('name', 'publish_count', 'value')} for value in values]


async def assert_worker_load(app: perennial.AsyncPerennial, asgi: perennial.AsgiApp, pid: int) -> None:
    """The load of the worker process `pid` over the last hour holds its snapshots: each has the seats of its facts."""
    health = await app.ops.health()
    assert isinstance(health, perennial.Found), health
    [facts] = [item for item in health.value.workers if isinstance(item, perennial.WorkerFacts) and item.pid == pid]
    listed = [json_object(item) for item in json_list((await get_json(asgi, '/api/workers'))['workers'])]
    [number] = [item['worker_id'] for item in listed if json_object(item['snapshot'])['pid'] == pid]
    load = await get_json(asgi, f'/api/workers/{number}/history', query=b'window=HOUR')
    seats = [json_object(point)['seats'] for point in json_list(load['points'])]
    # guarantee: O17
    assert seats and seats == [facts.seats_total] * len(seats), (load, facts)


def web_state_name(state: perennial.WorkflowRunState) -> str:
    match state:
        case perennial.WorkflowRunOpen(code=code) | perennial.WorkflowRunQuarantined(code=code):
            return code.value
        case perennial.WorkflowRunQuarantinedWhilePaused():
            return 'QUARANTINED_WHILE_PAUSED'
        case perennial.WorkflowRunPaused():
            return 'PAUSED'
        case perennial.RunEnded(end=end):
            return end.value


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_04_published_values_read_with_no_worker_through_app_sql_and_the_task_route(
    scenario: Scenario,
) -> None:
    prog = program(Mode.SHARED_ASYNC)
    url = scenario.url
    worker = scenario.workers.start(PRICE_WATCH_LOCATOR, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        started = await when_range_open(lambda: app.start(prog.price_watch, WatchIn(sku=SKU, oversize=False)))
        assert isinstance(started, perennial.Started), started
        run = started.run

        async def waits_ended(count: int) -> bool | None:
            return True if await ended_steps_of_kind(app, run, perennial.StepKind.WAIT_FOR_FIRST) >= count else None

        await wait_until(lambda: waits_ended(1), bound=STEP_BOUND, what='the wait for quote 1 ended')
        for number in range(2, QUOTE_COUNT + 1):
            ledger.open_gate(url, quote_gate(number))
            await wait_until(
                lambda number=number: waits_ended(number),
                bound=STEP_BOUND,
                what=f'the wait for quote {number} ended',
            )
        ledger.open_gate(url, PERSIST_GATE)
        end = await wait_for_end(app, run, bound=STEP_BOUND + timedelta(seconds=10))
        assert isinstance(end, perennial.Completed), end

        steps = await inv.steps(app, run)
        send_steps = [step for step in steps if step.kind is perennial.StepKind.SEND]
        assert len(send_steps) == 1, send_steps
        feed = prog.quote_feed.ref(inv.task_run_id_of_step(send_steps[0]))
        feed_end = await app.wait(feed, max_wait=timedelta(seconds=10))
        assert feed_end == perennial.Completed(QuotesDone(sku=SKU)), feed_end

        exit_code = worker.terminate()
        assert exit_code == 0, (exit_code, worker.log_tail())
        assert worker.leaked_children() == [], f'w1 left child processes: {worker.leaked_children()}'

        # All workers have stopped: app.published reads both the workflow and the task value.
        # guarantee: E07p
        assert await app.published(run, WATCH) == perennial.Published(2)
        # guarantee: E07p
        assert await app.published(feed, QUOTE) == perennial.Published(QUOTE_COUNT)

        with psycopg.connect(url, autocommit=True) as connection:
            workflow_rows = connection.execute(
                'SELECT vn.name, pv.publish_count, pv.step_seq '
                'FROM perennial.perennial_workflow_run_published_values pv '
                'JOIN perennial.perennial_value_names vn USING (value_name_id) '
                'WHERE pv.workflow_run_id = %s',
                (uuid_of(run),),
            ).fetchall()
            task_rows = connection.execute(
                'SELECT vn.name, pv.publish_count, octet_length(pv.value) '
                'FROM perennial.perennial_task_run_published_values pv '
                'JOIN perennial.perennial_value_names vn USING (value_name_id) '
                'WHERE pv.task_run_id = %s',
                (uuid_of(feed),),
            ).fetchall()
        assert len(workflow_rows) == 1 and workflow_rows[0][0] == 'dur04_watch' and workflow_rows[0][1] == 2, workflow_rows
        assert workflow_rows[0][2] > 0, workflow_rows
        assert len(task_rows) == 1 and task_rows[0][0] == 'dur04_quote' and task_rows[0][1] == QUOTE_COUNT, task_rows
        # guarantee: E07p
        assert task_rows[0][2] > 0, task_rows

        web = app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False)
        # guarantee: E07p
        assert await shown_values(web, f'/api/tasks/{uuid_of(feed)}') == [
            {'name': 'dur04_quote', 'publish_count': QUOTE_COUNT, 'value': {'kind': 'shown', 'json': str(QUOTE_COUNT)}}
        ]
        # guarantee: E07p
        assert await shown_values(web, f'/api/workflows/{uuid_of(run)}') == [
            {'name': 'dur04_watch', 'publish_count': 2, 'value': {'kind': 'shown', 'json': '2'}}
        ]


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_04_web_routes_read_live_graph_durable_task_and_quarantine_records(
    scenario: Scenario,
) -> None:
    prog = obs.program()
    url = scenario.url
    label = 'obs04-order-1'
    worker = scenario.workers.start(WEB_UI_LOCATOR, name='w1')
    async with open_app(prog.definitions, url) as app:
        await live_worker_id(app, worker.pid)
        web = app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False)
        await assert_worker_load(app, web, worker.pid)
        started = await when_range_open(lambda: app.start(prog.graph, obs.WorkIn(label=label)))
        assert isinstance(started, perennial.Started), started
        run = started.run

        # The graph view is readable while the run waits for its signal; its nodes and edges are the graph.
        async def graph_detail() -> JsonObject | None:
            detail = await get_json(web, f'/api/workflows/{uuid_of(run)}')
            graph = detail.get('graph')
            steps = detail.get('steps')
            if not isinstance(graph, list) or not isinstance(steps, list):
                return None
            return detail if any(isinstance(step, dict) and step.get('node_id') == 'approval' for step in steps) else None

        active = await wait_until(graph_detail, bound=STEP_BOUND, what='the graph detail while approval waits')
        graph_nodes = [json_object(node) for node in json_list(active['graph'])]  # SAFETY: json_list asserts the JSON array type
        by_node = {str(node['node_id']): node for node in graph_nodes}
        assert set(by_node) == {'approval', 'nap', 'child', 'finish'}, by_node
        assert [by_node[name]['kind'] for name in ('approval', 'nap', 'child', 'finish')] == [
            'SIGNAL_WAIT', 'SLEEP', 'CHILD_WORKFLOW', 'TASK'
        ], by_node
        assert by_node['nap']['depends_on'] == [{'from_step_seq': by_node['approval']['step_seq'], 'allow_failure': False}], by_node
        assert by_node['child']['depends_on'] == [{'from_step_seq': by_node['nap']['step_seq'], 'allow_failure': False}], by_node
        assert by_node['finish']['depends_on'] == [{'from_step_seq': by_node['child']['step_seq'], 'allow_failure': False}], by_node
        # guarantee: E03p
        assert active['graph'] is not None, active

        state = await app.state(run)
        assert isinstance(state, perennial.Found), state
        active_run = json_object(active['run'])
        # guarantee: O17
        assert active_run['state'] == web_state_name(state.value.state), (active_run, state.value)
        assert active_run['version'] == state.value.workflow_version, active_run
        assert active_run['workflow_name'] == state.value.workflow_name, active_run
        assert active_run['deadline'] is not None, active_run
        with psycopg.connect(url, autocommit=True) as connection:
            times = connection.execute(
                'SELECT deadline, due_at FROM perennial.perennial_workflow_runs WHERE id = %s', (uuid_of(run),)
            ).fetchone()
        assert times is not None, run
        shown = active_run['deadline']
        assert isinstance(shown, str), active_run
        # guarantee: E02p
        assert datetime.fromisoformat(shown.replace('Z', '+00:00')) == times[0], (shown, times)
        # The deadline counts from the time at which the first wake-up may run.
        # guarantee: E02p
        assert times[0] - times[1] == obs.WORKFLOW_DEADLINE, times
        assert set(json_list(active_run['allowed_commands'])) == {command.value for command in state.value.allowed_commands}, active_run

        sent = await app.signal(run, obs.Go(label=label), match_key=label)
        assert isinstance(sent, perennial.Signaled), sent

        async def child_detail() -> JsonObject | None:
            detail = await get_json(web, f'/api/workflows/{uuid_of(run)}')
            steps = [json_object(item) for item in json_list(detail['steps'])]
            child_steps = [step for step in steps if step['node_id'] == 'child']
            child_id = child_steps[0].get('child_workflow_run_id') if child_steps else None
            if not isinstance(child_id, str):
                return None
            child = await get_json(web, f'/api/workflows/{child_id}')
            return {'parent': detail, 'child': child, 'child_id': child_id}

        both = await wait_until(child_detail, bound=STEP_BOUND, what='the child durable run linked from its graph node')
        child_detail_json = json_object(both['child'])
        child_id = str(both['child_id'])
        child_run = json_object(child_detail_json['run'])
        # guarantee: E03p
        assert child_run['workflow_name'] == 'obs04_child', child_run
        # guarantee: E03p
        assert child_run['workflow_run_id'] == child_id, child_run
        parsed_child = perennial.WorkflowRunId.parse(child_id)
        assert isinstance(parsed_child, perennial.Ok), parsed_child

        end = await wait_for_end(app, run, bound=STEP_BOUND + timedelta(seconds=10))
        assert end == perennial.Completed(obs.WorkOut(label=label)), end
        # The child ended before its parent: its state is the same in two reads one after the other.
        ended_child = json_object((await get_json(web, f'/api/workflows/{child_id}'))['run'])
        child_state = await app.state(prog.child.ref(parsed_child.value))
        assert isinstance(child_state, perennial.Found), child_state
        # guarantee: O17
        assert ended_child['state'] == web_state_name(child_state.value.state), (ended_child, child_state.value)
        final = await get_json(web, f'/api/workflows/{uuid_of(run)}')
        final_run = json_object(final['run'])
        final_state = await app.state(run)
        assert isinstance(final_state, perennial.Found), final_state
        # guarantee: O17
        assert final_run['state'] == web_state_name(final_state.value.state), (final_run, final_state.value)
        # guarantee: O17
        assert final_run['end_kind'] == 'COMPLETED', final_run
        final_steps = [json_object(item) for item in json_list(final['steps'])]
        assert [step['node_id'] for step in final_steps] == ['approval', 'nap', 'child', 'finish'], final_steps
        app_steps = await inv.steps(app, run)
        # guarantee: O17
        assert len(final_steps) == len(app_steps), (final_steps, app_steps)
        final_by_node = {str(step['node_id']): step for step in final_steps}
        wait_seqs = [json_int(final_by_node[node]['step_seq']) for node in ('approval', 'nap')]
        with psycopg.connect(url, autocommit=True) as connection:
            due_rows = connection.execute(
                'SELECT step_seq, due_at FROM perennial.perennial_workflow_run_steps '
                'WHERE workflow_run_id = %s AND step_seq = ANY(%s::int[])',
                (uuid_of(run), wait_seqs),
            ).fetchall()
        due_by_seq = {int(seq): due for seq, due in due_rows}
        assert set(due_by_seq) == set(wait_seqs), due_by_seq
        for node in ('approval', 'nap'):
            due_text = final_by_node[node]['due_at']
            assert isinstance(due_text, str), final_by_node[node]
            # guarantee: E03p
            assert datetime.fromisoformat(due_text.replace('Z', '+00:00')) == due_by_seq[json_int(final_by_node[node]['step_seq'])], (
                node, due_text, due_by_seq
            )

        # Task list, task detail and workflow list read the same records as app.state and app.steps.
        finish_step = final_steps[-1]
        task_id = finish_step.get('task_run_id')
        assert isinstance(task_id, str), finish_step
        task_detail = await get_json(web, f'/api/tasks/{task_id}')
        task_run = json_object(task_detail['run'])
        # guarantee: O17
        assert task_run['task_run_id'] == task_id and task_run['task_name'] == 'obs04_step', task_run
        attempts = [json_object(item) for item in json_list(task_detail['attempts'])]
        # guarantee: O17
        assert len(attempts) == 1 and attempts[0]['status'] == {'kind': 'final', 'outcome': 'COMPLETED'}, attempts
        listed_tasks = await get_json(web, '/api/tasks', query=b'task_name=obs04_step')
        listed_task_ids = [json_object(entry)['task_run_id'] for entry in json_list(listed_tasks['entries'])]
        # guarantee: O17
        assert task_id in listed_task_ids, listed_task_ids
        listed_flows = await get_json(web, '/api/workflows', query=b'workflow_name=obs04_graph')
        listed_flow_ids = [json_object(entry)['workflow_run_id'] for entry in json_list(listed_flows['entries'])]
        # guarantee: O17
        assert run.id.to_text() in listed_flow_ids, listed_flow_ids

        # A quarantined run appears on /api/quarantines with the reason and detail of app.state.
        bad_started = await when_range_open(lambda: app.start(prog.bad, obs.WorkIn(label='obs04-bad')))
        assert isinstance(bad_started, perennial.Started), bad_started
        bad_run = bad_started.run

        async def quarantined_detail() -> JsonObject | None:
            page = await get_json(web, '/api/quarantines')
            entries = [json_object(item) for item in json_list(page['entries'])]
            found = [entry for entry in entries if entry['workflow_run_id'] == bad_run.id.to_text()]
            return found[0] if found else None

        held = await wait_until(quarantined_detail, bound=STEP_BOUND, what='the quarantined run on /api/quarantines')
        bad_state = await app.state(bad_run)
        assert isinstance(bad_state, perennial.Found) and isinstance(bad_state.value.state, perennial.WorkflowRunQuarantined), bad_state
        # guarantee: O17
        assert held['reason'] == bad_state.value.state.quarantine.reason.value, held
        cancelled = await app.cancel(bad_run, running_steps=perennial.RunningSteps.STOP_RUNNING_STEPS, reason='obs04 end')
        assert isinstance(cancelled, perennial.Applied), cancelled
        bad_end = await wait_for_end(app, bad_run, bound=STEP_BOUND)
        assert isinstance(bad_end, perennial.NotCompleted), bad_end
        after = await get_json(web, '/api/quarantines')
        after_ids = [json_object(entry)['workflow_run_id'] for entry in json_list(after['entries'])]
        # guarantee: O17
        assert bad_run.id.to_text() not in after_ids, after_ids


@pytest.mark.e2e
@pytest.mark.asyncio
async def test_obs_04_the_task_route_names_the_last_stored_chunk_of_a_cut_output(scenario: Scenario) -> None:
    prog = obs.program()
    worker = scenario.workers.start(WEB_UI_LOCATOR, name='w1')
    async with open_app(prog.definitions, scenario.url) as app:
        await live_worker_id(app, worker.pid)
        web = app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False)
        outputs: JsonObject = {}
        for task in (prog.step, prog.cut_output):
            sent = await when_range_open(lambda: app.send(task, obs.WorkIn(label='obs04-cut')))
            assert isinstance(sent, perennial.Sent), sent
            # The body goes on after the cut: the run completes.
            end = await wait_for_end(app, sent.run, bound=STEP_BOUND)
            assert end == perennial.Completed(obs.WorkOut(label='obs04-cut')), end
            detail = await get_json(web, f'/api/tasks/{uuid_of(sent.run)}')
            outputs[str(json_object(detail['run'])['task_name'])] = detail['output']
        # guarantee: O17
        assert outputs == {
            'obs04_step': {'kind': 'stored', 'cuts': []},
            'obs04_cut_output': {'kind': 'stored', 'cuts': [{'attempt': 1, 'last_chunk': obs.CUT_CHUNKS_STORED}]},
        }, outputs
