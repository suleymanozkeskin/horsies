# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The operator web app (`app.ops.web_ui`) served through its ASGI interface: reads, commands, and schema states."""

from __future__ import annotations

from collections.abc import MutableMapping
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import psycopg
import pytest

import perennial
from tests.json_support import JsonObject, JsonValue, json_list, json_object, json_text, parse_json
from tests.task_support import WEEK, shared_task

INTENT = [(b'x-perennial-intent', b'action')]
"""Every command carries this header; a request without it is refused before any command runs."""

PAUSE_BODY = b'{"reason":"operator"}'
CANCEL_WORKFLOW_BODY = b'{"reason":"operator","running_steps":"LET_RUNNING_STEPS_FINISH"}'
CANCEL_TASK_BODY = b'{"reason":"operator","scope":"ONLY_IF_NOT_RUNNING"}'


class Failed(perennial.Error, code='WEB_FAILED'):
    why: str


@dataclass(frozen=True)
class Num:
    n: int


@shared_task('web_double', retention=WEEK)
async def _double(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int]:
    _ = attempt
    return perennial.Ok(value.n * 2)


@shared_task('web_fails', retention=WEEK)
async def _fails(attempt: perennial.AsyncAttempt, value: Num) -> perennial.TaskResult[int, Failed]:
    _ = attempt
    return perennial.Err(Failed(why=f'no {value.n}'))


@perennial.graph(
    'web_graph',
    version=1,
    execution=perennial.Execution.SHARED,
    deadline=perennial.RunDeadline.after(timedelta(minutes=30)),
    retention=perennial.Retention.days(7),
    check_inputs=(Num(n=1),),
)
def _graph(g: perennial.GraphBuilder, data: Num) -> perennial.GraphEnd[int]:
    only = g.task('only', _double, data)
    return g.end(output=only, completes_when=perennial.AllOf(only))


DEFS = perennial.Definitions(tasks=(_double, _fails), workflows=(_graph,))


class Web:
    """One ASGI app of `ops.web_ui` and the calls on it."""

    def __init__(self, asgi: perennial.AsgiApp) -> None:
        self._asgi = asgi

    async def call(
        self,
        method: str,
        path: str,
        *,
        body: bytes = b'',
        query: str = '',
        headers: list[tuple[bytes, bytes]] | None = None,
        root: str = '',
    ) -> tuple[int, JsonValue]:
        status = 0
        chunks: list[bytes] = []
        sent = False

        async def receive() -> dict[str, Any]:  # SAFETY: the ASGI protocol types the message and the scope as dicts of any value
            nonlocal sent
            first, sent = not sent, True
            return {'type': 'http.request', 'body': body if first else b'', 'more_body': False}

        async def send(message: MutableMapping[str, Any]) -> None:  # SAFETY: the ASGI protocol types the message and the scope as dicts of any value
            nonlocal status
            if message['type'] == 'http.response.start':
                status = int(message['status'])
            elif message['type'] == 'http.response.body':
                chunks.append(bytes(message.get('body', b'')))

        scope = {
            'type': 'http',
            'method': method,
            'path': root + path,
            'raw_path': (root + path).encode('ascii'),
            'query_string': query.encode('ascii'),
            'headers': [(b'host', b'localhost'), (b'content-type', b'application/json'), *(headers or [])],
            'root_path': root,
        }
        await self._asgi(scope, receive, send)
        raw = b''.join(chunks)
        return status, parse_json(raw.decode('utf-8')) if raw else None

    async def get(
        self,
        path: str,
        *,
        query: str = '',
        headers: list[tuple[bytes, bytes]] | None = None,
        root: str = '',
    ) -> tuple[int, JsonValue]:
        return await self.call('GET', path, query=query, headers=headers, root=root)

    async def get_object(
        self,
        path: str,
        *,
        query: str = '',
        headers: list[tuple[bytes, bytes]] | None = None,
        root: str = '',
    ) -> tuple[int, JsonObject]:
        status, body = await self.get(path, query=query, headers=headers, root=root)
        return status, json_object(body)

    async def command(self, path: str, body: bytes) -> tuple[int, JsonObject]:
        status, answer = await self.call('POST', path, body=body, headers=INTENT)
        return status, json_object(answer)


async def _web(
    db_url: str,
    *,
    allow_commands: bool,
    give_up_after: timedelta | None = None,
) -> tuple[perennial.AsyncPerennial, Web]:
    created = perennial.AsyncPerennial.create(DEFS, database=perennial.Database(url=db_url), give_up_after=give_up_after)
    assert isinstance(created, perennial.Ok), created
    return created.value, Web(created.value.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=allow_commands))


async def _open(db_url: str) -> perennial.TestRuntime:
    created = await perennial.TestRuntime.create(DEFS, url=db_url)
    assert isinstance(created, perennial.Ok), created
    return created.value


async def _idle(rt: perennial.TestRuntime) -> None:
    assert isinstance(await rt.run_until_idle(max_items=500), perennial.Ok)


def _ids(db_url: str, table: str) -> list[str]:
    with psycopg.connect(db_url) as connection:
        rows = connection.execute(f'SELECT id FROM perennial.{table} ORDER BY id').fetchall()  # pyright: ignore[reportArgumentType, reportCallIssue]  # SAFETY: psycopg types the query as a literal string; the query here is built by the test (a constant or a formatted text)
    return [str(row[0]) for row in rows]


# --- the state of the schema


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_database_with_no_schema_reports_it_absent_refuses_reads_and_commands_and_creates_nothing(
    db_url: str,
) -> None:
    app, web = await _web(db_url, allow_commands=True)
    async with app:
        meta_status, meta = await web.get_object('/api/meta')
        read_status, read = await web.get_object('/api/tasks')
        command_status, command = await web.command(
            '/api/workflows/01a28860-8888-70d4-974a-0493dde7e410/commands/pause', PAUSE_BODY
        )
    assert meta_status == 200 and meta['schema'] == {'state': 'ABSENT', 'version': None, 'expected_version': 2}, meta
    assert (meta['actions'], meta['actions_disabled_reason']) == ('DISABLED', 'SCHEMA_INCOMPATIBLE'), meta
    for status, answer in ((read_status, read), (command_status, command)):
        assert status == 409 and answer['code'] == 'DATABASE_SCHEMA_OBJECT_MISSING', answer
    with psycopg.connect(db_url) as connection:
        schemas = connection.execute("SELECT count(*) FROM pg_namespace WHERE nspname = 'perennial'").fetchall()
    assert schemas == [(0,)]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_tables_of_the_0x_layout_do_not_make_a_schema_the_web_app_reports_it_absent_and_leaves_them(
    db_url: str,
) -> None:
    with psycopg.connect(db_url, autocommit=True) as connection:
        connection.execute('CREATE TABLE public.perennial_schema_version (version integer)')
        connection.execute('INSERT INTO public.perennial_schema_version VALUES (61)')
        connection.execute('CREATE TABLE public.perennial_tasks (id uuid)')
    app, web = await _web(db_url, allow_commands=True)
    async with app:
        _, meta = await web.get_object('/api/meta')
        status, refusal = await web.command('/api/tasks/01a28860-ba97-7cf8-bc9c-dbad441ed778/cancel', CANCEL_TASK_BODY)
    schema = json_object(meta['schema'])
    assert schema['state'] == 'ABSENT' and meta['actions'] == 'DISABLED', meta
    assert status == 409 and refusal['code'] == 'DATABASE_SCHEMA_OBJECT_MISSING', refusal
    with psycopg.connect(db_url) as connection:
        assert connection.execute('SELECT version FROM public.perennial_schema_version').fetchall() == [(61,)]
        assert connection.execute('SELECT count(*) FROM public.perennial_tasks').fetchall() == [(0,)]


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_matching_schema_reports_its_version_enables_commands_and_a_read_only_app_disables_them(
    db_url: str,
) -> None:
    async with await _open(db_url):
        enabled_app, enabled = await _web(db_url, allow_commands=True)
        read_only_app, read_only = await _web(db_url, allow_commands=False)
        async with enabled_app, read_only_app:
            _, meta = await enabled.get_object('/api/meta')
            _, meta_read_only = await read_only.get_object('/api/meta')
            denied_status, denied = await read_only.command('/api/queues/default/pause', PAUSE_BODY)
            read_status, _ = await read_only.get_object('/api/tasks')
    assert meta['schema'] == {'state': 'MATCH', 'version': 2, 'expected_version': 2}, meta
    assert (meta['actions'], meta['actions_disabled_reason'], meta['can_act']) == ('ENABLED', None, True), meta
    commands = json_list(meta['commands'])
    assert 'task_cancel' in commands and 'workflow_pause' in commands, meta
    assert (meta_read_only['actions'], meta_read_only['actions_disabled_reason']) == ('DISABLED', 'DEPLOYMENT_SWITCH')
    assert meta_read_only['commands'] == [] and meta_read_only['can_act'] is False
    assert denied_status == 403 and denied['code'] == 'NOT_AUTHORIZED', denied
    assert read_status == 200


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_later_migration_that_stays_compatible_is_a_match_and_a_later_one_that_is_not_refuses_reads_and_commands(
    db_url: str,
) -> None:
    insert = (
        'INSERT INTO perennial.perennial_migrations (version, description, installed_on, checksum, execution_time, '
        "min_compatible_version) SELECT max(version) + 1, 'later', now(), '\\x01'::bytea, 1, max(version) "
        'FROM perennial.perennial_migrations'
    )
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_double, Num(1))
        assert isinstance(sent, perennial.Sent), sent
        app, web = await _web(db_url, allow_commands=True)
        async with app:
            with psycopg.connect(db_url, autocommit=True) as connection:
                connection.execute(insert)
            _, compatible = await web.get_object('/api/meta')
            compatible_cancel, _ = await web.command(f'/api/tasks/{_ids(db_url, "perennial_task_runs")[0]}/cancel', CANCEL_TASK_BODY)
            with psycopg.connect(db_url, autocommit=True) as connection:
                connection.execute("UPDATE perennial.perennial_migrations SET min_compatible_version = version WHERE description = 'later'")
        later_app, later_web = await _web(db_url, allow_commands=True)  # a new handle reads the schema again
        async with later_app:
            _, newer = await later_web.get_object('/api/meta')
            read_status, read = await later_web.get_object('/api/tasks')
            command_status, command = await later_web.command('/api/queues/default/pause', PAUSE_BODY)
    assert json_object(compatible['schema'])['state'] == 'MATCH' and compatible['actions'] == 'ENABLED', compatible
    assert compatible_cancel == 200
    assert newer['schema'] == {'state': 'NEWER', 'version': 3, 'expected_version': 2}, newer
    assert (newer['actions'], newer['actions_disabled_reason']) == ('DISABLED', 'SCHEMA_INCOMPATIBLE'), newer
    for status, answer in ((read_status, read), (command_status, command)):
        assert status == 409 and answer['code'] == 'DATABASE_SCHEMA_NEWER_THAN_CLIENT', answer


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_database_of_another_client_family_is_refused_for_every_route_with_the_family_code(db_url: str) -> None:
    async with await _open(db_url):
        with psycopg.connect(db_url, autocommit=True) as connection:
            connection.execute("UPDATE perennial.perennial_client_family SET family = 'RUST'")
        app, web = await _web(db_url, allow_commands=True)
        async with app:
            answers = [
                await web.get_object('/api/meta'),
                await web.get_object('/api/tasks'),
                await web.command('/api/queues/default/pause', PAUSE_BODY),
            ]
    assert [status for status, _ in answers] == [409, 409, 409], answers
    assert all(answer['code'] == 'DATABASE_OF_OTHER_CLIENT_FAMILY' for _, answer in answers), answers


# --- reads


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_task_list_pages_by_size_and_filters_by_name_and_refuses_a_parameter_it_does_not_know(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        for n in range(3):
            assert isinstance(await rt.app.send(_double, Num(n)), perennial.Sent)
        assert isinstance(await rt.app.send(_fails, Num(9)), perennial.Sent)
        await _idle(rt)
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            _, page = await web.get_object('/api/tasks', query='size=2')
            _, rest = await web.get_object('/api/tasks', query=f'size=10&after={page["next_cursor"]}')
            _, named = await web.get_object('/api/tasks', query='task_name=web_fails')
            unknown_status, unknown = await web.get_object('/api/tasks', query='limit=1')
    page_entries = [json_object(e) for e in json_list(page['entries'])]
    rest_entries = [json_object(e) for e in json_list(rest['entries'])]
    named_entries = [json_object(e) for e in json_list(named['entries'])]
    assert len(page_entries) == 2 and page['has_more'] is True and page['next_cursor'], page
    assert len(rest_entries) == 2 and rest['has_more'] is False, rest
    ids = [e['task_run_id'] for e in page_entries + rest_entries]
    assert len(set(ids)) == 4, 'the second page repeats no row of the first'
    assert [e['task_name'] for e in named_entries] == ['web_fails'] and named_entries[0]['state'] == 'ENDED'
    assert unknown_status == 400 and unknown['code'] == 'INVALID_INPUT' and 'size' in json_text(unknown['detail']), unknown


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_task_detail_of_a_failed_task_names_its_queue_end_and_attempt_and_a_workflow_detail_its_state(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        failed = await rt.app.send(_fails, Num(1))
        started = await rt.app.start(_graph, Num(2))
        assert isinstance(failed, perennial.Sent) and isinstance(started, perennial.Started)
        await _idle(rt)
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            task_entries = [json_object(e) for e in json_list((await web.get_object('/api/tasks'))[1]['entries'])]
            task_id = next(e['task_run_id'] for e in task_entries if e['task_name'] == 'web_fails')
            _, task = await web.get_object(f'/api/tasks/{task_id}')
            _, workflows = await web.get_object('/api/workflows')
            workflow_id = json_object(json_list(workflows['entries'])[0])['workflow_run_id']
            _, workflow = await web.get_object(f'/api/workflows/{workflow_id}')
            absent_status, absent = await web.get_object('/api/tasks/01a28860-ba97-7cf8-bc9c-dbad441ed778')
            malformed_status, malformed = await web.get_object('/api/tasks/not-an-id')
    task_run = json_object(task['run'])
    lifecycle = json_object(task_run['lifecycle'])
    workflow_run = json_object(workflow['run'])
    assert task_run['task_name'] == 'web_fails' and task_run['queue_name'] == 'default', task_run
    assert lifecycle['kind'] == 'ended' and lifecycle['outcome'] == 'FAILED', task_run
    assert workflow_run['workflow_name'] == 'web_graph' and workflow_run['state'] == 'COMPLETED', workflow_run
    assert workflow_run['form'] == 'GRAPH' and workflow_run['allowed_commands'] == [], workflow_run
    assert absent_status == 404 and json_text(absent['code']).startswith('RUN_NOT_FOUND'), absent
    assert malformed_status == 400 and malformed['code'] == 'INVALID_INPUT', malformed


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_empty_lists_of_schedules_queues_and_quarantines_answer_with_their_shapes_and_routes_work_under_a_mount(
    db_url: str,
) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            schedules = await web.get('/api/schedules')
            queues = await web.get('/api/queues')
            quarantines = await web.get('/api/quarantines')
            mounted_status, mounted = await web.get_object('/api/meta', root='/monitoring')
            health_status, health = await web.get_object('/api/health')
    assert schedules == (200, {'entries': [], 'next_cursor': None, 'has_more': False})
    assert queues == (200, []) and quarantines == (200, {'entries': [], 'next_cursor': None, 'has_more': False})
    assert mounted_status == 200 and mounted['base_path'] == '/monitoring', mounted
    assert health_status == 200 and {json_text(json_object(c)['name']) for c in json_list(health['checks'])} >= {'SCHEMA', 'TASK_BODY_MISSING'}


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_health_route_answers_503_with_its_checks_when_one_fails(db_url: str) -> None:
    """A run waits and no worker serves it, so the check `UNSERVED_ROUTES` fails."""
    async with await _open(db_url) as rt:
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            before_status, _ = await web.get_object('/api/health')
            sent = await rt.app.send(_double, Num(1))
            status, health = await web.get_object('/api/health')
    assert isinstance(sent, perennial.Sent), sent
    checks = [json_object(check) for check in json_list(health['checks'])]
    assert (before_status, status) == (200, 503), health
    assert [check['name'] for check in checks if check['status'] == 'FAILING'] == ['UNSERVED_ROUTES'], health


# --- commands


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_command_without_the_intent_header_is_refused_and_changes_nothing(db_url: str) -> None:
    async with await _open(db_url) as rt:
        sent = await rt.app.send(_double, Num(1))
        assert isinstance(sent, perennial.Sent), sent
        app, web = await _web(db_url, allow_commands=True)
        async with app:
            task_id = _ids(db_url, 'perennial_task_runs')[0]
            status, answer = await web.call('POST', f'/api/tasks/{task_id}/cancel', body=CANCEL_TASK_BODY)
            state = await rt.app.state(sent.run)
    assert status == 403 and json_object(answer)['code'] == 'INTENT_HEADER_MISSING', answer
    assert isinstance(state, perennial.Found) and isinstance(state.value.state, perennial.TaskRunOpen), state


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_task_cancel_ends_a_waiting_task_as_cancelled_and_is_a_conflict_for_an_ended_task(db_url: str) -> None:
    async with await _open(db_url) as rt:
        failed = await rt.app.send(_fails, Num(1))
        assert isinstance(failed, perennial.Sent), failed
        await _idle(rt)
        waiting = await rt.app.send(_double, Num(2))
        assert isinstance(waiting, perennial.Sent), waiting
        app, web = await _web(db_url, allow_commands=True)
        async with app:
            task_entries = [json_object(e) for e in json_list((await web.get_object('/api/tasks', query='size=10'))[1]['entries'])]
            by_name = {json_text(e['task_name']): json_text(e['task_run_id']) for e in task_entries}
            cancelled_status, cancelled = await web.command(f'/api/tasks/{by_name["web_double"]}/cancel', CANCEL_TASK_BODY)
            again_status, again = await web.command(f'/api/tasks/{by_name["web_double"]}/cancel', CANCEL_TASK_BODY)
            ended_status, ended = await web.command(f'/api/tasks/{by_name["web_fails"]}/cancel', CANCEL_TASK_BODY)
            bad_status, bad = await web.command(f'/api/tasks/{by_name["web_fails"]}/cancel', b'{"reason":"no scope"}')
        end = await rt.app.wait(waiting.run, max_wait=timedelta(seconds=5))
    assert cancelled_status == 200 and cancelled['outcome'] == 'APPLIED', cancelled
    assert again_status == 409 and again['code'] == 'RUN_ALREADY_ENDED', again
    assert ended_status == 409 and ended['code'] == 'RUN_ALREADY_ENDED', ended
    assert bad_status == 400 and bad['code'] == 'INVALID_INPUT' and 'scope' in json_text(bad['detail']), bad
    assert isinstance(end, perennial.NotCompleted) and isinstance(end.reason, perennial.Cancelled), end


@pytest.mark.integration
@pytest.mark.asyncio
async def test_workflow_pause_resume_and_cancel_apply_to_a_live_run_and_conflict_for_a_run_in_the_wrong_state(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        done = await rt.app.start(_graph, Num(1))
        assert isinstance(done, perennial.Started), done
        await _idle(rt)
        live = await rt.app.start(_graph, Num(2))
        assert isinstance(live, perennial.Started), live
        app, web = await _web(db_url, allow_commands=True)
        async with app:
            listing = [json_object(e) for e in json_list((await web.get_object('/api/workflows', query='size=10'))[1]['entries'])]
            state_of = {json_text(e['workflow_run_id']): json_text(e['state']) for e in listing}
            done_id = next(i for i, s in state_of.items() if s == 'COMPLETED')
            live_id = next(i for i, s in state_of.items() if s != 'COMPLETED')
            base = '/api/workflows/{}/commands/{}'
            on_done = [
                await web.command(base.format(done_id, 'pause'), PAUSE_BODY),
                await web.command(base.format(done_id, 'resume'), PAUSE_BODY),
                await web.command(base.format(done_id, 'cancel'), CANCEL_WORKFLOW_BODY),
            ]
            paused = await web.command(base.format(live_id, 'pause'), PAUSE_BODY)
            resumed = await web.command(base.format(live_id, 'resume'), PAUSE_BODY)
            resume_again = await web.command(base.format(live_id, 'resume'), PAUSE_BODY)
            cancelled = await web.command(base.format(live_id, 'cancel'), CANCEL_WORKFLOW_BODY)
            after_cancel = await web.command(base.format(live_id, 'pause'), PAUSE_BODY)
            missing_field = await web.command(base.format(live_id, 'cancel'), PAUSE_BODY)
        await _idle(rt)
        end = await rt.app.wait(live.run, max_wait=timedelta(seconds=5))
    assert [(s, a['code']) for s, a in on_done] == [(409, 'RUN_ALREADY_ENDED')] * 3, on_done
    assert [s for s, _ in (paused, resumed, cancelled)] == [200, 200, 200]
    assert all(a['outcome'] == 'APPLIED' for _, a in (paused, resumed, cancelled))
    assert resume_again[0] == 200 and resume_again[1]['outcome'] == 'ALREADY_IN_TARGET_STATE', resume_again
    assert after_cancel[0] == 409 and after_cancel[1]['code'] == 'COMMAND_NOT_ALLOWED_IN_STATE', after_cancel
    assert missing_field[0] == 400 and 'running_steps' in json_text(missing_field[1]['detail']), missing_field
    assert isinstance(end, perennial.NotCompleted), end


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_meta_route_reports_the_version_of_the_installed_package(db_url: str) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            _, meta = await web.get_object('/api/meta')
    assert meta['perennial_version'] == perennial.__version__, meta


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_event_stream_answers_the_current_position_and_then_the_events_after_it_without_user_values(
    db_url: str,
) -> None:
    async with await _open(db_url) as rt:
        app, _ = await _web(db_url, allow_commands=False)
        asgi = app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=['localhost']), allow_commands=False)
        async with app:

            async def stream(query: str) -> str:
                status = 0
                chunks: list[bytes] = []
                done = False

                async def receive() -> dict[str, Any]:  # SAFETY: the ASGI protocol types the message and the scope as dicts of any value
                    nonlocal done
                    first, done = not done, True
                    return {'type': 'http.request', 'body': b'', 'more_body': False} if first else {'type': 'http.disconnect'}

                async def send(message: MutableMapping[str, Any]) -> None:  # SAFETY: the ASGI protocol types the message and the scope as dicts of any value
                    nonlocal status
                    if message['type'] == 'http.response.start':
                        status = int(message['status'])
                    elif message['type'] == 'http.response.body':
                        chunks.append(bytes(message.get('body', b'')))

                scope = {
                    'type': 'http', 'method': 'GET', 'path': '/api/events', 'raw_path': b'/api/events',
                    'query_string': query.encode('ascii'), 'headers': [(b'host', b'localhost')], 'root_path': '',
                }
                await asgi(scope, receive, send)  # pyright: ignore[reportArgumentType]  # SAFETY: the ASGI protocol types the message and the scope as dicts of any value
                assert status == 200, status
                return b''.join(chunks).decode('utf-8')

            start = await stream('')
            position = start.split('id: ')[1].split('\n')[0]
            sent = await rt.app.send(_double, Num(41))
            assert isinstance(sent, perennial.Sent), sent
            await _idle(rt)
            later = await stream(f'after={position}')
    assert 'event: position' in start and f'"position":"{position}"' in start, start
    assert 'event: group' in later and '"kind":"TASK_RUN_SENT"' in later and '"kind":"TASK_RUN_ENDED"' in later, later
    frames = [json_object(parse_json(line.removeprefix('data: '))) for line in later.split('\n') if line.startswith('data: ')]
    event_keys = {key for frame in frames for event in json_list(frame['events']) for key in json_object(event)}
    assert event_keys == {'kind', 'subject', 'other', 'code', 'detail', 'number', 'at'}, event_keys
    assert 'user_value' not in later and '"41"' not in later, 'the stream carries ids, codes and positions, never a user value'

# Public names of the shared web route helpers: other test modules import these.
open_runtime = _open
web_app = _web
