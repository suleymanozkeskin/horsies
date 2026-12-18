# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportArgumentType=false, reportPrivateUsage=false
"""The operator web app as an ASGI app on a database with the schema: what `/api/meta` reports, the page for a client
route and its base tag, and how the adapter reads the path of a request."""

from __future__ import annotations

import json
import re
from typing import Any

import pytest

import horsies
import horsies._core as _core
from tests.integration.test_web_ui_routes import _open, _web


async def _asgi_get(
    asgi: Any, path: str, *, root_path: str = '', raw_path: bytes | None = None, query: bytes = b''
) -> tuple[int, dict[str, str], bytes]:
    status = 0
    headers: dict[str, str] = {}
    chunks: list[bytes] = []
    sent = False

    async def receive() -> dict[str, Any]:
        nonlocal sent
        first, sent = not sent, True
        return {'type': 'http.request', 'body': b'', 'more_body': False} if first else {'type': 'http.disconnect'}

    async def send(message: dict[str, Any]) -> None:
        nonlocal status
        if message['type'] == 'http.response.start':
            status = int(message['status'])
            headers.update({k.decode().lower(): v.decode() for k, v in message.get('headers', [])})
        elif message['type'] == 'http.response.body':
            chunks.append(bytes(message.get('body', b'')))

    scope: dict[str, Any] = {
        'type': 'http',
        'method': 'GET',
        'path': path,
        'query_string': query,
        'headers': [],
        'root_path': root_path,
    }
    if raw_path is not None:
        scope['raw_path'] = raw_path
    await asgi(scope, receive, send)
    return status, headers, b''.join(chunks)


async def _meta(asgi: Any) -> dict[str, Any]:
    status, headers, body = await _asgi_get(asgi, '/api/meta')
    assert status == 200 and headers['content-type'].startswith('application/json'), (status, headers, body)
    return json.loads(body)


# --- /api/meta -----------------------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_meta_route_reports_the_mount_the_switch_the_schema_the_trace_link_and_the_commands(db_url: str) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=True)
        async with app:
            meta = await _meta(web._asgi)
    assert isinstance(meta['horsies_version'], str) and meta['horsies_version'] != ''
    assert meta['base_path'] == '/'
    assert meta['actions'] == 'ENABLED' and meta['can_act'] is True and meta['actions_disabled_reason'] is None
    assert meta['schema'] == {'state': 'MATCH', 'version': 1, 'expected_version': 1}
    assert meta['trace_link_template'] is None
    assert meta['commands'] == [
        'task_cancel',
        'workflow_pause',
        'workflow_resume',
        'workflow_cancel',
        'workflow_fail',
        'workflow_unblock',
        'workflow_move_to_version',
        'queue_pause',
        'queue_resume',
        'schedule_pause',
        'schedule_resume',
        'worker_drain',
    ]


@pytest.mark.xfail(
    strict=True,
    reason='/api/meta reports the version of the library (0.9.0): it reports the version of the core crate, 0.8.2 (core/src/web/handler.rs passes CORE_VERSION)',
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_meta_route_reports_the_version_of_the_library(db_url: str) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=True)
        async with app:
            meta = await _meta(web._asgi)
    assert meta['horsies_version'] == horsies.__version__


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_meta_route_of_a_view_only_app_reports_the_commands_as_disabled_and_no_right_to_act(db_url: str) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            meta = await _meta(web._asgi)
    assert meta['actions'] == 'DISABLED' and meta['can_act'] is False
    assert meta['actions_disabled_reason'] == 'DEPLOYMENT_SWITCH'


def _request(path: str, grant: Any, *, base_path: str = '') -> Any:
    return _core.WebRequest(
        method='GET',
        path=path,
        raw_query=None,
        intent_header=None,
        content_type=None,
        body=b'',
        base_path=base_path,
        grant=grant,
    )


@pytest.mark.asyncio
async def test_the_meta_route_answers_403_not_authorized_when_the_view_is_refused_and_asks_no_database() -> None:
    created = horsies.AsyncHorsies.create(
        horsies.Definitions(), database=horsies.Database(url='postgresql://u@127.0.0.1:1/never_reached')
    )
    assert isinstance(created, horsies.Ok), created
    web: Any = created.value.ops.web_ui(allow_commands=True)
    refused = await web._handler.handle_async(
        _request('/api/meta', _core.AccessGrant(view='REFUSED', act='NOT_ASKED'))
    )
    assert refused.status == 403
    assert json.loads(refused.body) == {'code': 'NOT_AUTHORIZED', 'detail': 'Not authorized.'}


# --- the page of a client route ------------------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('path', 'query'),
    [('/', b''), ('/workflows/some-run-id', b''), ('/tasks/abc', b''), ('/workflows', b'run=abc')],
    ids=['root', 'deep_link', 'task_link', 'route_with_a_query'],
)
async def test_a_client_route_gets_the_page_with_the_base_tag_and_the_config(db_url: str, path: str, query: bytes) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            status, headers, body = await _asgi_get(web._asgi, path, query=query)
            _, _, mounted = await _asgi_get(web._asgi, path, root_path='/ops', query=query)
    assert status == 200 and headers['content-type'] == 'text/html; charset=utf-8'
    page = body.decode()
    assert '<base href="/">' in page
    assert 'window.__HORSIES_UI__ = {"basePath": "/", "apiBase": "/api"}' in page
    assert '<base href="/ops/">' in mounted.decode()
    assert 'window.__HORSIES_UI__ = {"basePath": "/ops", "apiBase": "/ops/api"}' in mounted.decode()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_config_is_inside_head_and_the_base_tag_comes_with_it(db_url: str) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            _, _, body = await _asgi_get(web._asgi, '/')
    page = body.decode()
    assert page.index('window.__HORSIES_UI__') < page.index('</head>')
    assert page.index('<base href=') < page.index('</head>')


@pytest.mark.xfail(
    strict=True,
    reason='the base tag comes before every reference to an asset of the page: the built page names its script and style in head as ./assets/... and the base tag is written after them, so a deep link such as /workflows/some-run-id asks for /workflows/assets/...',
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_base_tag_comes_before_every_reference_to_an_asset(db_url: str) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            _, _, body = await _asgi_get(web._asgi, '/workflows/some-run-id')
    page = body.decode()
    references = [match.start() for match in re.finditer(r'(?:src|href)="\./assets/', page)]
    assert references, 'the built page references assets'
    assert page.index('<base href=') < min(references)


# --- how the adapter reads the path --------------------------------------------------------------------------------


@pytest.mark.xfail(
    strict=True,
    reason='the raw, percent-encoded path of the request reaches the core: the adapter reads scope["path"], the decoded path, so /api/tasks/a%2Fb is read as /api/tasks/a/b and answers ROUTE_NOT_FOUND',
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_percent_encoded_slash_stays_inside_one_path_segment(db_url: str) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            status, _, body = await _asgi_get(web._asgi, '/api/tasks/a/b', raw_path=b'/api/tasks/a%2Fb')
    assert status == 400, (status, body)
    assert json.loads(body)['code'] == 'INVALID_INPUT'


@pytest.mark.xfail(
    strict=True,
    reason='a path with a space reaches the core percent-encoded (/api/tasks/a%20b is routed and its id is refused): the adapter passes the decoded path and the core refuses the request text (the request is not valid: invalid uri character)',
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_path_with_a_space_is_routed_and_its_id_is_refused_as_no_run_id(db_url: str) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            with_raw, _, raw_body = await _asgi_get(web._asgi, '/api/tasks/a b', raw_path=b'/api/tasks/a%20b')
            without_raw, _, plain_body = await _asgi_get(web._asgi, '/api/tasks/a b')
    for status, body in [(with_raw, raw_body), (without_raw, plain_body)]:
        assert status == 400, (status, body)
        assert 'is not a run id' in json.loads(body)['detail'], body


@pytest.mark.xfail(
    strict=True,
    reason='a path that only starts like the mount is kept whole: /monapi/tasks with the mount /mon is cut to /api/tasks and answers the task list',
)
@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_path_that_only_starts_like_the_mount_is_not_cut(db_url: str) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            status, headers, body = await _asgi_get(web._asgi, '/monapi/tasks', root_path='/mon')
    assert status == 200 and headers['content-type'].startswith('text/html'), (status, body[:100])
