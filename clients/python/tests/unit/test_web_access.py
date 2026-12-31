"""Who reaches the web UI: each `WebAccess`, each level of a rule, and each refused mount. No database: the page needs none, and
a command that may run answers `INTENT_HEADER_MISSING` before it connects."""

from __future__ import annotations

import json
import types
from collections.abc import MutableMapping
from typing import Any

import pytest

import perennial
import perennial._core as _core
from perennial import AccessRuleFailed, Err, Ok, WebAccess, WebAccessLevel, WebAccessRequest
from perennial.core import web as web_mod

COMMAND = '/api/queues/reports/pause'
LOCALHOST = (b'Host', b'localhost:8000')


def _app() -> perennial.AsyncPerennial:
    created = perennial.AsyncPerennial.create(
        perennial.Definitions(), database=perennial.Database(url='postgresql://u@127.0.0.1:1/never_reached')
    )
    assert isinstance(created, perennial.Ok), created
    return created.value


def _mount(access: WebAccess, *, allow_commands: bool = True) -> perennial.AsgiApp:
    return _app().ops.web_ui(access=access, allow_commands=allow_commands)


async def _call(web: perennial.AsgiApp, method: str, path: str, *headers: tuple[bytes, bytes]) -> tuple[int, str]:
    """The status and the code of the answer: no text for a 200, and `a page` for a refusal that a person reads."""
    sent: list[MutableMapping[str, Any]] = []  # SAFETY: the ASGI protocol types a message as a dict of any value

    async def receive() -> MutableMapping[str, Any]:  # SAFETY: the ASGI protocol types a message as a dict of any value
        return {'type': 'http.request', 'body': b'{}', 'more_body': False}

    async def send(message: MutableMapping[str, Any]) -> None:  # SAFETY: the ASGI protocol types a message as a dict of any value
        sent.append(message)

    await web({'type': 'http', 'method': method, 'path': path, 'headers': headers, 'root_path': ''}, receive, send)
    status = int(sent[0]['status'])
    if status == 200:
        return status, ''
    headers_sent = dict(sent[0]['headers'])
    if headers_sent[b'content-type'].startswith(b'text/html'):
        return status, 'a page'
    return status, str(json.loads(sent[1]['body'])['code'])


@pytest.mark.asyncio
async def test_an_open_mount_serves_its_hosts_and_refuses_another_host_and_none() -> None:
    web = _mount(WebAccess.open_to_every_caller(hosts=['localhost']))
    assert await _call(web, 'GET', '/', LOCALHOST) == (200, '')
    assert await _call(web, 'POST', COMMAND, LOCALHOST) == (403, 'INTENT_HEADER_MISSING')
    for foreign in ([(b'host', b'rebind.attacker.example:8000')], [LOCALHOST, (b'host', b'rebind.attacker.example')], []):
        for method, path, code in (('GET', '/', 'a page'), ('GET', '/api/tasks', 'HOST_NOT_SERVED'), ('POST', COMMAND, 'HOST_NOT_SERVED')):
            assert await _call(web, method, path, *foreign) == (421, code), (foreign, path)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('level', 'allow_commands', 'code'),
    [
        (WebAccessLevel.NO_ACCESS, True, 'NOT_AUTHORIZED'),
        (WebAccessLevel.VIEW, True, 'NOT_AUTHORIZED'),
        (WebAccessLevel.VIEW_AND_COMMAND, False, 'NOT_AUTHORIZED'),
        (WebAccessLevel.VIEW_AND_COMMAND, True, 'INTENT_HEADER_MISSING'),
    ],
)
async def test_a_command_runs_only_with_its_level_and_with_the_commands_on(
    level: WebAccessLevel, allow_commands: bool, code: str
) -> None:
    async def rule(_request: WebAccessRequest) -> Ok[WebAccessLevel]:
        return Ok(level)

    web = _mount(WebAccess.checked_by(rule), allow_commands=allow_commands)
    assert await _call(web, 'POST', COMMAND) == (403, code)


@pytest.mark.asyncio
async def test_a_rule_sees_each_read_and_command_and_not_the_page() -> None:
    asked: list[WebAccessRequest] = []

    async def rule(request: WebAccessRequest) -> Ok[WebAccessLevel]:
        asked.append(request)
        return Ok(WebAccessLevel.NO_ACCESS)

    web = _mount(WebAccess.checked_by(rule))
    assert await _call(web, 'GET', '/') == (200, '')
    assert asked == []
    assert await _call(web, 'GET', '/api/tasks', (b'Authorization', b'Bearer a')) == (403, 'NOT_AUTHORIZED')
    assert asked == [WebAccessRequest(method='GET', path='/api/tasks', headers={'authorization': 'Bearer a'})]


@pytest.mark.asyncio
async def test_a_rule_that_raises_gives_the_caller_nothing() -> None:
    async def fails(_request: WebAccessRequest) -> Ok[WebAccessLevel]:
        raise LookupError('the session store is down')

    with pytest.raises(LookupError, match='the session store is down'):
        await _call(_mount(WebAccess.checked_by(fails)), 'GET', '/api/tasks')


@pytest.mark.asyncio
@pytest.mark.parametrize('answer', [True, None, WebAccessLevel.VIEW, Ok(True), Err('down')])
async def test_a_rule_that_answers_another_value_gives_the_caller_nothing(answer: Any) -> None:  # SAFETY: an app with no type check can answer any value
    async def rule(_request: WebAccessRequest) -> Ok[WebAccessLevel]:
        return answer

    with pytest.raises(perennial.PerennialDefect, match='it answers Ok\\(WebAccessLevel\\) or Err'):
        await _call(_mount(WebAccess.checked_by(rule)), 'GET', '/api/tasks')


@pytest.mark.asyncio
async def test_a_rule_that_fails_answers_503_on_each_guarded_route_and_keeps_its_cause_from_the_caller() -> None:
    async def rule(_request: WebAccessRequest) -> Err[AccessRuleFailed]:
        return Err(AccessRuleFailed('the session store is down'))

    web = _mount(WebAccess.checked_by(rule))
    assert await _call(web, 'GET', '/') == (200, ''), 'the page asks no rule'
    for method, path in (('GET', '/api/meta'), ('GET', '/api/tasks'), ('GET', '/metrics'), ('POST', COMMAND)):
        assert await _call(web, method, path) == (503, 'ACCESS_RULE_FAILED'), path


def test_a_mount_with_no_access_or_with_another_value_is_refused_where_it_is_made() -> None:
    ops: Any = _app().ops  # SAFETY: an app with no type check can call the mount with any arguments
    with pytest.raises(TypeError, match='access'):
        ops.web_ui(allow_commands=False)
    with pytest.raises(perennial.PerennialDefect, match='access is True'):
        ops.web_ui(access=True, allow_commands=False)


@pytest.mark.parametrize(
    ('hosts', 'text'),
    [([], 'the list of hosts is empty'), (['localhost:8000'], 'is no host name'), (['*'], 'is no host name')],
)
def test_an_open_mount_with_no_host_or_with_a_text_that_is_none_is_refused_where_it_is_made(hosts: list[str], text: str) -> None:
    with pytest.raises(perennial.PerennialDefect, match=text):
        _mount(WebAccess.open_to_every_caller(hosts=hosts))


@pytest.mark.parametrize('rule', [None, 'VIEW', WebAccessLevel.VIEW])
def test_a_rule_that_cannot_be_called_is_refused_where_it_is_given(rule: Any) -> None:  # SAFETY: an app with no type check can give any value
    with pytest.raises(perennial.PerennialDefect, match='it is an async function'):
        WebAccess.checked_by(rule)


def test_a_text_is_no_list_of_hosts() -> None:
    with pytest.raises(perennial.PerennialDefect, match='is a list of names'):
        WebAccess.open_to_every_caller(hosts='localhost')


@pytest.mark.parametrize('url', ['http://[::1]/x.css', 'http://user@cdn.example/x.css', ' /x.css', 'http:\\\\cdn.example/x.css'])
def test_a_style_sheet_that_the_policy_of_the_page_cannot_allow_is_refused_where_the_mount_is_made(url: str) -> None:
    access = WebAccess.open_to_every_caller(hosts=['localhost'])
    with pytest.raises(perennial.PerennialDefect, match='the style sheet URL'):
        _app().ops.web_ui(access=access, allow_commands=False, style_sheet_url=url)


@pytest.mark.asyncio
async def test_the_answer_to_a_body_over_the_limit_has_the_headers_of_every_answer() -> None:
    web = _mount(WebAccess.open_to_every_caller(hosts=['localhost']))
    sent: list[MutableMapping[str, Any]] = []  # SAFETY: the ASGI protocol types a message as a dict of any value

    async def receive() -> MutableMapping[str, Any]:  # SAFETY: the ASGI protocol types a message as a dict of any value
        return {'type': 'http.request', 'body': b'x' * (1024 * 1024 + 1), 'more_body': False}

    async def send(message: MutableMapping[str, Any]) -> None:  # SAFETY: the ASGI protocol types a message as a dict of any value
        sent.append(message)

    await web({'type': 'http', 'method': 'POST', 'path': COMMAND, 'headers': (LOCALHOST,), 'root_path': ''}, receive, send)
    assert sent[0]['status'] == 413
    names = {name for name, _value in sent[0]['headers']}
    assert {b'content-security-policy', b'x-frame-options', b'x-content-type-options', b'referrer-policy', b'cache-control'} <= names


@pytest.mark.parametrize(
    ('raw', 'expected'),
    [
        ('PUBLIC', web_mod._RouteAccessNeed.PUBLIC),  # pyright: ignore[reportPrivateUsage]
        ('VIEW', web_mod._RouteAccessNeed.VIEW),  # pyright: ignore[reportPrivateUsage]
        ('VIEW_REPORT_ACT', web_mod._RouteAccessNeed.VIEW_REPORT_ACT),  # pyright: ignore[reportPrivateUsage]
        ('VIEW_AND_ACT', web_mod._RouteAccessNeed.VIEW_AND_ACT),  # pyright: ignore[reportPrivateUsage]
    ],
)
def test_route_access_need_maps_the_four_core_values(raw: str, expected: web_mod._RouteAccessNeed) -> None:  # pyright: ignore[reportPrivateUsage]
    assert web_mod._route_access_need(raw) is expected  # pyright: ignore[reportPrivateUsage]


def test_route_access_need_refuses_an_unknown_value() -> None:
    with pytest.raises(perennial.PerennialDefect, match='unknown route access need'):
        web_mod._route_access_need('ADMIN')  # pyright: ignore[reportPrivateUsage]


@pytest.mark.asyncio
async def test_asgi_web_ui_refuses_an_unknown_route_access_need() -> None:
    asked: list[WebAccessRequest] = []
    handled: list[str] = []

    class _FakeHandler:
        max_request_body_bytes = 8

        def route_access(self, method: str, path: str) -> types.SimpleNamespace:
            _ = (method, path)
            return types.SimpleNamespace(need='ADMIN')

        async def handle_async(self, req: _core.WebRequest) -> types.SimpleNamespace:
            _ = req
            handled.append('called')
            return types.SimpleNamespace(status=200, headers=[('content-type', 'text/plain')], body=b'ok')

    async def rule(request: WebAccessRequest) -> Ok[WebAccessLevel]:
        asked.append(request)
        return Ok(WebAccessLevel.VIEW_AND_COMMAND)

    ui = object.__new__(web_mod.AsgiWebUi)
    # SAFETY: `_FakeHandler` provides the `max_request_body_bytes`, `route_access`, and `handle_async` members that `_handle_http` calls
    ui._handler = _FakeHandler()  # type: ignore[assignment]
    # SAFETY: the test pins the private `_allow_commands` on an `AsgiWebUi` constructed without a core handler
    ui._allow_commands = True  # pyright: ignore[reportPrivateUsage]
    # SAFETY: the test pins the private `_access` on an `AsgiWebUi` constructed without a core handler
    ui._access = WebAccess.checked_by(rule)  # pyright: ignore[reportPrivateUsage]

    with pytest.raises(perennial.PerennialDefect, match='unknown route access need'):
        await _call(ui, 'POST', COMMAND)

    assert asked == []
    assert handled == []
