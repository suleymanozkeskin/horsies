"""ASGI 3.0 adapter over `perennial._core.WebHandler`."""
# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping, MutableMapping, Sequence
from enum import StrEnum
from typing import Any, Final, Literal, assert_never, cast
from urllib.parse import quote

import perennial._core as _core
from perennial._app import AccessRuleFailed, WebAccess, WebAccessLevel, WebAccessRequest, _CheckedByRule, _OpenToEveryCaller
from perennial._outcomes import Err, Ok
from perennial._reasons import PerennialDefect
from perennial._runs import TraceLink

_MOUNT: Final = 'ops.web_ui'

# SAFETY: an ASGI message is the `MutableMapping[str, Any]` of the ASGI spec, the type that FastAPI and Starlette give a
# mounted app (a narrower type does not mount, see tests/typing/test_driver_connections.py); each read narrows the value.
type _AsgiMessage = MutableMapping[str, Any]  # kein-slop: ignore[no-unsafe-dict-values] -- the ASGI spec types the message values as Any


def _headers_by_name(headers: Sequence[tuple[bytes, bytes]]) -> dict[str, str]:
    """The headers with each name in lower case. The values of a repeated name are joined as HTTP joins them: a cookie with
    `; `, another one with `, `. So a request with two hosts names no host that a web UI serves."""
    found: dict[str, str] = {}
    for raw_name, raw_value in headers:
        name = raw_name.decode('latin-1').lower()
        value = raw_value.decode('latin-1')
        before = found.get(name)
        found[name] = value if before is None else before + ('; ' if name == 'cookie' else ', ') + value
    return found


# SAFETY: the boundary parser of the argument `access` of an app that no type checker has read.
def _checked_access(value: object) -> WebAccess:
    """`value`, from an app that a type checker may not have read. Another value is a defect."""
    if isinstance(value, WebAccess):
        return value
    raise PerennialDefect(_MOUNT, f'access is {value!r}; it is WebAccess.checked_by(...) or WebAccess.open_to_every_caller(...)')


# SAFETY: the boundary parser of the answer of a rule that no type checker has read.
def _checked_answer(value: object) -> WebAccessLevel | AccessRuleFailed:
    """The answer `value` of a rule that a type checker may not have read. Another value is a defect: it opens nothing."""
    match value:
        case Ok(WebAccessLevel() as level):
            return level
        case Err(AccessRuleFailed() as failed):
            return failed
        case _:
            raise PerennialDefect(
                _MOUNT,
                f'the rule of WebAccess.checked_by answered {value!r}; it answers Ok(WebAccessLevel) or Err(AccessRuleFailed)',
            )


def _served_hosts(access: WebAccess) -> list[str] | None:
    """The hosts that the web UI serves; `None`: every host, because a rule decides about each request."""
    callers = access._callers
    match callers:
        case _CheckedByRule():
            return None
        case _OpenToEveryCaller(hosts=hosts):
            return list(hosts)
        case _:
            assert_never(callers)


def _view_verdict(level: WebAccessLevel) -> Literal['ALLOWED', 'REFUSED']:
    match level:
        case WebAccessLevel.NO_ACCESS:
            return 'REFUSED'
        case WebAccessLevel.VIEW | WebAccessLevel.VIEW_AND_COMMAND:
            return 'ALLOWED'
        case _:
            assert_never(level)


class _RouteAccessNeed(StrEnum):
    """The access verdicts that a route of the core asks for."""

    PUBLIC = 'PUBLIC'
    VIEW = 'VIEW'
    VIEW_REPORT_ACT = 'VIEW_REPORT_ACT'
    VIEW_AND_ACT = 'VIEW_AND_ACT'


def _route_access_need(need: str) -> _RouteAccessNeed:
    """The closed access need matching `need` from the core. Any other string is a defect."""
    match need:
        case 'PUBLIC':
            return _RouteAccessNeed.PUBLIC
        case 'VIEW':
            return _RouteAccessNeed.VIEW
        case 'VIEW_REPORT_ACT':
            return _RouteAccessNeed.VIEW_REPORT_ACT
        case 'VIEW_AND_ACT':
            return _RouteAccessNeed.VIEW_AND_ACT
        case _:
            raise PerennialDefect(_MOUNT, f'the core returned the unknown route access need {need!r}')


def _strip_root_path(path: str, root_path: str) -> str:
    """The path below the mount. A path that only starts with the mount text (`/monitoring2` under `/monitoring`)
    is not under the mount and stays whole."""
    if root_path:
        if path == root_path:
            return '/'
        if path.startswith(root_path + '/'):
            return path[len(root_path) :]
    return path if path else '/'


def _request_path_text(scope: _AsgiMessage) -> str:
    """The path of the request as the client wrote it: percent-encoded, so that `%2F` stays inside one segment.

    A server that sends `raw_path` gives it (ASGI: bytes, with no query). With no `raw_path` the decoded `path`
    is encoded again.
    """
    raw = scope.get('raw_path')
    if isinstance(raw, (bytes, bytearray)):
        return bytes(raw).decode('latin-1')
    return quote(str(scope.get('path', '/')), safe='/')


class AsgiWebUi:
    """ASGI 3.0 callable exposing the Perennial monitoring web UI."""

    __slots__ = ('_handler', '_access', '_allow_commands')
    _handler: _core.WebHandler
    _access: WebAccess
    _allow_commands: bool

    def __init__(
        self,
        core_client: _core.CoreClient,
        *,
        access: WebAccess,
        allow_commands: bool,
        trace_link: TraceLink | None = None,
        style_sheet_url: str | None = None,
        segment_limits: Sequence[tuple[str, int, int]] = (),
    ) -> None:
        access = _checked_access(access)
        try:
            self._handler = _core.WebHandler(
                core_client,
                hosts=_served_hosts(access),
                allow_commands=allow_commands,
                trace_link=None if trace_link is None else trace_link.to_text(),
                style_sheet_url=style_sheet_url,
                segment_limits=list(segment_limits),
            )
        except ValueError as refused:
            raise PerennialDefect(_MOUNT, f'the web UI cannot be made: {refused}') from refused
        self._access = access
        self._allow_commands = allow_commands

    async def __call__(
        self,
        scope: _AsgiMessage,
        receive: Callable[[], Awaitable[_AsgiMessage]],
        send: Callable[[_AsgiMessage], Awaitable[None]],
    ) -> None:
        scope_type = scope.get('type')
        if scope_type == 'lifespan':
            await self._handle_lifespan(receive, send)
            return
        if scope_type == 'websocket':
            await self._refuse_websocket(receive, send)
            return
        if scope_type != 'http':
            raise PerennialDefect('web', f'the ASGI server sent the unsupported scope type {scope_type!r}')
        await self._handle_http(scope, receive, send)

    async def _handle_lifespan(
        self,
        receive: Callable[[], Awaitable[_AsgiMessage]],
        send: Callable[[_AsgiMessage], Awaitable[None]],
    ) -> None:
        while True:
            msg = await receive()
            msg_type = msg.get('type')
            if msg_type == 'lifespan.startup':
                await send({'type': 'lifespan.startup.complete'})
            elif msg_type == 'lifespan.shutdown':
                await send({'type': 'lifespan.shutdown.complete'})
                return

    async def _refuse_websocket(
        self,
        receive: Callable[[], Awaitable[_AsgiMessage]],
        send: Callable[[_AsgiMessage], Awaitable[None]],
    ) -> None:
        """The UI has no WebSocket route. A close before the accept makes the server answer the handshake with 403. The
        code 1008 is the policy violation of RFC 6455."""
        await receive()
        await send({'type': 'websocket.close', 'code': 1008})

    async def _handle_http(
        self,
        scope: _AsgiMessage,
        receive: Callable[[], Awaitable[_AsgiMessage]],
        send: Callable[[_AsgiMessage], Awaitable[None]],
    ) -> None:
        method = str(scope.get('method', 'GET'))
        root_path = str(scope.get('root_path', ''))
        rel_path = _strip_root_path(_request_path_text(scope), quote(root_path, safe='/'))
        raw_qs = scope.get('query_string', b'')
        qs_bytes = raw_qs if isinstance(raw_qs, (bytes, bytearray)) else b''
        raw_query = bytes(qs_bytes).decode('latin-1') if qs_bytes else None

        # SAFETY: the ASGI spec makes `scope['headers']` an iterable of `(name, value)` byte pairs.
        headers = _headers_by_name(cast('Sequence[tuple[bytes, bytes]]', scope.get('headers', ())))

        max_body = self._handler.max_request_body_bytes
        chunks: list[bytes] = []
        total_len = 0
        while True:
            msg = await receive()
            if msg.get('type') == 'http.disconnect':
                return
            part = msg.get('body', b'')
            if isinstance(part, (bytes, bytearray)):
                total_len += len(part)
                if total_len > max_body:
                    await self._send_plain(send, 413, b'request body too large')
                    return
                if part:
                    chunks.append(bytes(part))
            if not msg.get('more_body', False):
                break
        body = b''.join(chunks)

        access = self._handler.route_access(method, rel_path)
        grant = await self._grant(_route_access_need(access.need), method, rel_path, headers)
        if isinstance(grant, AccessRuleFailed):
            await self._send_response(send, await self._handler.answer_to_a_failed_rule_async(grant.cause))
            return
        req = _core.WebRequest(
            method=method,
            path=rel_path,
            raw_query=raw_query,
            intent_header=headers.get('x-perennial-intent'),
            content_type=headers.get('content-type'),
            host=headers.get('host'),
            body=body,
            base_path=root_path,
            grant=grant,
        )
        await self._send_response(send, await self._handler.handle_async(req))

    async def _send_response(self, send: Callable[[_AsgiMessage], Awaitable[None]], resp: _core.WebResponse) -> None:
        out_headers = [(k.encode('latin-1'), v.encode('latin-1')) for k, v in resp.headers]
        await send({'type': 'http.response.start', 'status': resp.status, 'headers': out_headers})
        await send({'type': 'http.response.body', 'body': resp.body, 'more_body': False})

    async def _grant(
        self, need: _RouteAccessNeed, method: str, path: str, headers: Mapping[str, str]
    ) -> _core.AccessGrant | AccessRuleFailed:
        """The verdicts for a request of a route that needs `need`, or the failure of the rule. The rule is not asked for
        a public route."""
        match need:
            case _RouteAccessNeed.PUBLIC:
                return _core.AccessGrant(view='NOT_ASKED', act='NOT_ASKED')
            case _RouteAccessNeed.VIEW:
                level = await self._level_of(WebAccessRequest(method=method, path=path, headers=headers))
                if isinstance(level, AccessRuleFailed):
                    return level
                return _core.AccessGrant(view=_view_verdict(level), act='NOT_ASKED')
            case _RouteAccessNeed.VIEW_REPORT_ACT | _RouteAccessNeed.VIEW_AND_ACT:
                level = await self._level_of(WebAccessRequest(method=method, path=path, headers=headers))
                if isinstance(level, AccessRuleFailed):
                    return level
                view = _view_verdict(level)
                if view == 'REFUSED':
                    return _core.AccessGrant(view=view, act='NOT_ASKED')
                may_command = self._allow_commands and level is WebAccessLevel.VIEW_AND_COMMAND
                return _core.AccessGrant(view=view, act='ALLOWED' if may_command else 'REFUSED')
            case _ as unreachable:
                assert_never(unreachable)

    async def _level_of(self, request: WebAccessRequest) -> WebAccessLevel | AccessRuleFailed:
        """What the caller may do. An error that the rule raises is a defect of the app: it goes to the server."""
        callers = self._access._callers
        match callers:
            case _OpenToEveryCaller():
                return WebAccessLevel.VIEW_AND_COMMAND
            case _CheckedByRule(rule=rule):
                return _checked_answer(await rule(request))
            case _:
                assert_never(callers)

    async def _send_plain(
        self,
        send: Callable[[_AsgiMessage], Awaitable[None]],
        status: int,
        body: bytes,
    ) -> None:
        own = [(name.encode('latin-1'), value.encode('latin-1')) for name, value in self._handler.headers_of_own_answers()]
        await send(
            {
                'type': 'http.response.start',
                'status': status,
                'headers': [(b'content-type', b'text/plain; charset=utf-8'), *own],
            }
        )
        await send({'type': 'http.response.body', 'body': body, 'more_body': False})
