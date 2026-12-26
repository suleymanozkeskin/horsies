"""ASGI 3.0 adapter over `horsies._core.WebHandler`."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, MutableMapping, Sequence
from typing import Any, Final, cast
from urllib.parse import quote

import horsies._core as _core
from horsies._reasons import HorsiesDefect
from horsies._runs import TraceLink

_INTENT_HEADER_LOWER: Final[bytes] = b'x-horsies-intent'
_CONTENT_TYPE_LOWER: Final[bytes] = b'content-type'

# SAFETY: an ASGI message is the `MutableMapping[str, Any]` of the ASGI spec, the type that FastAPI and Starlette give a
# mounted app (a narrower type does not mount, see tests/typing/test_driver_connections.py); each read narrows the value.
type _AsgiMessage = MutableMapping[str, Any]  # kein-slop: ignore[no-unsafe-dict-values] -- the ASGI spec types the message values as Any


def _extract_header(headers: Sequence[tuple[bytes, bytes]], name_lower: bytes) -> str | None:  # pyright: ignore[reportUnusedFunction]  # SAFETY: kept for unit tests that pin `_extract_header` directly
    for raw_k, raw_v in headers:
        if raw_k.lower() == name_lower:
            return raw_v.decode('latin-1')
    return None


def _extract_request_headers(headers: Sequence[tuple[bytes, bytes]]) -> tuple[str | None, str | None]:
    intent_header: str | None = None
    content_type: str | None = None
    for raw_k, raw_v in headers:
        lowered = raw_k.lower()
        if intent_header is None and lowered == _INTENT_HEADER_LOWER:
            intent_header = raw_v.decode('latin-1')
            if content_type is not None:
                break
        elif content_type is None and lowered == _CONTENT_TYPE_LOWER:
            content_type = raw_v.decode('latin-1')
            if intent_header is not None:
                break
    return intent_header, content_type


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
    """ASGI 3.0 callable exposing the horsies monitoring web UI."""

    __slots__ = ('_handler', '_allow_commands', '_grants')
    _handler: _core.WebHandler
    _allow_commands: bool
    _grants: dict[str, _core.AccessGrant]

    def __init__(
        self,
        core_client: _core.CoreClient,
        *,
        allow_commands: bool,
        trace_link: TraceLink | None = None,
        style_sheet_url: str | None = None,
        segment_limits: Sequence[tuple[str, int, int]] = (),
    ) -> None:
        self._handler = _core.WebHandler(
            core_client,
            allow_commands=allow_commands,
            trace_link=None if trace_link is None else trace_link.to_text(),
            style_sheet_url=style_sheet_url,
            segment_limits=list(segment_limits),
        )
        self._allow_commands = allow_commands
        self._grants = {}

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
        if scope_type != 'http':
            raise HorsiesDefect('web', f'the ASGI server sent the unsupported scope type {scope_type!r}')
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
        raw_headers = cast('Sequence[tuple[bytes, bytes]]', scope.get('headers', ()))
        intent_header, content_type = _extract_request_headers(raw_headers)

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
        if not chunks:
            body = b''
        elif len(chunks) == 1:
            body = chunks[0]
        else:
            body = b''.join(chunks)

        access = self._handler.route_access(method, rel_path)
        grant = self._build_grant(access.need)
        req = _core.WebRequest(
            method=method,
            path=rel_path,
            raw_query=raw_query,
            intent_header=intent_header,
            content_type=content_type,
            body=body,
            base_path=root_path,
            grant=grant,
        )
        resp = await self._handler.handle_async(req)
        out_headers = [(k.encode('latin-1'), v.encode('latin-1')) for k, v in resp.headers]
        await send({'type': 'http.response.start', 'status': resp.status, 'headers': out_headers})
        await send({'type': 'http.response.body', 'body': resp.body, 'more_body': False})

    def _build_grant(self, need: str) -> _core.AccessGrant:
        if not hasattr(self, '_grants'):
            self._grants = {}
        cached = self._grants.get(need)
        if cached is not None:
            return cached
        if need == 'PUBLIC':
            grant = _core.AccessGrant(view='NOT_ASKED', act='NOT_ASKED')
        elif need == 'VIEW':
            grant = _core.AccessGrant(view='ALLOWED', act='NOT_ASKED')
        else:
            act = 'ALLOWED' if self._allow_commands else 'REFUSED'
            grant = _core.AccessGrant(view='ALLOWED', act=act)
        self._grants[need] = grant
        return grant

    async def _send_plain(
        self,
        send: Callable[[_AsgiMessage], Awaitable[None]],
        status: int,
        body: bytes,
    ) -> None:
        await send(
            {
                'type': 'http.response.start',
                'status': status,
                'headers': [(b'content-type', b'text/plain; charset=utf-8')],
            }
        )
        await send({'type': 'http.response.body', 'body': body, 'more_body': False})
