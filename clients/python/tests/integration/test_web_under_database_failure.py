# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false
"""The operator web app (`app.ops.web_ui`) while its database does not answer: every route kind answers 503
`DATABASE_UNAVAILABLE` (a failure that may clear), and the first request after the database returns answers 200."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncGenerator
from datetime import timedelta
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import pytest

from tests.integration.test_web_ui_routes import PAUSE_BODY, Web, open_runtime, web_app
from tests.json_support import json_object

UNREACHABLE_URL = 'postgresql://postgres@127.0.0.1:1/horsies_web_unreachable?sslmode=disable'
"""Nothing listens on port 1."""

CLOSED_PORT_GIVE_UP = timedelta(milliseconds=100)
"""Each try on a closed port is refused at once, so the first refusal comes long before this bound. The bound only ends
the retries."""

CUT_DATABASE_GIVE_UP = timedelta(milliseconds=300)
"""The core reads this bound only after a try failed, so a request that the database answers does not meet it."""

COPY_CHUNK_BYTES = 65_536

CUT_BOUND_SECONDS = 10.0
"""How long `CuttableProxy.cut` waits for its connections to end."""

READ_ROUTES = (
    '/api/tasks',
    '/api/workflows',
    '/api/quarantines',
    '/api/run-limits',
    '/api/schedules',
    '/api/queues',
    '/api/health',
    '/api/workers',
    '/api/meta',
)
"""One route of each read family of the web app. `/api/runs` needs a `list` parameter and is read with one below."""


class CuttableProxy:
    """A TCP forwarder in front of the test database, on a port of its own: `cut` closes the listener and every open
    connection, `restore` listens again on the same port. The web app reaches the database through it."""

    def __init__(self, upstream_host: str, upstream_port: int) -> None:
        self._upstream = (upstream_host, upstream_port)
        self._server: asyncio.Server | None = None
        self._open: set[asyncio.StreamWriter] = set()
        self.port = 0

    async def _pipe(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with contextlib.suppress(OSError, asyncio.CancelledError):
            while chunk := await reader.read(COPY_CHUNK_BYTES):
                writer.write(chunk)
                await writer.drain()
        writer.close()

    async def _serve(self, client_reader: asyncio.StreamReader, client_writer: asyncio.StreamWriter) -> None:
        try:
            upstream_reader, upstream_writer = await asyncio.open_connection(*self._upstream)
        except OSError:
            client_writer.close()
            return
        self._open.update((client_writer, upstream_writer))
        await asyncio.gather(
            self._pipe(client_reader, upstream_writer),
            self._pipe(upstream_reader, client_writer),
        )
        self._open.difference_update((client_writer, upstream_writer))

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._serve, '127.0.0.1', self.port)
        self.port = self._server.sockets[0].getsockname()[1]

    async def cut(self) -> None:
        if self._server is not None:
            self._server.close()
        for writer in list(self._open):
            writer.close()
        self._open.clear()
        if self._server is not None:
            await asyncio.wait_for(self._server.wait_closed(), timeout=CUT_BOUND_SECONDS)
            self._server = None


@contextlib.asynccontextmanager
async def _proxy_to(db_url: str) -> AsyncGenerator[tuple[CuttableProxy, str]]:
    parts = urlsplit(db_url)
    assert parts.hostname is not None and parts.port is not None, db_url
    proxy = CuttableProxy(parts.hostname, parts.port)
    await proxy.start()
    through = parts._replace(netloc=f'{parts.netloc.rsplit("@", 1)[0]}@127.0.0.1:{proxy.port}')
    try:
        yield proxy, urlunsplit(through)
    finally:
        await proxy.cut()


async def _answers(web: Web, *, commands: bool) -> list[tuple[str, int, Any]]:
    answers: list[tuple[str, int, Any]] = []
    for path in READ_ROUTES:
        status, body = await web.get(path)
        answers.append((path, status, body))
    status, body = await web.get('/api/runs', query='list=TASK_RUNS')
    answers.append(('/api/runs?list=TASK_RUNS', status, body))
    if commands:
        status, body = await web.command('/api/queues/default/pause', PAUSE_BODY)
        answers.append(('POST /api/queues/default/pause', status, body))
    return answers


@pytest.mark.integration
@pytest.mark.asyncio
async def test_every_route_kind_of_the_web_app_answers_503_database_unavailable_while_the_database_does_not_answer() -> None:
    app, web = await web_app(UNREACHABLE_URL, allow_commands=True, give_up_after=CLOSED_PORT_GIVE_UP)
    async with app:
        answers = await _answers(web, commands=True)
    refused = [(path, status, body) for path, status, body in answers if status != 503 or body['code'] != 'DATABASE_UNAVAILABLE']
    assert refused == [], refused


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_database_that_is_cut_and_returns_gives_503_while_it_is_cut_and_200_at_the_first_request_after_it_returns(
    db_url: str,
) -> None:
    async with await open_runtime(db_url):  # the schema stays installed while the runtime is open
        async with _proxy_to(db_url) as (proxy, through_url):
            app, web = await web_app(through_url, allow_commands=True, give_up_after=CUT_DATABASE_GIVE_UP)
            async with app:
                warm_status, _ = await web.get('/api/tasks')
                await proxy.cut()
                cut = await _answers(web, commands=True)
                await proxy.start()
                back_status, back = await web.get('/api/tasks')
                meta_status, meta = await web.get('/api/meta')
    assert warm_status == 200
    # `/api/meta` of a warm app keeps the schema state that it read before the cut: it reports no failure.
    meta_cut = [(status, body) for path, status, body in cut if path == '/api/meta']
    assert [(status, body['schema']['state']) for status, body in meta_cut] == [(200, 'MATCH')], meta_cut
    refused = [
        (path, status, body)
        for path, status, body in cut
        if path != '/api/meta' and (status != 503 or body['code'] != 'DATABASE_UNAVAILABLE')
    ]
    assert refused == [], refused
    assert back_status == 200, back
    meta_object = json_object(meta)
    assert meta_status == 200 and json_object(meta_object['schema'])['state'] == 'MATCH', meta
