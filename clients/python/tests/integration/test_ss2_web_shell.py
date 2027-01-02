# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false, reportUnknownArgumentType=false, reportArgumentType=false, reportPrivateUsage=false
"""The shell of the operator web app: commands of a view-only app, commands with no intent header, and the page at `/`."""

from __future__ import annotations

import json
import os
import pathlib
import subprocess
import sys
from collections.abc import MutableMapping
from typing import Any

import pytest

import perennial
from tests.integration.test_web_ui_routes import (
    CANCEL_TASK_BODY,
    CANCEL_WORKFLOW_BODY,
    INTENT,
    PAUSE_BODY,
    _open,
    _web,
)
from tests.json_support import json_object

RUN_ID = '01a28860-ba97-7cf8-bc9c-dbad441ed778'
FOUR_COMMANDS = [
    (f'/api/tasks/{RUN_ID}/cancel', CANCEL_TASK_BODY),
    (f'/api/workflows/{RUN_ID}/commands/cancel', CANCEL_WORKFLOW_BODY),
    (f'/api/workflows/{RUN_ID}/commands/pause', PAUSE_BODY),
    (f'/api/workflows/{RUN_ID}/commands/resume', PAUSE_BODY),
]
"""A task cancel, a workflow cancel, a pause and a resume."""


async def _raw(asgi: perennial.AsgiApp, method: str, path: str, *, body: bytes = b'', headers: list[tuple[bytes, bytes]] | None = None) -> tuple[int, dict[str, str], bytes]:
    status = 0
    response_headers: dict[str, str] = {}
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
            response_headers.update({k.decode().lower(): v.decode() for k, v in message.get('headers', [])})
        elif message['type'] == 'http.response.body':
            chunks.append(bytes(message.get('body', b'')))

    scope = {
        'type': 'http', 'method': method, 'path': path, 'raw_path': path.encode('ascii'), 'query_string': b'',
        'headers': [(b'host', b'localhost'), (b'content-type', b'application/json'), *(headers or [])], 'root_path': '',
    }
    await asgi(scope, receive, send)
    return status, response_headers, b''.join(chunks)


@pytest.mark.integration
@pytest.mark.asyncio
async def test_an_app_that_allows_no_commands_answers_403_not_authorized_for_the_four_workflow_and_task_commands(
    db_url: str,
) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=False)
        async with app:
            answers = [await web.command(path, body) for path, body in FOUR_COMMANDS]
    assert [status for status, _ in answers] == [403] * 4, answers
    assert all(answer['code'] == 'NOT_AUTHORIZED' for _, answer in answers), answers


@pytest.mark.integration
@pytest.mark.asyncio
async def test_a_command_with_no_intent_header_answers_403_intent_header_missing_for_the_four_commands(db_url: str) -> None:
    async with await _open(db_url):
        app, web = await _web(db_url, allow_commands=True)
        async with app:
            answers = [await web.call('POST', path, body=body) for path, body in FOUR_COMMANDS]
            with_header = [await web.call('POST', path, body=body, headers=INTENT) for path, body in FOUR_COMMANDS]
    assert [status for status, _ in answers] == [403] * 4, answers
    assert all(json_object(answer)['code'] == 'INTENT_HEADER_MISSING' for _, answer in answers), answers
    assert all(status != 403 for status, _ in with_header), 'with the header the same four commands reach their run'


@pytest.mark.integration
@pytest.mark.asyncio
async def test_the_page_at_the_root_is_served_as_html_with_status_200_for_every_app_and_a_command_path_is_not_a_page(
    db_url: str,
) -> None:
    async with await _open(db_url):
        results = []
        for allow in (False, True):
            app, web = await _web(db_url, allow_commands=allow)
            async with app:
                results.append(await _raw(web._asgi, 'GET', '/'))
                results.append(await _raw(web._asgi, 'GET', '/api/tasks'))
    for status, headers, body in results[::2]:
        assert status == 200 and headers['content-type'].startswith('text/html'), (status, headers)
        assert b'<html' in body.lower() or b'<!doctype html' in body.lower(), body[:200]
    for status, headers, body in results[1::2]:
        assert status == 200 and headers['content-type'].startswith('application/json'), (status, headers)
        assert json.loads(body)['entries'] == []


# --- the logging of a Perennial process


_LOG_SCRIPT = """
import logging
from perennial.core.logging import configure_logging
configure_logging('INFO')
logging.getLogger('perennial.worker').info('a worker record')
logging.getLogger('perennial.worker').debug('a debug record that INFO hides')
"""


@pytest.mark.integration
def test_the_configured_perennial_logging_writes_a_worker_record_on_stderr_and_nothing_on_stdout() -> None:
    root = pathlib.Path(__file__).resolve().parents[2]
    process = subprocess.run(
        [sys.executable, '-c', _LOG_SCRIPT], capture_output=True, text=True, timeout=60, check=False,
        cwd=str(root), env=dict(os.environ, PYTHONPATH=str(root)),
    )
    assert process.returncode == 0, process.stderr
    assert process.stdout == '', process.stdout
    assert 'INFO perennial.worker: a worker record' in process.stderr, process.stderr
    assert 'debug record' not in process.stderr

