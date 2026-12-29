"""`perennial worker` with a URL that has no password, on a server that asks for one. The test database trusts every
login, so a server on a local socket asks for the password."""

from __future__ import annotations

import contextlib
import os
import pathlib
import socketserver
import subprocess
import sys
import threading
from collections.abc import Generator

import pytest

_PY_ROOT = pathlib.Path(__file__).resolve().parents[2]
_EXIT_DEPLOYMENT_PROBLEM = 3
_WORKER_BOUND_SECONDS = 90
_SERVER_READ_BOUND_SECONDS = 30
# `AuthenticationCleartextPassword` of the PostgreSQL protocol.
_ASKS_FOR_CLEARTEXT_PASSWORD = b'R\x00\x00\x00\x08\x00\x00\x00\x03'

_WORKER_MODULE = """
import os
from datetime import timedelta

import perennial


@perennial.task(
    'cli_login_refusal_task',
    execution=perennial.Execution.ISOLATED,
    timeout=timedelta(seconds=10),
    retention=perennial.Retention.days(1),
)
def never_run(attempt: perennial.Attempt, value: int) -> perennial.TaskResult[int]:
    return perennial.Ok(value)


created = perennial.AsyncPerennial.create(
    perennial.Definitions(tasks=(never_run,)),
    database=perennial.Database(url=os.environ['DATABASE_URL']),
    worker=perennial.Worker('login-refusal', isolated=perennial.IsolatedProcesses(count=1)),
)
assert isinstance(created, perennial.Ok), created
app = created.value
"""


class _AsksForPassword(socketserver.BaseRequestHandler):
    """Answers the startup message with a request for a cleartext password, and waits until the client closes."""

    def handle(self) -> None:
        self.request.settimeout(_SERVER_READ_BOUND_SECONDS)
        with contextlib.suppress(OSError):
            if self.request.recv(1024):
                self.request.sendall(_ASKS_FOR_CLEARTEXT_PASSWORD)
                while self.request.recv(1024):
                    pass


@contextlib.contextmanager
def _password_asking_server() -> Generator[int]:
    """Serves on a local port, and gives the port."""
    with socketserver.ThreadingTCPServer(('127.0.0.1', 0), _AsksForPassword) as server:
        server.daemon_threads = True
        serving = threading.Thread(target=server.serve_forever, daemon=True)
        serving.start()
        try:
            yield server.server_address[1]
        finally:
            server.shutdown()
            serving.join(timeout=10)


@pytest.mark.e2e
def test_a_worker_with_no_password_exits_3_and_names_the_missing_password(tmp_path: pathlib.Path) -> None:
    (tmp_path / 'login_refusal_worker.py').write_text(_WORKER_MODULE, encoding='utf-8')
    with _password_asking_server() as port:
        # No password from the URL, from PGPASSWORD or from a ~/.pgpass.
        env = {key: value for key, value in os.environ.items() if key not in ('PERENNIAL_APP_LOCATOR', 'PGPASSWORD')}
        env['DATABASE_URL'] = f'postgresql://alice@127.0.0.1:{port}/jobs?sslmode=disable'
        env['HOME'] = str(tmp_path)
        env['PYTHONPATH'] = os.pathsep.join((str(tmp_path), str(_PY_ROOT)))
        env['PYTHONDONTWRITEBYTECODE'] = '1'
        ran = subprocess.run(
            [sys.executable, '-m', 'perennial.core.cli', 'worker', 'login_refusal_worker:app'],
            cwd=str(tmp_path),
            env=env,
            capture_output=True,
            text=True,
            timeout=_WORKER_BOUND_SECONDS,
            check=False,
        )
    assert ran.returncode == _EXIT_DEPLOYMENT_PROBLEM, (ran.stdout, ran.stderr)
    assert 'worker refused (DATABASE_PASSWORD_MISSING): ' in ran.stderr, ran.stderr
    assert f'@127.0.0.1:{port}/jobs' in ran.stderr, ran.stderr
