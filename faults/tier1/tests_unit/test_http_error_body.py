"""An error status whose body stalls or ends early names its request in the metrics probe and in the Toxiproxy client."""

from __future__ import annotations

import http.client
import socket
import threading
from collections.abc import Callable, Generator, Iterator
from contextlib import contextmanager

import pytest

from faults.tier1.harness.http_error_body import ErrorBodyNotRead
from faults.tier1.harness.metrics import WorkerMetricsClient
from faults.tier1.harness.toxiproxy import ToxiproxyClient

HEAD_OF_AN_ERROR = b'HTTP/1.1 503 Service Unavailable\r\nContent-Length: 10\r\n\r\n'
CLIENT_TIMEOUT_S = 0.2
SERVER_WAIT_S = 10.0
"""The longest wait of the server for its client; a client that times out ends it long before."""


@contextmanager
def _server_of_one_answer(answer: bytes, *, closes_at_once: bool) -> Generator[str]:
    """The URL of a server that answers one request with `answer`. Then it closes the connection, or it waits until the client
    closes it."""
    with socket.create_server(('127.0.0.1', 0)) as server:
        server.settimeout(SERVER_WAIT_S)

        def answer_once() -> None:
            connection, _ = server.accept()
            with connection:
                connection.settimeout(SERVER_WAIT_S)
                connection.recv(65_536)
                connection.sendall(answer)
                while not closes_at_once and connection.recv(65_536):
                    pass

        thread = threading.Thread(target=answer_once)
        thread.start()
        yield f'http://127.0.0.1:{server.getsockname()[1]}'
        thread.join()


@pytest.fixture
def stalled_error_url() -> Iterator[str]:
    """The URL of a server that sends the head of a 503 and never sends the body."""
    with _server_of_one_answer(HEAD_OF_AN_ERROR, closes_at_once=False) as url:
        yield url


@pytest.fixture
def short_error_url() -> Iterator[str]:
    """The URL of a server that sends the head of a 503 and 3 of the 10 bytes of the body, and closes the connection."""
    with _server_of_one_answer(HEAD_OF_AN_ERROR + b'abc', closes_at_once=True) as url:
        yield url


def _probe(url: str) -> None:
    WorkerMetricsClient(url, timeout_s=CLIENT_TIMEOUT_S).get_livez()


def _control(url: str) -> None:
    ToxiproxyClient(url)._request('GET', '/version', timeout=CLIENT_TIMEOUT_S)


@pytest.mark.parametrize(('call', 'path'), [(_probe, '/livez'), (_control, '/version')])
def test_a_stalled_error_body_names_the_request_the_status_and_the_cause(
    stalled_error_url: str, call: Callable[[str], None], path: str
) -> None:
    with pytest.raises(ErrorBodyNotRead) as raised:
        call(stalled_error_url)
    assert str(raised.value) == (
        f'GET {stalled_error_url}{path} answered HTTP 503, and its body was not read: TimeoutError: timed out'
    )
    assert raised.value.status == 503
    assert isinstance(raised.value.__cause__, TimeoutError)


@pytest.mark.parametrize(('call', 'path'), [(_probe, '/livez'), (_control, '/version')])
def test_an_error_body_that_ends_early_names_the_request_the_status_and_the_cause(
    short_error_url: str, call: Callable[[str], None], path: str
) -> None:
    with pytest.raises(ErrorBodyNotRead) as raised:
        call(short_error_url)
    assert str(raised.value) == (
        f'GET {short_error_url}{path} answered HTTP 503, and its body was not read: '
        'IncompleteRead: IncompleteRead(3 bytes read, 7 more expected)'
    )
    assert raised.value.status == 503
    assert isinstance(raised.value.__cause__, http.client.IncompleteRead)
