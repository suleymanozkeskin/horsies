"""A TCP proxy in front of the test server that can go silent, as the network does when a server is gone.

A silent connection stays open on both sides and passes no byte: the client gets no reply, no end and no reset. A new
connection works. So a program meets what a failover leaves: dead connections in its pool, and a server that answers.
"""

from __future__ import annotations

import contextlib
import socket
import threading
from collections.abc import Generator
from dataclasses import dataclass, field
from typing import Final
from urllib.parse import urlsplit, urlunsplit

import psutil

CHUNK_BYTES: Final = 65_536
"""The most bytes of one read of a socket. Engine tuning: another value changes the count of the reads only."""
SILENT: Final = b'silent'
"""What the proxy answers when the open connections of a process are silent."""


@dataclass
class _Connection:
    client: socket.socket
    server: socket.socket
    client_port: int
    silent: threading.Event = field(default_factory=threading.Event)

    def forward(self, source: socket.socket, target: socket.socket) -> None:
        """Pass the bytes of `source` on until one side closes. The bytes of a silent connection are read and dropped."""
        with contextlib.suppress(OSError):
            while data := source.recv(CHUNK_BYTES):
                if not self.silent.is_set():
                    target.sendall(data)
        if not self.silent.is_set():
            self.close()

    def close(self) -> None:
        for side in (self.client, self.server):
            with contextlib.suppress(OSError):
                side.shutdown(socket.SHUT_RDWR)
            side.close()


class SilentProxy:
    """One listening port in front of the server, and one for `silence_own_connections`."""

    def __init__(self, server: tuple[str, int]) -> None:
        self._server = server
        self._connections: list[_Connection] = []
        self._lock = threading.Lock()
        self._listener = socket.create_server(('127.0.0.1', 0))
        self._control = socket.create_server(('127.0.0.1', 0))
        self.port: int = self._listener.getsockname()[1]
        self.control_port: int = self._control.getsockname()[1]
        self.silenced: int = 0
        """How many connections went silent: the proof that the fault fired."""
        for serve in (self._serve_connections, self._serve_control):
            threading.Thread(target=serve, daemon=True).start()

    def _serve_connections(self) -> None:
        with contextlib.suppress(OSError):
            while True:
                client, (_, client_port) = self._listener.accept()
                connection = _Connection(client, socket.create_connection(self._server), client_port)
                with self._lock:
                    self._connections.append(connection)
                for source, target in ((client, connection.server), (connection.server, client)):
                    threading.Thread(target=connection.forward, args=(source, target), daemon=True).start()

    def _serve_control(self) -> None:
        with contextlib.suppress(OSError):
            while True:
                caller, _ = self._control.accept()
                with caller:
                    self._silence(int(caller.recv(CHUNK_BYTES)))
                    caller.sendall(SILENT)

    def _silence(self, pid: int) -> None:
        ports = {
            connection.laddr[1]
            for connection in psutil.net_connections(kind='tcp')
            if connection.pid == pid and connection.laddr
        }
        with self._lock:
            for connection in self._connections:
                if connection.client_port in ports and not connection.silent.is_set():
                    connection.silent.set()
                    self.silenced += 1

    def close(self) -> None:
        self._listener.close()
        self._control.close()
        with self._lock:
            for connection in self._connections:
                connection.close()


def silence_own_connections(control_port: int, pid: int) -> None:
    """Called in a worker process: every connection that `pid` has open through the proxy is silent when this returns."""
    with socket.create_connection(('127.0.0.1', control_port)) as control:
        control.sendall(str(pid).encode())
        answer = control.recv(CHUNK_BYTES)
    if answer != SILENT:
        raise RuntimeError(f'the proxy did not silence the connections of process {pid}: {answer!r}')


@contextlib.contextmanager
def silent_proxy_for(url: str) -> Generator[tuple[SilentProxy, str]]:
    """A proxy in front of the server of `url`, and `url` through it."""
    parts = urlsplit(url)
    if parts.hostname is None or parts.port is None:
        raise ValueError(f'the database URL names no host or no port: {parts.hostname}:{parts.port}')
    proxy = SilentProxy((parts.hostname, parts.port))
    credentials, at, _ = parts.netloc.rpartition('@')
    try:
        yield proxy, urlunsplit(parts._replace(netloc=f'{credentials}{at}127.0.0.1:{proxy.port}'))
    finally:
        proxy.close()
