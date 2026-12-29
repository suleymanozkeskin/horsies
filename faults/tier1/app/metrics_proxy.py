"""Private-network TCP forwarder for a worker's localhost metrics endpoint.

The redesigned worker telemetry binds its Prometheus endpoint on localhost only.
The fault harness scrapes it from the runner container through the private Compose
network. This forwarder listens on 0.0.0.0:9100 inside a worker container and
copies bytes to the worker's localhost endpoint on 9101.
"""

from __future__ import annotations

import os
import select
import socket
import threading
from typing import Final

BUFFER_BOUND_BYTES: Final = 65_536


def _forward(client: socket.socket, target_host: str, target_port: int) -> None:
    try:
        upstream = socket.create_connection((target_host, target_port), timeout=5.0)
    except OSError:
        client.close()
        return
    try:
        sockets = (client, upstream)
        while True:
            readable, _, _ = select.select(sockets, (), (), 30.0)
            if not readable:
                break
            for source in readable:
                data = source.recv(BUFFER_BOUND_BYTES)
                if not data:
                    return
                destination = upstream if source is client else client
                destination.sendall(data)
    except OSError:
        pass
    finally:
        try:
            upstream.close()
        finally:
            client.close()


def main() -> None:
    listen_port = int(os.environ.get('FAULT_METRICS_PROXY_PORT', '9100'))
    target_port = int(os.environ.get('FAULT_METRICS_PORT', '9101'))
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind(('0.0.0.0', listen_port))
        server.listen(16)
        while True:
            client, _address = server.accept()
            threading.Thread(
                target=_forward,
                args=(client, 'localhost', target_port),
                daemon=True,
            ).start()


if __name__ == '__main__':
    main()
