"""Mounted monitoring web UI for Fault Row L15 on the redesigned public API."""

from __future__ import annotations

import argparse
from typing import Final

from fastapi import FastAPI

import perennial

from faults.tier1.app.config import build_app_config
from faults.tier1.app.instance import definitions

DEFAULT_HOST: Final = '0.0.0.0'
DEFAULT_PORT: Final = 8080
MOUNT_PATH: Final = '/monitoring'
# The names under which the lab reaches this process: its service in the compose file, and the host of a local run.
SERVED_HOSTS: Final = ('web-python', 'localhost', '127.0.0.1')


def _observe_app() -> perennial.AsyncPerennial:
    cfg = build_app_config()
    created = perennial.AsyncPerennial.create(
        definitions,
        database=cfg.database,
        telemetry=cfg.telemetry,
    )
    if not isinstance(created, perennial.Ok):
        raise RuntimeError(f'fault observe app create refused: {created.error}')
    return created.value


observe_app = _observe_app()


def build_host_app() -> FastAPI:
    """Build the FastAPI host app with the read-only monitoring UI mounted at ``/monitoring``."""
    host_app = FastAPI(title='Perennial Fault Monitoring Host')
    host_app.mount(MOUNT_PATH, observe_app.ops.web_ui(access=perennial.WebAccess.open_to_every_caller(hosts=SERVED_HOSTS), allow_commands=True))
    return host_app


def main() -> None:
    import uvicorn

    parser = argparse.ArgumentParser(description='Serve the mounted Perennial monitoring web UI.')
    parser.add_argument('--host', default=DEFAULT_HOST)
    parser.add_argument('--port', type=int, default=DEFAULT_PORT)
    args = parser.parse_args()
    uvicorn.run(build_host_app(), host=args.host, port=args.port, log_level='warning')


if __name__ == '__main__':
    main()
