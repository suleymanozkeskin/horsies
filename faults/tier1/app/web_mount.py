"""Mounted Python FastAPI monitoring web app for Fault Row L15.

Mounts ``horsies.web.create_monitoring_app(app, authorization_policy=AllowAll())``
under ``/monitoring`` on a FastAPI host app and serves it with ``uvicorn``.
Does no schema initialization on boot.
"""

from __future__ import annotations

import argparse
from typing import Final

import uvicorn
from fastapi import FastAPI

from horsies.web import AllowAll, create_monitoring_app

from faults.tier1.app import instance

DEFAULT_HOST: Final = '0.0.0.0'
DEFAULT_PORT: Final = 8080
MOUNT_PATH: Final = '/monitoring'


def build_host_app() -> FastAPI:
    """Build the FastAPI host app with the Horsies monitoring UI mounted at ``/monitoring``."""
    host_app = FastAPI(title='Horsies Fault Monitoring Host')
    monitoring_app = create_monitoring_app(
        instance.app,
        authorization_policy=AllowAll(),
    )
    host_app.mount(MOUNT_PATH, monitoring_app)
    return host_app


def main() -> None:
    parser = argparse.ArgumentParser(description='Serve the mounted Horsies monitoring web UI.')
    parser.add_argument('--host', default=DEFAULT_HOST)
    parser.add_argument('--port', type=int, default=DEFAULT_PORT)
    args = parser.parse_args()
    uvicorn.run(build_host_app(), host=args.host, port=args.port, log_level='warning')


if __name__ == '__main__':
    main()
