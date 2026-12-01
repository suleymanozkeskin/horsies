"""Mounted Python FastAPI monitoring web app and observe-only Horsies app for Fault Row L15.

Builds ``observe_app`` with ``SchemaMode.OBSERVE_ONLY`` so neither the mounted
monitoring UI (``/monitoring``) nor standalone ``horsies metrics`` executes any
schema DDL, matching the Rust (``SchemaMode::ObserveOnly``) and TypeScript
(``schemaMode: "OBSERVE_ONLY"``) mounts.
"""

from __future__ import annotations

import argparse
from typing import Final

import uvicorn
from fastapi import FastAPI

from horsies import Horsies, SchemaMode
from horsies.web import AllowAll, create_monitoring_app

from faults.tier1.app.config import build_app_config

DEFAULT_HOST: Final = '0.0.0.0'
DEFAULT_PORT: Final = 8080
MOUNT_PATH: Final = '/monitoring'

observe_app = Horsies(
    config=build_app_config(),
    schema_mode=SchemaMode.OBSERVE_ONLY,
)


def build_host_app() -> FastAPI:
    """Build the FastAPI host app with the Horsies monitoring UI mounted at ``/monitoring``."""
    host_app = FastAPI(title='Horsies Fault Monitoring Host')
    monitoring_app = create_monitoring_app(
        observe_app,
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
