# clients/python/examples/acme/web.py
"""The monitoring web UI of the showcase, as an ASGI app.

Run from `clients/python`:

    uv run --extra web uvicorn examples.acme.web:site --host 127.0.0.1 --port 8600

The web UI checks nobody and this app allows commands. Keep it on the loopback
address. It answers only to the host names of that address.
"""

from __future__ import annotations

from typing import Final

from perennial import AsgiApp, AsyncPerennial, Database, Err, Ok, WebAccess

from .definitions import DEFINITIONS
from .settings import DATABASE


def _build_site() -> AsgiApp:
    """The web UI of an app that serves no runs."""
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=DATABASE.url)):
        case Ok(built):
            return built.ops.web_ui(access=WebAccess.open_to_every_caller(hosts=['localhost', '127.0.0.1']), allow_commands=True)
        case Err(error):
            raise SystemExit(f'invalid Perennial config: {error.problems}')


site: Final[AsgiApp] = _build_site()
