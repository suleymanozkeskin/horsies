"""The app of `perennial worker` for a program that finds Perennial in a folder that it added to `sys.path`."""

from __future__ import annotations

import perennial
from tests.e2e.serve_programs import serve_tasks


def _build_app() -> perennial.Perennial:
    created = perennial.Perennial.create(serve_tasks.DEFINITIONS, database=serve_tasks.database(), worker=serve_tasks.build_worker())
    assert isinstance(created, perennial.Ok), created
    return created.value


def __getattr__(name: str) -> perennial.Perennial:
    match name:
        case 'app':
            return _build_app()
        case _:
            raise AttributeError(name)
