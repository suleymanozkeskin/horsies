"""The app of `horsies worker` for a program that finds horsies in a folder that it added to `sys.path`."""

from __future__ import annotations

import horsies
from tests.e2e.serve_programs import serve_tasks


def _build_app() -> horsies.Horsies:
    created = horsies.Horsies.create(serve_tasks.DEFINITIONS, database=serve_tasks.database(), worker=serve_tasks.build_worker())
    assert isinstance(created, horsies.Ok), created
    return created.value


def __getattr__(name: str) -> horsies.Horsies:
    match name:
        case 'app':
            return _build_app()
        case _:
            raise AttributeError(name)
