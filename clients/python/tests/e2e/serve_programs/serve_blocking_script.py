"""A user program: `app.serve()` of a blocking `Perennial` app (run as a script file)."""

from __future__ import annotations

import sys

import perennial
from tests.e2e.serve_programs import serve_tasks


def main() -> int:
    created = perennial.Perennial.create(
        serve_tasks.DEFINITIONS, database=serve_tasks.database(), worker=serve_tasks.build_worker()
    )
    assert isinstance(created, perennial.Ok), created
    with created.value as app:
        stopped = app.serve()
    sys.stdout.write(f'serve ended: {stopped!r}\n')
    return 0 if isinstance(stopped, perennial.Ok) else 1


if __name__ == '__main__':
    raise SystemExit(main())
