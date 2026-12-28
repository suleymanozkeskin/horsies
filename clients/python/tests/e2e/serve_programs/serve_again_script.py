"""A user program that calls `app.serve()` again after each refusal, until its worker runs and stops.

It prints one line `refused: <CODE>` for each refusal. Its `on_notice` handler writes the type of each event to the file
`PERENNIAL_NOTICE_MARKER_FILE`.
"""

from __future__ import annotations

import asyncio
import pathlib
import sys

import perennial
from tests import environment
from tests.e2e.serve_programs import serve_tasks

SERVE_TRIES = 120
PAUSE_SECONDS = 0.5


def record_notice(event: perennial.FeedEvent) -> None:
    path = pathlib.Path(environment.required_variable('PERENNIAL_NOTICE_MARKER_FILE'))
    with path.open('a', encoding='utf-8') as handle:
        handle.write(f'{type(event).__name__}\n')


async def main() -> int:
    created = perennial.AsyncPerennial.create(
        serve_tasks.DEFINITIONS, database=serve_tasks.database(), worker=serve_tasks.build_worker()
    )
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        app.ops.on_notice(record_notice)
        for _ in range(SERVE_TRIES):
            match await app.serve():
                case perennial.Ok():
                    return 0
                case perennial.Err(reason):
                    sys.stdout.write(f'refused: {reason.code.value}\n')
                    sys.stdout.flush()
                    await asyncio.sleep(PAUSE_SECONDS)
    return 1


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main()))
