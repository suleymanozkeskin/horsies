"""A user program that serves with the `Telemetry.logs` named by `SERVE_PROGRAM_LOGS` (`TEXT` or `JSON`).

It configures its own `logging` handler on the root logger, which writes `PROGRAM-HANDLER <logger> <message>` lines to
stderr at INFO, and registers an event handler that raises, so the handler child logs one failure record.
"""

from __future__ import annotations

import asyncio
import logging
import sys

import perennial
from tests import environment
from tests.e2e.serve_programs import serve_tasks

PROGRAM_HANDLER_PREFIX = 'PROGRAM-HANDLER'
"""The start of each line that the program's own `logging` handler writes."""

PROGRAM_LOGGER = 'program'
"""The logger of the program's own record."""

PROGRAM_RECORD = 'the program starts'
"""The message of the program's own record."""


def configure_program_logging() -> None:
    """One stderr handler on the root logger at INFO, as a user program configures `logging`."""
    handler = logging.StreamHandler(sys.stderr)
    handler.setFormatter(logging.Formatter(f'{PROGRAM_HANDLER_PREFIX} %(name)s %(message)s'))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(logging.INFO)


def refusing_handler(event: perennial.FeedEvent) -> None:
    """An event handler that raises for every event: the handler child logs its first failure."""
    raise RuntimeError(f'the handler refuses {type(event).__name__}')


async def main() -> int:
    configure_program_logging()
    logging.getLogger(PROGRAM_LOGGER).info(PROGRAM_RECORD)
    logs = perennial.LogFormat(environment.required_variable('SERVE_PROGRAM_LOGS'))
    created = perennial.AsyncPerennial.create(
        serve_tasks.DEFINITIONS,
        database=serve_tasks.database(),
        worker=serve_tasks.build_worker(),
        telemetry=perennial.Telemetry(logs=logs),
    )
    assert isinstance(created, perennial.Ok), created
    async with created.value as app:
        app.ops.on_notice(refusing_handler)
        stopped = await app.serve()
    sys.stdout.write(f'serve ended: {stopped!r}\n')
    return 0 if isinstance(stopped, perennial.Ok) else 1


if __name__ == '__main__':
    raise SystemExit(asyncio.run(main()))
