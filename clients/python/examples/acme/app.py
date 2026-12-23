# clients/python/examples/acme/app.py
"""The Acme Clothing horsies app and its worker.

Run from `clients/python`:

    uv run horsies check examples.acme.app:app
    uv run horsies worker examples.acme.app:app

The worker also runs the schedules. Building the app opens no connection.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final

from horsies import (
    Database,
    Err,
    Horsies,
    IsolatedProcesses,
    Ok,
    Scheduler,
    SharedThreadProcesses,
    Worker,
    WorkflowPolicy,
)

from .definitions import DEFINITIONS
from .settings import DATABASE

# Twelve isolated children for the tasks of the orders: steady places an order
# every 4 to 8 s, and each one needs about 30 s of isolated work. One shared
# child with thread seats runs the other tasks and the workflow wake-ups.
WORKER: Final[Worker] = Worker(
    'acme',
    isolated=IsolatedProcesses(count=12),
    shared_thread=SharedThreadProcesses(
        count=1,
        seats_per_process=32,
        max_drain_time=timedelta(seconds=30),
    ),
    workflows=WorkflowPolicy(wake_up_crash_limit=3),
)


def _build_app() -> Horsies:
    """The app of the Acme database. Exits with the problems of an invalid config."""
    match Horsies.create(
        DEFINITIONS,
        database=Database(url=DATABASE.url),
        worker=WORKER,
        scheduler=Scheduler(check_interval=timedelta(seconds=1)),
    ):
        case Ok(built):
            return built
        case Err(error):
            raise SystemExit(f'invalid horsies config: {error.problems}')


app: Final[Horsies] = _build_app()
