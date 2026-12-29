"""A worker app with one shared child of many async seats."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import perennial
from tests import environment
from tests.e2e.statement_costs import programs

SEATS: Final = 32
"""The most seats that still give one thread each to the executor of the event loop."""
DEFINITIONS: Final = perennial.Definitions(tasks=(programs.echo,), workflows=())


def __getattr__(name: str) -> perennial.AsyncPerennial:
    """The worker app `app`, made at its first use: only a worker process has a database in its environment."""
    if name != 'app':
        raise AttributeError(name)
    worker = perennial.Worker(
        'wide',
        shared_async=perennial.SharedAsyncProcesses(count=1, seats_per_process=SEATS, max_drain_time=timedelta(seconds=5)),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = perennial.AsyncPerennial.create(
        DEFINITIONS, database=perennial.Database(url=environment.app_database_url()), worker=worker
    )
    assert isinstance(created, perennial.Ok), created
    return created.value
