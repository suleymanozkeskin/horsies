"""A worker app with one shared child of many async seats."""

from __future__ import annotations

from datetime import timedelta
from typing import Final

import horsies
from tests import environment
from tests.e2e.statement_costs import programs

SEATS: Final = 32
"""The most seats that still give one thread each to the executor of the event loop."""
DEFINITIONS: Final = horsies.Definitions(tasks=(programs.echo,), workflows=())


def __getattr__(name: str) -> horsies.AsyncHorsies:
    """The worker app `app`, made at its first use: only a worker process has a database in its environment."""
    if name != 'app':
        raise AttributeError(name)
    worker = horsies.Worker(
        'wide',
        shared_async=horsies.SharedAsyncProcesses(count=1, seats_per_process=SEATS, max_drain_time=timedelta(seconds=5)),
        shutdown_wait_limit=timedelta(seconds=10),
    )
    created = horsies.AsyncHorsies.create(
        DEFINITIONS, database=horsies.Database(url=environment.app_database_url()), worker=worker
    )
    assert isinstance(created, horsies.Ok), created
    return created.value
