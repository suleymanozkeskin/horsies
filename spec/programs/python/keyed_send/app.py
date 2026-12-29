"""Registry, worker profile and app builders for keyed_send."""

import os
from datetime import timedelta

from perennial import (
    AsyncPerennial,
    Database,
    Definitions,
    Err,
    InvalidConfig,
    Ok,
    SharedAsyncProcesses,
    Worker,
)

from .tasks import generate_report

DEFINITIONS = Definitions(tasks=(generate_report,))
WORKER = Worker(
    "reports-worker",
    shared_async=SharedAsyncProcesses(
        count=1,
        seats_per_process=16,
        max_drain_time=timedelta(seconds=30),
    ),
)


def build_sender_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    """The sender-only app: no worker."""
    return AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]))


def build_worker_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    """The app of the worker process."""
    return AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER)
