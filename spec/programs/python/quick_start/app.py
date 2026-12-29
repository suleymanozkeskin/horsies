"""Registry, worker profile and app builder for quick_start."""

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

from .tasks import send_welcome_email

DEFINITIONS = Definitions(tasks=(send_welcome_email,))
WORKER = Worker(
    "quick-start-worker",
    shared_async=SharedAsyncProcesses(
        count=1,
        seats_per_process=16,
        max_drain_time=timedelta(seconds=30),
    ),
)


def build_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    """The app of this program: it sends, and its worker serves."""
    return AsyncPerennial.create(
        DEFINITIONS,
        database=Database(url=os.environ["DATABASE_URL"]),
        worker=WORKER,
    )
