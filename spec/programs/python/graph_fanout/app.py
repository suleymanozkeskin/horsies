"""Registry, worker profile and app builders for graph_fanout."""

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
    WorkflowPolicy,
)

from .tasks import process_file, summarize
from .workflow import process_batch

DEFINITIONS = Definitions(
    tasks=(process_file, summarize),
    workflows=(process_batch,),
)
WORKER = Worker(
    "batch-worker",
    shared_async=SharedAsyncProcesses(
        count=1,
        seats_per_process=32,
        max_drain_time=timedelta(seconds=30),
    ),
    workflows=WorkflowPolicy(wake_up_crash_limit=3),
)


def build_caller_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    """The sender-only app: no worker."""
    return AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]))


def build_worker_app() -> Ok[AsyncPerennial] | Err[InvalidConfig]:
    """The app of the worker process."""
    return AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER)
