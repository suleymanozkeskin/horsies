"""Registry, worker profile and app builders for durable_order."""

import os
from datetime import timedelta

from horsies import (
    AsyncHorsies,
    Database,
    Definitions,
    Err,
    InvalidConfig,
    Ok,
    SharedAsyncProcesses,
    Worker,
    WorkflowPolicy,
)

from .tasks import refund_payment, release_stock, reserve_stock, ship_order
from .workflow import process_order

DEFINITIONS = Definitions(
    tasks=(reserve_stock, release_stock, ship_order, refund_payment),
    workflows=(process_order,),
)
WORKER = Worker(
    "orders-worker",
    shared_async=SharedAsyncProcesses(
        count=1,
        seats_per_process=32,
        max_drain_time=timedelta(seconds=30),
    ),
    workflows=WorkflowPolicy(wake_up_crash_limit=3),
)


def build_caller_app() -> Ok[AsyncHorsies] | Err[InvalidConfig]:
    """The sender-only app: no worker."""
    return AsyncHorsies.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]))


def build_worker_app() -> Ok[AsyncHorsies] | Err[InvalidConfig]:
    """The app of the worker process."""
    return AsyncHorsies.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER)
