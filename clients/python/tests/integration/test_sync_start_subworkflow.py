"""A sync start of a workflow whose root is a child graph node runs the
child's builder.

The sync start (``GraphWorkflowSpec.start``, ``start_workflow``) calls
``CoreHandle.start_workflow`` on the calling thread with the GIL released.
The core builds the pre-built child of the child graph root through the
broker's child spec source, which runs the builder on the core's callback
thread while the calling thread waits. The start runs on a thread with no
event loop, as in a sync application, and is bounded by
``START_BOUND_SECONDS``: a calling thread that held the GIL would never let
the build run.
"""

from __future__ import annotations
from datetime import timedelta

import asyncio
import threading
import uuid
from collections.abc import Callable, Generator
from dataclasses import dataclass
from typing import Final

import pytest
from pydantic import SecretStr

from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.app import Horsies
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.queues import QueueMode
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import (
    GraphWorkflowNode,
    TaskNode,
    GraphWorkflowSpec,
)
from horsies.core.types.result import Ok, Result, is_ok
from tests.graph_builders import build_graph
from tests.integration.conftest import DB_URL
from tests.schema_install_support import app_on

pytestmark = [pytest.mark.integration]

START_BOUND_SECONDS: Final = 60.0
"""The longest wait for the sync start on its thread."""

CHILD_VALUE: Final = 7
"""The node input of the child graph root, passed to the builder."""


@dataclass(frozen=True)
class BuildSeen:
    """One run of the child's builder: its input and its thread."""

    value: int
    thread_id: int


SEEN: list[BuildSeen] = []
SEEN_LOCK = threading.Lock()

APP: Final = Horsies(
    AppConfig(
        database_outage_tolerance=OutageTolerance.none(),
        idempotency_key_horizon=timedelta(days=1),
        queue_mode=QueueMode.DEFAULT,
        database=PostgresConfig(database_url=SecretStr(DB_URL)),
    ),
)


@APP.task(name='sync_start_subworkflow.value')
def value_task(*, value: int) -> Result[int, TaskError]:
    return Ok(value)


@APP.graph_workflow_builder('sync_start_subworkflow.child')
def sync_start_child(*, value: int) -> GraphWorkflowSpec[int]:
    """A child of one task node; its build records each run."""
    with SEEN_LOCK:
        SEEN.append(BuildSeen(value=value, thread_id=threading.get_ident()))
    node: TaskNode[int] = TaskNode(function=value_task, kwargs={'value': value})
    return APP.graph_workflow(nodes=[node], output=node)


@pytest.fixture(scope='module')
def schema_ready() -> None:
    """Create the schema with a default broker, then close that broker."""

    async def initialize() -> None:
        installing_app = app_on(PostgresConfig(database_url=SecretStr(DB_URL)))
        broker = installing_app.get_broker()
        initialized = await installing_app.install_schema_async()
        closed = await broker.close_async()
        assert initialized.is_ok(), initialized
        assert closed.is_ok(), closed

    asyncio.run(initialize())


@pytest.fixture
def registered_child(schema_ready: None) -> Generator[None, None, None]:
    """The child builder is registered at import; the build records start empty."""
    with SEEN_LOCK:
        SEEN.clear()
    yield
    closed = APP.get_broker().close()
    assert closed.is_ok(), closed


def _on_a_thread[T](call: Callable[[], T]) -> tuple[T, int]:
    """Run ``call`` on a new thread with no event loop; fail if it does not
    return within ``START_BOUND_SECONDS``. Returns its value and the thread id."""
    box: list[tuple[T, int]] = []
    thread = threading.Thread(
        target=lambda: box.append((call(), threading.get_ident())), daemon=True,
    )
    thread.start()
    thread.join(START_BOUND_SECONDS)
    match box:
        case [outcome]:
            return outcome
        case _:
            pytest.fail(f'the sync start did not return within {START_BOUND_SECONDS} s')


def test_a_sync_start_with_a_child_graph_root_runs_the_builder(
    registered_child: None,
) -> None:
    root: GraphWorkflowNode[int] = sync_start_child.node()(value=CHILD_VALUE)
    spec = build_graph(
        APP,
        'sync_start_subworkflow.parent',
        nodes=[root],
        output=root,
    )
    workflow_id = str(uuid.uuid4())

    started, caller_thread_id = _on_a_thread(lambda: spec.start(workflow_id))

    assert is_ok(started), started
    handle = started.ok_value
    assert handle.workflow_id == uuid.UUID(workflow_id)
    with SEEN_LOCK:
        seen = list(SEEN)
    # The builder ran once, with the node input, on a thread other than the
    # caller's: the core's callback thread, while the caller waited.
    assert [build.value for build in seen] == [CHILD_VALUE]
    assert seen[0].thread_id != caller_thread_id
    # The start wrote the pre-built child of the root.
    tasks, _ = _on_a_thread(handle.nodes)
    assert is_ok(tasks), tasks
    [node] = tasks.ok_value
    assert node.child_run_id is not None
    cancelled, _ = _on_a_thread(handle.cancel)
    assert is_ok(cancelled), cancelled
