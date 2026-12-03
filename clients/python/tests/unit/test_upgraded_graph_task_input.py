"""A graph node task that 0.8.2 enqueued, read by a Python worker of this build after the upgrade.

The fixture ``core/tests/fixtures/upgrade_from_0_8_2/graph_node_task_input.json``
holds the input that a 0.8.2 enqueue stored and the text that a claim reads
after the upgrade (migration 1037 writes the new stored keys). The core test
``broker::migrations::tests::a_graph_task_of_0_8_2_reads_its_context_after_the_upgrade``
writes the first text with the 0.8.2 writer, runs ``horsies upgrade``, claims
the task and checks the second text. The Python claim reads the same column
through the same core claim (``ClaimedRowRecord.input``). This test gives the
second text to the worker entry of the child, as a Python worker does.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

import json
import uuid
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Final
from unittest.mock import MagicMock, patch

import pytest
from pydantic import SecretStr

from horsies.core.app import Horsies
from horsies.core.codec.json_io import loads_json
from horsies.core.codec.typed import decode_task_result
from horsies.core.models.app import AppConfig
from horsies.core.models.broker import PostgresConfig
from horsies.core.models.outage_tolerance import OutageTolerance
from horsies.core.models.outcome import Failed, Succeeded
from horsies.core.models.tasks import TaskError
from horsies.core.models.workflow import NodeKey, WorkflowContext
from horsies.core.types.result import Err, Ok, Result
from horsies.core.worker import child_runner
from horsies.core.worker.child_frames import NoTraceCarrier
from horsies.core.worker.child_runner import RunTheTask
from horsies.core.worker.run_return import NotInWorkflow, StartedRunning
from horsies.core.worker.task_loop import TaskLoop
from tests.fixtures.run_return import wire_of

pytestmark = [pytest.mark.unit]

_REPO_ROOT: Final = Path(__file__).resolve().parents[4]
_FIXTURE: Final = (
    _REPO_ROOT
    / 'core'
    / 'tests'
    / 'fixtures'
    / 'upgrade_from_0_8_2'
    / 'graph_node_task_input.json'
)

_CLAIMED_AT: Final = datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc)

_STARTED: Final = StartedRunning(
    datetime(2026, 12, 3, 9, 0, 1, tzinfo=timezone.utc),
    NotInWorkflow(),
)
"""The start that the stubbed RUNNING update returns."""


@dataclass(frozen=True)
class _UpgradedGraphTaskInput:
    """The members of the fixture that this test reads."""

    run_id: str
    node_index: int
    task_name: str
    upstream_node_id: str
    upstream_task_name: str
    upstream_value: str
    value: int
    after_the_upgrade: str


def _fixture() -> _UpgradedGraphTaskInput:
    document = json.loads(_FIXTURE.read_text(encoding='utf-8'))
    return _UpgradedGraphTaskInput(
        run_id=document['run_id'],
        node_index=document['node_index'],
        task_name=document['task_name'],
        upstream_node_id=document['upstream_node_id'],
        upstream_task_name=document['upstream_task_name'],
        upstream_value=document['upstream_value'],
        value=document['value'],
        after_the_upgrade=document['after_the_upgrade'],
    )


def _app() -> Horsies:
    return Horsies(
        AppConfig(
            database_outage_tolerance=OutageTolerance.none(),
            idempotency_key_horizon=timedelta(days=1),
            database=PostgresConfig(
                database_url=SecretStr('postgresql://user:password@localhost/unused'),
            ),
        ),
    )


def test_a_graph_task_of_0_8_2_reads_its_context_after_the_upgrade() -> None:
    vector = _fixture()
    app = _app()

    @app.task(vector.upstream_task_name)
    def upstream() -> Result[str, TaskError]:
        return Ok(vector.upstream_value)

    @app.task(vector.task_name)
    def reads_context(
        *,
        value: int,
        workflow_context: WorkflowContext | None = None,
    ) -> Result[str, TaskError]:
        assert workflow_context is not None
        match workflow_context.result_for(NodeKey[str](vector.upstream_node_id)):
            case Succeeded(value=upstream_value):
                return Ok(
                    f'{workflow_context.workflow_id}:{workflow_context.node_index}'
                    f':{value}:{upstream_value}',
                )
            case Failed(error=upstream_error):
                return Err(upstream_error)

    assert upstream.task_name == vector.upstream_task_name
    task_loop = TaskLoop()
    with ExitStack() as stack:
        stack.enter_context(
            patch.object(
                child_runner,
                '_confirm_ownership_and_set_running',
                MagicMock(return_value=_STARTED),
            ),
        )
        stack.enter_context(
            patch.object(child_runner, 'get_current_app', MagicMock(return_value=app)),
        )
        ran, payload, reason = wire_of(
            child_runner._run_task_entry(
                task_name=reads_context.task_name,
                input_json=vector.after_the_upgrade,
                task_id=uuid.UUID(int=1),
                master_worker_id='worker',
                work=RunTheTask(),
                claimed_at=_CLAIMED_AT,
                task_loop=task_loop,
                orphan_self_heal=True,
                queue_name='default',
                attempt=1,
                trace=NoTraceCarrier(),
            ),
        )
    task_loop.close()

    assert (ran, reason) == (True, None)
    assert decode_task_result(loads_json(payload).unwrap(), str) == Succeeded(
        f'{vector.run_id}:{vector.node_index}:{vector.value}:{vector.upstream_value}',
    )
