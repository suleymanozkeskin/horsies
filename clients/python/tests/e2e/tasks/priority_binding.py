"""Tasks + workflow for the subworkflow priority-binding claim-order e2e.

The child workflow's ``build_with`` returns a direct ``GraphWorkflowSpec(...)`` (the
documented parameterized-subworkflow pattern) so its scrape node reaches the
engine unbound — the exact path the priority-binding fix corrects. The scrape
node and a direct-send task both target the 'serial' queue (priority 30); under
a single-slot worker their claim order proves the bound priority drives intra-
queue ordering, not a hardcoded 100.

Module-scope spec/nodes are required so the worker subprocess resolves indices.
"""

from __future__ import annotations

import time
from typing import Any

from horsies.core.app import Horsies
from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Ok, Result
from horsies.core.models.workflow import (
    OnError,
    SubWorkflowNode,
    TaskNode,
    WorkflowDefinition,
    GraphWorkflowSpec,
)

from tests.e2e.tasks.instance_priority_binding import app


@app.task(name='pb_ready', queue='ctrl')
def ready_task() -> Result[str, TaskError]:
    """Readiness probe on the control queue (never holds the serial slot)."""
    return Ok('ready')


@app.task(name='pb_blocker', queue='serial')
def blocker_task(*, duration_ms: int) -> Result[str, TaskError]:
    """Occupies the single serial slot so scrape + direct queue behind it."""
    time.sleep(duration_ms / 1000)
    return Ok(f'blocked_{duration_ms}')


@app.task(name='pb_scrape', queue='serial')
def scrape_task() -> Result[int, TaskError]:
    """Subworkflow child task on the serial queue (priority 30 when bound)."""
    time.sleep(0.05)
    return Ok(1)


@app.task(name='pb_direct', queue='serial')
def direct_task() -> Result[int, TaskError]:
    """Direct-send task on the serial queue; .send() resolves priority to 30."""
    time.sleep(0.05)
    return Ok(2)


class PriorityChildWorkflow(WorkflowDefinition[int]):
    """Child workflow built via a DIRECT GraphWorkflowSpec — the unbound path."""

    name = 'pb_priority_child'
    definition_key = 'tests.e2e.pb.priority_child.v1'

    @classmethod
    def build_with(cls, app: Horsies, **params: Any) -> GraphWorkflowSpec[int]:
        # Direct GraphWorkflowSpec(...) — bypasses app.workflow() binding, exactly
        # like the documented parameterized-subworkflow pattern. The scrape node
        # carries queue=None, priority=None until the engine binds it.
        scrape = TaskNode(function=scrape_task, node_id='scrape')
        return GraphWorkflowSpec(
            name=cls.name,
            nodes=[scrape],
            output=scrape,
            on_error=OnError.FAIL,
        )


# Module-scope parent spec: a single SubWorkflowNode expanding the child above.
_parent_child_node = SubWorkflowNode(
    workflow_definition=PriorityChildWorkflow,
    node_id='pb_parent_child',
)
spec_priority_parent = app.workflow(
    name='pb_priority_parent',
    nodes=[_parent_child_node],
    output=_parent_child_node,
    on_error=OnError.FAIL,
    definition_key='tests.e2e.pb.priority_parent.v1',
)
