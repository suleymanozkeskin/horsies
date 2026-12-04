"""Tasks + workflow for the child graph priority-binding claim-order e2e.

The child builder returns a direct ``GraphWorkflowSpec(...)`` (built inside the
builder, not through ``app.graph_workflow``) so its scrape node reaches the
engine unbound — the exact path the priority-binding fix corrects. The scrape
node and a direct-send task both target the 'serial' queue (priority 30); under
a single-slot worker their claim order proves the bound priority drives intra-
queue ordering, not a hardcoded 100.

The builders are module-level so the worker subprocess registers them.
"""

from __future__ import annotations

import time

from horsies.core.models.tasks import TaskError
from horsies.core.types.result import Ok, Result
from horsies.core.models.workflow import (
    OnError,
    TaskNode,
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


@app.graph_workflow_builder('pb_priority_child')
def priority_child_builder() -> GraphWorkflowSpec[int]:
    """Child graph built via a DIRECT GraphWorkflowSpec: the unbound path."""
    # Direct GraphWorkflowSpec(...) bypasses the binding of
    # app.graph_workflow(). The scrape node carries queue=None, priority=None
    # until the engine binds it.
    scrape = TaskNode(function=scrape_task, node_id='scrape')
    return GraphWorkflowSpec(
        name='pb_priority_child',
        nodes=[scrape],
        output=scrape,
        on_error=OnError.FAIL,
    )


@app.graph_workflow_builder('pb_priority_parent')
def priority_parent_builder() -> GraphWorkflowSpec[int]:
    """Parent graph: a single child graph node that expands the child above."""
    parent_child_node = priority_child_builder.node(node_id='pb_parent_child')()
    return app.graph_workflow(
        nodes=[parent_child_node],
        output=parent_child_node,
        on_error=OnError.FAIL,
    )
