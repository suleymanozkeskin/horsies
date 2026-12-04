'''Workflow definitions for PgBouncer e2e smoke tests.'''

from __future__ import annotations

from horsies.core.models.workflow import GraphWorkflowSpec, TaskNode
from tests.e2e.tasks.instance_pgbouncer import app
from tests.e2e.tasks.pgbouncer_tasks import workflow_step


@app.graph_workflow_builder("pgbouncer_e2e_smoke")
def smoke_builder() -> GraphWorkflowSpec[int]:
    node_step = TaskNode(function=workflow_step, kwargs={"value": 41})
    return app.graph_workflow(nodes=[node_step], output=node_step)
