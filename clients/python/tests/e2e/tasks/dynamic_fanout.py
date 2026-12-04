"""E2E tasks for the dynamic fan-out example in the subworkflows docs.

The child graph ``shard_report`` is built at run time by
the ``shard_report`` graph workflow builder from the result of ``list_shards``. It has one
count node per shard and a fan-in node that reads the shard results through
``graph_context.result_for(NodeKey(...))``. The shapes follow the example in
``website/src/content/docs/concepts/workflows/subworkflows.md``
("Dynamic Fan-Out with ``args_from``").
"""

from __future__ import annotations

from horsies import (
    Err,
    Failed,
    NodeKey,
    Ok,
    Result,
    Succeeded,
    TaskError,
    TaskNode,
    TaskOutcome,
    GraphContext,
    GraphWorkflowSpec,
    from_node,
)

from tests.e2e.tasks.instance_dynamic_fanout import app

FANOUT_TENANT_ID = 'tenant-1'
FANOUT_SHARD_SUFFIXES = ('a', 'b', 'c')


@app.task(name='e2e_fanout_ready')
def ready_task() -> Result[str, TaskError]:
    """Readiness probe for the fan-out worker."""
    return Ok('ready')


@app.task(name='e2e_fanout_list_shards')
def list_shards(*, tenant_id: str) -> Result[list[str], TaskError]:
    return Ok([f'{tenant_id}-{suffix}' for suffix in FANOUT_SHARD_SUFFIXES])


@app.task(name='e2e_fanout_count_shard_rows')
def count_shard_rows(*, shard: str) -> Result[int, TaskError]:
    return Ok(len(shard))


@app.task(name='e2e_fanout_sum_shard_rows')
def sum_shard_rows(
    *,
    shard_count: int,
    graph_context: GraphContext | None = None,
) -> Result[int, TaskError]:
    if graph_context is None:
        return Err(
            TaskError(code='NO_CONTEXT', message='graph_context is missing'),
        )
    total = 0
    for position in range(shard_count):
        match graph_context.result_for(NodeKey[int](f'shard_{position}')):
            case Failed(error):
                return Err(error)
            case Succeeded(rows):
                total += rows
    return Ok(total)


@app.graph_workflow_builder('e2e_fanout_shard_report')
def shard_report(
    *,
    shards: TaskOutcome[list[str], TaskError],
) -> GraphWorkflowSpec[int]:
    """Child graph. Its shape depends on the result of list_shards."""
    match shards:
        case Failed():
            raise ValueError('shard_report needs the shard list')
        case Succeeded(shard_names):
            pass

    count_nodes: list[TaskNode[int]] = [
        count_shard_rows.node(node_id=f'shard_{position}')(shard=shard_name)
        for position, shard_name in enumerate(shard_names)
    ]
    total = sum_shard_rows.node(
        waits_for=list(count_nodes),
        graph_context_from=list(count_nodes),
        node_id='total',
    )(shard_count=len(count_nodes))
    return app.graph_workflow(
        nodes=[*count_nodes, total],
        output=total,
    )


shard_report.add_check_case(shards=Succeeded(['tenant-1-a', 'tenant-1-b']))


@app.graph_workflow_builder('e2e_fanout_tenant_report')
def tenant_report() -> GraphWorkflowSpec[int]:
    """Parent graph: list the shards, then build the child from the list."""
    shards = list_shards.node(node_id='shards')(tenant_id=FANOUT_TENANT_ID)
    report = shard_report.node(node_id='report')(shards=from_node(shards))
    return app.graph_workflow(nodes=[shards, report], output=report)
