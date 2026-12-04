---
title: Workflow Patterns
section: python
summary: Real-world workflow patterns for production use.
related: [03-defining-workflows, 04-scheduling]
tags: [quickstart, workflows, patterns]
---

## Overview

This page demonstrates common workflow patterns for production scenarios. Each pattern shows:

- When to use it
- How to construct the DAG
- Type inference with `reveal_type()`

## Dynamic Workflow Building

Build workflows conditionally based on runtime flags. Useful when workflow structure depends on input data or feature flags.

<!-- check: skip partial -- imports a placeholder module -->
```python
from typing import Any
from horsies import Err, Ok, TaskNode, GraphWorkflowNode, GraphWorkflowSpec, OnError
from .config import app
from .tasks import (
    validate_order,
    check_inventory,
    check_address,
)

@app.graph_workflow_builder("order_workflow")
def order_workflow(
    *,
    order: Order,
    include_inventory_check: bool = True,
    include_address_validation: bool = True,
) -> GraphWorkflowSpec[Any]:
    nodes: list[TaskNode[Any] | GraphWorkflowNode[Any]] = []
    prev_node: TaskNode[Any] | None = None
    output_node: TaskNode[Any] | None = None

    node_validate: TaskNode[Any] = TaskNode(
        function=validate_order,
        kwargs={'order': order},
        node_id="validate_order",
    )
    reveal_type(node_validate)  # TaskNode[Any]
    nodes.append(node_validate)
    prev_node = node_validate
    output_node = node_validate

    if include_inventory_check:
        node_inventory: TaskNode[Any] = TaskNode(
            function=check_inventory,
            waits_for=[prev_node] if prev_node else [],
            args_from={"order_result": prev_node} if prev_node else {},
            node_id="check_inventory",
        )
        nodes.append(node_inventory)
        prev_node = node_inventory
        output_node = node_inventory

    if include_address_validation:
        node_address: TaskNode[Any] = TaskNode(
            function=check_address,
            # An args_from source must also be in waits_for (HRS-008).
            waits_for=[prev_node] if prev_node is node_validate else [prev_node, node_validate],
            args_from={"order_result": node_validate},
            node_id="check_address",
        )
        nodes.append(node_address)
        output_node = node_address

    return app.graph_workflow(
        nodes=nodes,
        output=output_node,
        on_error=OnError.FAIL,
    )


def start_order_workflow(order: Order) -> None:
    workflow = order_workflow.build(order=order)
    reveal_type(workflow)  # GraphWorkflowSpec[Any]

    match workflow.start():
        case Err(start_error):
            raise RuntimeError(start_error.message)
        case Ok(handle):
            pass
    reveal_type(handle)  # GraphWorkflowHandle

    # Wait for workflow completion
    result = handle.get(wait_ms=30000)
    reveal_type(result)  # ReadResult[Any, TaskError]
```

## Fan-Out Pattern (Parallel Execution)

Run many independent tasks in parallel. Queue `max_concurrency` controls parallelism.

<!-- check: skip partial -- uses names that the page does not define -->
```python
from horsies import Err, Ok, Result, TaskError
from horsies import TaskNode, AnyNode, GraphWorkflowSpec

# List of warehouse sync tasks
ALL_WAREHOUSE_TASKS = [
    sync_warehouse_berlin,
    sync_warehouse_munich,
    sync_warehouse_hamburg,
    sync_warehouse_frankfurt,
    sync_warehouse_cologne,
]

@app.graph_workflow_builder('warehouse_sync')
def warehouse_sync() -> GraphWorkflowSpec[WarehouseSyncResult]:
    # Create nodes with node_id from task name
    nodes: list[AnyNode] = [
        TaskNode(function=task, node_id=task.task_name)
        for task in ALL_WAREHOUSE_TASKS[:-1]
    ]

    # Keep a typed reference to the last node, the output of the workflow
    last_node: TaskNode[WarehouseSyncResult] = TaskNode(
        function=ALL_WAREHOUSE_TASKS[-1],
        node_id=ALL_WAREHOUSE_TASKS[-1].task_name,
    )
    reveal_type(last_node)  # TaskNode[WarehouseSyncResult]
    nodes.append(last_node)

    # No waits_for = all run in parallel
    # Queue max_concurrency limits simultaneous execution
    return app.graph_workflow(
        nodes=nodes,
        output=last_node,
    )


@app.task('sync_all_warehouses', queue='low')
def sync_all_warehouses_task() -> Result[dict[str, int], TaskError]:
    workflow = warehouse_sync.build()
    reveal_type(workflow)  # GraphWorkflowSpec[WarehouseSyncResult]

    match workflow.start():
        case Err(start_error):
            raise RuntimeError(start_error.message)
        case Ok(handle):
            pass
    reveal_type(handle)  # GraphWorkflowHandle

    # Wait for workflow completion
    result = handle.get(wait_ms=60000)
    reveal_type(result)  # ReadResult[WarehouseSyncResult, TaskError]

    return Ok({'warehouses_synced': len(ALL_WAREHOUSE_TASKS)})
```

## Linear Chain Pattern

Sequential execution where each task waits for the previous.

Key is to use `waits_for` with one of the target previous nodes.

<!-- check: skip partial -- imports a placeholder module -->
```python
from horsies import GraphWorkflowSpec
from .tasks import (
    validate_order,
    check_inventory,
    reserve_inventory,
    create_shipment,
    send_notification,
    update_tracking,
)

@app.graph_workflow_builder("fulfillment")
def fulfillment_workflow(*, order: Order) -> GraphWorkflowSpec[TrackingResult]:
    node_validate: TaskNode[ValidatedOrder] = TaskNode(
        function=validate_order,
        kwargs={'order': order},
        node_id="validate_order",
    )
    reveal_type(node_validate)  # TaskNode[ValidatedOrder]

    node_inventory = TaskNode(
        function=check_inventory,
        waits_for=[node_validate],
        args_from={"order_result": node_validate},
        node_id="check_inventory",
    )
    node_reserve = TaskNode(
        function=reserve_inventory,
        waits_for=[node_inventory],
        args_from={"inventory_result": node_inventory},
        node_id="reserve_inventory",
    )
    node_shipment = TaskNode(
        function=create_shipment,
        waits_for=[node_reserve],
        args_from={"reservation_result": node_reserve},
        node_id="create_shipment",
    )
    node_notify = TaskNode(
        function=send_notification,
        waits_for=[node_shipment],
        args_from={"shipment_result": node_shipment},
        node_id="send_notification",
    )
    node_tracking: TaskNode[TrackingResult] = TaskNode(
        function=update_tracking,
        waits_for=[node_notify],
        args_from={"notification_result": node_notify},
        node_id="update_tracking",
    )
    reveal_type(node_tracking)  # TaskNode[TrackingResult]

    return app.graph_workflow(
        nodes=[
            node_validate,
            node_inventory,
            node_reserve,
            node_shipment,
            node_notify,
            node_tracking,
        ],
        output=node_tracking,
        on_error=OnError.FAIL,
    )


def start_fulfillment(order: Order) -> None:
    workflow = fulfillment_workflow.build(order=order)
    reveal_type(workflow)  # GraphWorkflowSpec[TrackingResult]

    workflow.start()  # Fire-and-forget (Result discarded)
```

## Fire-and-Forget Pattern

Start a workflow without waiting for completion. Useful for background processing.

<!-- check: skip partial -- uses names that the page does not define -->
```python
from horsies import Err, GraphWorkflowSpec, Ok

@app.graph_workflow_builder("shipment_tracking")
def shipment_tracking(*, shipment_id: str) -> GraphWorkflowSpec[NotificationResult]:
    node_fetch: TaskNode[CarrierStatus] = TaskNode(
        function=fetch_carrier_status,
        kwargs={'shipment_id': shipment_id},
        node_id="fetch_carrier_status",
    )
    reveal_type(node_fetch)  # TaskNode[CarrierStatus]

    node_update = TaskNode(
        function=update_shipment_status,
        waits_for=[node_fetch],
        args_from={"carrier_result": node_fetch},
        node_id="update_shipment_status",
    )
    node_notify: TaskNode[NotificationResult] = TaskNode(
        function=notify_customer,
        waits_for=[node_update],
        args_from={"status_result": node_update},
        node_id="notify_customer",
    )
    reveal_type(node_notify)  # TaskNode[NotificationResult]

    return app.graph_workflow(
        nodes=[node_fetch, node_update, node_notify],
        output=node_notify,
    )


def trigger_shipment_tracking(shipment_id: str) -> bool:
    workflow = shipment_tracking.build(shipment_id=shipment_id)
    reveal_type(workflow)  # GraphWorkflowSpec[NotificationResult]

    # Start and return immediately
    match workflow.start():
        case Err(start_error):
            raise RuntimeError(start_error.message)
        case Ok(handle):
            pass
    reveal_type(handle)  # GraphWorkflowHandle

    return True  # Workflow runs in background
```

## Task-Wrapping Workflows

A task that orchestrates a workflow internally. Useful for composing complex operations as a single schedulable unit.

<!-- check: skip partial -- uses names that the page does not define -->
```python
from horsies import Err, GraphWorkflowSpec, Ok, Result, TaskError

@app.graph_workflow_builder('returns_processing')
def returns_processing() -> GraphWorkflowSpec[AggregatedStats]:
    # Define parallel nodes - process returns from multiple channels
    node_web: TaskNode[ReturnStats] = TaskNode(
        function=process_web_returns,
        node_id="process_web_returns",
    )
    node_store: TaskNode[ReturnStats] = TaskNode(
        function=process_store_returns,
        node_id="process_store_returns",
    )
    node_phone: TaskNode[ReturnStats] = TaskNode(
        function=process_phone_returns,
        node_id="process_phone_returns",
    )

    # Aggregate results
    node_aggregate: TaskNode[AggregatedStats] = TaskNode(
        function=aggregate_return_stats,
        waits_for=[node_web, node_store, node_phone],
        args_from={
            "web_result": node_web,
            "store_result": node_store,
            "phone_result": node_phone,
        },
        node_id="aggregate_return_stats",
    )
    reveal_type(node_aggregate)  # TaskNode[AggregatedStats]

    return app.graph_workflow(
        nodes=[node_web, node_store, node_phone, node_aggregate],
        output=node_aggregate,
        on_error=OnError.FAIL,
    )


@app.task('process_returns', queue='standard')
def process_returns_task() -> Result[dict[str, str], TaskError]:
    workflow = returns_processing.build()
    reveal_type(workflow)  # GraphWorkflowSpec[AggregatedStats]

    match workflow.start():
        case Err(start_error):
            raise RuntimeError(start_error.message)
        case Ok(handle):
            pass
    reveal_type(handle)  # GraphWorkflowHandle

    # Wait for workflow completion
    result = handle.get(wait_ms=60000)
    reveal_type(result)  # ReadResult[AggregatedStats, TaskError]

    return Ok({'message': 'Returns processed'})
```

## Pattern Summary

| Pattern         | `waits_for`    | Use Case                      |
|-----------------|----------------|-------------------------------|
| Fan-out         | `[]` (empty)   | Parallel independent tasks    |
| Linear chain    | `[prev_node]`  | Sequential dependencies       |
| Diamond         | Multiple deps  | Fan-out then fan-in           |
| Dynamic         | Conditional    | Runtime workflow construction |
| Fire-and-forget | N/A            | Background processing         |
