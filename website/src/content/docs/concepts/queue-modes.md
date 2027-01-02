---
title: Queues
section: shared
summary: Declare a queue with a priority and a cap, set the priority of one send, and read the claim order, the cap and the pause rules.
related: [architecture, task-lifecycle, ../monitoring/broker-methods, ../workers/execution-modes]
tags: [concepts, queues, priority, cap, claim order]
---

# Queues

A queue is a named place where runs wait to be claimed. Every task run is on one queue. A definition that names none uses `Queue.DEFAULT`: the name `default`, priority 50, no cap. There are no queue modes: a queue is a value that a definition names.

## Declare a Queue

<!-- check: skip elided -- the signature of a declaration, not a program -->
```python
Queue(name, *, priority, cap=Cap.UNLIMITED)
```

| Parameter | Meaning |
|-----------|---------|
| `name` | The name of the queue. |
| `priority` | 1 to 100. 1 is the highest. |
| `cap` | `Cap.UNLIMITED`, or `Cap.at_most(n)` with `n` of at least 1: the most attempts and workflow wake-ups of this queue that are claimed or running at once. |

A task, a durable function or a graph names its queue with `queue=`. A send can name another queue and another priority for one run: `app.send(task, input, queue=..., priority=...)`. A start and a schedule of a task take `priority=`.

## Claim Order

A worker claims the runs that it can serve in this order:

1. The priority of the queue, lowest number first.
2. The priority of the run, lowest number first. The default is the priority of the queue. The priority that a start of a workflow gives holds for every wake-up of its run.
3. The due time, earliest first.
4. The run id, which is not the order of the sends.

A queue with a lower priority number is served first when both queues have runs that are due. A cap or a pause on a queue can hold its runs back while a queue of lower priority runs.

The core test `claim_route_priority_order_and_concurrent_skip_locked_isolation` (`core/store/src/broker/claims/tests.rs`) holds this order: a queue with priority 30 is claimed before a queue with priority 50, and inside one queue a run with priority 10 is claimed before a run with priority 50.

## Caps

A cap bounds the attempts and the workflow wake-ups of one queue that are claimed or running at once, across all workers of the cluster. The check is part of the claim statement, so two workers do not both pass a cap that has one place left.

| Bound | Declared with | Counts |
|-------|---------------|--------|
| Queue cap | `Queue(cap=Cap.at_most(n))` | Claimed or running attempts and wake-ups of the queue. |
| Cluster cap | `Cluster(cluster_cap=Cap.at_most(n))`, in `Definitions(cluster=...)` | Claimed or running attempts and wake-ups of all queues. |
| Seats | `seats_per_process`, `count` | What one worker holds at once. |
| Run limit | `RunLimit(...)` | Open runs that name the limit. See [Queues, Run Limits and the Event Feed](/perennial/monitoring/broker-methods/). |

The newest registration of a worker sets each cap. A lower cap ends no run: no new run is claimed until fewer runs than the new cap are claimed or running. A registration with no cap removes the cap. A new cap counts the runs that are claimed or running.

## Pause and Resume

`app.queues.pause(name, reason=...)` stops new claims from a queue. Running attempts go on. Sends still succeed, and the runs wait. `app.queues.resume(name, reason=...)` ends the pause. A run can pass its start bound or its deadline while its queue is paused: it ends as `DEADLINE_PASSED` with the cause `DEADLINE_PASSED_WHILE_QUEUE_PAUSED` (a task run) or `WORKFLOW_RUN_DEADLINE_PASSED_WHILE_QUEUE_PAUSED` (a workflow run).

## Which Queues a Worker Serves

A worker serves the queues of the definitions that it registers. It also claims the runs that an older build sent to these queues with another execution mode, when its seats can run them. A run stays in its queue when a deploy moves its task to another queue, so keep the old queue declared until its runs have ended. A queue with no worker that serves it keeps its runs waiting. `perennial check --live` reports waiting work on a route that no worker serves (`WAITING_WORK_ON_UNSERVED_ROUTE`). The static check (`perennial check` and `create`) reports a worker that serves no queue (`WORKER_SERVES_NO_QUEUE`) and a worker with no seat for the execution mode of a task (`WORKER_HAS_NO_SEAT_FOR_TASK_MODE`). A send of a task whose queue has no route for the execution mode of the task is refused with the deploy code `QUEUE_NOT_SERVED_FOR_TASK_MODE`.
