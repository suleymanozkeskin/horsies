---
title: Deploying Code Changes
section: shared
summary: What happens to stored task rows and workflows when task signatures, task names, return types or models change, and the order of a safe deploy.
related: [code-change-examples, ../workers/worker-architecture, ../tasks/errors, ../internals/serialization, ../concepts/workflows/subworkflows, ../concepts/workflows/workflow-api]
tags: [operations, deploy, rolling-deploy, rename, model-change, WORKER_SERIALIZATION_ERROR, WORKER_RESOLUTION_ERROR, CHILD_GRAPH_LOAD_FAILED, RESULT_DESERIALIZATION_ERROR]
---

# Deploying Code Changes

A task row stores the task name and the encoded kwargs. It does not store the code. The worker that claims the row resolves the task name and decodes the kwargs against the code that it has loaded at that time. The same rule holds for old and new workers that run side by side during a deploy.

## Why and When

Read this page before a deploy that changes any of these:

- a task name
- a task parameter (added, removed, renamed or retyped)
- the return type of a task
- a field of a model or dataclass that a task takes or returns (added, removed, renamed or retyped)
- a workflow definition or a `build_with` signature

Rows that exist before the deploy are not changed by it. They run with the code that is loaded when they are claimed.

The Python code of the steps below is on [Code Change Examples](/horsies/operations/code-change-examples/) (Python).

## Which Code Reads Which Stored Data

| Stored data | Read against | When |
| ----------- | ------------ | ---- |
| Task name of a task row | The task registry of the claiming worker | At claim and execution |
| Kwargs of a task row | The current signature of the task | At execution |
| Workflow DAG (nodes, edges, node kwargs) | Nothing. The DAG is stored when the workflow starts and is not rebuilt | - |
| Subworkflow definition | The workflow registry, by `definition_key`. The child is built from the current code | When the subworkflow node becomes ready |
| Stored result of an upstream task | The current return type of the upstream task | When a later node, a workflow context or a handle reads it |

## Failure Modes

| Change after the row was stored | Error code | Where it appears |
| ------------------------------- | ---------- | ---------------- |
| A parameter was removed or renamed. The row has a kwarg that the signature does not declare | `WORKER_SERIALIZATION_ERROR` | The result of the task. The task function does not run |
| A parameter changed type, and the stored value does not fit the new type | `WORKER_SERIALIZATION_ERROR` | The result of the task. The task function does not run |
| A required parameter was added. The row has no value for it | `UNHANDLED_EXCEPTION` | The result of the task. Python raises `TypeError` at the call. This is the default `default_unhandled_error_code` |
| The task name is not registered in the claiming worker, and no live worker that registers it can claim the row (see [Task Names in a Rolling Deploy](#task-names-in-a-rolling-deploy)) | `WORKER_RESOLUTION_ERROR` | The result of the task. The message names the task |
| A subworkflow `definition_key` is not registered | `CHILD_GRAPH_LOAD_FAILED` | The subworkflow node ends `FAILED`, and failure handling of the parent runs |
| The kwargs of a subworkflow node do not fit the current `build_with` signature | `WORKER_SERIALIZATION_ERROR` | The subworkflow node ends `FAILED` |
| The return type of an upstream task changed, and a stored result does not fit | `RESULT_DESERIALIZATION_ERROR` | A failed outcome with this error replaces the stored result in downstream nodes, in `WorkflowContext` and in the result maps of a handle. `get()` and `result_for()` of a handle return this error as a read error (Python: `Err(ReadResultDeserializationError(...))`) |
| An upstream task name was removed or renamed | `RESULT_DESERIALIZATION_ERROR` | Same place. The error data has `stage: 'source_not_registered'` |

| Change to a model field after the data was stored | Result on read |
| -------------------------------------------------- | -------------- |
| A required field was added | Error. Field missing |
| A field changed type, and the stored value does not fit | Error |
| A field was added with a default | Reads. The default is filled in |
| A field was removed | Reads. The stored value is ignored |
| A field was renamed, and the new name has a default | Reads. **The stored value is lost, with no error** |
| A field was renamed, and the new name is required | Error. Field missing |

The error is `RESULT_DESERIALIZATION_ERROR` when a result is read, and `WORKER_SERIALIZATION_ERROR` when a queued task is decoded. A stored value is read strictly: an int reads as a float, a float does not read as an int, and a str does not read as an int.

An old worker follows the same rules. During a rolling deploy, a new producer can send a row that an old worker claims. An added kwarg that the old signature does not declare gives `WORKER_SERIALIZATION_ERROR` on the old worker.

## How To

### Add a Parameter

1. Add the parameter with a default value. Deploy all workers.
2. Deploy the producers that send the new kwarg.

A default value lets old rows decode and run. A required parameter fails every old row with `UNHANDLED_EXCEPTION`. The Python example is in [Add a Parameter](/horsies/operations/code-change-examples/#add-a-parameter).

### Remove or Rename a Parameter

1. Deploy the producers so that they stop sending the old kwarg.
2. Wait until no live row carries it (see [Check for Remaining Rows](#check-for-remaining-rows)).
3. Deploy the workers with the new signature.

A rename is an add and a remove. Add the new parameter with a default, move the producers, drain, then remove the old parameter.

### Task Names in a Rolling Deploy

A claim selects rows by queue, execution class and due time, not by task name. So during a rolling deploy an old worker can claim a row of a task name that only the new build registers, and a new worker can claim a row of a name that only the old build registers. The sender can be a new worker: task code that sends, the next node of a workflow, or a schedule.

Each worker publishes what it can run when it takes its liveness lock, before its first claim: the task names it registers, the queues it claims and the execution classes it serves. A worker that claims a row of a name that it does not register does this:

- A live worker that is not stopping registers the name, claims the row's queue and serves the row's class: the row goes back to its queue with no attempt charged, and no worker claims it for one to two seconds. The returning worker then leaves that task name out of its claims for 30 seconds. So each worker that cannot run the name claims and returns its rows at most once per 30 seconds, and the rows go to the workers that can run them. The release counts in `horsies_task_claims_released_total{reason="registered_elsewhere"}`.
- No such worker exists, and the row is in its grace (`no_capable_worker_grace_ms` of the recovery config of the claiming worker, default 15 minutes): the row goes back to its queue with no attempt charged, and the returning worker leaves the name out of its claims for 30 seconds. The grace counts from the first such return of the row. Each wait of the row is as long as the time it waited so far, at least one to two seconds and at most 30 seconds (1, 1, 2, 4, 8, 16, 30, 30, ... seconds). So a row is claimed and returned at most about 35 times in a 15-minute grace. When a worker that can run the row takes its liveness lock, the row goes to that worker at its next claim after its current wait. The release counts in `horsies_task_claims_released_total{reason="awaiting_capable_worker"}`. Each worker logs one warning when a task name starts to wait, with the task name, the queue and the grace that is left. It logs no warning for the other rows of the name or for the later passes of the same wait. A return to a capable worker, or the end of the grace, ends the wait, so the next wait of the name warns again.
- No such worker exists, and the grace of the row passed (or the grace is 0): the claiming worker runs the row, and it fails with `WORKER_RESOLUTION_ERROR`, as a name that no build registers.

The grace protects a deploy in which producers or schedules start to send a new task name before the first worker that registers it is live. Set it to cover the time from the first new producer to the first new worker.

The worker that returns a row applies its own grace. In the deploy that needs the grace, the workers that claim and return the rows of the new name are the old workers, because no new worker is live yet. So the `no_capable_worker_grace_ms` of the old workers decides the grace:

- Set the grace on the workers one deploy before the deploy that needs it.
- A worker of a release before this setting has no grace: it runs the row, and the row fails with `WORKER_RESOLUTION_ERROR`. The first deploy onto a release with the grace is not protected by it.

A name that no build registers fails at most the grace plus about one minute after its first claim, while a worker claims its queue. The start of a row ends its wait, so a retry of the row gets a full grace.

The wait of a returned row is not bounded by the one to two seconds. It ends when a worker that can run the row claims it: at the next claim pass of such a worker after the wait, and that pass comes at its next wake (a new row, a freed slot, or the poll interval).

A worker that is stopping (from SIGTERM or SIGINT on) does not count. A worker whose liveness lock is lost for a short time still counts, for its regain bound from the first claim or sweep that found the lock free: the worker takes its lock again within that bound, or it stops. After the last worker that registers a name stopped, a row of that name waits for its grace and then fails at its next claim; a worker that skips the name claims it again at most 30 seconds later.

Costs, per row of a name that the claiming worker does not register:

- Each return writes two row versions of the task and sends two task status notifications, once per 30 seconds per worker that cannot run the name.
- A returned row keeps its place in the claim order. During its wait the claim scan of every worker reads it and passes over it. A row that waits for a capable worker does so for up to its grace, so many such rows at the head of a queue add reads to each claim pass of that queue until a capable worker runs them or their grace ends.
- A worker that skips names filters out the rows of those names in its own claim scan, and reads them before it reaches the rows behind them.
- A worker skips at most 256 names. Past that, the rows of more names are claimed and returned at each of its claim passes, and the worker logs a warning.

### Workers With Different Task Sets

Two worker images of one app can register different task sets for a long time, for example when each image discovers a different list of task modules. Rows then wait while a worker that can run them lives, and the workers that cannot run them claim and return them once per 30 seconds each, with the costs above.

Give each task set its own queues, and start each image with only the queues of its tasks. A worker then claims only rows that it can run.

### Rename or Remove a Task

Keep the old name registered until no row uses it. Register two tasks that call the same function body. The Python example is in [Rename or Remove a Task](/horsies/operations/code-change-examples/#rename-or-remove-a-task).

1. Deploy workers that register both names.
2. Deploy producers that send the new name.
3. Wait until no row has the old name.
4. Remove the old task.

A scheduled task (see [Schedule Config](/horsies/scheduling/schedule-config/)) sends by name. Change the schedule to the new name in step 2.

### Change a Return Type

A task result that a workflow reads later is decoded with the type that the code declares at read time. Keep the new type able to decode the old stored shape, or wait until no workflow holds a stored result of the old shape. Add new fields with defaults.

### Change a Model

Stored results and queued tasks hold the fields of the model at the time they were written. Code that reads them uses the model of the current deploy. Results stay for the retention period, which is 30 days by default.

Unknown keys are refused when a value is sent. They are ignored when stored data is read, so that old rows stay readable after a normal model change.

#### Add a Field

Give the field a default. Deploy all workers, then the producers. The Python example is in [Add a Model Field](/horsies/operations/code-change-examples/#add-a-model-field).

A required field fails every old row. Make it required only after no old row remains.

#### Rename a Field

Accept both names on read with an alias of the field. New rows are written under the new name, and old rows still read. The Python example is in [Rename a Model Field](/horsies/operations/code-change-examples/#rename-a-model-field).

1. Add the alias. Deploy all workers, then the producers.
2. Wait until no live row and no result that you still read holds the old name (see [Check for Remaining Rows](#check-for-remaining-rows)).
3. Remove the old name from the alias.

#### Remove a Field

1. Give the field a default. Deploy all workers, then the producers.
2. Remove the field.

Old rows that hold the field still read. The stored value is ignored.

#### Change the Type of a Field

Add a new field with the new type and a default, move the code to it, and remove the old field after no old row remains. An in-place change fails every old row that does not fit the new type.

### Change a Workflow Definition

A started workflow keeps its stored DAG. Changing the class does not change a running workflow.

- Give a new shape a new `definition_key`, for example `myapp.pipeline.v2`.
- Keep the old `definition_key` registered for as long as a running workflow can start a subworkflow with it.
- A subworkflow node that is not ready yet is built from the current code when it becomes ready. If the `build_with` signature changed, its stored kwargs can fail to decode.

A start with a fixed `workflow_id` compares its start command with the stored one. After a deploy that changes the spec (its nodes, kwargs, queues, priorities or task options), a repeat start or a `resend_start` with the same `workflow_id` is another start command. It returns `WorkflowStartCommandConflict` (`WORKFLOW_COMMAND_CONFLICT`), and nothing is written. Start the new shape with a new `workflow_id`. A run started before this release has no stored start command: a start with its id returns its handle with no compare. See [Start a Workflow Once per Entity](/horsies/guides/start-workflow-once/).

### Check for Remaining Rows

The live table holds only live rows. Query it by task name:

```sql
SELECT task_name, status, count(*)
FROM horsies_tasks
WHERE task_name = 'make_report'
GROUP BY task_name, status;
```

Workflow nodes that are not enqueued yet are in `horsies_workflow_tasks` with status `PENDING` or `READY`. They read the code when they are enqueued:

```sql
SELECT task_name, status, count(*)
FROM horsies_workflow_tasks
WHERE status IN ('PENDING', 'READY')
GROUP BY task_name, status;
```

A `PAUSED` workflow keeps its unstarted nodes until it resumes or ends.

## Worker Shutdown

On SIGTERM or SIGINT a worker stops new claims and waits for running tasks. See [Worker Architecture](/horsies/workers/worker-architecture/). A task that is already running keeps the code that it loaded. A row that is still `PENDING` is claimed later by any worker, with the code of that worker.

A recycled child loads your app from disk, unless the worker profile sets `preload=ChildPreload.APP`. With that mode, a recycled child keeps the code that the preload parent imported, so new code needs a worker restart.

## Things to Avoid

**Don't rename a model field and give the new name a default, with no alias.** Old rows read with no error, and the stored value is replaced by the default.

**Don't add a required model field in one step.** Each old row fails.

**Don't add a required parameter in one step.** Old rows have no value for it, and each one fails with `UNHANDLED_EXCEPTION`.

**Don't remove a task name while a row or a schedule uses it.** Each row fails with `WORKER_RESOLUTION_ERROR`.

**Don't deploy a new producer before the workers when the producer sends a new kwarg.** An old worker rejects the kwarg with `WORKER_SERIALIZATION_ERROR`.
