---
title: Action Semantics
section: shared
summary: The operator commands of the web UI and its API, with their bodies, the outcomes, the closed refusal codes and the rules for a repeated command.
related: [web-ui-overview, web-ui-mount, web-ui-deployment, broker-methods]
tags: [web ui, commands, operator, idempotency, cancel, drain]
---

# Action Semantics

A command changes the state of a run, a queue, a schedule or a worker. Each command route runs the same call that the client makes (in Python `app.cancel`, `app.queues.pause`, `app.schedules.pause`, `app.ops.drain_worker` and the run commands; the other clients have the same calls in their own spelling), so a command from the page and a command from code have the same effect and the same refusals. The three clients serve the command routes. In Rust, make the web UI with `web_ui(access, true)`: see [Web UI Mount](/perennial/rust/monitoring/web-ui-mount/).

## Request

- Method `POST`, a JSON object as the body, at most 1 MiB.
- The header `X-Perennial-Intent: action`. Without it: 403 `INTENT_HEADER_MISSING`.
- A deployment with `allow_commands=False`: every command route answers 403 `NOT_AUTHORIZED`.
- Every body has `reason` (a text, 1 to 1,024 bytes) and may have `command_id`. A body with a field that the command does not take is refused with 400 `INVALID_INPUT`.

| Command | Path | Fields besides `reason` and `command_id` |
|---------|------|------------------------------------------|
| Cancel a task run | `/api/tasks/{run}/cancel` | `scope`: `STOP_IF_RUNNING` or `ONLY_IF_NOT_RUNNING`. |
| Pause a workflow run | `/api/workflows/{run}/commands/pause` | none |
| Resume a workflow run | `/api/workflows/{run}/commands/resume` | none |
| Cancel a workflow run | `/api/workflows/{run}/commands/cancel` | `running_steps`: `LET_RUNNING_STEPS_FINISH` or `STOP_RUNNING_STEPS`. |
| Fail a workflow run | `/api/workflows/{run}/commands/fail` | `running_steps`, as for cancel. |
| Unblock a quarantined run | `/api/workflows/{run}/commands/unblock` | `quarantine_id`: the quarantine that the run is in now. |
| Move a durable function run to a version | `/api/workflows/{run}/commands/move_to_version` | `version`: the version number. |
| Pause or resume a queue | `/api/queues/{queue}/pause`, `/api/queues/{queue}/resume` | none |
| Pause or resume a schedule | `/api/schedules/{schedule}/pause`, `/api/schedules/{schedule}/resume` | none |
| Drain a worker | `/api/workers/{worker}/drain` | none |

`{run}` is the id of the run in the text form of the client (`tr_...` or `wr_...`, as `to_text()` gives it and as the API writes it), or its UUID. `{worker}` is the number of the worker, as the page shows it. `GET /api/meta` lists the commands that this deployment serves in `commands`. It lists none when commands are off.

## Answer

A command that was applied or found already applied answers 200:

```json
{"command_id": "01a28960-e87d-7000-ae75-2349a2e5765e", "outcome": "APPLIED", "at": "2026-12-18T13:39:19.315553Z"}
```

| `outcome` | Meaning |
|-----------|---------|
| `APPLIED` | This request changed the state. `at` is the commit time. |
| `ALREADY_APPLIED` | This `command_id` was applied before. Nothing was written. `at` is the commit time of the first send. |
| `ALREADY_IN_TARGET_STATE` | The target was in the state that the command asks for. Nothing was written. `at` is `null`. |

A move to a version records no time, so its `at` is `null`. The next wake-up of the run makes the move. A quarantined run has no wake-up until you unblock it, so move it first and then unblock it.

## Refusals

A refusal has one status and one closed code. A refusal of the call has the code that the clients use for it, for example `LOST_REPLY` or `RUN_ALREADY_ENDED`. The other codes are of the HTTP request, or they stand for a group of database causes.

| Status | Code | Cause |
|--------|------|-------|
| 400 | `INVALID_INPUT` | The path, the query or the body is not valid. |
| 403 | `NOT_AUTHORIZED` | Commands are off for this deployment, or your access rule refused. |
| 403 | `INTENT_HEADER_MISSING` | The intent header is missing. |
| 503 | `ACCESS_RULE_FAILED` | The access rule of your app could not decide who asks. The log has the cause. |
| 421 | `HOST_NOT_SERVED` | The web UI is open to every caller under its host names, and the request names another host. |
| 404 | `ROUTE_NOT_FOUND` | No route has this path. |
| 404 | `QUEUE_NOT_REGISTERED`, `SCHEDULE_NOT_REGISTERED`, `RUN_LIMIT_NOT_REGISTERED`, `WORKER_NOT_FOUND` | The queue, the schedule, the run limit or the worker does not exist. |
| 404 | `RUN_NOT_FOUND`, `RUN_DROPPED_BY_RETENTION` | The run does not exist, or retention deleted it. |
| 404 | `RUN_DROPPED_OUTSIDE_RETENTION` | Something other than retention dropped the partition of the run. Find out what dropped it: the records of its runs are gone. |
| 404 | `RUN_NOT_FOUND_MAY_STILL_COMMIT` | The run is not there yet. The send that makes it may still commit. |
| 409 | `RUN_ALREADY_ENDED` | The run ended before the command applied. |
| 409 | `COMMAND_NOT_ALLOWED_IN_STATE` | The state of the run does not allow the command. |
| 409 | `CANCEL_REFUSED_TASK_RUNNING` | The task runs, and the cancel had the scope `ONLY_IF_NOT_RUNNING`. |
| 409 | `NOT_QUARANTINED`, `QUARANTINE_NOT_CURRENT` | An unblock of a run in no quarantine, or of a quarantine that is not the current one. |
| 409 | `TASK_RUN_IS_STEP_OF_WORKFLOW_RUN` | The task run is a step. Command the workflow run. |
| 409 | `COMMAND_ON_OWN_RUN` | A run commanded itself. |
| 409 | `VERSION_MOVE_OF_GRAPH_RUN`, `WORKFLOW_VERSION_NOT_REGISTERED`, `WAKE_UP_ROUTE_NOT_REGISTERED`, `VERSION_MOVE_CHANGES_RUN_LIMIT`, `VERSION_MOVE_DROPS_BUFFERED_SIGNAL` | A version move that is not allowed. |
| 409 | `SCHEDULE_WAS_REMOVED` | The schedule was removed. |
| 409 | `COMMAND_ID_REUSED` | The `command_id` was used for another command. |
| 409 | `WORKER_ALREADY_DECLARED_DEAD` | The worker was declared dead. |
| 409 | `OUTCOME_UNKNOWABLE` | The record of the `command_id` is deleted, so the first outcome cannot be known. |
| 409 | `DATABASE_SCHEMA_OBJECT_MISSING`, `DATABASE_SCHEMA_NOT_OWN_CHAIN`, `DATABASE_SCHEMA_HAS_NO_UPGRADE_PATH`, `DATABASE_SCHEMA_NEWER_THAN_CLIENT`, `DATABASE_SCHEMA_OLDER_THAN_CLIENT`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`, `DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT` | The schema of the database does not fit this build. |
| 409 | `DATABASE_OF_OTHER_CLIENT_FAMILY` | A client of another language installed the database. The Python, TypeScript and Rust clients do not share a database. |
| 409 | `DATABASE_PARTITION_MISSING` | A partition that a live run needs is missing, and the maintenance of the partitions does not cover its time. |
| 500 | `READ_FAILED` | A failure of the database that stays. |
| 500 | `UNEXPECTED_REFUSAL` | The command was refused for a cause that has no code here. A command with no `command_id` gets it when the clock of the web host is behind the command records that retention deleted. |
| 413 | `REQUEST_BODY_TOO_LARGE` | The body is over 1 MiB. Python and TypeScript answer with the plain text `request body too large` and no code. |
| 503 | `DATABASE_UNAVAILABLE` | A transient database cause. The same request may succeed later. |
| 503 | `ID_RANGE_NOT_OPEN` | The storage for the time of the request does not exist yet. |
| 503 | `LOST_REPLY` | The commit reply was lost. The command may have been applied. |

A refusal changes nothing, except `LOST_REPLY`, where completion is not known.

When the cause comes from the database, the `detail` is a fixed text for the code. It shows no connection URL and no text of the server. The log of the web host has the cause, at the level `WARN`.

## Repeat a Command

- A `command_id` is a UUIDv7 that the caller may choose. Without one, the route mints one and returns it.
- The same `command_id` with the same command answers `ALREADY_APPLIED`. It does not apply twice.
- After `LOST_REPLY`, send the same command with the same `command_id`. The answer tells whether the first send applied.
- The record of a `command_id` is kept for a bounded time. After retention deletes it, a repeat gives `OUTCOME_UNKNOWABLE`.

## What Each Command Does

| Command | Effect |
|---------|--------|
| Cancel a task run | `STOP_IF_RUNNING`: a running body is asked to stop, and the run ends cancelled when it stopped. `ONLY_IF_NOT_RUNNING`: a running run refuses the cancel with 409 `CANCEL_REFUSED_TASK_RUNNING`, and nothing is written. |
| Pause a workflow run | Nothing new starts. Running work finishes. |
| Resume a workflow run | Ends a pause. On a run quarantined while paused, the quarantine stays: use Unblock. |
| Cancel a workflow run | Ends the run as cancelled. `running_steps` decides how open task steps end: `STOP_RUNNING_STEPS` stops running steps too, `LET_RUNNING_STEPS_FINISH` stops only the steps that wait or are claimed. |
| Fail a workflow run | Ends the run as failed, with the same `running_steps` choice. |
| Unblock | Lifts one quarantine after its cause is fixed. |
| Move to a version | The next wake-up of the durable function run replays on that version. |
| Pause a queue | Stops new claims from the queue. Running attempts go on. |
| Pause a schedule | Stops its fires. The fire times that pass count as skipped or fire at the resume by `catch_up`. |
| Drain a worker | The worker stops claiming and stops after its running work ends. |

The same commands are calls in code. See [Queues, Run Limits and the Event Feed](/perennial/monitoring/broker-methods/) and [Schedule Config](/perennial/scheduling/schedule-config/).
