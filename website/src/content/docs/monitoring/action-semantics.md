---
title: Action Semantics
section: shared
summary: The operator commands of the web UI and its API, with their bodies, the outcomes, the closed refusal codes and the rules for a repeated command.
related: [web-ui-overview, web-ui-mount, web-ui-deployment, broker-methods]
tags: [web ui, commands, operator, idempotency, cancel, drain]
---

# Action Semantics

A command changes the state of a run, a queue, a schedule or a worker. Each command route runs the same call that the client makes (in Python `app.cancel`, `app.queues.pause`, `app.schedules.pause`, `app.ops.drain_worker` and the run commands; the other clients have the same calls in their own spelling), so a command from the page and a command from code have the same effect and the same refusals. The command routes are in Python and TypeScript. The Rust handler serves no command route: see [Web UI Mount](/horsies/rust/monitoring/web-ui-mount/).

## Request

- Method `POST`, a JSON object as the body, at most 1 MiB.
- The header `X-Horsies-Intent: action`. Without it: 403 `INTENT_HEADER_MISSING`.
- A deployment with `allow_commands=False`: every command route answers 403 `NOT_AUTHORIZED`.
- Every body has `reason` (a text, 1 to 1,024 bytes) and may have `command_id`. A body with a field that the command does not take is refused with 400 `INVALID_INPUT`.

| Command | Path | Fields besides `reason` and `command_id` |
|---------|------|------------------------------------------|
| Cancel a task run | `/api/tasks/{run}/cancel` | `scope`: `STOP_IF_RUNNING` or `ONLY_IF_NOT_RUNNING`. |
| Pause a workflow run | `/api/workflows/{run}/commands/pause` | none |
| Resume a workflow run | `/api/workflows/{run}/commands/resume` | none |
| Cancel a workflow run | `/api/workflows/{run}/commands/cancel` | `running_steps`: `WAITING_OR_CLAIMED_ONLY` or `INCLUDE_RUNNING`. |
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

A refusal has one status and one closed code. Two causes never share a code.

| Status | Code | Cause |
|--------|------|-------|
| 400 | `INVALID_INPUT` | The path, the query or the body is not valid. |
| 403 | `NOT_AUTHORIZED` | Commands are off for this deployment, or your own guard refused. |
| 403 | `INTENT_HEADER_MISSING` | The intent header is missing. |
| 404 | `ROUTE_NOT_FOUND`, `OBJECT_NOT_FOUND`, `RUN_NOT_FOUND`, `RUN_DROPPED_BY_RETENTION` | The route, the queue, the schedule or the worker, or the run does not exist. |
| 404 | `RUN_NOT_FOUND_MAY_STILL_COMMIT` | The run is not there yet. The send that makes it may still commit. |
| 409 | `RUN_ALREADY_ENDED` | The run ended before the command applied. |
| 409 | `COMMAND_NOT_ALLOWED_IN_STATE` | The state of the run does not allow the command. |
| 409 | `NOT_QUARANTINED`, `QUARANTINE_NOT_CURRENT` | An unblock of a run in no quarantine, or of a quarantine that is not the current one. |
| 409 | `TASK_RUN_IS_STEP_OF_WORKFLOW_RUN` | The task run is a step. Command the workflow run. |
| 409 | `COMMAND_ON_OWN_RUN` | A run commanded itself. |
| 409 | `VERSION_MOVE_OF_GRAPH_RUN`, `VERSION_NOT_REGISTERED`, `VERSION_MOVE_CHANGES_RUN_LIMIT`, `VERSION_MOVE_DROPS_BUFFERED_SIGNAL` | A version move that is not allowed. |
| 409 | `SCHEDULE_WAS_REMOVED` | The schedule was removed. |
| 409 | `COMMAND_ID_REUSED` | The `command_id` was used for another command. |
| 409 | `WORKER_DECLARED_DEAD` | The worker was declared dead. |
| 409 | `REQUEST_RECORD_LOST_TO_RETENTION` | The record of the `command_id` is deleted, so the first outcome cannot be known. |
| 409 | `DATABASE_SCHEMA_OBJECT_MISSING`, `DATABASE_SCHEMA_NOT_OWN_CHAIN`, `DATABASE_SCHEMA_NEWER_THAN_CLIENT`, `DATABASE_SCHEMA_OLDER_THAN_CLIENT`, `SCHEMA_MIGRATION_BLOCKED_BY_OLDER_WORKERS`, `DATABASE_SCHEMA_VERSION_DIFFERS_FROM_CLIENT` | The schema of the database does not fit this build. |
| 500 | `READ_FAILED` | A failure of the database that stays. |
| 500 | `UNEXPECTED_REFUSAL` | The command was refused for a cause that has no code here. A command with no `command_id` gets it when the clock of the web host is behind the command records that retention deleted. |
| 413 | `REQUEST_BODY_TOO_LARGE` | The body is over 1 MiB. |
| 503 | `DATABASE_UNAVAILABLE` | A transient database cause. The same request may succeed later. |
| 503 | `RETENTION_LEAF_MISSING` | The storage for the time of the request does not exist yet. |
| 503 | `OUTCOME_UNKNOWN` | The commit reply was lost. The command may have been applied. |

A refusal changes nothing, except `OUTCOME_UNKNOWN`, where completion is not known.

## Repeat a Command

- A `command_id` is a UUIDv7 that the caller may choose. Without one, the route mints one and returns it.
- The same `command_id` with the same command answers `ALREADY_APPLIED`. It does not apply twice.
- After `OUTCOME_UNKNOWN`, send the same command with the same `command_id`. The answer tells whether the first send applied.
- The record of a `command_id` is kept for a bounded time. After retention deletes it, a repeat gives `REQUEST_RECORD_LOST_TO_RETENTION`.

## What Each Command Does

| Command | Effect |
|---------|--------|
| Cancel a task run | `STOP_IF_RUNNING`: a running body is asked to stop, and the run ends cancelled when it stopped. `ONLY_IF_NOT_RUNNING`: a running run refuses the cancel with 409 `COMMAND_NOT_ALLOWED_IN_STATE`, and nothing is written. |
| Pause a workflow run | Nothing new starts. Running work finishes. |
| Resume a workflow run | Ends a pause. On a run quarantined while paused, the quarantine stays: use Unblock. |
| Cancel a workflow run | Ends the run as cancelled. `running_steps` decides how open task steps end: `INCLUDE_RUNNING` stops running steps too, `WAITING_OR_CLAIMED_ONLY` stops only the steps that wait or are claimed. |
| Fail a workflow run | Ends the run as failed, with the same `running_steps` choice. |
| Unblock | Lifts one quarantine after its cause is fixed. |
| Move to a version | The next wake-up of the durable function run replays on that version. |
| Pause a queue | Stops new claims from the queue. Running attempts go on. |
| Pause a schedule | Stops its fires. The fire times that pass count as skipped or fire at the resume by `catch_up`. |
| Drain a worker | The worker stops claiming and stops after its running work ends. |

The same commands are calls in code. See [Queues, Run Limits and the Event Feed](/horsies/monitoring/broker-methods/) and [Schedule Config](/horsies/scheduling/schedule-config/).
