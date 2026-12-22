---
title: Web UI Overview
section: shared
summary: What the monitoring web UI shows, how it stays current, which commands it offers, and the states in which it refuses to start.
related: [web-ui-mount, web-ui-deployment, action-semantics, health-reads]
tags: [web ui, monitoring, operator commands]
---

# Web UI Overview

The web UI is a page and a JSON API that read the database of a horsies cluster. It is part of the client library. It is not a separate service. An app mounts it in the server of the host: Python as an ASGI app (see [Web UI Mount](/horsies/monitoring/web-ui-mount/)), TypeScript through `WebUi.handle(request)` (see [Web UI Mount](/horsies/typescript/monitoring/web-ui-mount/)), Rust through `WebUi::handle(method, path)` (see [Web UI Mount](/horsies/rust/monitoring/web-ui-mount/)). The page is embedded in the library and needs no other server.

## Pages

| Page | Shows | Commands (when on) |
|------|-------|--------------------|
| Tasks | Task runs, filtered and paged. The detail of a run: state, attempts, the end and its cause. | Cancel a run. |
| Durable functions | Workflow runs of graphs and durable functions. The detail: facts, steps and, for a graph, its nodes. | Pause, resume and cancel a run. The detail names the commands that the state of the run allows. |
| Quarantines | Workflow runs in quarantine, by reason and version. | Unblock: lift the quarantine after its cause is fixed. |
| Run limits | Each limit, its holders, its waiters and its keys. | |
| Schedules | Each schedule, its owner, its firing state, its last fire and the fire times that it skipped. | Pause and resume. |
| Runs | The unified run list with the filters of `ops.list_runs`. | |
| Workers | Each worker: state, seats, child processes, memory, last beat. | Drain a worker. |
| Health | The health checks of the database and the cluster. | |

The page and the API show what the read calls of the client show. See [Health Reads](/horsies/monitoring/health-reads/), [Queues, Run Limits and the Event Feed](/horsies/monitoring/broker-methods/) and [Worker & Database Health](/horsies/monitoring/worker-health/).

## The Detail of a Workflow Run

`GET /api/workflows/{id}` answers the detail of one run of a graph or a durable function. A value (the output, the error data) is never in the answer: the answer has its size in bytes, or that it was erased.

| Field | Holds |
|-------|-------|
| `run.allowed_commands` | The commands that the state of the run allows now. |
| `run.idempotency_key`, `run.idempotency_key_erased` | The key of a keyed start. When the codec key of the run was destroyed, the text is `null` and `idempotency_key_erased` is `true`. |
| `run.quarantine_reason`, `run.quarantine_detail`, `run.quarantined_at` | Why the run is in quarantine, and since when. For `JOURNAL_MISMATCH` the detail names the step, the recorded call and the call of this build. |
| `run.wait_summary` | `waiting on a quarantined child run <id>` while an open step waits for a child run that is in quarantine. |
| `run.limit_place_warning` | `limit place held by a quarantined run` while the run is in quarantine and holds a place of a run limit. |
| `run.segment_fill_warning` | `segment`, `steps_used` and `step_limit`, when the current segment of a durable function holds four fifths of its step limit or more. |
| `steps` | Each step in order: its kind, its state, its task run or child run, and its times. |
| `graph` | The nodes of a graph and the nodes that each one waits for. `null` for a durable function, and for a graph that is not built yet. |
| `wake_ups`, `wake_ups_truncated` | The wake-ups that ended: the times, the worker, the steps recorded, how the wake-up ended and how the child process exited. At most 1,000. `wake_ups_truncated` is `true` when the run has more. |

`GET /api/run-limits/{name}/runs` has the same warning in the field `line` of a run in quarantine that holds a place.

## Live Updates

The page follows the event feed through `GET /api/events`. A mark in the top bar shows the state of the stream: `starting`, `live` or `retrying`. A change of a run refreshes the views that show it. The page needs no polling interval. The stream carries ids, codes and positions only. It carries no input, output or reason text.

## Commands

A deployment turns commands on with `allow_commands=True` (TypeScript `allowCommands: true`). The Rust handler serves the reads only: see [Web UI Mount](/horsies/rust/monitoring/web-ui-mount/). With commands off, the page shows no command button and every command route answers 403. With commands on, each command asks for a reason, sends it, and shows the answer. A refused command shows its closed code and its cause. A command whose reply was lost shows that the outcome is unknown and that the same command can be sent again (see [The Same Call Again](/horsies/tasks/errors/#the-same-call-again)). See [Action Semantics](/horsies/monitoring/action-semantics/).

## Refusals at the Start

The page stops before it shows any data when one of these holds. Each has its own screen.

| Screen | Cause |
|--------|-------|
| No horsies schema | The database has no horsies schema. A worker installs it. |
| Schema has no version | The schema table has no version row. |
| Schema is newer than this build | The database was installed by a newer build. |
| Schema is older than this build | The database was installed by an older build. |
| Not authorized | The viewer has no access (a 403 from your own guard, or the access policy). |
| Could not reach the web API | `/api/meta` answered a failure. The page shows its code and detail. |

A data route answers the same causes with a 409 and a closed code, for example `DATABASE_SCHEMA_OBJECT_MISSING`.
