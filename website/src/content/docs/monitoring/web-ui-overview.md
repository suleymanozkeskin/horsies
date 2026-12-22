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

## Live Updates

The page follows the event feed through `GET /api/events`. A mark in the top bar shows the state of the stream: `starting`, `live` or `retrying`. A change of a run refreshes the views that show it. The page needs no polling interval. The stream carries ids, codes and positions only. It carries no input, output or reason text.

## Commands

A deployment turns commands on with `allow_commands=True` (TypeScript `allowCommands: true`, Rust `web_ui(true)`). With commands off, the page shows no command button and every command route answers 403. With commands on, each command asks for a reason, sends it, and shows the answer. A refused command shows its closed code and its cause. A command whose reply was lost shows that the outcome is unknown and that the same command can be sent again (see [The Same Call Again](/horsies/tasks/errors/#the-same-call-again)). See [Action Semantics](/horsies/monitoring/action-semantics/).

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
