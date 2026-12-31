---
title: Web UI Overview
section: shared
summary: What the monitoring web UI shows, how it stays current, which commands it offers, and the states in which it refuses to start.
related: [web-ui-mount, web-ui-deployment, action-semantics, health-reads]
tags: [web ui, monitoring, operator commands]
---

# Web UI Overview

The web UI is a page and a JSON API that read the database of a Perennial cluster. It is part of the client library. It is not a separate service. An app mounts it in the server of the host: Python as an ASGI app (see [Web UI Mount](/perennial/monitoring/web-ui-mount/)), TypeScript through `WebUi.handle(request)` (see [Web UI Mount](/perennial/typescript/monitoring/web-ui-mount/)), Rust through `WebUi::handle(request)` with a `WebUiRequest` (see [Web UI Mount](/perennial/rust/monitoring/web-ui-mount/)). The page is embedded in the library and needs no other server.

## Pages

| Page | Shows | Commands (when on) |
|------|-------|--------------------|
| Tasks | Task runs, filtered and paged. The detail of a run: state, [attempts](#the-attempts-of-a-task-run), the end and its cause, and the values that it published. | Cancel a run. |
| Durable functions | Workflow runs of graphs and durable functions, and the [detail of a run](#the-detail-of-a-run). | Pause, resume, unblock, cancel and fail a run, each while the state of the run allows it. |
| Quarantines | Workflow runs in quarantine, by reason and version. | Unblock: lift the quarantine after its cause is fixed. |
| Run limits | Each limit, its holders, its waiters and its keys. A place that a quarantined run holds has a warning. | |
| Schedules | Each schedule, its owner, its firing state, its last fire and the fire times that it skipped. | Pause and resume. |
| Runs | The unified run list with the filters of `ops.list_runs`. | |
| Workers | Each live or draining worker, its seats, its child processes and its last beat. A draining child process shows the deadline of its drain. A worker whose relay polls an app database, because its `LISTEN` got no answer, has a warning with the name of the database. `Load over time` opens the [load of a worker](#the-load-of-a-worker). A box adds the stopped and dead workers. | Drain a worker. |
| Health | The health checks of the database and the cluster, and the held calls that Perennial refused after the commit of their transaction, counted by code. | |

The page and the API show what the read calls of the client show. See [Health Reads](/perennial/monitoring/health-reads/), [Queues, Run Limits and the Event Feed](/perennial/monitoring/broker-methods/) and [Worker & Database Health](/perennial/monitoring/worker-health/).

## The Detail of a Run

A click on the name of a run in any list opens its detail in the place of the list. A task run and a workflow run each have one detail, whichever list opens it. The detail also lists the reruns of the run and, for a workflow run, its child runs and the runs of its steps. A run opens its parent run, its child runs and its task runs in the same place. The line above the detail shows the way: a click on a name goes back to that run, and "Back to the list" goes back to the list with its filters.

### The Address of a Run

Each run has an address in the page: `<mount>/runs/<run id>`. The run id is the text of the id that a client gives (`to_text()` in Python, `toText()` in TypeScript, `to_string()` in Rust). It starts with `tr_` for a task run and with `wr_` for a workflow run, so one form of address serves both. An app can make the link from the id that it has:

| Mount | Address |
|-------|---------|
| `/` | `/runs/wr_AQIBop3uGnKFLLPNaWQKEKpFupSNLg` |
| `/ops` | `/ops/runs/wr_AQIBop3uGnKFLLPNaWQKEKpFupSNLg` |

Each name of a run on the page is a link with this address, so it opens in a new tab and can be copied. A run that a click opens has the address of its list and its id, for example `/workflows/wr_...`. The back button of the browser leads back to the list, with its filters.

The address holds no secret. A viewer needs the same access as for the list.

The detail of a workflow run has these parts:

| Part | Shows |
|------|-------|
| Code or engine | Where the code of an open durable function stands, or the engine of an open graph: `waiting` (for a step, a signal or a time), `queued` (for a free seat) or `running` (with its worker). A run that a quarantine or a pause holds has no such line while no turn is queued. |
| What the run waits for | One line for each open wait, the one that ends first at the top: a sleep and when it wakes, or a wait, the signals that end it and when it gives up. |
| What holds the run | The quarantine with its detail. For `JOURNAL_MISMATCH`, the detail has the recorded call and the call of the new code. For `STEP_INPUT_CHANGED`, it names the fields of the input that changed, and never a value. Also: a quarantined child run that the run waits for, a limit place that the quarantined run holds, a pause, and the wait for a place of the run limit. |
| Published values | The latest value of each name that the run published, and when. A client reads the same value with its published call. See [A Value on the Page](#a-value-on-the-page). |
| Facts | The form and the version, the run key, the parent run, the start, the deadline, the end, the open and failed steps, and the crashes of its code. An erased run key shows as `erased`. |
| Segment | The used and free steps of the segment of a durable function, from four fifths of `max_steps_per_segment` on. At the limit the run is quarantined. See [Durable Functions](/perennial/concepts/workflows/durable-functions/). |
| Steps | The steps of the current [segment](/perennial/concepts/workflows/durable-functions/#segments) of a durable function. A line says when the run has steps of earlier segments, which are not shown; `app.steps` lists every step. One cell for each step, in the order of the record, with a color for its state. A click on a cell opens the task run or the child run of the step. The table shows when a sleep wakes, when a wait gives up, and the error code of a failed step. |
| Nodes | The nodes of a graph. One card for each node, with its state, its time and the code of its error, and an edge to each node that waits for it. A dashed edge accepts a failure. A red edge is not met: its node ended with no success, and the next node needs one. A click on a card opens the task run or the child run of the node. The arrows next to the count of the failed nodes go from one to the next, and a search finds a node by its name. |
| Signals | One mark for each signal that the run accepted, in the row of its name: taken by a wait, given to a wait that the next turn ends, in the buffer, or never taken because the run ended first. An end request is one of them. The list holds the newest 1,000 signals. |
| End hooks | Each end hook of the run: that it starts at the end, the run that it started, or why it started none. |
| Turns | One row for each wake-up that ended: the worker, how long it ran, the steps that it recorded, and how it ended. The bars use a log scale, because a turn can take microseconds or minutes. The list holds the newest 1,000 turns. |

### The Attempts of a Task Run

The detail of a task run shows its attempts in three parts:

| Part | Shows |
|------|-------|
| Strip | The phases of all attempts in time order, each as wide as its share of the whole time. |
| Rows | One row for each attempt: the worker, one bar for each phase, when the body began, and how the attempt ended. The bars use a log scale, because a phase can take a millisecond or an hour. An attempt that a drain released has a row, and the same attempt goes on in the next row. When the output of an attempt was cut at the output limit of its task, the row says after which chunk. An output that ended because its database table is full has no such mark: the log of the worker has the error. When the partition of the output does not exist any more, one line below the rows says that the output is gone. |
| Errors | Each error once, with its message and the attempts that had it. |

An attempt has these phases:

| Phase | From | To |
|-------|------|----|
| `queue wait` | The attempt is due. | A worker claims it. |
| `seat wait` | A worker claims the attempt. | Its body begins. |
| `running` | The body begins. | The attempt ends. |
| `retry wait` | The attempt fails. | Its retry is due. |

### The Load of a Worker

`Load over time` on the card of a worker shows the last hour, day or week in three charts:

| Chart | Shows |
|-------|-------|
| Seats | The busy seats, as the mean and as the most at once, the attempts that the worker claimed and that wait for a seat, and all seats of the worker. |
| Memory | The resident memory of the worker process, and of its child processes together. |
| CPU | The CPU time of the worker process. 100% is one core. |

The charts come from the snapshots that each worker writes every 30 seconds. A chart has at most 240 points, so one point covers 15 seconds of an hour, 6 minutes of a day and 42 minutes of a week. A point gives the most of each number in that time. A line ends where the worker wrote no snapshot: it did not run, or it could not reach the database. The cluster keeps the snapshots for `worker_snapshots` of `Cluster` (TypeScript `workerSnapshots`), 7 days by default.

The same numbers are at `GET /api/workers/{id}/history?window=HOUR` (also `DAY` and `WEEK`).

### A Value on the Page

An input, a result, the data of an error and the payload of a signal show as a size at most. The page and its JSON do not hold them.

A published value shows as its JSON text, because a run publishes it for its readers. The server decodes it with the value codec of the app that mounts the page. In place of the text, the page shows:

| Shown | Meaning |
|-------|---------|
| the size, `too large to show` | The value has more than 64 KiB. A client reads it with its published call. |
| `erased` | The encryption key of the run tree was destroyed. |
| `not readable` | The value codec of this app does not read the stored bytes: its key is missing, or another codec wrote them. |
| `removed` | The value was the result of a task run whose record is gone. |

An app that must not show a published value to every viewer refuses the viewer in its access check. See [Web UI Mount](/perennial/monitoring/web-ui-mount/).

## The JSON of a Workflow Run

`GET /api/workflows/{id}` answers the detail of one run of a graph or a durable function. The answer holds no input, no output and no error data: it has the size of such a value in bytes. Only a published value has its text, as [on the page](#a-value-on-the-page).

| Field | Holds |
|-------|-------|
| `run.allowed_commands` | The commands that the state of the run allows now. |
| `run.idempotency_key`, `run.idempotency_key_erased` | The key of a keyed start. When the codec key of the run was destroyed, the text is `null` and `idempotency_key_erased` is `true`. |
| `run.quarantine_id`, `run.quarantine_reason`, `run.quarantine_detail`, `run.quarantined_at` | The id that an unblock names, why the run is in quarantine, and since when. For `JOURNAL_MISMATCH` the detail names the step, the recorded call and the call of this build. For `STEP_INPUT_CHANGED` it names the fields that changed. |
| `run.quarantine_step_seq`, `run.quarantine_code_now` | The step that the quarantine names, and what the code does now at that step, for `JOURNAL_MISMATCH` and `STEP_INPUT_CHANGED`: `MAKES_CALL` with the kind and the names of the call in the form of `steps`, `RETURNED`, or `LEFT_NO_RECORD`. |
| `run.wait_summary` | `waiting on a quarantined child run <id>` while an open step waits for a child run that is in quarantine. |
| `run.limit_place_warning` | `limit place held by a quarantined run` while the run is in quarantine and holds a place of a run limit. |
| `run.segment_fill_warning` | `segment`, `steps_used` and `step_limit`, when the current segment of a durable function holds four fifths of its step limit or more. |
| `steps` | Each step in order: its kind, its state, its task run or child run, and its times. |
| `graph` | The nodes of a graph and the nodes that each one waits for. `null` for a durable function, and for a graph that is not built yet. |
| `open_waits` | Each open wait: its step, its kind, the signals that end it, and when it gives up. |
| `signals`, `signals_truncated` | The newest 1,000 signals that the run accepted, with no payload. `signals_truncated` is `true` when the run has more. |
| `published_values` | The latest value of each name that the run published, and how often. |
| `end_hooks` | Each end hook: the run that it started, or why it started none. |
| `wake_ups`, `wake_ups_truncated` | The newest 1,000 wake-ups that ended: the times, the worker, the steps recorded, how the wake-up ended and how the child process exited. `wake_ups_truncated` is `true` when the run has more. |

`GET /api/run-limits/{name}/runs` has the same warning in the field `line` of a run in quarantine that holds a place.

## Live Updates

The page follows the event feed through `GET /api/events`. A mark in the top bar shows the state of the stream: `starting`, `live` or `retrying`. A change of a run refreshes the views that show it. You set no polling interval. Some facts have no event, so the page also reads them on fixed timers while it is visible: the workers and the health every 15 s, the detail of an open run every 2 s, and a list with an open run every 10 s. While the stream is `retrying`, the page refreshes all feed-driven lists and counts every 10 s. The stream carries ids, codes and positions only. It carries no input, output or reason text.

## Commands

A deployment turns commands on with `allow_commands=True` (TypeScript `allowCommands: true`, Rust `web_ui(access, true)`: see [Web UI Mount](/perennial/rust/monitoring/web-ui-mount/)). A command then runs only for a caller that `access` gives the level `VIEW_AND_COMMAND`. `WebAccess.open_to_every_caller` gives this level to every caller. With commands off, the page renders each command button as disabled (`aria-disabled`) with a hint explaining why commands are off, and every command route answers 403. With commands on, each command asks for a reason, sends it, and shows the answer. A refused command shows its closed code and its cause. A command whose reply was lost shows that the outcome is unknown and that the same command can be sent again (see [The Same Call Again](/perennial/tasks/errors/#the-same-call-again)). See [Action Semantics](/perennial/monitoring/action-semantics/).

## Refusals at the Start

The page stops before it shows any data when one of these holds. Each has its own screen.

| Screen | Cause |
|--------|-------|
| No Perennial schema | The database has no Perennial schema. A worker installs it. |
| Schema has no version | The schema table has no version row. |
| Schema is newer than this build | The database was installed by a newer build whose schema does not admit this build. |
| Schema is older than this build | The database was installed by an older build. |
| Not authorized | The viewer has no access (a 403 from your own guard, or the access policy). |
| Could not reach the web API | No HTTP answer came from `/api/meta` (network or transport failure). HTTP error answers from `/api/meta` show their own screen (for example `This host is not served`, `Your access could not be checked`, `The web API refused the read`, or `Another server answered with HTTP <status>`). |

A data route answers the same causes with a 409 and a closed code, for example `DATABASE_SCHEMA_OBJECT_MISSING`.
