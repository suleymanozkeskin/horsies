---
title: Web UI Deployment & Auth
section: shared
summary: Where to run the web UI, what it exposes, how to guard it, and the limits and refusals of its routes.
related: [web-ui-overview, web-ui-mount, action-semantics, ../operations/deployment-topology]
tags: [web ui, deployment, authentication, security]
---

# Web UI Deployment & Auth

## Where It Runs

The web UI runs inside any process that has an app (Python `AsyncPerennial`, TypeScript `Perennial`, Rust `Client`). The app needs no `Worker`. A site that serves the UI creates its own app with the `Definitions` of the workers and the `Database` of the cluster. The site has its own connections to the database. It does not share the connections of a worker.

Run the UI in a process of its own when a worker host must not serve HTTP. The UI reads the database only. A command writes through the same calls that `app.queues`, `app.schedules`, `app.ops` and the run commands make.

From the first request that reads the database, the UI process counts the due work of the queues every 15 seconds: one statement, also while no page is open. It keeps the counts of the last 15 minutes in memory for the Workers page. The counts stop when the app closes.

## What the UI Exposes

The UI app does no authentication. The page and its assets are public to the UI app. Every other route is a read or a command route, and a request that reaches it is served.

| Route kind | Exposes |
|------------|---------|
| Read routes | Run lists and run details, workers (host names and process ids), queues, run limits, schedules, quarantines and the health report. |
| `GET /metrics` | The fleet gauges of the cluster. |
| `GET /api/events` | Event ids, kinds, codes and positions. It carries no user value and no reason text. |
| Command routes | Cancel, pause, resume, fail, unblock, move a version, drain a worker. |

Guard the mount before you deploy it:

1. Put an authentication layer in front of the mount: an ASGI middleware (see [Web UI Mount](/perennial/monitoring/web-ui-mount/)), a reverse proxy with its own login, or both.
2. Serve it over TLS. The guard of the example reads a bearer token, and a token over plain HTTP is readable.
3. Start with `allow_commands=False` (TypeScript `allowCommands: false`, Rust `web_ui(false)`). Turn commands on only for the people who may run them. A site can mount two UI apps: a read-only one for many viewers and one with commands for few.

## The Intent Header

A command route needs the header `X-Perennial-Intent: action` on a `POST`. A request without it gets 403 `INTENT_HEADER_MISSING`. The page sends it. Any other client of the command routes sends it too. The header does not replace authentication.

## Limits

| Limit | Value | Answer |
|-------|-------|--------|
| Request body | 1 MiB | 413 `REQUEST_BODY_TOO_LARGE` |
| Response body | 64 MiB | 500 |
| Events in one `/api/events` window | 1,000 | The client asks again from the last id. |
| Wait of one `/api/events` request with `after=` | 20 s | The request answers at the first event, or after 20 s with none. Set the idle limit of your server and of your proxy above it. |
| Workers in the worker list | 10,000 | The read fails closed. |
| Child processes and tasks without a body, per worker in the health report | 64 each | The list is cut. The count is exact. |

The fleet read behind `GET /metrics` runs at most once per read interval. A scrape between two reads gets the last result. Scrapes add no load.

## Schema Gate

A data route first checks the schema of the database. A database with no schema, with a schema of another build, or with a schema that has no version gets a 409 with a closed code that names the cause. The page shows one screen for each cause. See [Web UI Overview](/perennial/monitoring/web-ui-overview/#refusals-at-the-start).

## Versions

The UI of one build reads the database of that build. After an upgrade of the workers, upgrade the process that serves the UI to the same build. A UI of an older build against a newer schema shows "Schema is newer than this build".
