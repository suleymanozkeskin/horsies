---
title: Horsies
summary: A PostgreSQL-backed background task queue and workflow engine for Python.
related: [cli]
tags: [index, navigation]
---

## About

Horsies is a typed task queue and a durable workflow engine. PostgreSQL holds all state. The core is written in Rust. Python, TypeScript and Rust clients use the same core.

- **PostgreSQL only** — no other broker
- **Typed outcomes** — a call returns a value that names what happened: `Completed`, `NotCompleted` and the other outcomes
- **Two workflow forms on one engine** — graphs (`@horsies.graph`) and durable functions (`@horsies.durable_function`)
- **Schedules** — `Schedule` with a `SchedulePattern`, run by the worker
- **Queues and limits** — `Queue(name, priority=, cap=)` and `RunLimit`

## Navigation

- [CLI Reference](cli.md)
- [Documentation Standard](DOCUMENTATION_STANDARD.md)

The full docs are at https://suleymanozkeskin.github.io/horsies/. Run `horsies get-docs` to download the docs of the installed version.
