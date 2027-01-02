---
title: Showcase Application
summary: Where to find a running example of a Rust Perennial app, in the examples folder, the shared quick start and the API pages.
related: [getting-started, ../tasks/defining-tasks, ../concepts/workflows/workflow-api, ../configuration/app-config]
tags: [rust, quickstart, showcase, example]
---

# Showcase Application

The Rust workspace has an example crate in `clients/rust/examples/`. It shows a worker binary, a producer, schedules
and the checks of an app on PostgreSQL. The core behaviour of every example is on the shared pages of this site, and
the Rust API of each part is on the Rust section of the sidebar.

## Run the Showcase

The showcase is in [`clients/rust/examples/showcase`](https://github.com/suleymanozkeskin/perennial/tree/main/clients/rust/examples/showcase). Its README names each command. Run them from the root of a clone of the repository:

```bash
docker compose -f clients/rust/examples/showcase/docker-compose.yml up -d
export ACME_DATABASE_URL=postgresql://postgres:postgres@localhost:5433/acme_demo
cargo run --manifest-path clients/rust/examples/showcase/Cargo.toml --bin acme -- seed
cargo run --manifest-path clients/rust/examples/showcase/Cargo.toml --bin acme -- worker
```

`seed` creates the database, its tables and the catalog. `worker` runs the worker and the schedules: keep it in its own terminal. In a second terminal, with the same `ACME_DATABASE_URL`, `cargo run --manifest-path clients/rust/examples/showcase/Cargo.toml --bin acme -- steady --orders 10 --cover-errors` places ten orders and one case of each failure.

## Where to Learn Each Part

A complete first program is on [Getting Started](/perennial/rust/quick-start/getting-started/): one task defined with
`#[perennial::task]` on `impl Task`, a `Definitions` that lists it, a `Config` with a `Worker`, and a send that waits for
`WaitAnswer`.

| To learn | Open |
|---|---|
| Tasks, execution modes, retry and queues | [Defining Tasks](/perennial/rust/tasks/defining-tasks/) |
| Sends, keys, options and lost replies | [Sending Tasks](/perennial/rust/tasks/sending-tasks/) |
| Results and reads | [Retrieving Results](/perennial/rust/tasks/retrieving-results/) |
| Errors and reasons | [Task Errors](/perennial/rust/tasks/errors/) |
| Worker groups and client settings | [App Config](/perennial/rust/configuration/app-config/) and [Worker Setup](/perennial/rust/workers/worker-setup/) |
| Graphs, durable functions and children | [Workflow API](/perennial/rust/concepts/workflows/workflow-api/) |
| Schedules | [Schedule Config](/perennial/rust/scheduling/schedule-config/) |
| Tests with the test runtime | [Testing](/perennial/rust/operations/testing/) |

The behaviour and guarantees of the engine that every client shares are on the shared pages, starting at
[Architecture](/perennial/concepts/architecture/).
