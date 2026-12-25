# Acme Clothing showcase

A runnable clothing shop on the Rust client of horsies. Orders, payments,
stock, and returns are rows in a PostgreSQL database. The program has typed
tasks with one error enum, graphs with a child graph, durable functions that
wait for a person, queues, schedules, and failures that come from the data.

`acme` is one binary. It places the work of the scenarios, and it is the
worker. A worker starts its child processes from the same binary. The worker
runs the schedules too.

## Start the demo

Run each command from the root of the repository. Each `acme <command>` below
stands for:

```text
cargo run --manifest-path clients/rust/examples/showcase/Cargo.toml --bin acme -- <command>
```

1. Start PostgreSQL. The compose service listens on port `5433`.

   ```text
   docker compose -f clients/rust/examples/showcase/docker-compose.yml up -d
   export ACME_DATABASE_URL=postgresql://postgres:postgres@localhost:5433/acme_demo
   ```

2. `acme seed` creates the database, the Acme tables, and the catalog. It
   prints the rule that gave the database URL.
3. `acme worker` runs the worker and the schedules in its own terminal.
   `SIGTERM` or `SIGINT` stops it after its running work ends.
4. `acme steady --orders 10 --cover-errors` places ten orders and one case of
   each failure.

`acme check` checks the tasks, the workflows, and the schedules without a
database.

## The database URL

The URL has the scheme `postgresql://`, `postgres://`, or
`postgresql+psycopg://`. The first match wins:

1. `ACME_DATABASE_URL` in the environment.
2. `ACME_DATABASE_URL` in the `.env` file at the root of the repository.
3. `DATABASE_URL` in the environment, with the database name set to
   `acme_demo`.
4. `DATABASE_URL` in the `.env` file, with the same change.
5. `postgresql://postgres:postgres@localhost:5432/acme_demo`.

## The web UI

The scenarios print links to a web UI at `http://127.0.0.1:8600`. Set
`ACME_WEB_URL` for another address. `acme` has no command that serves the web
UI. [Mount the Web UI](../../../../website/src/content/docs/rust/monitoring/web-ui-mount.md)
shows how a Rust program serves it with `app.ops().web_ui(false)`.

## What the app declares

36 tasks, 10 graphs, 2 durable functions, and 29 schedules in UTC. Each task
declares the error enum `AcmeCode`. The tasks that use the Acme tables run in
isolated child processes, one at a time each. The other tasks share the seats of
one child process.

The worker `acme` runs 6 isolated child processes and 1 shared async child
process with 32 seats.

| Queue | Priority | Cap |
| --- | ---: | ---: |
| `payments` | 1 | 4 |
| `fulfillment` | 10 | 8 |
| `notifications` | 50 | 6 |
| `analytics` | 90 | 4 |

## Failures

A draw is a stable hash of a domain id, so the same id gives the same failure in
each run. The rates and the durations are in `src/tuning.rs`.

| Rate | Condition | Code | Result |
| ---: | --- | --- | --- |
| 20% | The payment provider does not answer | `PSP_UNAVAILABLE` | The payment task is retried. |
| 8% | The card is declined | `CARD_DECLINED` | The order fails with no retry. |
| 5% | The stock is too low | `INSUFFICIENT_STOCK` | The order fails and releases its reservations. |
| 10% | The courier refuses the booking | `COURIER_UNAVAILABLE` | The booking is retried. |
| 4% | Bundle pricing divides by zero | `UNHANDLED_EXCEPTION` | The record has the panic. The worker goes on. |
| 4% | A size code has no size | `DATA_CORRUPTION` | The task returns the declared error. |
| 2% | The loyalty engine panics | `LOYALTY_ENGINE_BUG` | The task catches the panic and returns the declared error. |
| 30% of returns | The item came back damaged | `DAMAGED_ITEM` | The return waits for a person. |

## The two workflows that wait for a person

`returns_review` and `fraud_review` are durable functions. Each one goes on by
itself when all is well, and waits for a signal when a person must decide.

- `returns_review` restocks a resellable item. For a damaged item it waits for
  the signal `return_decision`. `WriteOff` writes the item off. `KeepOpen` ends
  the run with `RETURN_KEPT_OPEN`.
- `fraud_review` refunds the order after a completed reconciliation. When the
  reconciliation reports an error, it waits for the signal `refund_decision`.
  `Refuse` ends the run with `REFUND_REFUSED`, and no money moves.

A person has 30 minutes. After that, the run ends with
`RETURN_DECISION_EXPIRED` or `REFUND_DECISION_EXPIRED`.

`acme decide-returns` gives the decisions: it writes off each damaged item and
refuses each refund that waits. A second call writes nothing.

## Scenarios

| Command | What it does |
| --- | --- |
| `acme demo` | Starts one order and waits up to 60 s for its result. |
| `acme steady` | Places orders until Ctrl-C. Each 6th order starts a return, and each 20th a restock. |
| `acme rush` | Places 50 orders in 30 s. |
| `acme problem-child` | Places declined orders and one order with too little stock, and starts returns of captured orders. |
| `acme decide-returns` | Decides each return and each refund that waits for a person. |
| `acme bulk-import` | Starts an import of 40 chunks. |
| `acme flash-sale` | Starts two sales and 80 price updates that expire. |
| `acme chaos` | Sends the export tasks of the recovery drill. |
| `acme maintenance` | Starts five back office workflows. |
| `acme simulate` | Prints the demand factor and the sizes of the demo. It uses no database. |

`steady` takes `--orders <count>`, `--cover-errors`, and `--pace <factor>`.
`problem-child` needs captured orders for its returns, so run `steady` first.

## Tests

```text
cargo test --manifest-path clients/rust/examples/showcase/Cargo.toml --all-targets
```

The database tests are in `tests/`. They fail without `ACME_DATABASE_URL`: a test
that skips its database proves nothing. Use a database that you can drop.
`cargo test --lib` runs the tests that need no database. A test that needs a
worker starts `acme worker` as a process of its own.

## Deployment

[deployment/README.md](deployment/README.md) has the release build, the
environment files, and the systemd units.
