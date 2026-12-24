# Acme Clothing

A runnable demonstration of [horsies](../../../README.md): a clothing shop whose
orders, payments, stock, and shipments are rows in a PostgreSQL database. Only
the outside world is simulated: the payment provider, the courier API, the label
printer, the mail gateway.

The failures come from data and code. An order fails to reserve stock because
the stock row has too few units. A second capture is refused by a unique
constraint. A pricing fault is a real `ZeroDivisionError` in pricing code.

## Run it

Run each command from `clients/python/`. You need PostgreSQL 16 or later.

1. Create the demo database, the `acme_*` tables, and the catalog.

   ```bash
   uv run python -m examples.acme.scenarios seed
   ```

2. Start the worker in its own terminal. It installs the horsies schema and runs
   the schedules.

   ```bash
   uv run horsies worker examples.acme.app:app
   ```

3. Start the web UI in its own terminal.

   ```bash
   uv run --extra web uvicorn examples.acme.web:site --host 127.0.0.1 --port 8600
   ```

4. Pause the three schedules that must not fire on their own. Run this once.

   ```bash
   uv run python -m examples.acme.scenarios pause-disabled
   ```

5. Place orders until Ctrl-C.

   ```bash
   uv run python -m examples.acme.scenarios steady
   ```

Then open <http://127.0.0.1:8600>.

The web UI does no authentication, and this one allows commands. Keep it on the
loopback address.

Check the app without a database or a worker:

```bash
uv run horsies check examples.acme.app:app
```

Check it against the database:

```bash
uv run horsies check examples.acme.app:app --live
```

## The database

Acme Clothing uses its own database, `acme_demo`. The `acme_*` tables and the
horsies tables share it.

`acme/settings.py` resolves the URL. The first match wins:

1. `ACME_DATABASE_URL` in the environment.
2. `ACME_DATABASE_URL` in the `.env` file.
3. `DATABASE_URL` in the environment, with the database name set to
   `acme_demo`.
4. `DATABASE_URL` in the `.env` file, with the same change.
5. `postgresql://postgres:postgres@localhost:5432/acme_demo`.

The `.env` file is the one next to the nearest `pyproject.toml`
(`clients/python/.env`). Rules 3 and 4 change only the database name. The `seed`
scenario creates the database when it does not exist, and prints the rule that
it used.

If you have no PostgreSQL, `docker-compose.yml` starts one on port 5433:

```bash
docker compose -f examples/docker-compose.yml up -d
export ACME_DATABASE_URL=postgresql://postgres:postgres@localhost:5433/acme_demo
```

## What steady mode produces

Each order starts one `order_fulfillment` run and two task sends. A return
starts for every 6th order, and a supplier restock for every 20th. The rates are
fractions of order ids or customer ids, set in `acme/tuning.py`.

| Rate | Condition | Code | Result |
|---|---|---|---|
| 20% | The payment provider does not answer the first two attempts | `PSP_UNAVAILABLE` | The attempt is retried. |
| 8% | The card is declined | `CARD_DECLINED` | No retry. The order fails and releases its reservations. |
| 5% | A discontinued SKU is on the order | `INSUFFICIENT_STOCK` | The order fails and releases its reservations. |
| 3% | The invoice render hangs past its 8 s timeout | `TASK_TIMEOUT` or `TASK_STUCK` | horsies stops that child process only. |
| 10% | The courier refuses the first booking | `COURIER_UNAVAILABLE` | The booking is retried. |
| 4% | Bundle pricing divides by zero | `UNHANDLED_EXCEPTION` | The record has the exception. No retry. |
| 4% | A size code has no size | `DATA_CORRUPTION` | The task returns the declared error. |
| 2% of customers | A loyalty tier row is not a tier | `LOYALTY_ENGINE_BUG` | The task returns the declared error. |
| 30% of returns | The item came back damaged | `DAMAGED_ITEM` | The run waits for a person. |

An order with several of these conditions shows the first one that it reaches.

## Errors

A task returns `Ok(value)` or `Err(error)`. Each error is a class in
`acme/domain.py` with a code and typed fields. A retry policy names the errors
that start a new attempt.

`apply_promotions` shows both kinds of fault:

- The bundle pricing division is not caught. The attempt ends
  `UNHANDLED_EXCEPTION`, and the record has the exception text. The worker
  continues.
- A size code with no multiplier is a case that the code knows. The task returns
  `DataCorruption`.

A database fault in `acme/store.py` comes back as a `StoreError`. The task
returns it as `StoreUnavailable`, with the name of the operation.

## The same draws each time

A draw is a stable hash of a domain id. The same order id gives the same faults
in any process and after a restart. Order ids come from a PostgreSQL sequence.

## The order graph

`order_fulfillment` is built from the order, so its shape follows the number of
lines.

```
validate_order
  |- reserve_stock_1..n              (one node per line, in parallel)
  `- authorize_payment               (waits for every reservation)
         |- pick_pack
         |- generate_invoice         (timeout 8 s)
         `- child graph: shipping
                `- capture_payment   (reads the authorization outcome)
                       `- send_order_email  (waits for the capture to end)
```

`shipping` is a graph of its own, with its own run and nodes.

`send_order_email` runs after a completed, failed, or skipped capture, and picks
the confirmation or the apology. The order run completes when the email went out,
and its output is the receipt: the template says how the order went.

## Crashes and retries

A task that runs past its timeout, or that ends its own process, costs its own
child process. The worker starts a new child in that place.

A task can run twice, because a process can die after the work and before the
result. Each task that writes looks for its own earlier work first:

- An authorization that exists is reported and not charged again.
- A line that is marked reserved is not reserved twice.
- A capture that exists under the same authorization is reported as a replay.
  Under another authorization it is refused with `PAYMENT_ALREADY_CAPTURED`.

A retry policy names a lost process through `PROCESS_LOSS_CODES`.
`flaky_export` also names `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`, because it ends
its own process. `generate_invoice` does not retry a timeout: the hang belongs
to the order.

## Scenarios

Run each one as `uv run python -m examples.acme.scenarios <name>`.

| Scenario | What it does |
|---|---|
| `seed` | Creates the database, the `acme_*` tables, and 60 products. |
| `pause-disabled` | Pauses the three schedules that must not fire on their own. |
| `steady` | Places orders until Ctrl-C, with returns and restocks. |
| `rush` | Places 50 orders in 30 s. |
| `problem-child` | 8 declined orders, 1 order with a discontinued SKU, and up to 10 returns. |
| `decide-returns` | Writes off each damaged return that waits, and refuses each refund that waits. |
| `bulk-import` | Starts a 40-chunk import to cancel. |
| `flash-sale` | A sale that completes, a sale that fails, and 80 price updates with a 45 s start deadline. |
| `chaos` | Exports that end their own process, and the `kill -9` drill. |
| `maintenance` | Starts five back office workflows once each. |

`problem-child` and `maintenance` use captured orders. Run `steady` first.

## Workflows

There are 10 graphs and 2 durable functions. Each run has a deadline of one
hour.

| Workflow | What it shows |
|---|---|
| `order_fulfillment` | Fan-out over the order lines, a child graph, a node that runs after a failure. |
| `shipping` | Three nodes in a line. Each reads the outcome before it. |
| `returns_review` | Durable function. A damaged item waits for a person. |
| `restock` | A quorum of two of three feeds. |
| `flash_sale` | `AnyOf`: one publish is enough. |
| `price_sync` | `AllOf`: each publish must complete. |
| `catalog_import` | 40 independent nodes, to cancel. |
| `seasonal_markdown` | Fan-out, then one node after all of them. |
| `fraud_review` | Durable function. A failed reconciliation waits for a person before a refund. |
| `warehouse_transfer` | Two nodes in a line. |
| `customer_winback` | A node that reads the result of the sweep. |
| `daily_report` | Rollup, sweep, then send. No scenario starts it. |

You can pause, resume, cancel, and fail a workflow run from its page in the web
UI.

## The two workflows that wait for a person

`returns_review` and `fraud_review` are durable functions. A run that waits
holds no worker seat. It waits for 30 minutes at most
(`HUMAN_DECISION_TIMEOUT` in `acme/tuning.py`). The decision is a signal.

| Workflow | When it waits | Signal | Choices | With no decision in time |
|---|---|---|---|---|
| `returns_review` | The item is damaged | `ReturnDecision` | Write off, or keep the return open | `RETURN_DECISION_EXPIRED` |
| `fraud_review` | The reconciliation returns an error | `RefundDecision` | Refund, or refuse | `REFUND_DECISION_EXPIRED` |

A return that stays open ends the run with `RETURN_KEPT_OPEN`. A refused refund
ends the run with `REFUND_REFUSED`, and no money moves. The reconciliation
returns an error only when it cannot read the database.

`problem-child` opens returns of captured orders, so run `steady` first. Then
make some returns and decide the damaged ones:

```bash
uv run python -m examples.acme.scenarios problem-child
uv run python -m examples.acme.scenarios decide-returns
```

`decide-returns` writes off and refuses. To give another choice, send the signal
from your own code with `app.signal(run, ReturnDecision(choice=...))`.

## Queues

| Queue | Priority | Cap |
|---|---|---|
| `payments` | 1 | 4 |
| `fulfillment` | 10 | 8 |
| `notifications` | 50 | 6 |
| `analytics` | 90 | 4 |

Priority 1 is claimed first. A cap counts the work claimed or running on the
queue across all workers.

## Worker

The worker `acme` in `acme/app.py` runs 12 isolated child processes and 1 shared
child process with 32 thread seats. The tasks that write the rows of one order
run isolated, and so do the stocktake and `flaky_export`. The other tasks run on
the thread seats.

## Schedules

`acme/definitions.py` lists 32 schedules in UTC: interval, hourly, daily,
weekly, monthly, and cron patterns. After downtime, at most one missed fire of
each schedule runs.

Three of them are paused by `pause-disabled`: `newsletter-blast`,
`weekly-retention-audit`, and `nightly-export`. Resume one from the Schedules
page of the web UI.

`fraud-review-monthly-13th` fires on the 13th of each month, on any weekday.

## Layout

```
examples/acme/
  app.py          the app and the worker
  definitions.py  tasks, workflows, and schedules
  web.py          the web UI as an ASGI app
  queues.py       the four queues
  settings.py     database URL resolution
  tuning.py       rates and durations
  domain.py       declared errors, entities, task payloads
  store.py        the acme_* tables and typed helpers
  simulate.py     stable-hash draws and simulated work
  tasks/          payments, inventory, orders, promotions, shipping, returns,
                  notify, analytics
  workflows/      10 graphs and 2 durable functions
  scenarios/      the scenarios
```

`Procfile` starts the worker and the web UI under a Procfile runner. It expects
`clients/python/` as the working directory.
