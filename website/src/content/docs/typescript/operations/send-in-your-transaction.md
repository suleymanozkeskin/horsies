---
title: Send in Your Transaction
summary: Write a send, a start or a signal in a PostgreSQL transaction of your own with app.inTransaction, so a written call makes its runs if and only if the transaction commits. Read the three kinds of outcome, the held calls and the outbox of a separate application database.
related: [rerun, ../configuration/app-config, ../tasks/sending-tasks, testing, ../../operations/send-in-your-transaction]
tags: [typescript, transaction, inTransaction, CallerTransaction, OutboxTransaction, outbox, held calls]
---

# Send in Your Transaction

Two questions choose the form:

| Are your tables in the Perennial database? | Which call do you make? | Use | What it guarantees |
|------|------|------|------|
| Yes | `send`, `start`, `sendBatch`, `startBatch` or `rerun`, with no key | `tx.now` | The run exists if and only if your transaction commits. |
| Yes | A call with a key, or a signal | `tx.afterCommit` | Perennial applies the call after your commit. The apply can refuse it: read the answer of the call. |
| No, in a separate app database | Any call | `tx.afterCommit`, through the outbox table of that database | The same as in the row above, while the app database keeps each commit that a worker has read. See [Failover of an App Database](/perennial/operations/send-in-your-transaction/#failover-of-an-app-database). |

`app.inTransaction(connection, body)` runs your application SQL and Perennial calls in one PostgreSQL transaction. The object of the call says when the call takes effect. A new run with no key is written in your transaction; every other call is held. A call of `tx.now` is written: its runs exist if and only if the transaction commits, and a refusal comes before the commit. A call of `tx.afterCommit` is held: it commits one row. Perennial applies it after the commit, and the apply can refuse it: `NOT_SENT` with `RUN_LIMIT_FULL`, `ID_RANGE_CLOSED`, `VALUE_ERASED` or `APPLY_REFUSED`, or `KEY_CONFLICT`. Read the result with `app.heldAnswer`. Perennial sends `BEGIN` and `COMMIT` for you.

## The Call

`connection` is a driver client with `query(text, params)`, for example a `pg` `Client` that is connected to the Perennial database. The body gets a `CallerTransaction` named `tx`. `tx.connection` is the same connection, for your own SQL. On a connection of another Perennial database a call is refused with `CALLER_CONNECTION_OTHER_DATABASE`, and it writes nothing there.

`place_order.ts`:

```ts title="place_order.ts"
import { Client } from "pg";

import { app } from "./app.ts";
import { sendReceipt } from "./tasks.ts";

const orders = new Client({ connectionString: process.env["DATABASE_URL"] ?? "" });
await orders.connect();
await orders.query("CREATE TABLE IF NOT EXISTS public.orders (id text PRIMARY KEY, email text NOT NULL)");

/** Writes the order row and sends its receipt task in one transaction. */
async function placeOrder(id: string, email: string, failAfterSend: boolean): Promise<string> {
  const outcome = await app.inTransaction(orders, async (tx) => {
    await tx.connection.query("INSERT INTO public.orders (id, email) VALUES ($1, $2)", [id, email]);
    const sent = await tx.now.send(sendReceipt, { orderId: id, email });
    if (failAfterSend) {
      // The row is a duplicate: the statement fails and PostgreSQL turns the COMMIT into a rollback.
      await tx.connection.query("INSERT INTO public.orders (id, email) VALUES ($1, $2)", [id, email]).catch(() => undefined);
    }
    return sent;
  });
  switch (outcome.kind) {
    case "COMMITTED":
      return `${id}: committed, receipt run ${outcome.value.kind === "SENT_ON_COMMIT" ? outcome.value.run.id.toText() : outcome.value.kind}`;
    case "ROLLED_BACK":
      return `${id}: rolled back`;
    case "NOT_COMMITTED":
      return `${id}: not committed (${outcome.reason.code})`;
    case "MAYBE_COMMITTED":
      return `${id}: maybe committed`;
    default:
      return outcome satisfies never;
  }
}

try {
  console.log(await placeOrder("o-1", "a@example.com", false));
  console.log(await placeOrder("o-2", "b@example.com", true));
  const rows = await orders.query("SELECT id FROM public.orders ORDER BY id");
  console.log("orders:", rows.rows.map((row: { id: string }) => row.id).join(","));
  const runs = await orders.query("SELECT count(*)::int AS n FROM perennial.perennial_task_runs");
  console.log("receipt runs:", runs.rows[0]?.n);
} finally {
  await orders.end();
  await app.close();
}
```

Run a worker, then the program:

```bash
perennial worker app.ts
bun place_order.ts
```

```text
o-1: committed, receipt run tr_AQEBool9FFpwAKM8tjjreZwLChicyw
o-2: rolled back
orders: o-1
receipt runs: 1
```

`tasks.ts` and `app.ts`:

```ts title="tasks.ts"
import { defineTask, Definitions, Duration, h, implement, ok, Retention, type TaskResult } from "perennial-engine";

export const sendReceipt = defineTask({
  name: "send_receipt",
  input: h.object({ orderId: h.string(), email: h.string() }),
  output: h.string(),
  execution: "SHARED_ASYNC",
  timeout: Duration.seconds(10),
  retention: Retention.days(1),
});

export const definitions = Definitions({
  tasks: [
    implement(sendReceipt, async (_attempt, input): Promise<TaskResult<string>> => ok(`receipt for ${input.orderId} to ${input.email}`)),
  ],
});
```

```ts title="app.ts"
import { Duration, Perennial } from "perennial-engine";
import { definitions } from "./tasks.ts";

const created = Perennial.create(definitions, {
  database: { url: process.env["DATABASE_URL"] ?? "" },
  // A second database of the application. Its calls go through an outbox table in that database.
  appDatabases: [
    {
      name: "orders",
      url: process.env["ORDERS_DATABASE_URL"] ?? "",
      relayWake: { kind: "POLL", every: Duration.milliseconds(200) },
    },
  ],
  worker: {
    name: "tx-worker",
    sharedAsync: { count: 1, seatsPerProcess: 4, maxDrainTime: Duration.seconds(10) },
  },
});
if (created.kind !== "OK") {
  throw new Error(JSON.stringify(created.error.problems));
}

export { definitions };
export const app = created.value;
```

`app.inTransaction` takes one connection of your driver, for example a client of `await pool.connect()`. It does not take a `Pool`: a pool runs each statement on a connection of its choice, so the statements would not be in one transaction. A `Pool` of `pg` is a `PerennialDefect`. An object of your own with a `query` method must send each statement to one connection too. Perennial cannot see a `Pool` of `pg` behind it, and statements that run together would then commit on their own, also when the body fails. A pool of postgres.js refuses the `BEGIN` of the call, but the connection of the pool that ran it stays in an open transaction: give a connection of `await sql.reserve()` in place of the pool.

The connection must have no open transaction. Do not send `BEGIN` before the call: put those statements in the body. A connection with an open transaction is a `PerennialDefect`, the body does not run, and your transaction stays open. A `pg` client reports its transaction status. For a driver that reports none, each call first asks the server, which is two more round trips.

## The Outcome of the Transaction

| Outcome | Meaning |
|---------|---------|
| `COMMITTED` | The transaction committed. `value` is what the body returned. Every `..._ON_COMMIT` and `..._HELD` outcome of the body now holds. |
| `ROLLED_BACK` | A Perennial call or a SQL statement of the body failed, so PostgreSQL turned the `COMMIT` into a rollback. Nothing is stored. `value` is what the body returned. |
| `NOT_COMMITTED` | The `BEGIN` or the `COMMIT` failed for a passing cause of the database. Nothing is stored. The same transaction later can work. Another failure, such as a deferred constraint that the `COMMIT` checks, stores nothing and is thrown as the error of the driver. |
| `MAYBE_COMMITTED` | The reply of the `COMMIT` was lost, or the server ended the session at the `COMMIT`. The transaction may have committed. Read `reason.runIds`, the runs that the transaction wrote or held, and reconcile. |

An exception that the body throws rolls the transaction back and is thrown again. It is not a Perennial failure.

A call of `tx` that the body did not await ends before the `COMMIT` or the `ROLLBACK`, so each of its rows is stored with the transaction or not at all.

In `place_order.ts` the second order inserts a duplicate row. The statement fails inside the transaction. PostgreSQL then rolls back the `COMMIT`: the order row and the receipt run do not exist.

## Written or Held

`tx` has no call of its own. Its two objects have the calls.

| Object and calls | Outcome | Form |
|------------------|---------|------|
| `tx.now`: `send`, `start`, `sendBatch`, `startBatch`, `rerun` | `SENT_ON_COMMIT`, `STARTED_ON_COMMIT`, `BATCH_SENT_ON_COMMIT`, `BATCH_STARTED_ON_COMMIT`, `RERUN_ON_COMMIT` | Written with the transaction. The run exists if and only if it commits. |
| `tx.afterCommit`: `sendKeyed`, `sendBatchKeyed`, `startKeyed`, `startBatchKeyed`, `signal`, `signalOrStart`, `rerunKeyed` | `SEND_HELD`, `START_HELD`, `SEND_BATCH_HELD`, `START_BATCH_HELD`, `SIGNAL_HELD`, `SIGNAL_OR_START_HELD`, `RERUN_HELD` | Held: one row, applied after the commit. No writer of Perennial waits for your transaction. |

To start a run once and give it a signal in the same transaction, use `signalOrStart`. A `startKeyed` and then a `signal` to `run` of its answer works only for a new key: when the key has a run already, no run ever gets that id, and the signal is refused after the commit.

A held outcome has a `call` and, for a call that makes a run, the pre-assigned `run`. The run that the apply makes is that run. A signal in the same transaction as the start of its run arrives, because the apply finds the run after the commit. A run of `tx.now.start` can be at work by then. A signal that comes before the run waits for it stays in the buffer of the run.

A rerun reads its source at the call, with a key too. A source that completed, that is open, that does not exist or that is a run of another definition gives `NOT_RERUN` with this reason before the commit.

A call that fails inside `tx` gives a `NOT_...` outcome and leaves the transaction able only to roll back. A call in `tx` has no `MAYBE_...` outcome: the commit decides.

The rule is the same for `tx` in a database step. After a failed call, a later statement or call of the body fails too, and the writes of the attempt do not commit. A statement or a call that the body did not await ends before the step does. One that starts after the body returned is refused.

In a database step, `tx.connection.query(text, params)` answers `{ rows, rowCount }`. A row is an array of its values in column order. `rowCount` is the count that PostgreSQL gives for the command, as in `pg`: an `UPDATE` with no `RETURNING` counts the rows that it changed. It is `null` for a command that has no count, for example `CREATE TABLE`, and for a `CREATE TABLE ... AS` that stored no row.

## Start a Workflow in the Transaction

`tx.now.start` writes a new run of a durable function or of a graph, and `tx.now.startBatch` writes 1 to 1,000 runs of one workflow, all or none:

<!-- ts-check: skip partial -- uses app, client, order and the workflow fulfilOrder -->
```ts
const placed = await app.inTransaction(client, async (tx) => {
  await tx.connection.query("INSERT INTO public.orders (id) VALUES ($1)", [order.orderId]);

  return await tx.now.start(fulfilOrder, order);
});

if (placed.kind === "COMMITTED" && placed.value.kind === "STARTED_ON_COMMIT") {
  console.log("exists:", placed.value.run.id.toText());
}
```

- Nothing of the workflow runs at the start. The transaction writes the row of the run and its first wake-up. After the commit a worker builds the graph, or runs the function for the first time.
- A refusal comes before the commit: a version that no worker registered, an input that does not fit, an item of a batch (`BATCH_ITEM_REFUSED` with its index).
- The start does not read a run limit. The run arrives at its limit after the commit, as the run of a send does. At a full limit with `whenFull: "REFUSE"` it ends cancelled with `REFUSED_BY_RUN_LIMIT`, and with `"WAIT"` it waits for a place. `startKeyed` is held, and its answer names a full limit (`RUN_LIMIT_FULL`).
- A delay and a relative deadline count from the time of the call.
- There is no answer to read later: the commit decides. After `MAYBE_COMMITTED`, `reason.runIds` holds the run: read `app.state(run)`. `FOUND` means that the transaction committed. `RUN_NOT_FOUND_MAY_STILL_COMMIT` means that no commit is visible yet: the transaction is open, or it rolled back. `RUN_NOT_FOUND` means that the run never exists.

## Read the Answer of a Held Call

`app.heldAnswer(call)` reads what the apply of a held call did. It takes one held verb at a time.

| Answer | Meaning |
|--------|---------|
| `CALL_NOT_COMMITTED_YET` | No record yet. Your transaction may still be open. Read again later. |
| `CALL_NOT_YET_APPLIED` | The transaction committed. Perennial has not applied the call yet. |
| `CALL_NOT_COMMITTED` | The transaction rolled back, or a failover lost it before it reached the new primary. The call never applies. |
| The answer of the verb | For example `SENT` for a keyed send, or `ALREADY_SENT` when the key named the run of an earlier, equal send. The apply can refuse the call: `NOT_SENT` with `RUN_LIMIT_FULL`, `ID_RANGE_CLOSED`, `VALUE_ERASED` or `APPLY_REFUSED`, or `KEY_CONFLICT` for a keyed call. `MAYBE_SENT` (`MAYBE_KEYED_SENT` for a keyed call) with `OUTCOME_UNKNOWABLE`: retention removed the record of the call, so reconcile by the run ids. |
| `NOT_READ` | The read failed. `reason` says why. |

A held call waits in `CALL_NOT_YET_APPLIED` until a worker applies it. The wait can take days, for example when no worker runs, or when the value codec throws for a value of the call. A later apply still makes the run, with the id that the call gave you.

A delay, a relative start bound and a relative deadline of a held call count from the time of the call. A call whose delay passed while it waited is due at once. A call whose start bound or deadline passed while it waited is refused with the code `DEADLINE_NOT_AFTER_DUE_TIME`, or its run ends by the deadline.

When the apply refuses a held call, Perennial writes a `HELD_CALL_REFUSED_EVENT` in the transaction that writes the answer. The [feed](/perennial/typescript/monitoring/event-handlers/) holds it, and an `onNotice` handler of the worker that applied the call gets it. Use it to learn of a refusal when no code reads the answer.

The answer comes after your commit, so a request that has answered its user does not see it. `ALREADY_SENT` and `ALREADY_STARTED` are no refusals: they write no event, also when the run of the key has failed. Only `app.heldAnswer` gives them, for `repeatRecords` after the apply (1 day by default). For a call that must start again after a failed run, choose the key as [Sending Tasks](/perennial/typescript/tasks/sending-tasks/) says.

`call.id` is the id of a held call. It is a UUID text, it is read-only, and a call that `HeldCall.parse` read back has the same id. The event of a refusal has it as `callId`. Store the id with your own row in the transaction that holds the call, and find the row again from the event:

<!-- ts-check: skip partial -- uses app, client, db, charge and invoices -->
```ts
const held = await app.inTransaction(client, async (tx) => {
  const batch = await tx.afterCommit.sendBatchKeyed(
    charge,
    invoices.map((invoice) => ({ input: invoice, key: Once(invoice.id, { keep: Duration.days(7) }) })),
  );

  if (batch.kind === "SEND_BATCH_HELD") {
    await client.query("UPDATE invoices SET charge_call = $1 WHERE id = ANY($2)", [
      batch.call.id,
      invoices.map((invoice) => invoice.id),
    ]);
  }

  return batch;
});

// In the module of the worker, before `app.serve()`:
app.ops.onNotice(async (event) => {
  if (event.kind === "HELD_CALL_REFUSED_EVENT") {
    await db.query("UPDATE invoices SET charge_refused = $2 WHERE charge_call = $1", [event.callId, event.code]);
  }
});
```

`onNotice` can drop an event. When each refusal must reach your row, read the same event from the [feed](/perennial/typescript/monitoring/event-handlers/).

Keep the wait shorter than the retention of the run. After that time retention can have removed the day of the call. Then the apply refuses the call with `ID_RANGE_CLOSED`, and the run is not made.

### Name the Type of an Outcome

A `switch` on a call needs no type name. To give the outcome to a function of your own, import the type from `perennial-engine/sets`. The entry `perennial-engine` does not export these names.

<!-- ts-check: skip partial -- shows the imports of a larger program -->
```ts
import type { HeldKeyedSendAnswer, TxKeyedSendOutcome, TxKeyedSendReason } from "perennial-engine/sets";
```

Each name has the same order of words: `Tx` or `Outbox` or `Held`, then `Keyed`, then `Batch`, then the call, then `Outcome`, `Reason` or `Answer`. The codes of a reason have the name of the call and the kind of the reason, for example `TxSendDeploy`.

## Isolation Level

The calls run in your transaction, so they take its isolation level. Perennial sends a `BEGIN` that names no level, so the transaction takes the default level of the session. Keep that default at READ COMMITTED, the default of PostgreSQL. Perennial sets the level of its own transactions itself.

At REPEATABLE READ or SERIALIZABLE, PostgreSQL can refuse a call with the SQLSTATE `40001`, when another transaction changed a row that the call needs. The call then answers that your transaction failed. Roll back and run the whole transaction again.

`perennial check --live` gives the finding `SERVER_DEFAULT_ISOLATION_NOT_READ_COMMITTED` when a transaction that names no level gets another one.

Behind a pooler in transaction mode, change a setting with `SET LOCAL` only. A session-level `SET`, for example of `synchronous_commit`, stays on the server session and holds for the next client, which can be a worker of Perennial. See [No Session Settings on a Shared Connection](/perennial/troubleshooting/pgbouncer/#no-session-settings-on-a-shared-connection).

## A Separate Application Database

An application database that is not the Perennial database holds its own outbox table. Declare it in `Perennial.create`:

<!-- ts-check: skip partial -- a fragment of the options of Perennial.create -->

```ts
appDatabases: [{ name: "orders", url, relayWake: { kind: "POLL", every: Duration.milliseconds(200) } }]
```

- `name` is `[a-z][a-z0-9_]{0,62}`. An app declares up to 64 app databases.
- `url` must name a database other than the Perennial database.
- `relayWake` is required: `LISTEN_ON_DATABASE_URL`, `LISTEN_ON_SESSION_URL` (with a `url` of a session-mode connection) or `POLL` (with `every`, at least 100 ms). A worker refuses to start when the listen wake does not deliver.
- `schema` names the schema that holds the outbox table. The default is `public`.

Every call in a transaction on an app database writes one outbox row in that database, in your transaction. The row holds the names, the input and the pre-assigned run id. A call on an app database works while the Perennial database is down. A rollback writes nothing. The relay of each worker reads the rows after the commit and applies them. All calls are held, so `tx` has only `tx.afterCommit`, also for `send`, `start`, `sendBatch`, `startBatch` and `rerun`.

The application installs the outbox table before the worker starts with `app.ops.installOutbox("orders")`. The call is idempotent and works in the app database. `OUTBOX_INSTALLED` created the outbox table, its queue index and its owner table, `OUTBOX_ALREADY_CURRENT` found them current, and `OUTBOX_NOT_INSTALLED` carries the reason and left the database unchanged. An app-outbox row uses payload version 4 (the names form). Pre-1.0 has no migration for outbox rows of another build: a row of an unknown payload version is refused with its found version, so drain the outbox rows of each app database before you upgrade the workers and producers that write and relay them. A name that is not a separate app database is `InvalidCall(APP_DATABASE_NOT_IN_CONFIG)`; an app database that is the Perennial database is `DeployError(APP_DATABASE_IS_ENGINE_DATABASE)`; an outbox table of another build is `DeployError(APP_DATABASE_OUTBOX_SCHEMA_OLD)` (pre-1.0 has no migration: drop the old table and call `installOutbox` again); an outbox that another Perennial installation owns is `DeployError(APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION)`. The schema must exist. The exact DDL statements are on [App Outbox SQL](/perennial/operations/app-outbox-ddl/).

An outbox table belongs to one Perennial installation: the one whose app installed it. When a second service with its own Perennial database shares the app database, give its `AppDatabase` another `schema`. A worker of another installation does not start on the table, and its relay takes no row of it. After a reset of the installation id of a copied Perennial database, delete the row of `perennial_app_outbox_owner` in the copied app database: the next worker start takes the outbox.

<!-- ts-check: skip partial -- uses app -->
```ts title="install_outbox.ts"
import { app } from "./app.ts";

const outcome = await app.ops.installOutbox("orders");

if (outcome.kind === "OUTBOX_INSTALLED" || outcome.kind === "OUTBOX_ALREADY_CURRENT") {
  console.log(outcome.kind);
} else {
  throw new Error(`${outcome.reason.code}: ${outcome.reason.detail}`);
}
```

`held.ts` writes an order row and a keyed send in the transaction of the `orders` database. It then reads the answer until the relay has applied the call:

```ts title="held.ts"
import { Duration, Once } from "perennial-engine";
import { Client } from "pg";

import { app } from "./app.ts";
import { sendReceipt } from "./tasks.ts";

// The connection of the "orders" app database.
const ordersDatabase = new Client({ connectionString: process.env["ORDERS_DATABASE_URL"] ?? "" });
await ordersDatabase.connect();
await ordersDatabase.query("CREATE TABLE IF NOT EXISTS public.orders (id text PRIMARY KEY, email text NOT NULL)");

// A keyed send in the Perennial database transaction is held, and so is every call on an app database.
const main = new Client({ connectionString: process.env["DATABASE_URL"] ?? "" });
await main.connect();

try {
  const held = await app.inTransaction(ordersDatabase, { database: "orders" }, async (tx) => {
    await tx.connection.query("INSERT INTO public.orders (id, email) VALUES ('o-9', 'z@example.com')");
    return tx.afterCommit.sendKeyed(sendReceipt, { orderId: "o-9", email: "z@example.com" }, { key: Once("receipt-o-9", { keep: Duration.days(1) }) });
  });
  if (held.kind !== "COMMITTED" || held.value.kind !== "SEND_HELD") {
    throw new Error(`not held: ${held.kind}`);
  }
  console.log("held:", held.value.kind);

  // The relay applies the held call after the commit. Read its answer until it is no longer pending.
  for (let tries = 0; tries < 50; tries += 1) {
    const answer = await app.heldAnswer(held.value.call);
    if (answer.kind === "CALL_NOT_COMMITTED_YET" || answer.kind === "CALL_NOT_YET_APPLIED") {
      await new Promise((resolve) => setTimeout(resolve, 200));
      continue;
    }
    console.log("answer:", answer.kind);
    if (answer.kind === "SENT") {
      const done = await app.wait(answer.run, { maxWait: Duration.seconds(20) });
      console.log(done.kind === "COMPLETED" ? done.value : done.kind);
    }
    break;
  }
} finally {
  await main.end();
  await ordersDatabase.end();
  await app.close();
}
```

```text
held: SEND_HELD
answer: SENT
receipt for o-9 to z@example.com
```

`app.inTransaction(connection, { database: "orders" }, body)` gives the body an `OutboxTransaction`, which has no `tx.now`. A connection of another database than the named one is refused with `CALLER_CONNECTION_OTHER_DATABASE`. `perennial check --live` reports a missing outbox table as `APP_DATABASE_OUTBOX_MISSING`, an old one as `APP_DATABASE_OUTBOX_SCHEMA_OLD`, one of another Perennial installation as `APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION`, an app database that is the Perennial database as `APP_DATABASE_IS_ENGINE_DATABASE` and one that cannot be read as `APP_DATABASE_UNREADABLE`.

A worker compares the installation id of each app database with the id of the Perennial database at its start. The same id refuses the start with `APP_DATABASE_IS_ENGINE_DATABASE`, and `perennial worker` exits with the code 3. An app database that the worker cannot read does not stop the start: the worker writes one WARNING record with the outcome `APP_DATABASE_UNREACHABLE` on the logger `perennial.worker`. A relay that listens polls every 5 seconds until its `LISTEN` works, and the worker tries it again by itself. Until then, the health check `APP_DATABASE_RELAYS` fails, and `perennial check --live` gives the finding `APP_DATABASE_RELAY_WITHOUT_LISTEN`. A `LISTEN` that can never work refuses the start: a URL through a transaction pooler, a refused setting, a wrong password, or a database that does not exist.

## In a Durable Function

A durable function writes your rows in a [database step](/perennial/typescript/concepts/workflows/durable-functions/#database-steps). The body of the step gets a caller transaction on the Perennial database.

## Things to Avoid

- Do not commit or roll back `connection` yourself inside the body. Perennial owns `BEGIN` and `COMMIT`.
- Do not read a held run in the body. It exists only after the commit and the apply.
- Do not use the app inside a task body. A body uses `attempt.app`.
