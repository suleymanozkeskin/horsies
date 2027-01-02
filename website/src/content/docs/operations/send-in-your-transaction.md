---
title: Send in Your Transaction
section: python
summary: Caller transactions - make a send, a start, a signal or a rerun inside the database transaction of your own code, on the Perennial database or on a separate app database with an outbox. `tx.now` writes a call in the transaction, and `tx.after_commit` holds a call that Perennial applies after the commit.
related: [deployment-topology, ../configuration/broker-connections, ../configuration/app-config]
tags: [operations, caller transaction, outbox, app database, transaction, held_answer]
---

# Send in Your Transaction

Two questions choose the form:

| Are your tables in the Perennial database? | Which call do you make? | Use | What it guarantees |
|------|------|------|------|
| Yes | `send`, `start`, `send_batch`, `start_batch` or `rerun`, with no key | `tx.now` | The run exists if and only if your transaction commits. |
| Yes | A call with a key, or a signal | `tx.after_commit` | Perennial applies the call after your commit. The apply can refuse it: read the answer of the call. |
| No, in a separate app database | Any call | `tx.after_commit`, through the outbox table of that database | The same as in the row above, while the app database keeps each commit that a worker has read. See [Failover of an App Database](#failover-of-an-app-database). |

A caller transaction adds Perennial calls to a database transaction that your code owns. The calls commit with your own writes, or they roll back with them. The object of the call says when the call takes effect:

- `tx.now` **writes** the call: its run is made in your transaction. The run exists if and only if the transaction commits, and a refusal comes before the commit.
- `tx.after_commit` **holds** the call: a record of the call is written in your transaction. Perennial applies the record after the commit, and the apply can still be refused. Read the answer of a held call.

The rule: a new run with no key is written in your transaction; every other call is held. The transaction has no call of its own, so each call shows its guarantee.

`app.transaction(connection)` takes the open connection of your driver and returns the caller transaction. A connection in autocommit, or with no open transaction, is refused `InvalidCall(CALLER_TRANSACTION_NOT_OPEN)`. Perennial never commits and never rolls back your transaction. It never changes a setting of it.

## Two Forms

| Form | Created by | The calls |
|------|------------|-----------|
| On the Perennial database | `app.transaction(conn)` | `tx.now` and `tx.after_commit`. |
| On a separate app database | `app.transaction(conn, database="name")` | `tx.after_commit` only. Every call is held, in an outbox table of your app database. |

Use the first form when your tables and the Perennial tables are in one database. Use the second form when they are in different databases.

In the first form, the connection must be on the Perennial database of the app. On a connection of another Perennial database a call is refused with `DeployError(CALLER_CONNECTION_OTHER_DATABASE)`, and it writes nothing there.

A durable function writes your rows in a [database step](/perennial/concepts/workflows/durable-functions/#database-steps). The body of the step gets a caller transaction of the first form.

Drivers: psycopg 3, asyncpg and SQLAlchemy 2 connections. See [Database Connections](/perennial/configuration/broker-connections/).

Perennial asks these drivers whether a transaction is open or in autocommit, and it runs no statement for the check. It does not check a connection of another driver or an ORM session of SQLAlchemy: there, a call in autocommit commits at once. Pass the connection of the session: `session.connection()`, or `await session.connection()` of an `AsyncSession`.

## The Calls

| Object | Its calls |
|--------|-----------|
| `tx.now` | `send`, `start`, `send_batch`, `start_batch`, `rerun` |
| `tx.after_commit` on the Perennial database | `send_keyed`, `send_batch_keyed`, `start_keyed`, `start_batch_keyed`, `signal`, `signal_or_start`, `rerun_keyed` |
| `tx.after_commit` on a separate app database | All of these calls |

Each call takes the arguments of the same call of the app. A key and a signal need more than your own rows: another transaction can hold the key or write the run. So Perennial holds these calls and applies them after the commit, and no Perennial writer waits for your transaction.

A signal to a run that the same transaction starts with `tx.now.start` is held, and it arrives after the commit. The run can be at work by then. A signal that comes before the run waits for it stays in the buffer of the run.

To start a run once and give it a signal in the same transaction, use `signal_or_start`. A `start_keyed` and then a `signal` to `run` of its answer works only for a new key: when the key has a run already, no run ever gets that id, and the signal is refused after the commit.

A call in a caller transaction gives one of these:

| Outcome | Meaning |
|---------|---------|
| `SentOnCommit(run)` | The send is written in your transaction. `run` exists if and only if the transaction commits. A start gives `StartedOnCommit(run)`, a rerun `RerunOnCommit(run)`, and a batch `BatchSentOnCommit(runs)` or `BatchStartedOnCommit(runs)`. |
| `SendHeld(run, call)` | The call is held. After your commit Perennial applies it. `run` is the run it makes if the apply works. `call` reads the answer. The keyed start, the signal and the keyed rerun have the same form: `StartHeld`, `SignalHeld` and so on. |
| `NotSent(CallerTransactionFailed)` | A statement failed on your connection, or your transaction was already aborted. The transaction can only roll back. `reason.cause` names why. `SQLSTATE_NOT_CLASSIFIED` is a statement that the server refused with a SQLSTATE that Perennial does not list, and `CALLER_DRIVER_FAILED` a driver that failed with no answer of the server. |
| `NotSent(InvalidCall)` or `NotSent(DeployError)` | The call is wrong, or the deployment refuses it. Nothing was written. |

A rerun reads its source at the call, with a key too. A source that completed, that is open, that does not exist or that is a run of another definition gives `NotRerun` with this reason before your commit.

A failed call leaves your transaction able only to roll back. The commit of your code decides, so a call in a caller transaction has no `Maybe...` outcome.

A call that is cancelled (a timeout, a cancelled `asyncio` task) has no outcome: roll the transaction back. Perennial runs no statement on your connection after the cancel.

The rule is the same for `tx` in a database step. After a failed call, a later statement or call of the body fails too, and the writes of the attempt do not commit.

## Start a Workflow in the Transaction

`tx.now.start` writes a new run of a durable function or of a graph, and `tx.now.start_batch` writes 1 to 1,000 runs of one workflow, all or none:

<!-- check: skip partial -- uses app, conn, order and the workflow fulfil_order -->
```python
async with conn.transaction():
    await conn.execute("INSERT INTO orders (order_id) VALUES (%s)", (order.order_id,))
    match await app.transaction(conn).now.start(fulfil_order, order):
        case StartedOnCommit(run):
            print(f"exists after the commit: {run.id.to_text()}")
        case NotStarted(reason):
            raise OrderRefused(f"{reason.code.value}: {reason.detail}")
```

- Nothing of the workflow runs at the start. The transaction writes the row of the run and its first wake-up. After the commit a worker builds the graph, or runs the function for the first time.
- A refusal comes before your commit: a version that no worker registered, an input that does not fit, an item of a batch (`BatchItemRefused` with its index).
- The start does not read a run limit. The run arrives at its limit after the commit, as the run of a send does. At a full limit with `WhenFull.REFUSE` it ends `Cancelled(REFUSED_BY_RUN_LIMIT)`, and with `WhenFull.WAIT` it waits for a place. `start_keyed` is held, and its answer names a full limit (`RunLimitFull`).
- A delay and a relative deadline count from the time of the call.
- There is no answer to read later: the commit decides. When the connection is lost at your `COMMIT`, keep the `run` and read `app.state(run)`: `Found` means that the transaction committed. `RunNotFoundMayStillCommit` means that no commit is visible yet: the transaction is open, or it rolled back. `RunNotFound` means that the run never exists.

## Isolation Level

The calls run in your transaction, so they take its isolation level. Begin it at READ COMMITTED, the default of PostgreSQL. Perennial sets the level of its own transactions itself.

At REPEATABLE READ or SERIALIZABLE, PostgreSQL can refuse a call with the SQLSTATE `40001`, when another transaction changed a row that the call needs. The call then gives `NotSent(CallerTransactionFailed)`, or the same reason of its own outcome. Roll back and run the whole transaction again.

`perennial check --live` gives the finding `SERVER_DEFAULT_ISOLATION_NOT_READ_COMMITTED` when a transaction that names no level gets another one.

Behind a pooler in transaction mode, change a setting with `SET LOCAL` only. A session-level `SET`, for example of `synchronous_commit`, stays on the server session and holds for the next client, which can be a worker of Perennial. See [No Session Settings on a Shared Connection](/perennial/troubleshooting/pgbouncer/#no-session-settings-on-a-shared-connection).

## Example: The Order and Its Receipt Commit Together

`place_order` inserts an order and sends the task that issues the receipt, in one transaction. `place_order_once` sends with a key, which is held, and reads the answer after the commit.

`tasks.py`:

```python title="tasks.py"
from dataclasses import dataclass
from datetime import timedelta

import perennial
from perennial import AsyncAttempt, Definitions, Execution, Ok, TaskResult


@dataclass(frozen=True)
class Receipt:
    order_id: str


@perennial.task("send_receipt", execution=Execution.SHARED, timeout=timedelta(seconds=15))
async def send_receipt(attempt: AsyncAttempt, input: Receipt) -> TaskResult[str]:
    return Ok(f"receipt for {input.order_id}")


DEFINITIONS = Definitions(tasks=(send_receipt,))
```

`app.py` is the app of the worker. A held call needs a worker, because the worker applies it:

```python title="app.py"
import os
from datetime import timedelta

from perennial import AsyncPerennial, Database, Err, Ok, SharedAsyncProcesses, Worker

from tasks import DEFINITIONS

WORKER = Worker(
    "orders-worker",
    shared_async=SharedAsyncProcesses(count=1, seats_per_process=4, max_drain_time=timedelta(seconds=10)),
)


def build_app() -> AsyncPerennial:
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=os.environ["DATABASE_URL"]), worker=WORKER):
        case Ok(app):
            return app
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")


app = build_app()
```

`orders.py`:

```python title="orders.py"
import asyncio
import os
from datetime import timedelta

import psycopg

from perennial import (
    AsyncPerennial,
    Database,
    Err,
    NotSent,
    Ok,
    Once,
    Sent,
    SendHeld,
    SentOnCommit,
)

from tasks import DEFINITIONS, Receipt, send_receipt


class OrderRefused(Exception):
    """The transaction must roll back."""


async def place_order(app: AsyncPerennial, conn: psycopg.AsyncConnection, order_id: str, fail_after_send: bool) -> None:
    """The order row and the receipt task commit together, or neither exists."""
    async with conn.transaction():
        await conn.execute("INSERT INTO orders (order_id) VALUES (%s)", (order_id,))
        tx = app.transaction(conn)
        match await tx.now.send(send_receipt, Receipt(order_id)):
            case SentOnCommit(run):
                print(f"{order_id}: the receipt task is written in the transaction, run {run.id.to_text()[:12]}")
            case NotSent(reason):
                raise OrderRefused(f"{reason.code.value}: {reason.detail}")
        if fail_after_send:
            raise OrderRefused("the payment failed after the send")


async def place_order_once(app: AsyncPerennial, conn: psycopg.AsyncConnection, order_id: str) -> None:
    """A keyed send is held: Perennial applies it after the commit. `held_answer` reads the answer."""
    async with conn.transaction():
        await conn.execute("INSERT INTO orders (order_id) VALUES (%s)", (order_id,))
        tx = app.transaction(conn)
        match await tx.after_commit.send_keyed(send_receipt, Receipt(order_id), key=Once(f"receipt-{order_id}", keep=timedelta(days=1))):
            case SendHeld(run, call):
                pass
            case NotSent(reason):
                raise OrderRefused(f"{reason.code.value}: {reason.detail}")

    for _ in range(100):
        answer = await app.held_answer(call)
        if isinstance(answer, Sent):
            print(f"{order_id}: the held send was applied, same run: {answer.run.id == run.id}")
            return
        await asyncio.sleep(0.2)
    raise SystemExit(f"{order_id}: the held send was not applied")


async def main() -> None:
    url = os.environ["DATABASE_URL"]
    match AsyncPerennial.create(DEFINITIONS, database=Database(url=url)):
        case Ok(app):
            pass
        case Err(error):
            raise SystemExit(f"invalid Perennial config: {error.problems}")

    async with app, await psycopg.AsyncConnection.connect(url) as conn:
        await conn.execute("CREATE TABLE IF NOT EXISTS orders (order_id text PRIMARY KEY)")
        await conn.commit()

        await place_order(app, conn, "o-1", fail_after_send=False)
        try:
            await place_order(app, conn, "o-2", fail_after_send=True)
        except OrderRefused as refusal:
            print(f"o-2: rolled back ({refusal})")

        await place_order_once(app, conn, "o-3")

        cursor = await conn.execute("SELECT order_id FROM orders ORDER BY order_id")
        print("orders:", [row[0] for row in await cursor.fetchall()])


asyncio.run(main())
```

The transaction of `o-1` commits: the order row and the receipt run exist. The transaction of `o-2` raises after its send, so it rolls back: its order row and its run do not exist. The transaction of `o-3` commits, and `held_answer` gives `Sent` with the run that the held send made, after the worker applied it.

## Read the Answer of a Held Call

`app.held_answer(call)` reads what became of a held call. It gives the answer of the verb (`Sent`, `AlreadySent` when the key named the run of an earlier, equal send, `KeyConflict`, `NotSent(ApplyRefused)`, and so on) or one of three states of waiting:

| State | Meaning |
|-------|---------|
| `CallNotCommittedYet` | No record exists yet, and the call could still be committed. |
| `CallNotYetApplied` | The transaction committed. Perennial has not applied the call yet. |
| `CallNotCommitted` | The transaction rolled back, or a failover lost it before it reached the new primary. The call never applies. |

`call.to_text()` gives a text that you can store, and `HeldCall.parse(text)` reads it back. A call whose record retention removed answers `MaybeSent` (`MaybeKeyedSent` with a key) with `OUTCOME_UNKNOWABLE`: reconcile by the run ids.

### Name the Type of an Outcome

A `match` on a call needs no type name. To give the outcome to a function of your own, take the type of the call from `perennial.sets`. The root of the package does not export these names.

<!-- check: skip partial -- shows one function of a larger program -->
```python
from perennial import AnyTaskRunRef
from perennial.sets import HeldKeyedSendAnswer, TxKeyedSendOutcome


def log_send(outcome: TxKeyedSendOutcome[AnyTaskRunRef]) -> None: ...
def log_answer(answer: HeldKeyedSendAnswer[AnyTaskRunRef]) -> None: ...
```

Each name has the same order of words: `Tx` or `Outbox` or `Held`, then `Keyed`, then `Batch`, then the call, then `Outcome` or `Answer`. The codes of a reason have the name of the call and the kind of the reason, for example `TxSendDeploy`.

### How Long a Held Call Waits

A held call waits in `CallNotYetApplied` until a worker applies it. The wait can take days, for example when no worker runs, or when the value codec raises for a value of the call. A later apply still makes the run, with the id that the call gave you.

A delay, a relative start bound and a relative deadline of a held call count from the time of the call. A call whose delay passed while it waited is due at once. A call whose start bound or deadline passed while it waited is refused with the code `DEADLINE_NOT_AFTER_DUE_TIME`, or its run ends by the deadline.

When the apply refuses a held call, Perennial writes a `HeldCallRefusedEvent` in the transaction that writes the answer. The [feed](/perennial/observability/events/) holds it, and an `on_notice` handler of the worker that applied the call gets it. Use it to learn of a refusal when no code reads the answer.

The answer comes after your commit, so a request that has answered its user does not see it. `AlreadySent` and `AlreadyStarted` are no refusals: they write no event, also when the run of the key has failed. Only `app.held_answer` gives them, for `repeat_records` after the apply (1 day by default). For a call that must start again after a failed run, choose the key as [Sending Tasks](/perennial/tasks/sending-tasks/) says.

### Find the Held Call of a Refusal

`call.id` is the id of a held call. It is a `UUID`, it is read-only, and a call that `HeldCall.parse` read back has the same id. The event of a refusal has it as `call_id`. Store the id with your own row in the transaction that holds the call, and find the row again from the event:

<!-- check: skip partial -- uses app, charge, Invoice and DATABASE_URL -->
```python
from datetime import timedelta

import psycopg
from perennial import FeedEvent, HeldCallRefusedEvent, KeyedSendItem, NotSent, Once, SendBatchHeld


async def charge_invoices(conn: psycopg.AsyncConnection, invoices: list[Invoice]) -> None:
    async with conn.transaction():
        held = await app.transaction(conn).after_commit.send_batch_keyed(
            charge, [KeyedSendItem(invoice, key=Once(invoice.id, keep=timedelta(days=7))) for invoice in invoices]
        )
        match held:
            case SendBatchHeld(call=call):
                await conn.execute(
                    "UPDATE invoices SET charge_call = %s WHERE id = ANY(%s)", (call.id, [i.id for i in invoices])
                )
            case NotSent(reason):
                raise RuntimeError(f"the batch was not held: {reason.code}")


def mark_refused(event: FeedEvent) -> None:
    match event:
        case HeldCallRefusedEvent(call_id=call_id, code=code):
            code_text = code if isinstance(code, str) else code.value
            with psycopg.connect(DATABASE_URL) as conn:
                conn.execute("UPDATE invoices SET charge_refused = %s WHERE charge_call = %s", (code_text, call_id))
        case _:
            pass


app.ops.on_notice(mark_refused)
```

`on_notice` can drop an event. When each refusal must reach your row, read the same event from the [feed](/perennial/observability/events/).

Keep the wait shorter than the retention of the run. After that time retention can have removed the day of the call. Then the apply refuses the call with `IdRangeClosed`, for example `NotSent(IdRangeClosed)`, and the run is not made.

## The Outbox on a Separate App Database

Declare the app database in the app, with a name, a URL and a relay wake:

<!-- check: skip partial -- uses os, app, conn and sale of the examples above -->
```python
AppDatabase("sales", url=os.environ["SALES_DATABASE_URL"], relay_wake=RelayWake.listen_on_database_url())
```

| Setting | Meaning |
|---------|---------|
| `name` | `[a-z][a-z0-9_]{0,62}`. An app declares at most 64 app databases. |
| `url` | The URL of the app database. Perennial uses it to relay the outbox rows and for live checks. It is never logged. |
| `schema` | The schema of the outbox table, 1 to 63 bytes. The default is `public`. |
| `relay_wake` | How a worker learns that the outbox has new rows. Required. `RelayWake.listen_on_database_url()` listens through the URL of the app database. `RelayWake.listen_on_session_url(url)` listens through a session-mode URL of the same database. `RelayWake.poll(every)` reads the outbox every `every` (100 ms at least). |

A worker refuses to start when `listen_on_database_url()` meets a transaction pooler, where `LISTEN` does not work.

Install the outbox table in each separate app database with `app.ops.install_outbox("sales")` (`await` on the async client). The call is idempotent and works in the app database: `OutboxInstalled` created the outbox table, its queue index and its owner table, `OutboxAlreadyCurrent` found them current, and `OutboxNotInstalled(reason)` left the database unchanged. An app-outbox row uses payload version 4 (the row holds the names of the target, not ids). Pre-1.0 has no migration for outbox rows of another build: a row of an unknown payload version is refused with its found version, so drain the outbox rows of each app database before you upgrade the workers and producers that write and relay them. A name that is not a separate app database is `InvalidCall(APP_DATABASE_NOT_IN_CONFIG)`; an app database that is the Perennial database is `DeployError(APP_DATABASE_IS_ENGINE_DATABASE)`; an outbox table of another build is `DeployError(APP_DATABASE_OUTBOX_SCHEMA_OLD)` (pre-1.0 has no migration: drop the old table and call `install_outbox` again); an outbox that another Perennial installation owns is `DeployError(APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION)`. The schema must exist. The exact DDL statements are on [App Outbox SQL](/perennial/operations/app-outbox-ddl/).

An outbox table belongs to one Perennial installation: the one whose app installed it. When a second service with its own Perennial database shares the app database, give its `AppDatabase` another `schema`. A worker of another installation does not start on the table, and its relay takes no row of it. After a reset of the installation id of a copied Perennial database, delete the row of `perennial_app_outbox_owner` in the copied app database: the next worker start takes the outbox.

<!-- check: skip partial -- uses app -->
```python
match await app.ops.install_outbox("sales"):
    case OutboxInstalled() | OutboxAlreadyCurrent():
        pass
    case OutboxNotInstalled(reason):
        raise SystemExit(f"{reason.code.value}: {reason.detail}")
```

On a separate app database, `app.transaction(conn, database="sales")` returns the outbox transaction. It has only `tx.after_commit`. Every call writes one row into the outbox table of the app database, inside your transaction, and returns a held outcome (`SendHeld`, `StartHeld`, ...). After your commit, a worker that serves the app relays the row to the Perennial database and applies the call there. `app.held_answer(call)` reads the answer as for any held call.

<!-- check: skip partial -- uses os, app, conn and sale of the examples above -->
```python
tx = app.transaction(conn, database="sales")
match await tx.after_commit.send_keyed(fulfill_sale, sale, key=Once(f"sale:{sale.sale_id}", keep=timedelta(days=1))):
    case SendHeld(call=call):
        await conn.commit()
    case NotSent():
        await conn.rollback()
```

`perennial check app:app --live` reads each app database and reports an outbox table that is missing (`APP_DATABASE_OUTBOX_MISSING`) or old (`APP_DATABASE_OUTBOX_SCHEMA_OLD`), an outbox table of another Perennial installation (`APP_DATABASE_OUTBOX_OF_ANOTHER_INSTALLATION`), an app database that is the Perennial database (`APP_DATABASE_IS_ENGINE_DATABASE`), and an app database that cannot be read (`APP_DATABASE_UNREADABLE`).

A worker reads each app database at its start and compares its installation id with the id of the Perennial database:

- The same id means that the two are one database. The worker refuses to start with `APP_DATABASE_IS_ENGINE_DATABASE`, and `perennial worker` exits with the code 3.
- An app database that the worker cannot read does not stop the start. The worker writes one WARNING record on the logger `perennial.worker`, with the name of the app database, the outcome `APP_DATABASE_UNREACHABLE` and the cause.
- A relay that listens needs its `LISTEN`. When the app database does not answer, the relay polls every 5 seconds instead, and the worker serves all its other work. The worker tries the `LISTEN` again, at first after half a second and later every 30 seconds, and the relay listens once it works. Until then, the check `APP_DATABASE_RELAYS` of the [health read](/perennial/monitoring/health-reads/) fails, and `perennial check --live` gives the finding `APP_DATABASE_RELAY_WITHOUT_LISTEN`.
- A `LISTEN` that can never work refuses the start, so that you see a wrong configuration at the deploy: a URL through a transaction pooler, a refused setting, a wrong password, or a database that does not exist.

## Failover of an App Database

A worker reads a committed outbox row and applies its call on the Perennial database. It does not wait until a standby of the app database has your commit. With asynchronous replication of the app database, this can happen:

1. Your transaction writes an order and holds a call. It commits on the primary of the app database.
2. A worker applies the call. The run exists in the Perennial database.
3. The primary of the app database dies before its standby has your commit, and the standby is promoted.
4. The order does not exist any more. Its run exists and runs.

To exclude this, use synchronous replication on the app database, and promote only a standby that has every confirmed commit. See [Replication and Failover](/perennial/concepts/guarantees/#replication-and-failover). `perennial check --live` reads the replication settings of the Perennial server only, not those of an app database.

When your tables are in the Perennial database, one server holds both: a failover loses your rows and the call together, or neither.

## Next Steps

- [Deployment Topology](/perennial/operations/deployment-topology/)
- [Database Connections](/perennial/configuration/broker-connections/)
