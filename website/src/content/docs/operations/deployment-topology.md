---
title: Deployment Topology
section: shared
summary: Where to run the Perennial database relative to the application database, what each topology gives for an application write plus a send, and the server settings that matter for durability.
related: [send-in-your-transaction, deploying-code-changes, ../configuration/remote-postgres, ../configuration/broker-config, ../troubleshooting/pgbouncer]
tags: [operations, topology, deployment, postgres, failover, replication]
---

# Deployment Topology

The Perennial database holds the queues and the records of runs. Your application holds its own data. The two can share one PostgreSQL database or live apart. The choice decides what is atomic.

## Client Forms

| Item | Python | TypeScript | Rust |
|------|--------|------------|------|
| Transaction on the Perennial database | `app.transaction(conn)` | `app.inTransaction(conn, body)` (Perennial sends `BEGIN` and `COMMIT`) | `app.transaction(&mut conn)` |
| Transaction on a separate database | `app.transaction(conn, database="name")` | `app.inTransaction(conn, { database: "name" }, body)` | `app.transaction_in(&mut conn, "name")` |
| Send with a key | `app.send_keyed(task, input, key=Once(key, keep=timedelta(days=7)))` | `app.sendKeyed(task, input, { key: Once(key, { keep }) })` | `app.send_keyed(call, Once::keep(key, length))` |
| Repair a send that answers `MaybeSent` | `app.repeat(maybe)` | `app.repeat(maybe)` | `app.repeat(maybe)` |
| Direct URL behind a pooler | `Database(pooler_session_url=)` | `database: { poolerSessionUrl }` | `Database::new(url).pooler_session_url(..)` |
| Read the server settings | `perennial check <module:app> --live` | `perennial check ./setup.ts --live` | `<binary> check --live` |
| Time before a worker stops itself | `Worker(self_stop_after=)` | `worker: { selfStopAfter }` | `Worker::new(name).self_stop_after(..)` |

The text and the code of this page name the Python forms.

## The Topologies

| Topology | Application write plus a send |
|----------|-------------------------------|
| The Perennial schema in the application database | One transaction: `app.transaction(conn)`. `tx.now` writes a new run with no key (a send, a start, a batch of each, a rerun) in your transaction. `tx.after_commit` holds every other call in the same database, and Perennial applies it after your commit. |
| A separate Perennial database, and an application database with an outbox | One transaction on the application database: `app.transaction(conn, database="name")`. It has only `tx.after_commit`: every call is held in the outbox and relayed by a worker after your commit. |
| A separate Perennial database, and no caller transaction | Two transactions on two databases. The application commits, and then the code sends. |

See [Send in Your Transaction](/perennial/operations/send-in-your-transaction/) for the first two.

## Send After Commit

With no caller transaction, the send comes after the commit. If the process dies between them, the application row exists and the run does not. Close that gap with a key and a repeat:

- Send with a key that you derive from the application write: `app.send_keyed(task, input, key=Once(f"order-{order_id}", keep=timedelta(days=7)))`. A second send with the same key and the same input gives the existing run (`AlreadySent`).
- A send that answers `MaybeSent` (`MaybeKeyedSent` with a key) may have committed. Repeat it with `app.repeat(maybe)`, or with the same call when it had a key. `maybe.reason.retry` names the repair.
- A job that scans the application table for rows without a run, and sends them with their key, repairs a lost send after a crash.

## Connections

The core of Perennial opens the connections of a process. The settings are on [Database Config](/perennial/configuration/broker-config/). For a transaction pooler, `Database(pooler_session_url=...)` names the direct URL for the work that needs a session. See [PgBouncer](/perennial/troubleshooting/pgbouncer/). For the rights that the role of a worker needs, see [Rights of the Database Role](/perennial/configuration/broker-config/#rights-of-the-database-role).

Each connection that keeps its session holds prepared statements in its server process: up to 8 MB for one connection. Count this memory for each connection of each pool when you size the server. See [Prepared Statements of a Connection](/perennial/internals/performance/#prepared-statements-of-a-connection).

## Dedicated Instance and Durability

- Run the Perennial database on an instance of its own when the application load can compete with it for connections, CPU or vacuum. The queue tables churn (see [Autovacuum Tuning](/perennial/operations/autovacuum-tuning/)).
- With asynchronous replication, a failover can lose the commits that the standby had not received. `perennial check --live` reports `SYNCHRONOUS_REPLICATION_OFF` when no commit waits for a standby.
- With synchronous replication, a commit whose wait for the standby was cancelled is applied on the primary only, and a failover can lose it. See [Replication and Failover](/perennial/concepts/guarantees/#replication-and-failover).
- Set `idle_in_transaction_session_timeout` on the server above 0 and below the wake-up time limit. It frees the locks of a worker that froze inside a Perennial transaction. `perennial check --live` reports a value of 0 as the problem `IDLE_TRANSACTION_TIMEOUT_OFF`, and a value that is not below the wake-up time limit as the problem `IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`.
- A worker that loses its database connection beats late and stops itself after `self_stop_after`. See [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/).

## Next Steps

- [Send in Your Transaction](/perennial/operations/send-in-your-transaction/)
- [Remote PostgreSQL](/perennial/configuration/remote-postgres/)
