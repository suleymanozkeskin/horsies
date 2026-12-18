---
title: Deployment Topology
section: python
summary: Where to run the horsies database relative to the application database, what each topology gives for an application write plus a send, and the server settings that matter for durability.
related: [send-in-your-transaction, deploying-code-changes, ../configuration/remote-postgres, ../configuration/broker-config, ../troubleshooting/pgbouncer]
tags: [operations, topology, deployment, postgres, failover, replication]
---

# Deployment Topology

The horsies database holds the queues and the records of runs. Your application holds its own data. The two can share one PostgreSQL database or live apart. The choice decides what is atomic.

## The Topologies

| Topology | Application write plus a send |
|----------|-------------------------------|
| The horsies schema in the application database | One transaction: `app.transaction(conn)`. An unkeyed send is written in your transaction. Every other call is held in the same database and applied after your commit. |
| A separate horsies database, and an application database with an outbox | One transaction on the application database: `app.transaction(conn, database="name")`. Every call is held in the outbox and relayed by a worker after your commit. |
| A separate horsies database, and no caller transaction | Two transactions on two databases. The application commits, and then the code sends. |

See [Send in Your Transaction](/horsies/operations/send-in-your-transaction/) for the first two.

## Send After Commit

With no caller transaction, the send comes after the commit. If the process dies between them, the application row exists and the run does not. Close that gap with a key and a repeat:

- Send with a key that you derive from the application write: `app.send_keyed(task, input, key=Once(f"order-{order_id}", keep=timedelta(days=7)))`. A second send with the same key and the same input gives the existing run (`already_sent`).
- A send that answers `MaybeSent` may have committed. Repeat it with the same keyed call, or `app.repeat(maybe)` for a send with no key. `maybe.reason.retry` names the repair.
- A job that scans the application table for rows without a run, and sends them with their key, repairs a lost send after a crash.

## Connections

The core of horsies opens the connections of a process. The settings are on [Database Config](/horsies/configuration/broker-config/). For a transaction pooler, `Database(pooler_session_url=...)` names the direct URL for the work that needs a session. See [PgBouncer](/horsies/troubleshooting/pgbouncer/).

## Dedicated Instance and Durability

- Run the horsies database on an instance of its own when the application load can compete with it for connections, CPU or vacuum. The queue tables churn (see [Autovacuum Tuning](/horsies/operations/autovacuum-tuning/)).
- With asynchronous replication, a failover can lose the commits that the standby had not received. `horsies check --live` reports `SYNCHRONOUS_REPLICATION_OFF` when no commit waits for a standby.
- Set `idle_in_transaction_session_timeout` on the server. `horsies check --live` reports a value of 0 as the problem `IDLE_TRANSACTION_TIMEOUT_OFF`.
- A worker that loses its database connection beats late and stops itself after `self_stop_after`. See [Heartbeats & Recovery](/horsies/workers/heartbeats-recovery/).

## Next Steps

- [Send in Your Transaction](/horsies/operations/send-in-your-transaction/)
- [Remote PostgreSQL](/horsies/configuration/remote-postgres/)
