---
title: Deployment Topology
section: shared
summary: Where to run the Perennial database relative to the application database, what each topology gives for an application write plus a send, the server settings that matter for durability, how many synchronous standbys to use, and what a failover does to runs.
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
- With asynchronous replication, a failover can lose the commits that the standby had not received. `perennial check --live` reports `SYNCHRONOUS_REPLICATION_OFF` when no commit waits for a standby. For the effect on runs, see [After a Failover to an Asynchronous Standby](#after-a-failover-to-an-asynchronous-standby). For the setup that keeps each confirmed commit, see [Synchronous Standbys](#synchronous-standbys).
- With synchronous replication, a commit whose wait for the standby was cancelled is applied on the primary only, and a failover can lose it. See [Replication and Failover](/perennial/concepts/guarantees/#replication-and-failover).
- Set `idle_in_transaction_session_timeout` on the server above 0 and below the wake-up time limit. It frees the locks of a worker that froze inside a Perennial transaction. `perennial check --live` reports a value of 0 as the problem `IDLE_TRANSACTION_TIMEOUT_OFF`, and a value that is not below the wake-up time limit as the problem `IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`.
- A worker that loses its database connection beats late and stops itself after `self_stop_after`. See [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/).

## Synchronous Standbys

With synchronous replication, each commit waits until a standby has it. The beat of a worker is a commit too. So a standby that does not answer also stops the workers:

| `synchronous_standby_names` | One standby stops answering |
|-----------------------------|-----------------------------|
| One standby | A send waits 30 s and then answers `MaybeSent` (`MaybeKeyedSent` with a key). No beat is confirmed, so each worker stops itself after `self_stop_after` (120 s by default) with the exit code 5, and kills the bodies that run. |
| Two standbys: `'ANY 1 (s1, s2)'` | Sends answer `Sent` without that wait, and the workers continue. |

Use two standbys with `ANY 1`. `ANY 2` and `FIRST 2` need the answers of both, so one standby that does not answer stops every commit again. PostgreSQL describes both forms at [`synchronous_standby_names`](https://www.postgresql.org/docs/18/runtime-config-replication.html#GUC-SYNCHRONOUS-STANDBY-NAMES).

### Promote the Standby That Has Every Commit

With `ANY 1`, one of the two standbys can be behind. PostgreSQL also promotes that one, with no error: a standby does not compare itself with the others (background: [Standby Server Operation](https://www.postgresql.org/docs/18/warm-standby.html#STANDBY-SERVER-OPERATION)). Every run that was sent since it fell behind is then gone, although each send answered `Sent`. The same call with the same key makes the run again, and its body can run a second time. After such a promotion, restart every worker, as [after a failover to an asynchronous standby](#after-a-failover-to-an-asynchronous-standby).

- While the primary runs, [`pg_stat_replication`](https://www.postgresql.org/docs/18/monitoring-stats.html#MONITORING-PG-STAT-REPLICATION-VIEW) on it shows which standbys can be candidates: those with the `state` `streaming`, and of these the one with the highest `flush_lsn`. A standby in this view can still be behind, also with the `sync_state` `quorum`. The view shows one moment, so run the query below before you promote, after the primary has stopped.
- When the primary has stopped or is dead, run this query on each standby **before you restart one of them**:

  ```sql
  SELECT (SELECT timeline_id FROM pg_control_checkpoint()) AS timeline,
         greatest(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()) AS position;
  ```

  PostgreSQL describes the [WAL functions](https://www.postgresql.org/docs/18/functions-admin.html#FUNCTIONS-RECOVERY-INFO-TABLE) and [`pg_control_checkpoint`](https://www.postgresql.org/docs/18/functions-info.html#FUNCTIONS-PG-CONTROL-CHECKPOINT).

  Only the standbys with the highest `timeline` count. Promote the one of them with the highest `position`. When the timelines differ, first read in the log of each standby which timeline it follows: shortly after an earlier failover, a good standby can still show the old one. When you cannot read one of the standbys, a confirmed commit can be on that standby only.
- When a tool does the failover, read in its documentation how it chooses the standby.

### After the Promotion

[`synchronous_standby_names`](https://www.postgresql.org/docs/18/runtime-config-replication.html#GUC-SYNCHRONOUS-STANDBY-NAMES) is a setting of one server. It is not replicated, so a promoted server can have an empty list. Its commits then wait for no standby, and the next failover can lose them.

1. Let the other standby follow the new primary, and wait until `pg_stat_replication` on the new primary shows it with the `state` `streaming`. Only then can it be a [synchronous standby](https://www.postgresql.org/docs/18/warm-standby.html#SYNCHRONOUS-REPLICATION-HA).
2. Set `synchronous_standby_names` on the new primary. In the other order, every commit waits for a standby that is not there.
3. Run `perennial check --live`. It reports `SYNCHRONOUS_REPLICATION_OFF` while no commit waits for a standby.

## After a Failover to an Asynchronous Standby

An asynchronous standby can lack the last commits of the primary that died. After its promotion, Perennial continues with the rows that the new primary has. A run can be missing there, or open again, although a client had read `Sent` or `Completed`.

The tables apply to a worker that stays alive and connects to the new primary. The **cut** is the last commit that the standby received.

Runs that had not begun at the cut:

| Run | After the failover |
|-----|--------------------|
| Sent or started after the cut | The run is gone and does not come back. `app.wait` answers `NotRead` with `RUN_NOT_FOUND_MAY_STILL_COMMIT`. The same call with the same key makes the run again, and its body can run a second time. |
| Sent before the cut | The run is open and runs by itself. If its body had begun on the old primary, the body runs a second time. |

Work that ran at the cut and ended before the primary died:

| Work | Retry policy | While the worker lives | After a restart of the worker |
|------|--------------|------------------------|-------------------------------|
| A task | None | Stays open | Ends with `ATTEMPT_LOST_WITH_WORKER` |
| A task | `PROCESS_LOSS_CODES` | Stays open | The body runs a second time |
| A durable function in `run_step` | None | Stays open: the step waits like a task | The step ends with `ATTEMPT_LOST_WITH_WORKER` |
| A durable function in `run_inline_step` | None | The step ends with `ATTEMPT_LOST_WITH_WORKER`, and the function gets this failure | Not needed |
| A durable function in `run_inline_step` | `PROCESS_LOSS_CODES` | The body of the step runs a second time, and the function continues | Not needed |
| A durable function that slept or was in `run_database_step` | None | The lost part runs a second time, and the function continues | Not needed |

- **Restart every worker after such a failover.** Before the restart, the timeout of a task that stays open does not end it, and a cancel does not end it. It also keeps its place under the cap of its queue. After the restart, recovery ends the lost attempts. For the time that this takes, see [The Reaper](/perennial/workers/heartbeats-recovery/#the-reaper).
- **A lost attempt can have done its work.** Its body can have ended with success before the failover. Before a function takes another way, for example a refund, let it ask the other system for the first effect, or give each effect a key.
- A second run of a body can return another value than the one that a client had read.
- Write only through `tx.connection` in a database step. Its body can run a second time, also with `Retry.none()`. A write through `tx.connection` is then stored once. An effect outside of that transaction happens twice.
- To avoid these cases, use [synchronous standbys](#synchronous-standbys), and promote the one that has every commit.

## Next Steps

- [Send in Your Transaction](/perennial/operations/send-in-your-transaction/)
- [Remote PostgreSQL](/perennial/configuration/remote-postgres/)
