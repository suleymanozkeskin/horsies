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

The core of Perennial opens the connections of a process. The settings are on [Database Config](/perennial/configuration/broker-config/). For a transaction pooler, `Database(pooler_session_url=...)` names the direct URL for the work that needs a session. See [PgBouncer](/perennial/troubleshooting/pgbouncer/). For the rights that the role of a worker needs, see [Rights of the Database Role](/perennial/configuration/database-tls-and-rights/#rights-of-the-database-role).

Each connection that keeps its session costs memory in its server process: a session of a child process had about 9 MB of private memory on PostgreSQL 18, with 8 child processes and 96 open runs. Its prepared statements are a part of it. Count this memory for each connection of each pool when you size the server. See [Prepared Statements of a Connection](/perennial/internals/performance/#prepared-statements-of-a-connection).

## Dedicated Instance and Durability

- Run the Perennial database on an instance of its own when the application load can compete with it for connections, CPU or vacuum. The queue tables churn (see [Autovacuum Tuning](/perennial/operations/autovacuum-tuning/)).
- With asynchronous replication, a failover can lose the commits that the standby had not received. `perennial check --live` reports `SYNCHRONOUS_REPLICATION_OFF` when no commit waits for a standby. For the effect on runs, see [After a Failover to an Asynchronous Standby](#after-a-failover-to-an-asynchronous-standby). For the setup that keeps each confirmed commit, see [Synchronous Standbys](#synchronous-standbys).
- With synchronous replication, a commit whose wait for the standby ended early is applied on the primary only, and a failover can lose it. A cancel ends the wait, and so does a restart of the primary. See [Replication and Failover](/perennial/concepts/guarantees/#replication-and-failover).
- When a failover moves the endpoint of the database (a proxy, a virtual IP, a DNS name), let the move close the connections to the old primary. It matters when the old primary is frozen: it answers nothing, and its connections stay open. Perennial never cancels a commit, so a call that waits there keeps its connection. While it waits, Perennial looks every 10 s at the server that the URL leads to, and gives the connection up when that is another server. Connections that the move closes are free at once. With a dead host or a cut network, `Database.tcp_user_timeout` ends them on Linux.
- Set `idle_in_transaction_session_timeout` on the server above 0 and below the wake-up time limit. It frees the locks of a worker that froze inside a Perennial transaction. `perennial check --live` reports a value of 0 as the problem `IDLE_TRANSACTION_TIMEOUT_OFF`, and a value that is not below the wake-up time limit as the problem `IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT`. For the second problem, run it with the app of the worker: an app with no `Worker` has no time limit to compare with.
- A worker that loses its database connection beats late and stops itself after `self_stop_after`. See [Heartbeats & Recovery](/perennial/workers/heartbeats-recovery/).

## Synchronous Standbys

With synchronous replication, the commit of a send, of the begin and the end of an attempt, and of the beat of a worker waits until a standby has it (PostgreSQL: [`synchronous_commit`](https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-SYNCHRONOUS-COMMIT)). A claim does not wait. So a standby that does not answer also stops the workers:

| `synchronous_standby_names` | One standby stops answering |
|-----------------------------|-----------------------------|
| One standby | A send waits 30 s (or `acquire_timeout`, when that is longer) and then answers `MaybeSent` (`MaybeKeyedSent` with a key). Each such send keeps its connection. When all connections of the pool wait, a later call fails with `DATABASE_POOL_WAIT_TIMED_OUT`. No beat is confirmed, so each worker stops itself after `self_stop_after` (120 s by default) with the exit code 5, and kills the bodies that run. |
| Two standbys: `'ANY 1 (s1, s2)'` | Sends answer `Sent` without that wait, and the workers continue. |

Use two standbys with `ANY 1`. `ANY 2` and `FIRST 2` need the answers of both, so one standby that does not answer stops every commit again. PostgreSQL describes both forms at [`synchronous_standby_names`](https://www.postgresql.org/docs/18/runtime-config-replication.html#GUC-SYNCHRONOUS-STANDBY-NAMES).

### Promote the Standby That Has Every Commit

With `ANY 1`, one of the two standbys can be behind. PostgreSQL also promotes that one, with no error: a standby does not compare itself with the others (background: [Standby Server Operation](https://www.postgresql.org/docs/18/warm-standby.html#STANDBY-SERVER-OPERATION)). Every run that was sent since it fell behind is then gone, although each send answered `Sent`. The same call with the same key makes the run again, and its body can run a second time. After such a promotion, restart every worker and every long-lived client, as [after a failover to an asynchronous standby](#after-a-failover-to-an-asynchronous-standby).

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

| Work | Retry policy | After the worker connects to the new primary |
|------|--------------|----------------------------------------------|
| A task | None, or `PROCESS_LOSS_CODES` | Ends with `ATTEMPT_LOST_NOT_HELD_BY_WORKER` |
| A task | Names `ATTEMPT_LOST_NOT_HELD_BY_WORKER` | The body runs a second time |
| A durable function in `run_step` | None, or `PROCESS_LOSS_CODES` | The step ends with `ATTEMPT_LOST_NOT_HELD_BY_WORKER`, and the function gets this failure |
| A durable function in `run_inline_step` | None, or `PROCESS_LOSS_CODES` | The step ends with `ATTEMPT_LOST_NOT_HELD_BY_WORKER`, and the function gets this failure |
| A durable function in `run_step` or `run_inline_step` | Names `ATTEMPT_LOST_NOT_HELD_BY_WORKER` | The body of the step runs a second time, and the function continues |
| A durable function that slept or was in `run_database_step` | None | The lost part runs a second time, and the function continues |

- **The workers find their lost attempts by themselves.** Each worker compares the attempts that the database gives to it with the attempts that it holds: after its listener connects again, once in each death span, and at its stop. It ends an attempt that two looks find and that it does not hold. It gives back a workflow wake-up that it does not hold in the same way.
- **A worker whose registration was lost stops itself** at its next beat, with exit code 5, and its supervisor starts it again. The new primary can give its number to another worker, and the two then share the number until that beat.
- **Restart every worker and every long-lived client after a failover that lost commits**: to an asynchronous standby, or to a standby that was built again. A process keeps the ids of the rows that it registered or read in memory. The new primary can give the id of a lost row to another row, so a published value can be stored under another name, an event can show another name, and a send can take the maximum number of attempts of the lost options, with no error. A retention class keeps its own id, so no run gets the retention of another class (only two periods above 16,000 days can share an id); a send that names a lost class is refused with `ID_RANGE_NOT_OPEN` until a worker registers the class again. Stop each process with a drain and start it again: the new process reads its ids again and registers again. After the promotion of a synchronous standby that has each commit, no restart is needed.
- **When the worker is lost in the failover too**, the reaper ends its attempts with `ATTEMPT_LOST_WITH_WORKER`. See [The Reaper](/perennial/workers/heartbeats-recovery/#the-reaper).
- `PROCESS_LOSS_CODES` does not hold `ATTEMPT_LOST_NOT_HELD_BY_WORKER`, because the body has normally run to its end. Name the code in the retry policy only when a second run of finished work is right.
- **A lost attempt can have done its work.** Its body can have ended with success before the failover. Before a function takes another way, for example a refund, let it ask the other system for the first effect, or give each effect a key.
- A second run of a body can return another value than the one that a client had read.
- Write only through `tx.connection` in a database step. Its body can run a second time, also with `Retry.none()`. A write through `tx.connection` is then stored once. An effect outside of that transaction happens twice.
- To avoid these cases, use [synchronous standbys](#synchronous-standbys), and promote the one that has every commit. See [Replication and Failover](/perennial/concepts/guarantees/#replication-and-failover).
- **A second run of a body can have the token of the first.** When the new primary does not have the begin of an attempt, it gives the same attempt number again. The first body can still run at that time. See [Fencing Token](/perennial/concepts/fencing-token/#the-fencing-token).

## Next Steps

- [Send in Your Transaction](/perennial/operations/send-in-your-transaction/)
- [Remote PostgreSQL](/perennial/configuration/remote-postgres/)
