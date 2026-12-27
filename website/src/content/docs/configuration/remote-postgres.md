---
title: Remote PostgreSQL
section: shared
summary: Run workers against a remote or managed PostgreSQL - the server settings that horsies check --live reads, dead connections, transaction poolers and the latency of a claim.
related: [broker-config, app-config, ../workers/concurrency, ../troubleshooting/pgbouncer]
tags: [configuration, deployment, postgres, check, latency, pooler]
---

# Remote PostgreSQL

A worker and a database on different machines add a network round trip to each statement. This page lists the settings that matter for such a deployment and the command that reads them.

## Client Forms

| Item | Python | TypeScript | Rust |
|------|--------|------------|------|
| Read the server settings | `horsies check <module:app> --live` | `horsies check ./setup.ts --live` | `<binary> check --live` (the binary calls `horsies::cli::run(client)`) |
| The same check as a call | `app.ops.check_live()` | `app.ops.checkLive()` | `app.ops().check_live()` |
| Time limit for lost data on a connection | `Database(tcp_user_timeout=)` | `database: { tcpUserTimeout }` | `Database::new(url).tcp_user_timeout(..)` |
| Age of a pooled connection | `Database(recycle_after=)` | `database: { recycleAfter }` | `Database::new(url).recycle_after(..)` |
| Wait of an unused pooled connection | `Database(close_idle_after=)` | `database: { closeIdleAfter }` | `Database::new(url).close_idle_after(..)` |
| Direct URL behind a pooler | `Database(pooler_session_url=)` | `database: { poolerSessionUrl }` | `Database::new(url).pooler_session_url(..)` |
| Prefetch buffer | `Worker(prefetch_buffer=n)` | `worker: { prefetchBuffer: n }` | `Worker::new(name).prefetch_buffer(n)` |
| Cluster cap | `Cluster(cluster_cap=)` | `Definitions({ cluster: { clusterCap } })` | `Cluster::new().cluster_cap(..)` |
| Batches at once | `Cluster(batches_at_once=)` | `Definitions({ cluster: { batchesAtOnce } })` | `Cluster::new().batches_at_once(..)` |

The text of the page names the Python forms. The commands in the code blocks are the Python commands.

## Read the Server Settings

`horsies check app:app --live` connects, reads the schema and the settings of the server, and prints what it finds. A finding does not stop a worker. A live problem does not stop a worker either, and it needs a decision. A static problem is a result of `horsies check` without `--live`, and it refuses `create`.

```bash
horsies check app:app --live
```

```text
installation id: <id>
[TRANSACTION] no other transaction is open on the server
[FINDING] SYNCHRONOUS_REPLICATION_OFF (server): synchronous_standby_names names no standby: no commit waits for one
  --> no source: a setting of the database server
  = fix: Set `synchronous_standby_names` and `synchronous_commit` on the server when commits must survive a failover.
[PROBLEM] IDLE_TRANSACTION_TIMEOUT_OFF (server): idle_in_transaction_session_timeout is 0: a frozen client holds its locks
  --> no source: a setting of the database server
  = fix: Set `idle_in_transaction_session_timeout` on the server, below the wake-up time limit.
```

The command exits with 8 when it prints a problem, with 7 when it prints findings only, and with 0 when it finds nothing.

| Code | Reads |
|------|-------|
| `IDLE_TRANSACTION_TIMEOUT_OFF` | `idle_in_transaction_session_timeout`: 0 means a frozen client holds its locks. |
| `IDLE_TRANSACTION_TIMEOUT_NOT_BELOW_WAKE_UP_TIME_LIMIT` | `idle_in_transaction_session_timeout` against the `wake_up_time_limit` of the workers. |
| `SYNCHRONOUS_REPLICATION_OFF` | `synchronous_standby_names` and `synchronous_commit`: no standby is named, or a commit does not wait for it. |
| `SERVER_DEFAULT_ISOLATION_NOT_READ_COMMITTED` | `default_transaction_isolation` of a new session: it is not `read committed`. It is the level of your transaction when it names none, and the calls of `tx.now` and `tx.after_commit` take it. See [Send in Your Transaction](/horsies/operations/send-in-your-transaction/#isolation-level). |
| `VALUE_COMPRESSION_WITHOUT_LZ4` | The server is built without lz4, or a value column of the horsies schema has no lz4 setting. Long stored values are then compressed with pglz, which writes and reads them slower. |
| `CONNECTIONS_ABOVE_SERVER_LIMIT` | `max_connections`, less the reserved slots, against the connections of one worker of this build. The other workers are not added: see [Connections of a Worker](/horsies/workers/worker-architecture/#connections-of-a-worker). |
| `SERVER_CONNECTION_LIMIT_UNREADABLE` | The connection limit of the server could not be read. |
| `SHARED_LOCK_TABLE_SMALL_FOR_BATCHES` | The size of the shared lock table (`max_locks_per_transaction`, `max_connections`, `max_prepared_transactions`) against the locks of the live workers, of the batches that `Cluster.batches_at_once` allows and of the other applications (`Cluster.lock_entries_for_other_apps`). |

## Dead Connections

A connection to a host that vanished (a failover, a cable, a NAT table that dropped it) stays open on the client until the operating system gives up. `Database.tcp_user_timeout` (30 s by default) bounds the time that unacknowledged data stays on a connection, and `Database.recycle_after` (30 min by default) replaces old connections. Lower `tcp_user_timeout` for a network that drops connections.

## Many Workers: A Transaction Pooler

A server with few connection slots cannot serve many workers on direct connections. Put a transaction pooler in front of it, and give `Database` the direct URL as `pooler_session_url`. See [Database Config](/horsies/configuration/broker-config/#behind-a-transaction-pooler) and [PgBouncer](/horsies/troubleshooting/pgbouncer/).

## Latency of a Claim

A worker claims into its free seats. Each claim is a round trip. A worker that claims only when a seat is free waits one round trip before the seat works. `Worker(prefetch_buffer=n)` lets the worker claim `n` attempts ahead of its free seats, so that a seat that frees finds work waiting. `prefetch_buffer` excludes `Cluster.cluster_cap`. See [Concurrency](/horsies/workers/concurrency/).

## Fleet Settings

Workers of one database must agree on the `Cluster` settings. `horsies check --live` reports a disagreement as `WORKERS_DISAGREE_ON_CLUSTER_SETTINGS`.

## Next Steps

- [Database Config](/horsies/configuration/broker-config/)
- [PgBouncer](/horsies/troubleshooting/pgbouncer/)
- [Autovacuum Tuning](/horsies/operations/autovacuum-tuning/)
