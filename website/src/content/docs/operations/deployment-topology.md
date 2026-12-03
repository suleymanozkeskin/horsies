---
title: Deployment Topology
section: shared
summary: Where to run the horsies database - a dedicated PostgreSQL instance and why, the transaction boundary with the application, the connections of each URL, and the replication preconditions, the recommended connection settings, what a failover under asynchronous replication can lose, the statement deadlines with PgBouncer peering, and how to choose the outage tolerance and the held results budget.
related: [../concepts/guarantees, upgrading-the-release-line, atomic-enqueue-and-topology, ../configuration/remote-postgres, ../troubleshooting/pgbouncer, ../workers/heartbeats-recovery, ../configuration/retention-config, ../tasks/retry-policy]
tags: [operations, topology, deployment, postgres, dedicated instance, failover, replication, synchronous_commit, synchronous_standby_names, pgbouncer, peering, client_connection_check_interval, database_outage_tolerance, held_results_budget, memory]
---

# Deployment Topology

PostgreSQL holds the correctness contract of horsies. A claim takes a new claim generation, and each later write of the attempt is fenced on it. The end of a task is one transaction. Recovery reads rows and timestamps. One task state exists only in a process: a result between the return of the task body and the commit of its end. A worker stop in that span, or a database that stays unreachable when the task ends for longer than the end-write span: `min(regain bound, finalizing_stale_threshold_ms)` from the end of the body under `OutageTolerance.tolerate`, and one send under `OutageTolerance.none()` or for a result larger than the free part of `held_results_budget`, loses the result, and the task ends `WORKER_CRASHED` or is retried by policy. Run horsies on a dedicated PostgreSQL instance, and give that instance replication settings that keep each committed transaction.

## Why and When

Read this page before the first production deployment of horsies. Read it again before a change to the replication or failover settings of the horsies database.

## Use a Dedicated Instance

The choice is between two topologies. One instance for the application and horsies gives atomic enqueue: a send in the caller's transaction commits with the application write. A dedicated instance gives isolation of load and of commit settings, and gives no send in a transaction. Choose the one instance when the application needs atomic enqueue. Choose the dedicated instance when the load or the commit settings of horsies must not touch the application. The recommendation below holds when the application does not need atomic enqueue.

Run horsies on its own PostgreSQL instance, apart from the instance of the application database. Each row of the table is one reason:

| Resource | What horsies uses | On a dedicated instance |
| -------- | ----------------- | ----------------------- |
| Connections | A worker with 8 isolated children holds 16 connections at the defaults. One of them is the session of its liveness lock. A producer holds a pool of up to `pool_size + max_overflow` connections | The connections count against the `max_connections` of the horsies instance only |
| Writes and vacuum | Each task writes and deletes rows in tables with a high rate of change: the claim, the heartbeats, the attempt, the move to history. Partition maintenance creates and drops partitions every `partition_maintenance_interval_seconds` | The WAL, the autovacuum workers and the table settings of [Autovacuum Tuning](/horsies/operations/autovacuum-tuning/) serve horsies only |
| Commit durability | Each claim pass, attempt start and task end is a commit | The settings of [Settings That Lose No Commit](#settings-that-lose-no-commit) apply to horsies only. They add no standby round trip to the commits of the application |
| Access | Write access to `horsies_tasks` is the privilege to run tasks | The roles of the instance limit who can write the horsies tables. See [Trust Boundary](/horsies/internals/database-schema/#trust-boundary) |

A dedicated instance has a cost for the send. A transaction runs in one database. A send or a rerun in the caller's transaction needs the horsies tables in the database of that transaction, so it is not available when the horsies database is apart from the application database. A plain send is the same on both topologies. See [The Transaction Boundary](#the-transaction-boundary).

## The Transaction Boundary

Two topologies exist. [Atomic Enqueue and Topology](/horsies/operations/atomic-enqueue-and-topology/#the-two-topologies) lists what each gives and costs.

| Topology | Application write and enqueue |
| -------- | ----------------------------- |
| Horsies tables in the application database | One transaction, with `send_in` or `rerun_task_in`. See [What Joins a Caller Transaction](/horsies/operations/atomic-enqueue-and-topology/#what-joins-a-caller-transaction) |
| Separate horsies database (a dedicated instance, or another database) | Two transactions on two databases. A plain send takes a connection from the broker pool and commits alone |

For the second topology, use the pattern of [Atomic Enqueue and Topology](/horsies/operations/atomic-enqueue-and-topology/):

1. Commit the application write. Then send. See [Send After Commit](/horsies/operations/atomic-enqueue-and-topology/#send-after-commit).
2. Set `resend_on_transient_error`. A retryable enqueue failure is then sent again inside the send call. See [Resend Transient Failures](/horsies/operations/atomic-enqueue-and-topology/#resend-transient-failures).
3. Pass an idempotency key that you derive from the application write. A repeat of the send then returns the first task. See [Make the Send Repeatable](/horsies/operations/atomic-enqueue-and-topology/#make-the-send-repeatable-with-an-idempotency-key).

## Connections

Each URL of the broker config serves a different set of connections:

| URL | Connections | Pooler mode |
| --- | ----------- | ----------- |
| `database_url` | The pool of the worker process, the runner heartbeat connection, the pools of the children, and the pool of a producer | Direct, session mode, or transaction mode with `pgbouncer_transaction_mode=True` |
| The URL of a separate `session_database`, else `database_url` | The listener (`LISTEN`), the worker liveness lock, and the session work: the schema install and partition maintenance | Direct or session mode. Never transaction mode: these connections keep session state |

A session-mode pooler holds one server connection for each client connection. It does not decrease the number of server connections.

The sizes and the rules are on these pages:

- The connections of one worker and of one producer: [Connection Budget](/horsies/configuration/remote-postgres/#connection-budget).
- The pool sizes of a worker profile: [Connections](/horsies/workers/worker-profiles/#connections).
- The liveness lock: [Worker Liveness Lock](/horsies/workers/heartbeats-recovery/#worker-liveness-lock).
- Several workers through a transaction pooler: [Multiple Workers: Transaction Pooling](/horsies/configuration/remote-postgres/#multiple-workers-transaction-pooling) and [Pool Size](/horsies/troubleshooting/pgbouncer/#pool-size).

## Failover

A failover promotes a standby to primary. Under asynchronous replication, the standby can lack the last transactions that the old primary committed and acknowledged. After the failover, these transactions do not exist. Horsies cannot detect the loss, because the new primary is its only record.

A commit whose reply did not arrive is a different case. The write fails with a retryable connection error, and it is sent again on a new connection:

- The worker sends a failed write of a task end again, within the end-write span of the end.
- A send returns a retryable error. `resend_on_transient_error`, or the resend method of the client, sends it again with the same task id.

The repeat applies the write once. A write that reached the new primary is not applied a second time. The worker repeats a task end only within the end-write span: `min(regain bound, finalizing_stale_threshold_ms)` from the end of the body under `OutageTolerance.tolerate`, and one send under `OutageTolerance.none()` or for a result larger than the free part of `held_results_budget`. After that, the result is dropped: see the lost task end row of the table below.

### Settings That Lose No Commit

- Name the standby that the failover promotes in `synchronous_standby_names` on the primary.
- Keep `synchronous_commit` at `on` (the PostgreSQL default), or set it to `remote_apply`. A commit then returns only after the standby has the commit in durable storage.
- Let the failover manager promote only a synchronous standby. On a managed service, use a high-availability mode that the provider states loses no committed transaction at failover.
- Fence the old primary at failover. A process that still reaches the old primary writes there, and the new primary does not get these writes.

Horsies does not set `synchronous_commit`. The value of the server, the database or the role applies to each horsies connection.

With synchronous replication, each commit waits for one round trip to the standby. Each claim pass, attempt start and task end is a commit, so each of them takes this round trip. Put the standby near the primary. While no synchronous standby is connected, each commit waits.

Commits that send a notification have a ceiling of one commit per round trip for the whole PostgreSQL server, not for each connection or each worker:

- These are the commits of a send, of a task end that wakes workers, of a workflow advance and of a cancel. A commit that ends several tasks at once counts once.
- PostgreSQL takes one lock for each transaction that calls `pg_notify`, and holds it until the commit is complete. The lock tag names no database, so all databases of the server share it. With a synchronous standby, the commit is complete only after the standby confirms it. Two notifying commits therefore never wait for the standby at the same time.
- With a round trip of `R` seconds, the server completes at most `1 / R` notifying commits each second. For example, 5 ms gives about 200 commits each second, and 30 ms gives about 33. More workers or more connections do not raise this number.
- Commits that send no notification, such as an attempt start, do not wait for this lock.

### Statement Deadlines Longer Than the Standby Round Trip

Horsies cancels each statement at its deadline. A cancel request that reaches a commit while the commit waits for the standby ends the wait. The transaction is then committed on the primary only, and the server sends the warning `canceling wait for synchronous replication`. A failover before the standby has the transaction loses it. Horsies reads a reply after this warning as an unknown outcome, never as a confirmed commit, and sends the write again.

A write that is sent again and finds its earlier commit (the task end is stored, the send is recorded, the command is answered) writes one WAL record and no row, so its commit waits for the standby too. WAL is one sequence: when that wait completes, the earlier commit is on the standby. The answer of the repeat confirms the earlier commit. The schema install does the same: an install that finds the schema ready answers only after one such commit. A command read that finds no answer and no task (`Not recorded`) reports no commit: it writes nothing and does not wait.

The SQL function `horsies_commit_waits_for_replication()` writes that record with `pg_logical_emit_message(true, 'horsies', '')`, a transactional logical decoding message:

- PostgreSQL grants this function to every role, and it works at every `wal_level`. The horsies role needs no superuser and no `REPLICATION`.
- A provider or a server that revokes `EXECUTE` on `pg_logical_emit_message` is not supported: each answer that finds an earlier commit, and each schema install, fails with `42501` (`insufficient_privilege`).
- A logical decoding consumer of the horsies database that asks for messages (for example `pgoutput` with `messages 'true'`, or a change data capture tool) receives one message with the prefix `horsies` and an empty content for each such answer. Filter the prefix out, or leave messages off.

Set each deadline longer than the round trip of a commit to the standby under load:

| Write | Deadline | Setting |
| ----- | -------- | ------- |
| The end of a task, sent by a worker | One runner heartbeat interval, cut to the time left in the end-write span | `runner_heartbeat_interval_ms` |
| The other writes of a worker: the claim pass, the start of an attempt, the writes of the reaper | One runner heartbeat interval | `runner_heartbeat_interval_ms` |
| A send, a command read and the other writes of an app handle | The caller-work deadline | `pool_timeout_seconds` |

The deadline of a task end also bounds the write of its result. Set `runner_heartbeat_interval_ms` longer than the time that the database takes to write one task result at peak load. With a shorter interval, each send of a large result can be cancelled before it commits, and the end can reach the end of its end-write span. The worker writes the results of several plain tasks in one statement. When the worker cancels such a statement at its deadline, it sends each of these results alone, at once and on each later send. See [Held Ends](/horsies/workers/heartbeats-recovery/#held-ends).

When the round trip is longer than the deadline, each send of a task end is cancelled in its wait. The worker holds the end and sends it again until one send commits with the wait complete, or until the end-write span ends. At the end of the span, the worker drops the result as in [A Result Is Lost When the Outage Outlasts the End-Write Span](/horsies/concepts/guarantees/#a-result-is-lost-when-the-outage-outlasts-the-end-write-span): the end is on the primary only, and a failover before the standby has it leaves the task `RUNNING` for the reaper. An end that the worker does not hold (`OutageTolerance.none()`, or a result larger than the free part of `held_results_budget`) gets one send, so one cancelled wait ends its span.

### Replication Preconditions

Each guarantee of [Guarantees](/horsies/concepts/guarantees/) that names "no lost commit" holds only when the databases that it touches keep each acknowledged commit through a failover. The precondition depends on where your application tables are.

**Application tables and horsies tables in one database.** One WAL holds both. A transaction that writes both, such as [a send in your transaction](/horsies/operations/send-in-your-transaction/) or [a rerun in your transaction](/horsies/operations/rerun-in-your-transaction/), commits and rolls back as one unit. A failover keeps both writes or loses both. It never keeps one. To lose no commit, use the settings of [Settings That Lose No Commit](#settings-that-lose-no-commit) on that database.

**Application tables in another database (a dedicated horsies instance).** Two WALs hold the two writes, and they fail over alone. The send after the commit of your write is a second transaction on the other server. Each case below shows what one lost commit does:

| Lost commit | State after the failover | Effect |
| ----------- | ------------------------ | ------ |
| The horsies commit of a send or of a workflow start | Your write exists. No task or workflow exists | The work is dropped. Repeat the send with the same idempotency key, or the start with the same workflow id |
| The commit of your application write | The task exists. Your write does not | The task runs for a write that no longer exists. Make the task body check its input against the application database |

To lose no commit, use synchronous replication on **both** databases, with the settings of [Settings That Lose No Commit](#settings-that-lose-no-commit). Synchronous replication on one of them leaves the other case open.

Horsies cannot detect a lost commit. No proof of these preconditions exists today: the guarantees `sync-replication-no-loss` and `async-failover-loss-bounded` are "Not proven" on [Guarantees](/horsies/concepts/guarantees/).

### Recommended Connection Settings

Set these on each worker and producer of a deployment that fails over:

| Setting | Value | Effect |
| ------- | ----- | ------ |
| `tcp_keepalives` | `TcpKeepalivesOn` with the defaults: 30 s idle, 10 s interval, 3 probes. Do not turn it off | A dropped idle socket is found within about 40 s (60 s if `tcp_user_timeout` is off) |
| `tcp_user_timeout` | `TcpUserTimeoutAfter(milliseconds=30000)` (the default). Linux only | A write that stays unacknowledged fails within 30 s, not after the kernel limit of about 15 minutes |
| `target_session_attrs` in the URL | Leave it out (a process that writes then asks for `read-write`), or set `read-write`. List each candidate host in the URL | A new connection goes only to a host that accepts writes. A standby that is not yet promoted, and a primary whose transactions are read-only, are skipped |

Example of a URL with two hosts:

```text
postgresql://horsies@pg-a.example:5432,pg-b.example:5432/horsies
```

Rules:

- Set the keepalive and user timeout values in `PostgresConfig` (or the config of your client). A URL that carries a keepalive or `tcp_user_timeout` parameter is refused.
- A connection pool and a liveness lock take their connections again after a failover, so the URL must lead to the new primary. A URL with one host works when a virtual address or a DNS name follows the primary.
- A process that writes asks for `read-write` when its URL has no `target_session_attrs`: every app handle (whatever its schema mode: an observe-only handle still sends), every worker, scheduler and worker child, and the tools that write (`horsies upgrade`, `horsies installation reset`, `check --live`). The driver reads `SHOW transaction_read_only` once per new connection. The monitoring commands `horsies web` and `horsies metrics` connect to the first host that answers, a read replica included (see [Web UI Deployment](/horsies/monitoring/web-ui-deployment/#connection-footprint)).
- A value in the URL is kept. `any` connects to the first host that answers, also through a proxy that does not answer that `SHOW`. A process that writes refuses `read-only` when it loads its URL, with a permanent error (`ConnectPlanError::ReadOnlyTargetForWrites` in Rust): each of its writes would be refused, and the process reads its URL only at its start.
- `target_session_attrs=read-write` selects a host. It does not fence the old primary. Fence it as described in [Settings That Lose No Commit](#settings-that-lose-no-commit).
- The values of the two socket settings and their effects are on [Remote PostgreSQL](/horsies/configuration/remote-postgres/#tcp-keepalives-for-idle-pooled-connections). No test measures these times today: see `connection-bounds` on [Guarantees](/horsies/concepts/guarantees/).

### A Server That Takes No Writes

During a failover, a pooler, a DNS name or a URL of several hosts can lead a connection to a standby or to an old primary whose transactions are read-only. Each part of horsies recovers without a restart:

- A write that such a server refuses (`read_only_sql_transaction`, `25006`) is retryable, as are `25P03` (a session ended for an idle transaction) and `58030` (a storage I/O error). The worker sends the end of a task again within its end-write span, the claim loop backs off, a schedule stays due, workflow recovery does not count the failure, and a send in your transaction answers `WHOLE_TRANSACTION`.
- A pooled connection that answered `25006` is closed, not handed out again. The next connection asks for a server that takes writes.
- A send in your transaction that meets `25006` answers `WHOLE_TRANSACTION`. Close that connection before the retry: your pool keeps it, and the retry must reach the horsies primary. A transaction that you opened `READ ONLY`, or one on a replica, meets `25006` at every retry.
- The probe of the worker liveness lock and the probe of the listener read whether the server of their session takes writes. A server that takes none counts as a lost connection: the worker takes its lock again on a new connection, and the listener connects again. The listener of `horsies web` follows its pools: only a standby counts as lost for it, so a read-only role on the primary keeps its event stream.
- A refused login (`28000`, `28P01`) stays permanent. A process reads the password and the TLS files once, at its start. A worker and a scheduler end, and their supervisor starts them again with the rotated secret. A producer in an application server returns the permanent error to its callers and runs on until its own restart.

### What an Asynchronous Failover Can Lose

Each row is one transaction that the old primary committed and the standby did not receive.

| Lost transaction | State on the new primary | What follows |
| ---------------- | ------------------------ | ------------ |
| A send. The task row and the key reservation of its idempotency key are one statement | No row holds the task id or the key | A repeat of the send with the same key is a first send: it enqueues a new task. If a worker ran the first task before the failover, the task body runs again. Without a repeat, no task exists for the send |
| A workflow start | No row holds the workflow id | A start with the same workflow id starts a new workflow. Tasks of the first run that ran before the failover run again |
| A claim, or the start of an attempt | The row is `PENDING`, or `CLAIMED` by the same worker | The row is claimed again: a `PENDING` row at once, a `CLAIMED` row when its claim lease ends or when recovery returns it to `PENDING`. A second run can start while the first run still runs. The end of the first run fails its fence (`RUNNING`, owner, claim generation) and writes nothing |
| The end of a task: the attempt, the history record and the delete of the live row, in one transaction | The row is `RUNNING` again, owned by the worker that ran it. When earlier writes were lost too, the row is in an earlier state | No heartbeat covers the row, because the worker no longer holds the task. With `fail_stale_running=True`, recovery ends the attempt with `WORKER_CRASHED`: after `running_stale_threshold_ms`, or after `finalizing_stale_threshold_ms` when the finalizing mark of the row was kept. See the next list |
| The workflow progress of a finished task: its node, the enqueue of its dependents, the completion check | The task is in history. Its node is not finished, and its phase-2 record is still pending | Phase-2 recovery runs the progress again after its grace window. It enqueues the dependents again, so a dependent that ran before the failover runs again |

After a lost task end, recovery applies the retry policy of the task:

- With `WORKER_CRASHED` in `retry_for` and retries remaining, the task is retried. Its body runs again.
- Otherwise the task ends `FAILED` with `WORKER_CRASHED`, although its body ran and returned.
- A workflow task that ends `FAILED` applies the `on_error` policy of its workflow.
- With `fail_stale_running=False`, the row stays `RUNNING` until a [manual recovery](/horsies/workers/heartbeats-recovery/#manual-recovery).

### The Worker Liveness Lock

The liveness lock is session state on the primary, not a row, so it does not replicate. After a failover, no session on the new primary holds the lock of a worker.

- Each worker opens a new connection to the session URL and takes its lock again, with a new generation. A reaper judges a worker gone only when it finds the lock free at one generation for the regain bound that the worker recorded plus 15 seconds. A worker that takes its lock again before that is not judged gone.
- With `fail_stale_running=True` (the default), a worker that holds a task and has no confirmed lock for its regain bound (see [Regain bound](/horsies/configuration/app-config/#regain-bound)) kills each child that holds a task and exits with code 79. A supervisor restarts it.
- The tasks of that worker are recovered as after a worker crash. A `RUNNING` row ends its attempt with `WORKER_CRASHED`, with a retry when its retry policy allows it. A `CLAIMED` row goes back to `PENDING`.
- The worker confirms its lock every 5 seconds. After a lost connection, it tries a new connection at least every 5 seconds. A failover that keeps a worker from its lock for its regain bound after its last confirmation ends the running tasks of that worker.

The rules of the lock are on [Worker Liveness Lock](/horsies/workers/heartbeats-recovery/#worker-liveness-lock).

### Design for Asynchronous Replication

When the horsies instance uses asynchronous replication, design for a task body that runs two times:

- Make each effect outside horsies idempotent. Key the effect by a value of the task input. A send that is repeated after a lost send can carry a new task id.
- Put `WORKER_CRASHED` in `retry_for` of a task that must run again, not end `FAILED`, after a lost task end. See [Retry Policy](/horsies/tasks/retry-policy/).
- Keep the idempotency key of each send with its application write. After a failover, repeat the sends of the period before it with the same keys. A send whose task exists returns that task. A lost send enqueues its task again. This holds only inside the key horizon: see [Guarantees That End with Retention](/horsies/configuration/retention-config/#guarantees-that-end-with-retention).
- Start each workflow with a deterministic workflow id. After a failover, repeat the starts of the period before it with the same ids.

## Statement Deadlines and the Server

Every statement of the core has a deadline on the client. At the deadline, the client sends a cancel request on a second connection and waits for the reply for at most 5 seconds. The cancel request takes at most 5 seconds. When no reply comes, the client discards the connection, and the outcome of the statement is unknown. So a statement ends at most 10 seconds after its deadline. A connection that a cancel request touched is never used again.

The client deadline bounds a lock wait, a frozen server and a black-holed network. A server timer does not: it cannot run on a frozen server, and its reply is lost behind a cut network. A server timer cannot run on a frozen server, so horsies does not use one. Do not set a `statement_timeout` for the horsies role: the core resets the session value to 0 only for a schema change outside a transaction, so every other statement would meet the role timeout. For a schema change that runs outside a transaction (an index build or drop), the core sets the session `statement_timeout` to 0 and sets it back after, so that a default of your role or database does not cancel the change. Migrations run with their own `lock_timeout`.

### PgBouncer and the Cancel Request

In transaction mode, the cancel request goes to PgBouncer, and PgBouncer forwards it to the server connection that is linked to the client. With one PgBouncer process, this works. With several PgBouncer processes behind one address, the request can reach a process that does not know the client.

| PgBouncer setup | Result of a cancel request |
| --------------- | -------------------------- |
| One process | The statement ends at the deadline with SQLSTATE 57014 |
| Several processes with peering (PgBouncer 1.19 and later) | The processes forward the request to the right peer. The statement ends as with one process |
| Several processes without peering | The request can be lost. The statement ends at its deadline plus 10 seconds, when the client discards the connection. The outcome is unknown, and the server keeps working on the statement until it ends |

Set up peering when you run several PgBouncer processes behind one address. Give each process a `peer_id` and list all peers:

```ini
[pgbouncer]
peer_id = 1
so_reuseport = 1

[peers]
1 = host=/tmp/pgbouncer1
2 = host=/tmp/pgbouncer2
```

See the PgBouncer documentation for the exact keys of your version. The rules for the pool are on [PgBouncer](/horsies/troubleshooting/pgbouncer/).

### Stop Work for a Client That Left

When the client discards a connection, the server can keep working on its last statement until the statement ends or the server next writes to the dead socket. Set `client_connection_check_interval` (PostgreSQL 14 and later) on the server. The server then checks the client socket during a statement and stops the statement when the client has gone. The default is 0 (off). Horsies does not require the setting.

The setting acts only while a statement runs. A session that is idle between statements, such as the session of `horsies upgrade` that holds the advance lock, needs the TCP settings `tcp_keepalives_idle`, `tcp_keepalives_interval`, `tcp_keepalives_count` or `tcp_user_timeout` on the server. See [An Abandoned Drain](/horsies/operations/upgrading-the-release-line/#an-abandoned-drain).

## Choose the Outage Tolerance

`database_outage_tolerance` is required and has no default. It sets how long a worker rides through a database outage, and how many bytes of finished results it holds in memory meanwhile. The API is on [Database Outage Tolerance](/horsies/configuration/app-config/#database-outage-tolerance) (Python), [AppConfig](/horsies/rust/configuration/app-config/) (Rust) and [Recovery](/horsies/typescript/configuration/app-config/#recovery) (TypeScript). The formulas are on [Formulas of the Outage Tolerance](/horsies/workers/heartbeats-recovery/#formulas-of-the-outage-tolerance).

### Choose the Duration

Follow these steps:

1. Find the longest database outage that you want a worker to ride through. For a managed failover, take the longest failover time that your provider states, and add a margin.
2. Declare that time as `duration` of `OutageTolerance.tolerate`.
3. Check the maximum. Start the worker: a duration above the maximum is refused at the start, and the message gives the maximum.

| Condition | Result |
| --------- | ------ |
| The outage is shorter than `duration` | Workers keep their tasks. Finished results are held and written when the database returns. No task is recovered |
| The outage is longer than the regain bound and a worker holds a task | The worker kills its children and exits 79. The reaper recovers its tasks after the owner-gone span |
| `duration` is larger by 10 s | The reaper recovers the tasks of a dead worker 10 s later. A worker rides through 10 s more |
| `OutageTolerance.none()` | A worker holds no result. Each finished result gets one send. A dead worker is recovered soonest: the regain bound is the regain overhead only |

With the default recovery config and one host in the session URL:

| `database_outage_tolerance` | Rides through | Regain bound | Dead worker recovered after |
| --------------------------- | ------------- | ------------ | --------------------------- |
| `none()` | No outage with a held result | 35 s | 50 s plus the reaper pass |
| `tolerate(duration=25 s, ...)` | 25 s | 60 s | 75 s plus the reaper pass |
| `tolerate(duration=60 s, ...)` | 60 s | 95 s | 110 s plus the reaper pass |
| `tolerate(duration=105 s, ...)` | 105 s, the largest | 140 s | 155 s plus the reaper pass |

A duration of 25 s with one host keeps the recovery time of earlier releases. A second host in the session URL adds 20 s to the regain overhead, and lowers the largest duration to 95 s.

### Choose the Held Results Budget

`held_results_budget` is the most bytes of finished results that one worker holds in memory. It is required with `tolerate`, from 1 byte to 16 GiB. A profile can set its own value with `held_results_budget` in `WorkerProfile`.

Rule:

```text
held_results_budget  >=  seats of the profile  x  95th percentile of the stored result size
```

The stored result size is the size of the result envelope that horsies writes, not the size of the Python or Rust value.

| Condition | Result |
| --------- | ------ |
| The budget meets the rule | Every running task can end and be held |
| The budget is smaller | The worker still works. The free part of the budget can fall below one seat's share (budget divided by seats). The worker then claims nothing until held ends are written |
| A result is larger than the free part of the budget | The result is not held. It gets one send at once, and the counter `horsies.finalize.unheld_ends` adds 1. A failed send leaves the task to stale recovery |
| `OutageTolerance.none()` | Every result gets one send. A profile that sets a budget is refused with `HELD_RESULTS_BUDGET_WITHOUT_TOLERANCE` |

Watch the gauges `horsies.finalize.held_ends` and `horsies.finalize.held_bytes`, and the counter `horsies.finalize.unheld_ends`. A counter that grows with a healthy database says that results do not fit: raise the budget.

### The Memory of Held Results

`held_results_budget` (`M`) bounds the bytes of the held results. It does not bound the memory of the worker process. During and after an outage, the memory of the worker process grows by these terms:

```text
growth  <=  M
          + H x (overhead per held end)
          + R x 2 x (size of one result)
          + F x 2 x max(8 MiB, largest single result)
          + the results of ends that are not held, each for one send
          + the freed memory that the allocator keeps
```

| Term | Meaning |
| ---- | ------- |
| `M` | `held_results_budget` of the profile. It counts the stored result of each held end once. The worker holds one copy of each held result |
| `H` | The held ends: at most one for each seat of the profile |
| Overhead per held end | The ticket, the task identity and the channel of the end. `M` does not count it. Add a margin |
| `R x 2 x (size of one result)` | The read of a result. While the worker reads the result of an end from its child, two more copies of that result exist: the frame that it read, and the stored envelope that it builds from the frame before it keeps one copy. `R` is the reads at the same time: at most one for each child |
| `F` | The flushers that write at once: the batch connections of the worker pool less one for the claim pass. Two flush steadily, the rest only when a full batch waits |
| `2 x max(8 MiB, largest single result)` | A statement in flight. The database driver keeps two copies of each statement while it runs: the encoded statement, and its copy in the write buffer of the connection. A batched statement carries at most 8 MiB, as the database driver encodes it: the results with the ids and the framing of each row. A result too large to share a statement within 8 MiB is written alone, so its statement has the size of that result |
| Ends that are not held | The result lives for one send, at most one statement bound `I` plus 10 s. The body already made it. `M` does not bound it |
| Freed memory that the allocator keeps | See below. `M` does not bound it |

With results of at most 8 MiB, the statements hold at most `F x 16 MiB`. With larger results, plan for their size: two flushers that write results of 100 MiB hold up to 400 MiB in the driver while the statements run.

**Freed memory that the allocator keeps.** On Linux with glibc, the Python and TypeScript workers use the system allocator (glibc `malloc`). The RSS of the worker can then stay above its live memory after the results are freed:

- By default, glibc serves a block of 128 KiB or more from a memory mapping of its own, and gives the mapping back to the system when the block is freed. When the worker frees such a block, glibc raises this mmap threshold to the size of the block, up to 32 MiB. A block above 32 MiB does not raise it.
- After that, the blocks of results below the threshold come from the heap of a thread. A freed block in a heap stays in the process while a block above it is in use, and the free memory at the top of a heap goes back to the system only when it is above the trim threshold (two times the mmap threshold).
- The amount depends on the threads that read and write the results and on the order of the frees. It is not bounded by `M`.

Example: results of 4.19 MB, 8 held ends in each worker (33.5 MB), 2 flushers, 4 workers, outages of 15 s. While a worker held the 8 ends, the RSS of its parent process was 60 MB to 89 MB above its RSS before the outage, and the bytes in use by glibc (`mallinfo2`) were 33.6 MB above. In the flush, the RSS was 90 MB to 125 MB above it, and the bytes in use 59 MB to 76 MB. With results of 33.55 MB (8 held ends, 268 MB): the RSS stayed 1 MB to 2 MB above the held results and the statements in flight.

The environment variable `MALLOC_MMAP_THRESHOLD_=131072` sets a fixed threshold of 128 KiB: glibc then serves every block of 128 KiB or more from its own mapping and gives it back when the block is freed. In the example with results of 4.19 MB, the RSS then followed the bytes in use: 34 MB to 35 MB above the RSS before the outage while a worker held the ends, and 51 MB to 64 MB in the flush. The cost: each large block is mapped and unmapped with system calls, and its pages are zeroed at each use. A Rust worker uses the global allocator of its application.

The finalize queue holds at most `max(2 x B, H + B + 1)` rows, where `B` is the claim budget: `max(seats + prefetch_buffer, claimed_per_worker)`. A submit on a full queue is answered at once. A held end sends again within its span.

A TypeScript `SHARED_ASYNC` or `ISOLATED` child writes the text of a result into blocks of 1 MiB in the child process, as the slices of its encode are written. While it writes, the child holds:

- the returned value;
- the text written so far, in the blocks;
- the text of the slice that runs, as JavaScript strings: about 1 MiB of characters, and the text of the last value that the slice wrote. A value with a read-back gives its whole text to its slice. One string is at most 1 MiB of characters, one escaped chunk of a long string (at most 6 characters for each of its 1 MiB characters), or the text of one `Decimal`;
- for a value of a union kind or a `checked` kind, until the value is written: its text in the pieces of a trial sink, which the writer fills first and then moves into the slice;
- the pieces of one of those strings, each of at most 1 MiB of UTF-8, before they go to the addon;
- a Rust copy of one piece: the addon transcodes the piece into a Rust string, and then copies its bytes into the blocks;
- for a value with a read-back (a `conversion`, a `checked` rule, a `lazy` kind, an object with a default function), until its read-back ends: its text two times in pieces (as written, and as written again from the value that was read), its parsed tree, and the two values that its decodes give.

The text is never one JavaScript string, so the V8 string limit does not bound it. The bound of the value text of a result is `MAX_RESULT_VALUE_BYTES` (`MAX_BODY_BYTES` less the 43 bytes of the ok result envelope). A seat isolate of a `SHARED_THREAD` child holds the same strings and pieces while it walks. It sends each piece to the main thread of the child as an `ArrayBuffer` of at most 1 MiB, by transfer, with at most 2 pieces of one run in transit, and the main thread copies the bytes of each piece into the blocks. The worker process does not hold this memory.

A Python shared async or shared thread child also holds the result of each end while it encodes it. For an ASCII result the peak is about 3 times the result size; a result with other characters, or one made of many objects, peaks higher (a text of 10 MB with non-ASCII characters peaks at about 4.5 times). A shared async child encodes one end at a time on its loop. A shared thread child can encode one end for each seat at once. A frame that waits in the writer of the child holds its text until it is written. An isolated child builds the bytes of its frame from the text too, so it holds more again. The worker process does not hold this memory.

Example: 16 seats, `M` = 256 MiB, 5 batch connections, results of at most 8 MiB, one child. `F` = 4, so the flushers hold up to 4 x 2 x 8 MiB = 64 MiB, and one read holds 16 MiB. Plan 336 MiB plus the overhead of 16 ends and the memory that the allocator keeps, in addition to the memory of the tasks themselves.

The database driver keeps the buffers of a connection at their largest size until the connection closes. A pooled connection on which one statement sent more than 8 MiB of parameters, or read a row of more than 8 MiB, is closed when it goes back to its pool, and its buffers are freed with it. A row read before an error counts. Inside a transaction, the connection is closed after the commit or the rollback. A connection that a failure discarded, or whose statement was dropped before its end, is closed at once too. A batched write of several results encodes at most 8 MiB, so it keeps its connection. After statements and rows of at most 8 MiB, each pooled connection keeps up to 2 x 8 MiB until it closes at `pool_recycle`. The worker parent counts the connections of its pools that it closed for their size in `horsies.db.pool.oversized_evictions`: each one is a new connection at a later checkout.

After a database outage, the held ends are sent again after a jitter of at most 5 seconds each, so the ends of one worker do not arrive together.

## Things to Avoid

**Don't run horsies in the instance of the application database.** The connections, the write load and the replication settings of horsies then share the limits of the application.

**Don't key an external effect by the task id alone.** After a lost send, a repeat of the send can carry a new task id, and the effect then occurs two times.

**Don't let a failover promote an asynchronous standby without a plan for the lost transactions.** Use [Settings That Lose No Commit](#settings-that-lose-no-commit), or design each task body for a second run.
