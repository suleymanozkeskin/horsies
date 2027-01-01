---
title: Performance
section: shared
summary: The round trips of each hot path, the storage settings of the live tables, and the bounds of the claim loop, the notices and the feed.
related: [../questions-and-answers, database-schema, operational-indexes, ../operations/autovacuum-tuning]
tags: [internals, performance, round trips, postgres]
---

# Performance

This page lists the costs that the code fixes: round trips, storage settings and loop bounds. It states no measured latency or throughput.

## Round Trips

A round trip is one statement that is sent to the server and answered. `BEGIN`, `COMMIT`, `SAVEPOINT` and `RELEASE` count. Two statements that are sent together and answered together are one round trip. The first send of one task on a connection sends its two statements one after the other: the second is prepared after the answer of the first, so that prepare delays no answer. The latency of a path on a remote database is the count times the round-trip time of the network.

Each ceiling below is the most round trips that one call of its path takes on a warm pool. A warm pool has its retention classes cached and its statements prepared. A test counts the statements of one call of each path and fails above the ceiling.

| Path | Ceiling | The statements |
|------|---------|----------------|
| Send of 1 to 1,000 items by an app: no run limit, at most one item with a key, and that key is new | 1 | One statement in autocommit: it admits the period ranges, and writes the key, the task run row with its feed event and the attempt queue row. For 2 to 1,000 items it writes the route priorities and the route notices owed too. It reads no row of the task, the queue or the route: it compares one digest of the registry with the one that the client read, and writes the ids of that read. For 1 item that names a priority or a queue it also reads the route priority. A registration writes the priority of the queue for the route of each task, so only the first send that names another priority finds none, and takes the way of the next row. For 1 item on a direct or session-mode connection it owes no notice: a second statement is sent with it, and calls `pg_notify` for the route after the commit of the send, in a transaction that writes nothing. Through a transaction pooler 1 item owes its notice as a list does |
| Group of 2 to 32 sends of one item that waited for a connection together ([Groups of Sends](#groups-of-sends)) | 1 | One statement in autocommit, as for a list. A second statement is sent with it, and rings each route of the group once after its commit. The group owes no notice |
| Send of one item in your own transaction (`tx.now`): no key, no run limit, and the registry has not changed since the client read the options of the task | 1 | One call of a function of the schema on your connection: it writes what the send above writes, and the route notice owed. It also compares the installation of the client. When it writes nothing, 8 statements on your connection and up to 4 on the pool of the client send the item |
| Send of one item from the body of a task: no key and no run limit | 2 | The read of the options of the task; one call of the same function in autocommit, which holds the claim of the attempt as its last step and owes the route notice |
| Every other send, of one item with no key and no run limit | 11 | `BEGIN`; the clock and the settings; the period ranges; their admission; the task registration; the attempt route; the route priority; the task run row with its feed event; the attempt queue row; the route notices owed; `COMMIT` |
| Every other send, of one item with a key and no run limit | 12 | The send in the row above, and the statement that takes the key |
| Claim, queues and cluster with no permit pool | 1 | One statement in autocommit: it locks the live worker row and claims the due attempts |
| Claim, one queue with a permit pool and a due entry | 5 | A statement that finds the pool and looks for due entries without a lock; `BEGIN`; the pools with their first free stripes; the take; `COMMIT` |
| Claim, queues with a permit pool and nothing due | 1 | The same first statement. It locks no entry and no permit |
| Claim while every permit of the queues, or of the cluster, is taken | 1 | The same first statement. It reads the free permits first and then no entry of a queue |
| Input read before the begin of an attempt | 1 | One statement on the leaf of the retention class and the period |
| Begin of a plain attempt | 1 | One batch update in autocommit |
| Begin of a step attempt | 4 | `BEGIN`; the shared lock of the owning workflow run; the batch update; `COMMIT` |
| End of one attempt: plain, with a run limit, with a retry, or of a workflow step | 1 | One call of the end function in autocommit: it takes the locks, checks the leaves and writes the end |
| End of one attempt, on a session that is not at `READ COMMITTED` (a pooler in transaction mode, with another default level) | 4 | The end function, which writes nothing; `BEGIN`; the end function; `COMMIT` |
| First read of a wait for a live task run | 1 | The probe of the attempt queue, joined with the task name |
| First read of a wait for an ended task run | 2 | The live probe, and the end row of its leaf |
| Start of one workflow run by an app: the start names its version, has no run limit, and has no key or a new key | 1 | One statement in autocommit: it takes the call lock and the root start lock, admits the id range, and writes the route priority, the key, the run row with its feed event and the wake-up entry. On a connection that keeps its session, a second statement in the same round trip sends the notice of the route after the commit; through a transaction pooler, the start owes the notice |
| Every other start of one workflow run | 10 | `BEGIN`; the clock and settings; the period ranges; the workflow versions; the root start id locks; the admission of the ranges; the route priorities; the inserts; the notices owed; `COMMIT` |
| Claim of a due wake-up with no permit pool | 1 | One statement in autocommit |
| Begin of a claimed wake-up | 1 | One call of the begin function in autocommit |
| First read of a wait for a live workflow run | 7 | `BEGIN`; the wake-up queue probe; the leaf read in a savepoint; the leaves of the run; `ROLLBACK` |
| First read of a wait for an ended workflow run | 9 | The class list read, and the end cause of the run |

Source: `core/store/src/broker/round_trip_ceilings.rs`.

## Claim Loop

- A write owes one doorbell notice for each route that it makes ready. The channel is `perennial_route_<route id>`. A send of one task by its one statement on a direct or session-mode connection owes none: it rings the doorbell itself, in the round trip of the send.
- A returned permit owes one notice when it stays free: `perennial_permits_queue_<queue id>` for the cap of a queue, `perennial_permits_cluster` for the cap of the cluster. A worker hears the queues of its routes and the cluster, so a permit that another worker or another route gives back starts a claim at once.
- A claim passes over a permit row that another session has locked. When a permit is free in such a row, the worker claims again after 5 ms, then after twice as long each time, up to the poll interval of 5 seconds.
- A worker takes up to 100 pending doorbells past the one that woke it, then runs one claim pass.
- A claim that took as many entries as it may is followed by another one at once. A claim that took fewer saw the end of the due entries.
- A freed seat starts a claim only when due entries can wait for it: the last claim did not see the end of them, or the run that ended left an entry (a retry, a next wake-up).
- A notice for a wake-up that a worker already holds goes to that worker alone. It starts no claim.
- A claim pass also reads the next due time of its routes, with one index probe for each route and priority. With no other work, the worker claims again at that time. No notice comes at a due time: the doorbell of a delayed send, a retry or a sleep goes out when its entry is written.
- A worker runs a claim pass at least every 5 s with no doorbell. This bounds the delay of a due entry whose notice was lost.
- A claim does not change `due_at`. The claim moves the entry from the claim index to the lease index. This update is not a HOT update.
- The begin of an attempt changes `state` and `begun_at`. For attempt 1 of a run with a deadline before its first attempt, it also sets `deadline` to NULL, and the index `perennial_attempt_queue_deadline` names `deadline`, so that begin is not a HOT update. Every other begin is a HOT update when the page has room.

No client sets the doorbell bound or the poll interval.

## Groups of Sends

A send of one item goes alone when its pool has a free connection or may open one. When every connection is busy, the send waits. All sends that wait when a connection comes back go together: one statement, one round trip and one commit. No timer holds a send back to collect others, and a send that waits with no other goes alone.

- A group holds sends of one item with no key and no run limit, that an app makes itself. They can name different tasks and queues. Every other send waits for a connection alone.
- Each call gets the answer of its own send. The statement leaves out a send that the rules refuse, such as one whose deadline has passed or whose value is over the limit, and it writes the others. So a refused send stops no other send.
- A call waits for a connection no longer than it waits alone: at most `acquire_timeout` of the app, also when its send goes alone after a group.
- When the reply of a group is lost, each of its calls answers `MaybeSent` with its own run, and `app.repeat` repairs each one. When Perennial itself ends its work on a group before the answer, each of its calls answers `MaybeSent` too, with the reason `WorkEndedWithNoAnswer`: the repair is the same, and the log has the cause.
- A pool for a transaction pooler makes no groups.

| Bound | Value |
|-------|-------|
| Sends of one group | 32 |
| Stored bytes of one group. A larger send goes alone | 4 MiB |

The size of a group follows from the connections of the pool, `pool_size` of the app. With fewer connections more sends wait for each one, so each statement carries more sends and the server does less work for each send. Near the database a pool of about 4 connections gives larger groups than the default of 15. On a network with a long round trip a send waits for the network and not for the server, so keep more connections there.

Source: `core/store/src/broker/waiting_sends.rs`.

## Storage Settings

The live tables have these storage parameters. A live table is small and its rows change. The fill factor leaves room on the page for HOT updates.

| Table | Storage parameters |
|---|---|
| `perennial_attempt_queue` | `fillfactor=80, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000, autovacuum_vacuum_cost_delay=0, autovacuum_vacuum_insert_scale_factor=0, autovacuum_vacuum_insert_threshold=10000` |
| `perennial_caller_commands` | `fillfactor=90, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000` |
| `perennial_child_process_incidents` | `fillfactor=100` |
| `perennial_feed_counter` | `fillfactor=50` |
| `perennial_feed_pending` | `fillfactor=100, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000, autovacuum_vacuum_cost_delay=0, autovacuum_vacuum_insert_scale_factor=0, autovacuum_vacuum_insert_threshold=10000` |
| `perennial_feed_readers` | `fillfactor=50` |
| `perennial_idempotency_keys` | `fillfactor=100, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=10000` |
| `perennial_operator_commands` | `fillfactor=100, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000` |
| `perennial_queue_pauses` | `fillfactor=100` |
| `perennial_queue_permit_stripes` | `fillfactor=50` |
| `perennial_run_change_notices` | `fillfactor=100, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000` |
| `perennial_run_change_waiters` | `fillfactor=100, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000` |
| `perennial_run_limit_growths` | `fillfactor=90` |
| `perennial_run_limit_keys` | `fillfactor=70` |
| `perennial_run_limit_places` | `fillfactor=70` |
| `perennial_run_limit_waiters` | `fillfactor=100` |
| `perennial_schedule_definitions` | `fillfactor=100` |
| `perennial_schedule_fire_refusals` | `fillfactor=100` |
| `perennial_wake_up_queue` | `fillfactor=70, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000, autovacuum_vacuum_cost_delay=0, autovacuum_vacuum_insert_scale_factor=0, autovacuum_vacuum_insert_threshold=10000` |
| `perennial_workers` | `fillfactor=50` |
| `perennial_workflow_run_inbox` | `fillfactor=100, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000, autovacuum_vacuum_cost_delay=0, autovacuum_vacuum_insert_scale_factor=0, autovacuum_vacuum_insert_threshold=10000` |
| `perennial_workflow_run_open_waits` | `fillfactor=100, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000` |
| `perennial_workflow_run_quarantines` | `fillfactor=100, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000` |
| `perennial_workflow_run_ready_steps` | `fillfactor=100, autovacuum_vacuum_scale_factor=0, autovacuum_vacuum_threshold=1000` |
| `perennial_workflow_run_wait_answers` | `fillfactor=100` |

A leaf partition of a fact table gets one of four profiles when the partition manager creates it:

| Profile | Tables | Parameters |
|---------|--------|------------|
| Append only | The task fact tables, `perennial_workflow_run_signal_replies`, `perennial_workflow_run_published_values`, `perennial_workflow_run_wake_ups`, `perennial_workflow_run_events` | `fillfactor = 100`, `autovacuum_vacuum_insert_scale_factor = 0`, `autovacuum_vacuum_insert_threshold = 100000`, `autovacuum_freeze_min_age = 0` |
| Workflow runs | `perennial_workflow_runs` | `fillfactor = 70`, `autovacuum_vacuum_insert_scale_factor = 0` |
| Workflow run steps | `perennial_workflow_run_steps` | `fillfactor = 63`, `autovacuum_vacuum_insert_scale_factor = 0` |
| Workflow run signals | `perennial_workflow_run_signals` | `fillfactor = 90`, `autovacuum_vacuum_insert_scale_factor = 0` |

Source: `LeafStorageProfile` in `core/db/src/db/ddl.rs`. See [Autovacuum Tuning](/perennial/operations/autovacuum-tuning/).

## Retention Cost

Retention drops whole leaf partitions with `DETACH PARTITION ... CONCURRENTLY`. A drop does not scan or delete rows, so its cost does not grow with the number of retired rows.

An open run pins its range, so the range cannot close. The purge pass deletes the ended runs of a pinned range row by row, one period after their end. It runs about every 60 seconds, in bounded transactions that wait for no lock. Its cost grows with the number of ended runs in the pinned range. Each pass visits every pinned range, and goes on in a range where the last pass of the worker stopped. The purge has a loop of its own in the worker, so it delays no recovery pass, and the stop of the worker does not wait for it.

The period of a class spans at most 16 leaf windows of a fact table. The partition manager also creates 3 leaves ahead. A record of a range with no open run lives at least its period and at most its period plus the width of one leaf, plus the 5 minutes that a range waits before it closes, plus the time to the next partition pass. See [Operational Indexes](/perennial/internals/operational-indexes/#partition-layout).

## Notice Bounds

| Bound | Value |
|-------|-------|
| Rows that one drain takes | 1,048 (8 MiB of payloads of the largest size) |
| Owed rows in `perennial_notice_outbox` | 65,536 |
| Payload of one notice | Fewer than 8,000 bytes |
| Channel name | Fewer than 64 bytes |

A drain commits with `synchronous_commit` off. It does not wait for a synchronous standby. See [Notifications](/perennial/internals/database-schema/#notifications).

## Feed Bounds

| Bound | Value |
|-------|-------|
| Writing transactions that one sequencer transaction moves | 100,000 |
| Packed events after which one sequencer transaction takes no further writing transaction | 32 MiB |
| Cadence of the sequencer | 100 ms |
| Events in one group | 1,000 |
| Positions in one leaf of `perennial_feed_events` | 67,108,864 |
| Empty leaves created ahead of the counter | 2 |
| Minimum retention of a feed leaf | 7 days |

Source: `core/model/src/core/defaults.rs`.

## Prepared Statements of a Connection

A connection that keeps its session holds the statements of the hot paths prepared. The server keeps each prepared statement with its plan in the process of that connection. A statement that names a partition leaf is prepared once for a connection and a leaf.

| Bound | Value |
|-------|-------|
| Statement texts for the leaves of one period of one retention class | 29 |
| Leaves of one class that take work at one time | 2 |
| Retention classes whose statements one connection holds | 2 |
| Leaf statements that one connection holds | 116 |

When a connection holds 116 leaf statements and needs one more, it closes the one that it used longest ago. A statement that is not held is prepared again at its next use: one more round trip and one more plan. No answer changes.

Memory of one prepared statement in its server process, measured with PostgreSQL 18:

| Statement | Memory |
|-----------|--------|
| A read by a whole primary key | 20 kB |
| An update of a workflow run row | 36 kB |
| The look for an accepted stop of a run | 40 kB |
| The linger read of a wake-up | 163 kB |
| The begin of a new inline step | 263 kB |
| The end of a successful inline step attempt | 327 kB |

With PostgreSQL 18, 28 texts of one leaf took 2.6 MB together. A connection holds only the statements that it ran:

| A worker connection that ran every statement | Memory |
|-----------|--------|
| For one leaf of a retention class of plain tasks: 1 text | 0.2 MB |
| For one leaf of a retention class of workflows: 26 texts | 2.3 MB |
| At the bound of 116 statements | about 11 MB |

The value at the bound is scaled from the measurement of 28 texts (2.6 MB), not measured.

After a change of the period, a connection holds the statements of the new leaf beside those of the old one. The pool replaces a connection after `recycle_after` (30 minutes with no setting); the pool of a child process replaces it after 5 minutes. The new connection holds none.

This memory is private to the server process of the connection: it is not part of `shared_buffers`. The plans of the statements inside the PL/pgSQL functions of Perennial come on top. No measurement of 0.10.0 gives their size. The measured private memory of a whole session, which holds both, is in [Deployment Consequences](#deployment-consequences): about 9 MB for a session of a child process on PostgreSQL 18, with 8 child processes and 96 open runs.

A connection through PgBouncer in transaction mode prepares none of these statements.

Source: `core/db/src/db/leaf_statements.rs`.

## Deployment Consequences

- A usual send takes 1 round trip, for 1 to 1,000 items. A send takes the longer way of 11 round trips or more when its task has a run limit, when its key exists already, when more than one item has a key, when a durable function records it, or when an attempt sends a batch or a keyed item. The first send of one item that names a priority that its route never had takes that way too, once in the life of the database. Sends of one item that wait for a connection go together, up to 32 in 1 round trip: see [Groups of Sends](#groups-of-sends). Each end takes 1 round trip, and 4 on a session that is not at READ COMMITTED. Run workers and producers close to PostgreSQL.
- A producer process remembers what the registry gives a send: the ids of the task, its options and its route, the priority of its queue and its retention class, with the digest of the registry. After a deploy that changes a task, a queue or a route of a send, also those of another task, the first send of each task from each producer process takes at most 4 round trips, and each later send takes 1 again. A restart of a worker, and a deploy that changes none of them, store the same digest: no producer reads again. The first send of a task from a new process reads these facts in 1 round trip, and then sends as each later one. A send that names a retention reads that class too, once for each process. The first start of one run of a workflow version reads the retention class of the version in the same way, and takes 4 round trips after a deploy that changed it.
- A worker listens for notices on a session URL: see [Broker Connections](/perennial/configuration/broker-connections/).
- Each pooled connection that keeps its session costs memory in its server process: a session of a child process had about 9 MB of private memory on PostgreSQL 18, with 8 child processes and 96 open runs. The prepared statements are a part of it, and grow with the leaves that the connection ran: see [Prepared Statements of a Connection](#prepared-statements-of-a-connection). Count this memory for each connection of each pool when you size the server.
- A claim on a capped queue takes 5 round trips when an entry is due and a permit is free, and 1 when nothing is due or no permit is free. A claim on an uncapped queue takes 1. A cap costs round trips.
