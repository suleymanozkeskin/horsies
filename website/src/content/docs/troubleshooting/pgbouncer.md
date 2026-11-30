---
title: PgBouncer Troubleshooting
section: shared
summary: Fix PgBouncer transaction pooling issues with Horsies, and size the PgBouncer pool for the workers.
related: [../configuration/broker-config, ../configuration/remote-postgres, ../workers/worker-profiles, ../monitoring/web-ui-deployment, ../tasks/errors]
tags: [troubleshooting, pgbouncer, planetscale, postgres]
---

# PgBouncer Troubleshooting

Horsies supports PgBouncer transaction pooling only with a second
session-capable PostgreSQL URL: `database_url` is the pooled URL, a separate
`session_database` holds the direct URL, and `pgbouncer_transaction_mode` is
true. The API is on the client pages:
[PgBouncer / Transaction Pooling](/horsies/configuration/broker-connections/#pgbouncer--transaction-pooling)
(Python) and [PostgresConfig](/horsies/rust/configuration/app-config/#postgresconfig) (Rust), and [PgBouncer](/horsies/typescript/configuration/app-config/#pgbouncer) (TypeScript).

Managed providers, such as PlanetScale Postgres, may show separate pooled and
direct connection strings. Verify the current ports and URLs in your provider
dashboard or docs before copying them into Horsies.

## Pool Size

With `pgbouncer_transaction_mode=True`, `horsies check --live` and the worker
boot do not compare connections with the server (`HRS-219`): a client
connection to PgBouncer holds a server connection only during a transaction.
PgBouncer opens at most `default_pool_size` server connections for each
database and user pair. A transaction that finds them all in use waits in
PgBouncer.

Each worker opens up to this many client connections to the pooled
`database_url`:

```text
pool max_size                                           # pool of the worker process
+ 1                                                     # runner heartbeat
+ isolated children × isolated.pool max_size            # isolated child pools
+ shared async children × shared_async.pool max_size    # shared async child pools
+ shared thread children × shared_thread.pool max_size  # shared thread child pools
```

Task code that sends through the app adds the `task_send_pool` of its child
kind in each child, also to the pooled
`database_url`. The listener connection and the session pool of the worker
process go to the session database URL, not through PgBouncer. Each `max_size`
is the resolved value; see
[Connections](/horsies/workers/worker-profiles/#connections).

A larger pool of the worker process adds client connections, not server
connections: a client holds a server connection only from `BEGIN` to
`COMMIT`. If `default_pool_size` is below the server connections that the
workers use at once, the wait for a connection moves from the pool of the
worker process to PgBouncer, and the larger pool gives no gain.

- Set `max_client_conn` to at least the sum of this number over all workers,
  plus the producers and the other clients of the pooled URL.
- A `default_pool_size` equal to that sum never makes a transaction wait in
  PgBouncer. A smaller value uses fewer server connections, and a
  transaction waits when every server connection is in use.

### `default_pool_size`

PgBouncer in transaction mode gives a client a server connection for one
transaction. Most writes of a worker are one statement in autocommit, so each
is a transaction of its own: the RUNNING update and the finalizing marker of
each task (in its child), the claim, and the batched write of plain successes
(in the worker process). Such a transaction holds a server connection while
PgBouncer forwards the statement and Postgres runs it. The round trip between
the worker and PgBouncer is not part of it.

```text
server connections in use = statements per second of all workers
                            × (RTT between PgBouncer and Postgres + server time of one statement)
statements per second of one worker = 2 × tasks per second            # RUNNING update and marker, in the children
                                      + statements of the worker process # 0.05 to 1.5 per plain success, 2 per failure
```

Set `default_pool_size` to about 8 times this average, summed over the
workers behind PgBouncer, and not above the sum of their client pools. The
average hides bursts: tasks that start together end together and write
together.

Measured with each worker 3.5 ms from Postgres 17 (in a 4-vCPU VM), tasks of
0.1 s, statements counted at the client, and the statements that run at once
read from `pg_stat_activity` every 0.5 s:

| Worker | Tasks/s | Statements/s | Client connections busy, mean | Statements running at once in Postgres, mean / max | Server time of one statement |
|--------|---------|--------------|-------------------------------|----------------------------------------------------|------------------------------|
| 1 shared async child, 100 seats, pool 10 | 790-810 | 2,000-2,100 | 9.5-9.7 | 0.8-1.1 / 3-5 | 0.4-0.55 ms |
| 1 shared async child, 1000 seats, pool 40 | 1,700-1,760 | 3,560-3,730 | 39 | 3.6-4.5 / 27-30 | 1.0-1.3 ms |

With PgBouncer next to Postgres (RTT about 0), the formula gives the mean
column: about a tenth of the client connections that the worker keeps busy.
8 times the mean is above the max column of these runs. These runs went
direct to Postgres; the numbers apply to PgBouncer through the formula, not
through a run behind it.

When the database CPU is the limit, statements queue inside Postgres, and the
number that run at once grows with the connections that send them. 4 shared
async children of 250 seats at 1,740 tasks/s ran 15-19 statements at once on
average (4-5 ms each), with the database VM at 345-356 % of 4 cores. More
server connections then add no throughput.

- A transaction of more than one statement holds its server connection across
  the round trips between the worker and PgBouncer too: the RUNNING update of
  a workflow task (`BEGIN`, update, node, `COMMIT`: 4 round trips) and the
  other writes of a workflow task that run as one transaction. Count each as
  its round trips × the RTT between the worker and PgBouncer.
- The listener connection of each worker goes to the session database URL, not
  through PgBouncer: `LISTEN` needs a session, and transaction pooling does not
  keep one. The session pool of the worker process (schema work and partition
  maintenance, up to the pool `max_size` of the worker process) goes there
  too. Neither is part of `default_pool_size` or of the client connections
  above. They use at most `1 + pool max_size` direct Postgres slots per
  worker. `HRS-219` counts the listener as `listener 1`, and the session pool
  as `session pool max_size N` when the session database URL differs from
  `database_url`; with `pgbouncer_transaction_mode=True` it compares
  nothing.

## Error: a separate session_database is required

```text
a separate session_database is required when pgbouncer_transaction_mode=True
```

`pgbouncer_transaction_mode=True` tells Horsies that `database_url` may point to
transaction pooling. Workers still need PostgreSQL `LISTEN`, and `LISTEN`
requires a persistent session. Partition detach and finalize also use session
advisory locks. Set `session_database` to a separate direct Postgres URL or a
session-pooling URL.

## Error: session URL matches the transaction URL

```text
session_database must not use the transaction-pool URL
```

Use two different URLs. Put the transaction-pool URL in `database_url`. Put a
direct or session-pooled URL in the separate `session_database`.

## Error: Session URL Check Failed

```text
session URL check failed: LISTEN on <session URL> received no NOTIFY within 2000 ms:
the session URL does not keep session state (for example PgBouncer transaction pooling);
set session_database to a separate direct or session-pooled URL
```

At each start, the worker sends a `NOTIFY` and waits at most 2 seconds for it
on a `LISTEN` of the session URL. Check that the session database URL does not
point to transaction-pooled PgBouncer. Horsies workers intentionally fail
startup here; poll-only workers are not supported.

## Warning: LISTEN unavailable

```text
LISTEN unavailable; falling back to polling
```

Producer-side `handle.get()` and workflow waits can poll when notifications are
unavailable. This keeps result retrieval working, but it is not worker dispatch
support. Fix the session URL if workers or the web UI event stream need
real-time notifications.

## Live Check: Notification Not Delivered

```text
the session_database URL appears to be transaction-pooled; LISTEN notification was not delivered
```

The URL accepted `LISTEN` and `NOTIFY` SQL, but the live behavior probe did not
receive a notification within the bounded timeout. This is the common signature
of transaction pooling. Use the direct Postgres URL for the separate `session_database`.

## Prepared Statement Errors

If the pooled URL is used without `pgbouncer_transaction_mode` set to true, operators
may see prepared-statement or statement-cache errors from the pooler. Enable the
flag, with the split URLs above.

In this mode the core prepares no named statement: it sends each statement as the unnamed statement. For the
standalone web UI, pass `--pgbouncer-transaction-mode` with both URLs:

```bash
horsies web \
  --database-url "$DATABASE_URL_POOLED" \
  --session-database-url "$DATABASE_URL_DIRECT" \
  --pgbouncer-transaction-mode
```
