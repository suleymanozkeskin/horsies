---
title: Database Config
section: python
summary: The Database value of an app - the URL, the pool, the time settings, the session URL for a transaction pooler - what create refuses, and how the schema is installed.
related: [app-config, broker-connections, remote-postgres, ../troubleshooting/pgbouncer]
tags: [configuration, database, url, pool, pgbouncer]
---

# Database Config

`Database` names the Perennial database and the settings of its connections. It is the `database=` argument of `AsyncPerennial.create`.

```python
from datetime import timedelta
from perennial import Database, IdleClose

database = Database(
    url="postgresql://perennial:secret@db.example.com:5432/perennial",
    pool_size=15,
    acquire_timeout=timedelta(seconds=30),
    recycle_after=timedelta(minutes=30),
    close_idle_after=IdleClose.after(timedelta(minutes=10)),
    tcp_user_timeout=timedelta(seconds=30),
    pooler_session_url=None,
)
```

| Field | Default | Meaning |
|-------|---------|---------|
| `url` | required | The PostgreSQL URL of the Perennial database. It starts with `postgresql://` or `postgres://`. Perennial never logs it. |
| `pool_size` | 15 | The most connections of the pool for the calls of your own code: 1 or more. A worker has its own pools: see [Connections of a Worker](/perennial/workers/worker-architecture/#connections-of-a-worker). |
| `acquire_timeout` | 30 s | How long a call waits for a free connection of the pool. It is above zero: zero is refused with `DURATION_NOT_ABOVE_ZERO`. The wait counts against the time of the statements after it: both have 30 s together, or `acquire_timeout` when that is longer. |
| `recycle_after` | 30 min | The age after which the pool replaces a connection. |
| `close_idle_after` | `IdleClose.after(timedelta(minutes=10))` | How long a connection may wait in the pool with no call before the pool closes it. The close frees the memory that the session holds on the server. A child process of a worker keeps the `min_size` connections of its pool open. `IdleClose.NEVER` closes no idle connection. |
| `tcp_user_timeout` | 30 s | How long unacknowledged data may stay on a connection before the operating system closes it. It ends a connection to a database that vanished. |
| `pooler_session_url` | none | The direct, session-capable URL, for a `url` that goes through a transaction pooler. |
| `log_statements` | `False` | Each SQL statement as one INFO record on the logger `perennial.sql`, with its name and its SQL text, never its bound values. |

## The URL

- The scheme is `postgresql://` or `postgres://`. A driver suffix such as `postgresql+psycopg://` is refused with `DATABASE_URL_MALFORMED`.
- Percent-encode special characters of the password.
- Read the URL from the environment. Do not write the password in code.
- Perennial does not use libpq. When the URL has no password, it reads `PGPASSWORD`, then `~/.pgpass`. Another `PG*` variable that libpq would apply is refused at the first connection with `DATABASE_CONNECTION_VARIABLE_REFUSED`, and the detail names it: `PGSSLMODE` when the URL does not set `sslmode`, and `PGSERVICE` always. Set the parameter in the URL, or unset the variable.

```python
import os
from perennial import Database

database = Database(url=os.environ["DATABASE_URL"])
```

## Behind a Transaction Pooler

A transaction pooler (PgBouncer in transaction mode, or a managed pooled endpoint) gives a connection per transaction. Some work needs one session for a longer time: `LISTEN`, the schema installation and partition maintenance. Give such a deployment two URLs:

```python
Database(
    url=os.environ["POOLED_DATABASE_URL"],
    pooler_session_url=os.environ["DIRECT_DATABASE_URL"],
)
```

- `url` is the pooled URL for the ordinary statements.
- `pooler_session_url` is the direct URL of the same database.
- The two URLs must differ: `POOLER_SESSION_URL_EQUALS_DATABASE_URL`.
- A session URL that does not keep session state, or that names another database than the main URL, is refused at the start (`SESSION_URL_KEEPS_NO_SESSION_STATE`). The worker checks the URL before it installs the schema, so a refused start writes nothing. An app that runs no worker checks the URL at its first call, with one short extra connection, and its calls answer the same code. When a separate session URL cannot be reached at that time, the app logs a warning and goes on: its calls work, and its waits poll. An app with one URL answers a `TransientError` when the check cannot finish, and its next call checks again. The check has three steps of at most 2 seconds each: the `LISTEN`, the `NOTIFY` and the wait for the notice. So a session URL that gives no answer at all, for example behind a firewall that drops packets, delays that first call by at most three times 2 seconds.

See [PgBouncer](/perennial/troubleshooting/pgbouncer/) for the pooler settings.

## What `create` Refuses

`AsyncPerennial.create` parses the settings and refuses a bad URL at once, with no connection:

```text
DATABASE_URL_MALFORMED: invalid database_url scheme "<no scheme>": the URL must start with 'postgresql://' or 'postgres://'
```

## Schema Installation

A database needs no preparation, and its other tables stay untouched: the schema of Perennial is the PostgreSQL schema `perennial`. The first worker that starts installs the schema into it, under a lock, and registers its definitions. A producer installs nothing. A send to a database with no schema gives `NotSent` with the `DeployError` `DATABASE_SCHEMA_OBJECT_MISSING`: `the database holds no schema perennial, or an empty one: it was never installed; a worker installs it`. `perennial check app:app --live` reports a database with no schema as `DATABASE_SCHEMA_OBJECT_MISSING`.

Supported PostgreSQL: 16 to 18. A server below 16 is refused with `DATABASE_SERVER_VERSION_UNSUPPORTED`.

A schema that serves only newer builds refuses a worker of an older build with `DATABASE_SCHEMA_NEWER_THAN_CLIENT`, at its start and while it runs. The command `perennial worker` then exits with the code 3 (`DEPLOYMENT_PROBLEM`).

### Rights of the Database Role

- The first worker creates the schema `perennial`. Its role needs the right `CREATE` on the database. Or an administrator creates an empty schema `perennial` in which this role can create objects. The worker then installs into that schema.
- A worker creates, attaches, detaches and drops partitions while it runs. PostgreSQL gives these rights to the owner of a table. So connect all workers with the role that installed the schema.
- A statement that the server refuses for a missing right gives a `DeployError` with the code `DATABASE_PERMISSION_DENIED`.
- An error with the statement name `create_and_attach_period_leaf` or `create_and_attach_class_partition` comes from the creation of a partition. The rest of the error names the cause that the server gave, for example a missing right.

## Next Steps

- [App Configuration](/perennial/configuration/app-config/)
- [Database Connections](/perennial/configuration/broker-connections/)
- [Remote PostgreSQL](/perennial/configuration/remote-postgres/)
